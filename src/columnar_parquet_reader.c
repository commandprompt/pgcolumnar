/*-------------------------------------------------------------------------
 *
 * pgcolumnar_parquet_reader.c
 *		Parquet file import: pgcolumnar.import_parquet(rel regclass, path text).
 *
 * A self-contained Parquet reader with no libparquet/libarrow dependency. It
 * parses the Thrift compact-protocol file metadata, decompresses Snappy (and
 * handles uncompressed) data pages, and decodes PLAIN and dictionary
 * (RLE_DICTIONARY / PLAIN_DICTIONARY) encodings from both DATA_PAGE (v1) and
 * DATA_PAGE_V2 pages -- the combination pyarrow writes by default -- and the
 * DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY and
 * BYTE_STREAM_SPLIT encodings, which DuckDB writes for parquet_version 'v2'. Rows are
 * inserted into an existing target table (its tuple descriptor defines the
 * expected columns and types), mirroring pgcolumnar.import_arrow.
 *
 * Independent MIT implementation built from the Apache Parquet format and Thrift
 * compact-protocol specifications, the Snappy format description, and the public
 * PostgreSQL API only. See PROVENANCE.md. Little-endian hosts only.
 *
 *-------------------------------------------------------------------------
 */
#include "columnar.h"

#include "catalog/pg_class.h"	/* RELKIND_HAS_STORAGE (#1263) */
#include "columnar_objstore.h"
#include "columnar_parquet_format.h"
#include "columnar_parquet_reader.h"
#include "columnar_thrift.h"
#include "columnar_parquet_codec.h"

#include <math.h>
#include <sys/stat.h>
#include <dirent.h>
#include <fnmatch.h>
#include <glob.h>
#include <limits.h>

#include "fmgr.h"
#include "funcapi.h"
#include "access/nbtree.h"
#include "access/htup_details.h"
#include "common/int.h"
#include "access/relation.h"
#include "access/reloptions.h"
#include "access/stratnum.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "catalog/pg_foreign_table.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#if PG_VERSION_NUM >= 180000
#include "commands/explain_format.h"
#include "commands/explain_state.h"
#else
#include "commands/explain.h"
#endif
#include "executor/tuptable.h"
#include "foreign/fdwapi.h"
#include "catalog/pg_foreign_server.h"
#include "catalog/pg_user_mapping.h"
#include "foreign/foreign.h"
#include "utils/syscache.h"
#include "lib/stringinfo.h"
#include "mb/pg_wchar.h"
#include "catalog/pg_authid_d.h"
#include "miscadmin.h"
#include "utils/acl.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/planmain.h"
#include "optimizer/restrictinfo.h"
#include "parser/parse_coerce.h"
#include "storage/fd.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/datetime.h"
#include "pgtime.h"
#include "utils/varlena.h"
#include "utils/pg_locale.h"
#include "catalog/pg_opfamily_d.h"
#include "utils/tuplestore.h"
#include "utils/typcache.h"
#include "utils/uuid.h"
#include "storage/lmgr.h"

#ifdef PGC_HAVE_ZSTD
#include <zstd.h>
#endif
#ifdef PGC_HAVE_LZ4
#include <lz4.h>
#endif

PG_FUNCTION_INFO_V1(pgcolumnar_import_parquet);
PG_FUNCTION_INFO_V1(pgcolumnar_parquet_schema);
PG_FUNCTION_INFO_V1(pgcolumnar_read_parquet);
PG_FUNCTION_INFO_V1(pgcolumnar_read_parquet_match);
PG_FUNCTION_INFO_V1(pgcolumnar_parquet_fdw_handler);
PG_FUNCTION_INFO_V1(pgcolumnar_parquet_fdw_validator);
PG_FUNCTION_INFO_V1(pgcolumnar_path_glob_matches);

#define PG_TO_UNIX_DAYS		((int64) (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE))
#define PG_TO_UNIX_USECS	(PG_TO_UNIX_DAYS * USECS_PER_DAY)

/*
 * Resolved time unit for a TIME/TIMESTAMP column. Parquet carries this two ways:
 * the deprecated ConvertedType (TIME_MILLIS ... TIMESTAMP_MICROS) and the current
 * LogicalType union, whose TimeType/TimestampType hold a TimeUnit union. Only the
 * latter can express NANOS. Writers commonly emit both, but neither alone is
 * guaranteed, so both are read and PQ_TU_NONE means the column is not temporal.
 */
/*
 * NONE is 0 deliberately: PqColPlan is palloc0'd, so a plan whose time_unit is
 * never assigned defaults to "no unit / passthrough" rather than to a scaling
 * factor. A future code path that binds a temporal plan and forgets to set the
 * unit then decodes the raw value, not a value silently multiplied by 1000 --
 * which is exactly this bug's failure mode. pq_scale_to_usecs treats NONE as
 * passthrough.
 */
#define PQ_TU_NONE		0
#define PQ_TU_MILLIS	1
#define PQ_TU_MICROS	2
#define PQ_TU_NANOS		3

/* Encodings (parquet.thrift Encoding) */
#define PQE_PLAIN		0
#define PQE_GROUP_VAR_INT 1		/* deprecated, never written: not decoded */
#define PQE_PLAIN_DICTIONARY 2
#define PQE_RLE			3
#define PQE_BIT_PACKED	4		/* deprecated, levels only: not decoded for values */
#define PQE_DELTA_BINARY_PACKED 5
#define PQE_DELTA_LENGTH_BYTE_ARRAY 6
#define PQE_DELTA_BYTE_ARRAY 7
#define PQE_RLE_DICTIONARY 8
#define PQE_BYTE_STREAM_SPLIT 9


/* -------------------------------------------------------------------------
 * Parsed metadata (flat schema only).
 * ------------------------------------------------------------------------- */
typedef struct PqSchemaCol
{
	int			phys_type;		/* PQ_* physical type (-1 for a group) */
	int64		repetition;		/* 0 required, 1 optional, 2 repeated; as stored, so
								 * a wide value is not truncated into 0..2 */
	int			converted_type;	/* -1 if none */
	int			time_unit;		/* PQ_TU_* for a TIME/TIMESTAMP column */
	bool		is_timestamp;	/* the unit belongs to TIMESTAMP, not TIME */
	bool		adjusted_utc;	/* TIMESTAMP isAdjustedToUTC: an instant, not a wall time */
	bool		is_unsigned;	/* UINT_* or INTEGER(isSigned=false): the INT32/INT64
								 * bits are an unsigned value (#1814) */
	bool		is_float16;		/* LogicalType FLOAT16 (#2122); the value is a
								 * half only on a 2-byte FLBA, see pq_is_float16 */
	int			type_length;	/* FIXED_LEN_BYTE_ARRAY length */
	int			scale;			/* DECIMAL scale (0 if none) */
	int			precision;		/* DECIMAL precision (0 if none) */
	int			num_children;	/* >0 for a group; -1 when the stored value is
								 * negative or wider than int (#1921) */
	int64		num_children_stored;	/* as stored, for the refusal's DETAIL */
	int			field_id;		/* SchemaElement field 9, or -1 when absent:
								 * 0 is a legal id, so absence needs its own
								 * value. Iceberg projects by this (#388). */
	char	   *name;
	/*
	 * Where this node sits in the schema tree, set by walk_schema. A composite
	 * target finds the struct it stands for from these (#2079).
	 */
	int			parent;			/* index in elems of the parent, -1 for the
								 * root */
	int			tree_depth;		/* 0 for the root, 1 for a top-level column */
	int			present_def;	/* def at which this node is present: a def
								 * below it means this node, or one above it,
								 * is NULL */
} PqSchemaCol;

/* a leaf column (primitive) with its computed Dremel level bounds */
typedef struct PqLeafInfo
{
	PqSchemaCol *sc;
	int			max_def;
	int			max_rep;
	int			depth;			/* tree depth: 1 for a top-level column, more
								 * when nested under a struct/list/map */
	/*
	 * Where a NULL or an empty group shows in this leaf's definition levels
	 * (#2079). They depend on the schema shape, so a reader must not assume
	 * fixed values: a REQUIRED list or struct adds no level, and a list inside
	 * a nullable struct adds one more.
	 */
	int			rep_def;		/* def of the innermost REPEATED node on the
								 * path, 0 if none: def rep_def - 1 is a
								 * present but empty list */
} PqLeafInfo;

typedef struct PqChunk
{
	int			codec;
	int64		num_values;
	int64		data_page_offset;
	int64		dict_page_offset;	/* 0 if none */
	int64		total_compressed_size;
	/* Statistics (optional). min/max point into the metadata buffer, so they are
	 * valid as long as the file buffer lives (through a scan). */
	bool		has_min;
	bool		has_max;
	const uint8 *stat_min;
	const uint8 *stat_max;
	uint32		stat_min_len;
	uint32		stat_max_len;
	/*
	 * SizeStatistics (ColumnMetaData field 16): the entry counts of the
	 * repetition and definition level histograms, or -1 when the file has none.
	 * A histogram has one entry per level, so its length must be max level + 1
	 * (#1855).
	 */
	int64		rep_hist_len;
	int64		def_hist_len;

	/*
	 * For skipping (#2120). min_new/max_new: the bound came from min_value or
	 * max_value (fields 6 and 5), which follow the column order, not from the
	 * deprecated min or max, which old writers compared as signed bytes.
	 * min_inexact/max_inexact: is_min_value_exact or is_max_value_exact said
	 * false, so the bound may be a truncated value and is not used.
	 * null_count is the Statistics field 3, when present.
	 */
	bool		min_new;
	bool		max_new;
	bool		min_inexact;
	bool		max_inexact;
	bool		has_null_count;
	int64		null_count;
	/* ColumnMetaData 14/15 and ColumnChunk 4..7, or -1 when absent */
	int64		bloom_offset;
	int64		bloom_length;
	int64		oi_offset;
	int64		oi_length;
	int64		ci_offset;
	int64		ci_length;
} PqChunk;

typedef struct PqRowGroup
{
	int64		num_rows;
	bool		has_num_rows;	/* num_rows (required) was present */
	PqChunk    *chunks;			/* [nchunks]; consumers index by ncols, so a value
								 * read path must call pq_check_row_groups() first */
	int			nchunks;		/* column chunks this row group actually carries */
} PqRowGroup;

typedef struct PqFile
{
	int			nelems;			/* all schema elements, pre-order (root at [0]) */
	PqSchemaCol *elems;
	int			ncols;			/* leaf columns (= column chunks per row group) */
	PqLeafInfo *leaves;			/* [ncols], in pre-order = column-chunk order */
	int			ntop;			/* top-level columns (root's children) */
	int			nrowgroups;
	PqRowGroup *rgs;
	bool		has_row_groups; /* row_groups (required) was present */
	bool		has_num_rows;	/* num_rows (required) was present */
	int64		num_rows;		/* the footer's own total of rows */
	int			bad_children;	/* schema element whose num_children is negative
								 * or wider than int, or -1 (#1921) */
	/*
	 * FileMetaData.column_orders (field 7): typed_order[leaf] is true when the
	 * leaf's ColumnOrder is TYPE_ORDER, so its min_value/max_value follow the
	 * type's own order (unsigned bytes for BYTE_ARRAY). NULL when the file has
	 * no column_orders, or a list of the wrong length (#2120).
	 */
	bool	   *typed_order;
} PqFile;

/*
 * A page selection for one leaf of one row group, from its OffsetIndex (#2120).
 * keep[k] says whether data page k is decoded; a page not kept contributes a
 * placeholder entry for each of its rows, and those rows are never returned.
 * The walk checks every data page against the index (its offset, and the row it
 * starts at), and sets mismatch at the first disagreement: the caller then
 * decodes the whole row group again without any selection.
 */
typedef struct PqPageSel
{
	int			npages;
	const int64 *offset;		/* [npages] page header offsets */
	const int64 *first_row;		/* [npages] first row of each page */
	int64		nrows;			/* rows in the row group */
	bool	   *keep;			/* [npages] */
	int			next;			/* data pages walked so far */
	int64		skipped;		/* data pages not decoded */
	bool		mismatch;		/* the walk disagreed with the index */
} PqPageSel;

/* the selection of a whole row group: one PqPageSel per leaf, and the rows kept */
typedef struct PqRowSel
{
	PqPageSel **leafSel;		/* [ncols], NULL for a leaf decoded whole */
	bool	   *rowKeep;		/* [num_rows] */
	int64		pagesSkipped;	/* out: summed over the leaves, 0 on a fallback */
	bool		fellBack;		/* out: a mismatch forced a whole decode */
} PqRowSel;

/*
 * Parse a Statistics struct into *ch. Prefers the current min_value (field 6) /
 * max_value (field 5) over the deprecated min (2) / max (1), and records which
 * one each bound came from. Values are kept as raw pointers into the metadata
 * buffer. null_count (3) and is_max_value_exact / is_min_value_exact (7, 8) are
 * recorded for skipping (#2120); the other fields are skipped.
 */
static void
parse_statistics(TCReader *r, PqChunk *ch)
{
	int			lastId = 0;

	for (;;)
	{
		int			ft,
					fid;

		PgColumnarThriftField(r, &ft, &fid, &lastId);
		if (ft == TC_STOP || r->error)
			break;
		switch (fid)
		{
			case 1:				/* max (deprecated): fallback only */
				{
					uint32		n;
					const uint8 *p = PgColumnarThriftBytes(r, &n);

					if (p && !ch->has_max)
					{
						ch->stat_max = p;
						ch->stat_max_len = n;
						ch->has_max = true;
					}
					break;
				}
			case 2:				/* min (deprecated): fallback only */
				{
					uint32		n;
					const uint8 *p = PgColumnarThriftBytes(r, &n);

					if (p && !ch->has_min)
					{
						ch->stat_min = p;
						ch->stat_min_len = n;
						ch->has_min = true;
					}
					break;
				}
			case 5:				/* max_value (preferred) */
				{
					uint32		n;
					const uint8 *p = PgColumnarThriftBytes(r, &n);

					if (p)
					{
						ch->stat_max = p;
						ch->stat_max_len = n;
						ch->has_max = true;
						ch->max_new = true;
					}
					break;
				}
			case 6:				/* min_value (preferred) */
				{
					uint32		n;
					const uint8 *p = PgColumnarThriftBytes(r, &n);

					if (p)
					{
						ch->stat_min = p;
						ch->stat_min_len = n;
						ch->has_min = true;
						ch->min_new = true;
					}
					break;
				}
			case 3:				/* null_count */
				if (ft == TC_I64 || ft == TC_I32)
				{
					ch->null_count = PgColumnarThriftZigzag(r);
					ch->has_null_count = (ch->null_count >= 0);
				}
				else
					PgColumnarThriftSkip(r, ft);
				break;
			case 7:				/* is_max_value_exact */
				if (ft == TC_BOOL_FALSE)
					ch->max_inexact = true;
				else
					PgColumnarThriftSkip(r, ft);
				break;
			case 8:				/* is_min_value_exact */
				if (ft == TC_BOOL_FALSE)
					ch->min_inexact = true;
				else
					PgColumnarThriftSkip(r, ft);
				break;
			default:
				PgColumnarThriftSkip(r, ft);
				break;
		}
	}
}

/*
 * Parse a SizeStatistics struct, recording only how many entries each level
 * histogram holds: 2 repetition_level_histogram, 3 definition_level_histogram,
 * both list<i64>. An empty list counts as absent, as a writer may omit a
 * histogram whose maximum level is 0.
 */
static void
parse_size_statistics(TCReader *r, PqChunk *ch)
{
	int			lastId = 0;

	for (;;)
	{
		int			ft,
					fid;

		PgColumnarThriftField(r, &ft, &fid, &lastId);
		if (ft == TC_STOP || r->error)
			break;
		if ((fid == 2 || fid == 3) && ft == TC_LIST)
		{
			int			etype;
			uint32		n = PgColumnarThriftListHeader(r, &etype);
			uint32		i;

			for (i = 0; i < n && !r->error; i++)
				PgColumnarThriftSkip(r, etype);
			if (n > 0)
			{
				if (fid == 2)
					ch->rep_hist_len = (int64) n;
				else
					ch->def_hist_len = (int64) n;
			}
		}
		else
			PgColumnarThriftSkip(r, ft);
	}
}

/* parse a ColumnMetaData struct into *ch */
static void
parse_column_meta(TCReader *r, PqChunk *ch)
{
	int			lastId = 0;

	ch->codec = PQC_UNCOMPRESSED;
	ch->num_values = 0;
	ch->data_page_offset = 0;
	ch->dict_page_offset = 0;
	ch->total_compressed_size = 0;
	ch->has_min = false;
	ch->has_max = false;
	ch->stat_min = NULL;
	ch->stat_max = NULL;
	ch->stat_min_len = 0;
	ch->stat_max_len = 0;
	ch->rep_hist_len = -1;
	ch->def_hist_len = -1;
	ch->min_new = false;
	ch->max_new = false;
	ch->min_inexact = false;
	ch->max_inexact = false;
	ch->has_null_count = false;
	ch->null_count = 0;
	ch->bloom_offset = -1;
	ch->bloom_length = -1;

	for (;;)
	{
		int			ft,
					fid;

		PgColumnarThriftField(r, &ft, &fid, &lastId);
		if (ft == TC_STOP || r->error)
			break;
		switch (fid)
		{
			case 4:				/* codec */
				ch->codec = (int) PgColumnarThriftZigzag(r);
				break;
			case 5:				/* num_values */
				ch->num_values = PgColumnarThriftZigzag(r);
				break;
			case 7:				/* total_compressed_size */
				ch->total_compressed_size = PgColumnarThriftZigzag(r);
				break;
			case 9:				/* data_page_offset */
				ch->data_page_offset = PgColumnarThriftZigzag(r);
				break;
			case 11:			/* dictionary_page_offset */
				ch->dict_page_offset = PgColumnarThriftZigzag(r);
				break;
			case 12:			/* statistics */
				if (ft == TC_STRUCT)
					parse_statistics(r, ch);
				else
					PgColumnarThriftSkip(r, ft);
				break;
			case 14:			/* bloom_filter_offset (#2120) */
				if (ft == TC_I64 || ft == TC_I32)
					ch->bloom_offset = PgColumnarThriftZigzag(r);
				else
					PgColumnarThriftSkip(r, ft);
				break;
			case 15:			/* bloom_filter_length (#2120) */
				if (ft == TC_I32 || ft == TC_I64)
					ch->bloom_length = PgColumnarThriftZigzag(r);
				else
					PgColumnarThriftSkip(r, ft);
				break;
			case 16:			/* size_statistics (#1855) */
				if (ft == TC_STRUCT)
					parse_size_statistics(r, ch);
				else
					PgColumnarThriftSkip(r, ft);
				break;
			default:
				PgColumnarThriftSkip(r, ft);
				break;
		}
	}
}

/*
 * parse a ColumnChunk struct (field 3 is the ColumnMetaData; 4 to 7 locate the
 * offset index and the column index, #2120)
 */
static void
parse_column_chunk(TCReader *r, PqChunk *ch)
{
	int			lastId = 0;

	ch->bloom_offset = -1;
	ch->bloom_length = -1;
	ch->oi_offset = -1;
	ch->oi_length = -1;
	ch->ci_offset = -1;
	ch->ci_length = -1;

	for (;;)
	{
		int			ft,
					fid;

		PgColumnarThriftField(r, &ft, &fid, &lastId);
		if (ft == TC_STOP || r->error)
			break;
		if (fid == 3 && ft == TC_STRUCT)
			parse_column_meta(r, ch);
		else if (fid >= 4 && fid <= 7 && (ft == TC_I64 || ft == TC_I32))
		{
			int64		v = PgColumnarThriftZigzag(r);

			if (fid == 4)
				ch->oi_offset = v;
			else if (fid == 5)
				ch->oi_length = v;
			else if (fid == 6)
				ch->ci_offset = v;
			else
				ch->ci_length = v;
		}
		else
			PgColumnarThriftSkip(r, ft);
	}
}

/*
 * Parse a LogicalType union into *sc, recording the time unit for TIME and
 * TIMESTAMP, INTEGER's isSigned, and FLOAT16 (#2122), which has no ConvertedType
 * spelling. Every other member is skipped: the
 * ConvertedType path already covers what the reader uses of them. TimeUnit is
 * itself a union of empty structs, so the set field id is the whole answer.
 *
 * This hand-walks nested Thrift unions and assumes the compact-protocol field
 * ordering the spec prescribes. A writer that reorders or partially populates the
 * union could desync the cursor -- but a desync fails the surrounding footer
 * parse (PgColumnarThriftField / bounds checks catch it), so the blast radius is "file
 * rejected", never a wrong value silently returned from a good decode.
 */
static void
parse_logical_type(TCReader *r, PqSchemaCol *sc)
{
	int			lastId = 0;

	for (;;)
	{
		int			ft,
					fid;

		PgColumnarThriftField(r, &ft, &fid, &lastId);
		if (ft == TC_STOP || r->error)
			break;
		if ((fid == PQ_LT_TIME || fid == PQ_LT_TIMESTAMP) && ft == TC_STRUCT)
		{
			int			innerLast = 0;
			bool		isTs = (fid == PQ_LT_TIMESTAMP);

			for (;;)
			{
				int			ift,
							ifid;

				PgColumnarThriftField(r, &ift, &ifid, &innerLast);
				if (ift == TC_STOP || r->error)
					break;
				if (ifid == 2 && ift == TC_STRUCT)	/* unit: union TimeUnit */
				{
					int			uLast = 0;
					int			uft,
								ufid;

					PgColumnarThriftField(r, &uft, &ufid, &uLast);
					if (uft != TC_STOP && !r->error)
					{
						switch (ufid)
						{
							case PQ_TUNIT_MILLIS:
								sc->time_unit = PQ_TU_MILLIS;
								break;
							case PQ_TUNIT_MICROS:
								sc->time_unit = PQ_TU_MICROS;
								break;
							case PQ_TUNIT_NANOS:
								sc->time_unit = PQ_TU_NANOS;
								break;
						}
						sc->is_timestamp = isTs;
						PgColumnarThriftSkip(r, uft);	/* the unit member is an empty struct */
						/* consume the union's STOP */
						PgColumnarThriftField(r, &uft, &ufid, &uLast);
					}
				}
				else if (ifid == 1 && isTs &&
						 (ift == TC_BOOL_TRUE || ift == TC_BOOL_FALSE))
					/* isAdjustedToUTC: compact protocol carries a bool in its type */
					sc->adjusted_utc = (ift == TC_BOOL_TRUE);
				else
					PgColumnarThriftSkip(r, ift);	/* anything later */
			}
		}
		else if (fid == PQ_LT_INTEGER && ft == TC_STRUCT)
		{
			/* IntType: 1 bitWidth (i8), 2 isSigned (bool, carried in its type) */
			int			innerLast = 0;

			for (;;)
			{
				int			ift,
							ifid;

				PgColumnarThriftField(r, &ift, &ifid, &innerLast);
				if (ift == TC_STOP || r->error)
					break;
				if (ifid == 2 && (ift == TC_BOOL_TRUE || ift == TC_BOOL_FALSE))
					sc->is_unsigned = (ift == TC_BOOL_FALSE);
				else
					PgColumnarThriftSkip(r, ift);
			}
		}
		else if (fid == PQ_LT_FLOAT16 && ft == TC_STRUCT)
		{
			/* Float16Type is an empty struct: being set is the whole answer */
			sc->is_float16 = true;
			PgColumnarThriftSkip(r, ft);
		}
		else
			PgColumnarThriftSkip(r, ft);
	}
}

static int
parse_schema_element(TCReader *r, PqSchemaCol *sc)
{
	int			lastId = 0;
	int			num_children = 0;

	sc->phys_type = -1;
	sc->repetition = 0;
	sc->converted_type = -1;
	sc->time_unit = PQ_TU_NONE;
	sc->is_timestamp = false;
	/* the legacy TIMESTAMP_* converted types are defined as UTC-adjusted */
	sc->adjusted_utc = true;
	sc->is_unsigned = false;
	sc->is_float16 = false;
	sc->type_length = 0;
	sc->scale = 0;
	sc->precision = 0;
	sc->num_children = 0;
	sc->num_children_stored = 0;
	sc->field_id = -1;
	sc->name = NULL;

	for (;;)
	{
		int			ft,
					fid;

		PgColumnarThriftField(r, &ft, &fid, &lastId);
		if (ft == TC_STOP || r->error)
			break;
		switch (fid)
		{
			case 1:				/* type */
				sc->phys_type = (int) PgColumnarThriftZigzag(r);
				break;
			case 2:				/* type_length */
				sc->type_length = (int) PgColumnarThriftZigzag(r);
				break;
			case 3:				/* repetition_type */
				sc->repetition = PgColumnarThriftZigzag(r);
				break;
			case 4:				/* name */
				{
					uint32		n;
					const uint8 *p = PgColumnarThriftBytes(r, &n);

					if (p)
						sc->name = pnstrdup((const char *) p, n);
					break;
				}
			case 5:				/* num_children */
				sc->num_children_stored = PgColumnarThriftZigzag(r);
				num_children = (sc->num_children_stored < 0 ||
								sc->num_children_stored > PG_INT32_MAX)
					? -1 : (int) sc->num_children_stored;
				sc->num_children = num_children;
				break;
			case 6:				/* converted_type */
				sc->converted_type = (int) PgColumnarThriftZigzag(r);
				break;
			case 7:				/* scale (DECIMAL) */
				sc->scale = (int) PgColumnarThriftZigzag(r);
				break;
			case 8:				/* precision (DECIMAL) */
				sc->precision = (int) PgColumnarThriftZigzag(r);
				break;
			case 9:				/* field_id (#388): Iceberg's projection key */
				sc->field_id = (int) PgColumnarThriftZigzag(r);
				break;
			case 10:			/* logicalType */
				parse_logical_type(r, sc);
				break;
			default:
				PgColumnarThriftSkip(r, ft);
				break;
		}
	}

	/*
	 * Fall back to the deprecated ConvertedType when no LogicalType was present.
	 * LogicalType wins when both appear: it is the current spelling, and it is the
	 * only one that can say NANOS.
	 */
	if (sc->time_unit == PQ_TU_NONE)
	{
		switch (sc->converted_type)
		{
			case PQ_CT_TIMESTAMP_MILLIS:
				sc->time_unit = PQ_TU_MILLIS;
				sc->is_timestamp = true;
				break;
			case PQ_CT_TIMESTAMP_MICROS:
				sc->time_unit = PQ_TU_MICROS;
				sc->is_timestamp = true;
				break;
			case PQ_CT_TIME_MILLIS:
				sc->time_unit = PQ_TU_MILLIS;
				break;
			case PQ_CT_TIME_MICROS:
				sc->time_unit = PQ_TU_MICROS;
				break;
		}
	}
	/* the deprecated spelling of INTEGER(isSigned=false) */
	if (sc->converted_type >= PQ_CT_UINT_8 && sc->converted_type <= PQ_CT_UINT_64)
		sc->is_unsigned = true;
	return num_children;
}

/*
 * Recursively walk one schema element at *cursor (pre-order), accumulating the
 * definition/repetition level bounds. A primitive (num_children == 0) becomes a
 * leaf; a group recurses into its children. Repetition contributes: OPTIONAL
 * +1 def, REPEATED +1 def and +1 rep (Dremel).
 */
static bool
walk_schema(PqFile *pf, int *cursor, int parent, int def, int rep, int repdef,
			int depth, PqLeafInfo *leaves, int *nleaf)
{
	PqSchemaCol *e;
	int			self,
				d,
				rp;

	/*
	 * num_children comes straight from the footer, so a schema that chains
	 * group inside group descends here as deep as the file says. This is a
	 * second unbounded recursion, reached only after the footer parses, so the
	 * guard on PgColumnarThriftSkip does not cover it; without one, a crafted
	 * schema SIGSEGVs the backend and restarts the cluster.
	 */
	check_stack_depth();

	if (*cursor >= pf->nelems)
		return false;
	self = (*cursor)++;
	e = &pf->elems[self];
	d = def + (e->repetition == 1 ? 1 : 0) + (e->repetition == 2 ? 1 : 0);
	rp = rep + (e->repetition == 2 ? 1 : 0);
	if (e->repetition == 2)
		repdef = d;
	e->parent = parent;
	e->tree_depth = depth;
	e->present_def = d;

	if (e->num_children == 0)
	{
		leaves[*nleaf].sc = e;
		leaves[*nleaf].max_def = d;
		leaves[*nleaf].max_rep = rp;
		leaves[*nleaf].depth = depth;
		leaves[*nleaf].rep_def = repdef;
		(*nleaf)++;
	}
	else
	{
		int			c;

		for (c = 0; c < e->num_children; c++)
			if (!walk_schema(pf, cursor, self, d, rp, repdef, depth + 1,
							 leaves, nleaf))
				return false;
	}
	return true;
}

/* parse the whole FileMetaData; returns false on error or unsupported shape */
static bool
parse_file_metadata(const uint8 *buf, size_t len, PqFile *pf)
{
	TCReader	r = {buf, len, 0, false};
	int			lastId = 0;
	int			e;
	bool	   *orders = NULL;
	int			nOrders = -1;

	pf->ncols = 0;
	pf->typed_order = NULL;
	pf->nelems = 0;
	pf->elems = NULL;
	pf->leaves = NULL;
	pf->ntop = 0;
	pf->nrowgroups = 0;
	pf->rgs = NULL;
	pf->has_row_groups = false;
	pf->has_num_rows = false;
	pf->num_rows = 0;
	pf->bad_children = -1;

	for (;;)
	{
		int			ft,
					fid;

		PgColumnarThriftField(&r, &ft, &fid, &lastId);
		if (ft == TC_STOP || r.error)
			break;

		if (fid == 2 && ft == TC_LIST)	/* schema: list<SchemaElement> */
		{
			int			etype;
			uint32		n = PgColumnarThriftListHeader(&r, &etype);
			uint32		i;
			PqSchemaCol *tmp = palloc0(sizeof(PqSchemaCol) * Max(n, 1));

			for (i = 0; i < n && !r.error; i++)
				parse_schema_element(&r, &tmp[i]);
			pf->nelems = (int) n;
			pf->elems = tmp;
		}
		else if (fid == 4 && ft == TC_LIST)		/* row_groups */
		{
			int			etype;
			uint32		n = PgColumnarThriftListHeader(&r, &etype);
			uint32		i;

			pf->nrowgroups = n;
			pf->has_row_groups = true;
			pf->rgs = palloc0(sizeof(PqRowGroup) * Max(n, 1));
			for (i = 0; i < n && !r.error; i++)
			{
				PqRowGroup *rg = &pf->rgs[i];
				int			rgLast = 0;

				rg->chunks = NULL;
				rg->nchunks = 0;
				for (;;)
				{
					int			rft,
								rfid;

					PgColumnarThriftField(&r, &rft, &rfid, &rgLast);
					if (rft == TC_STOP || r.error)
						break;
					if (rfid == 1 && rft == TC_LIST)	/* columns */
					{
						int			cet;
						uint32		cn = PgColumnarThriftListHeader(&r, &cet);
						uint32		ci;

						rg->chunks = palloc0(sizeof(PqChunk) * Max(cn, 1));
						rg->nchunks = (int) cn;
						for (ci = 0; ci < cn && !r.error; ci++)
							parse_column_chunk(&r, &rg->chunks[ci]);
					}
					else if (rfid == 3)		/* num_rows */
					{
						rg->num_rows = PgColumnarThriftZigzag(&r);
						rg->has_num_rows = true;
					}
					else
						PgColumnarThriftSkip(&r, rft);
				}
			}
		}
		else if (fid == 3 && (ft == TC_I64 || ft == TC_I32 || ft == TC_I16))	/* num_rows */
		{
			pf->num_rows = PgColumnarThriftZigzag(&r);
			pf->has_num_rows = true;
		}
		else if (fid == 7 && ft == TC_LIST)		/* column_orders (#2120) */
		{
			int			etype;
			uint32		n = PgColumnarThriftListHeader(&r, &etype);
			uint32		i;

			nOrders = 0;
			orders = palloc0(sizeof(bool) * Max(Min(n, (uint32) (len + 1)), 1));
			for (i = 0; i < n && !r.error; i++)
			{
				int			oLast = 0;

				if (etype != TC_STRUCT)
				{
					PgColumnarThriftSkip(&r, etype);
					continue;
				}
				/* a ColumnOrder union: field 1 is TYPE_ORDER */
				for (;;)
				{
					int			oft,
								ofid;

					PgColumnarThriftField(&r, &oft, &ofid, &oLast);
					if (oft == TC_STOP || r.error)
						break;
					if (ofid == 1 && oft == TC_STRUCT && i < (uint32) (len + 1))
						orders[i] = true;
					PgColumnarThriftSkip(&r, oft);
				}
				if (i < (uint32) (len + 1))
					nOrders = (int) i + 1;
			}
			if (n > (uint32) (len + 1))
				nOrders = -1;	/* more entries than bytes: not a list we use */
		}
		else
			PgColumnarThriftSkip(&r, ft);
	}

	if (r.error || pf->nelems < 1)
		return false;

	/*
	 * name is a required field of SchemaElement. An element that lacks one did
	 * not parse as the writer wrote it: a single changed byte can end the struct
	 * early and leave the rest of the footer read as something else (#1852). A
	 * missing schema leaves nelems at 0 and is refused above; a missing num_rows
	 * or row_groups is refused by pq_check_row_groups() (#1822).
	 */
	for (e = 0; e < pf->nelems; e++)
		if (pf->elems[e].name == NULL)
			return false;

	/*
	 * A negative num_children is no valid count (#1921). The walk below read it
	 * as a group with no children: the next element then took that group's
	 * place in the tree, and parquet_schema stopped at the empty group and
	 * dropped every column after it, with no error. The caller names the
	 * element; a count wider than int is refused the same way.
	 */
	for (e = 0; e < pf->nelems; e++)
		if (pf->elems[e].num_children < 0)
		{
			pf->bad_children = e;
			return false;
		}

	/* derive leaf columns + their level bounds from the schema tree */
	{
		int			cursor = 1;	/* skip the root element */
		int			nleaf = 0;
		int			c;
		PqLeafInfo *leaves = palloc0(sizeof(PqLeafInfo) * Max(pf->nelems, 1));

		pf->elems[0].parent = -1;
		pf->elems[0].tree_depth = 0;
		pf->elems[0].present_def = 0;
		pf->ntop = pf->elems[0].num_children;
		for (c = 0; c < pf->ntop; c++)
			if (!walk_schema(pf, &cursor, 0, 0, 0, 0, 1, leaves, &nleaf))
				return false;
		pf->ncols = nleaf;
		pf->leaves = leaves;
	}
	if (pf->ncols <= 0)
		return false;

	/* one ColumnOrder per leaf, or none used at all */
	if (orders != NULL && nOrders == pf->ncols)
		pf->typed_order = orders;

	return true;
}

/*
 * Reject a schema element whose repetition_type is not one of the three the
 * format defines: 0 REQUIRED, 1 OPTIONAL, 2 REPEATED (#1855). walk_schema counts
 * only 1 and 2 as levels, so any other value read as REQUIRED: a column whose
 * pages carry definition levels then had those levels decoded as values, and
 * read_parquet returned wrong numbers with no error. The root element is skipped
 * because walk_schema never reads its repetition.
 *
 * This runs on every open, parquet_schema included: it cannot report whether a
 * column is nullable without a valid repetition_type. It returns the first bad
 * element, or NULL, so the caller can close the source before it raises.
 */
static const PqSchemaCol *
pq_bad_repetition(const PqFile *pf)
{
	int			e;

	for (e = 1; e < pf->nelems; e++)
		if (pf->elems[e].repetition < 0 || pf->elems[e].repetition > 2)
			return &pf->elems[e];
	return NULL;
}

/*
 * Reject a file whose row groups do not carry one column chunk per schema leaf.
 *
 * Every value consumer indexes rgs[].chunks[] by the schema's leaf count, not by
 * whatever the row group happened to carry: pq_read_rows() walks i < ncols and
 * pqfdw_compute_skip() takes chunks[top->firstLeaf]. A row group with a short
 * column list is therefore an out-of-bounds read, and one with no `columns` field
 * at all leaves chunks NULL. A row group that disagrees with the schema is
 * malformed and there is no safe reading of it.
 *
 * This is deliberately separate from parsing, and from the schema itself, so that
 * parquet_schema() still describes such a file. Reporting the schema is exactly
 * what one wants when diagnosing a suspect file, and it touches no chunk.
 */
static void
pq_check_row_groups(const PqFile *pf, const char *path)
{
	int			rg;
	int64		total = 0;

	/*
	 * row_groups, each row group's num_rows and the footer's num_rows are all
	 * required. When one is missing, the reader counted that part as 0 rows and
	 * returned a short answer with no error (#1822). The footer's total must
	 * also match the row groups' sum, which catches a corrupt count that still
	 * parses.
	 */
	if (!pf->has_row_groups)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("Parquet file \"%s\" has a malformed footer", path),
				 errdetail("The footer has no row_groups field.")));
	if (!pf->has_num_rows)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("Parquet file \"%s\" has a malformed footer", path),
				 errdetail("The footer has no num_rows field.")));

	for (rg = 0; rg < pf->nrowgroups; rg++)
	{
		PqRowGroup *g = &pf->rgs[rg];
		int			ci;

		if (!g->has_num_rows)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("Parquet file \"%s\" has a malformed row group", path),
					 errdetail("Row group %d has no num_rows field.", rg)));

		if (g->chunks == NULL || g->nchunks != pf->ncols)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("Parquet file \"%s\" has a malformed row group", path),
					 errdetail("Row group %d carries %d column chunks, but the schema has %d leaf columns.",
							   rg, g->nchunks, pf->ncols)));

		/*
		 * num_rows and each chunk's num_values are file-supplied, and both drive
		 * allocation and loop bounds later without a check of their own. Reject
		 * the out-of-range values here, once, before anything is sized or read.
		 *
		 * #570: the per-chunk decode arrays are palloc'd as sizeof(T) * cap with
		 * cap = Max(num_values, 1). That product is size_t arithmetic, so a
		 * num_values near 2^62 wraps to a small or zero size, the palloc
		 * succeeds, and decode writes the page past it. Bounding num_values to
		 * what palloc itself would accept (MaxAllocSize / widest element) removes
		 * the wrap: a merely-large value now errors cleanly, and the wrapping
		 * value never reaches the multiplication.
		 *
		 * #571: the row-assembly loop runs for num_rows iterations, reading
		 * defs[ei]/vals[vi] out of arrays sized to a chunk's num_values. A file
		 * whose num_rows exceeds a chunk's num_values walks those cursors off the
		 * end: phantom rows built from adjacent heap, or a crash. For every leaf
		 * chunk, a valid file has num_values >= num_rows (one entry per row, plus
		 * nulls, and more for repeated columns), so num_rows > num_values is
		 * malformed.
		 */
		if (g->num_rows < 0)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("Parquet file \"%s\" has a malformed row group", path),
					 errdetail("Row group %d declares a negative num_rows (%ld).",
							   rg, (long) g->num_rows)));

		for (ci = 0; ci < g->nchunks; ci++)
		{
			int64		nv = g->chunks[ci].num_values;

			if (nv < 0 || nv > (int64) (MaxAllocSize / sizeof(Datum)))
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("Parquet file \"%s\" has a malformed row group", path),
						 errdetail("Row group %d column %d declares num_values %ld, outside the supported range 0..%zu.",
								   rg, ci, (long) nv,
								   (size_t) (MaxAllocSize / sizeof(Datum)))));

			if (g->num_rows > nv)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("Parquet file \"%s\" has a malformed row group", path),
						 errdetail("Row group %d declares num_rows %ld, but column %d holds only %ld values.",
								   rg, (long) g->num_rows, ci, (long) nv)));

			/*
			 * A level histogram has one entry per level, 0 to the maximum the
			 * schema gives the column (#1855). One of another length means the
			 * schema and the pages disagree about the levels: a column marked
			 * REQUIRED whose pages carry definition levels has a histogram of 2,
			 * and its levels would otherwise be decoded as values. Only a file
			 * that carries histograms can be checked this way.
			 */
			{
				const PqChunk *ch = &g->chunks[ci];
				const PqLeafInfo *lf = &pf->leaves[ci];
				const char *nm = lf->sc->name;

				if (ch->def_hist_len > 0 && ch->def_hist_len != lf->max_def + 1)
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("Parquet file \"%s\" has a malformed row group", path),
							 errdetail("Row group %d column %d (\"%s\") has a definition level histogram of %ld entries, but the schema gives it a maximum definition level of %d.",
									   rg, ci, nm, (long) ch->def_hist_len, lf->max_def)));
				if (ch->rep_hist_len > 0 && ch->rep_hist_len != lf->max_rep + 1)
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("Parquet file \"%s\" has a malformed row group", path),
							 errdetail("Row group %d column %d (\"%s\") has a repetition level histogram of %ld entries, but the schema gives it a maximum repetition level of %d.",
									   rg, ci, nm, (long) ch->rep_hist_len, lf->max_rep)));
			}
		}

		/*
		 * Each num_rows is now 0..MaxAllocSize/sizeof(Datum), so the sum cannot
		 * overflow. The bound comes from the chunk loop above, which runs for
		 * every row group: parse_file_metadata() refuses a schema with no leaf
		 * column, and nchunks equals ncols here.
		 */
		total += g->num_rows;
	}

	if (total != pf->num_rows)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("Parquet file \"%s\" has a malformed footer", path),
				 errdetail("The footer declares num_rows %ld, but its row groups hold %ld rows.",
						   (long) pf->num_rows, (long) total)));
}

/*
 * Unpack one bit-packed run of nvals values at bit_width bits from p into
 * out[produced..count), and return the new produced. With check, also OR into
 * *anyover whether any value exceeds max_value: branch-free, so the compare
 * hides behind the per-bit loop. Always inlined with a constant check, so the
 * unchecked copy is the loop as it was before #2332.
 */
static pg_attribute_always_inline int
bp_unpack(const uint8 *p, int bit_width, uint64 nvals, int produced, int count,
		  uint32 *out, bool check, uint32 max_value, uint32 *anyover)
{
	uint64		v;
	uint32		flag = 0;

	for (v = 0; v < nvals && produced < count; v++)
	{
		uint32		val = 0;
		int			bit;

		for (bit = 0; bit < bit_width; bit++)
		{
			size_t		abs = (size_t) v * (size_t) bit_width + (size_t) bit;

			if (p[abs >> 3] & (1 << (abs & 7)))
				val |= (1u << bit);
		}
		if (check)
			flag |= (val > max_value);
		out[produced++] = val;
	}
	if (check)
		*anyover = flag;
	return produced;
}

/* -------------------------------------------------------------------------
 * RLE / bit-packing hybrid decoder (Parquet). Decodes `count` values of
 * bit_width bits into out[]. Used for levels, dictionary indices and RLE
 * booleans.
 *
 * max_value bounds every decoded value (#2332). A level's bit width is the one
 * its maximum implies, so a width holds values above the maximum whenever the
 * maximum is not 2^width - 1 (a maximum definition level of 2 is 2 bits wide, and
 * 3 fits), and an RLE run stores its value in whole bytes, so any level up to
 * 255 fits in a run of a 1-bit column. A value above max_value fails the decode,
 * and *over is then set to that value (which is at least 1, so 0 means the
 * stream was malformed some other way). The bound is tested once per run: an
 * RLE run has one value, and a bit-packed run ORs a branch-free "above the
 * bound" flag per value as it unpacks (bp_unpack), then looks for the value only
 * when the flag is set. A width that cannot hold a value above the bound (a
 * 1-bit level of maximum 1) unpacks with no flag at all.
 * ------------------------------------------------------------------------- */
static bool
rle_bitpack_decode_bounded(const uint8 *buf, size_t len, int bit_width,
						   int count, uint32 *out, uint32 max_value,
						   uint32 *over)
{
	size_t		pos = 0;
	int			produced = 0;
	bool		bounded;

	if (bit_width == 0)
	{
		int			i;

		for (i = 0; i < count; i++)
			out[i] = 0;
		return true;
	}

	/*
	 * bit_width is file-derived; bound it before it drives shift counts and
	 * run-size arithmetic below. 0 is handled above; a Parquet definition level
	 * or dictionary index fits in 32 bits, so anything larger is a malformed
	 * page, and it would also make "1u << bit" undefined.
	 */
	if (bit_width < 0 || bit_width > 32)
		return false;

	/* can a value of this width exceed the bound? (bit_width is 1..32 here) */
	bounded = (bit_width < 32 ? ((uint64) 1 << bit_width) - 1 : (uint64) PG_UINT32_MAX)
		> (uint64) max_value;

	while (produced < count)
	{
		uint64		header = 0;
		int			shift = 0;

		while (pos < len)
		{
			uint8		b = buf[pos++];

			header |= (uint64) (b & 0x7f) << shift;
			if ((b & 0x80) == 0)
				break;
			shift += 7;
			if (shift > 63)
				return false;
		}

		if (header & 1)			/* bit-packed run */
		{
			/*
			 * ngroups is file-controlled. Compute run sizes in uint64/size_t and
			 * bound them overflow-safely before use: the old int math
			 * (ngroups * 8, ngroups * bit_width) overflowed on a crafted header,
			 * and a negative "bytes" promoted to a huge size_t could slip past
			 * "pos + bytes > len". Reject before multiplying. bit_width is bounded
			 * to (0,32] above, so once pos + bytes <= len holds, every indexed
			 * read below stays within [pos, pos + bytes) <= [pos, len).
			 */
			uint64		ngroups = header >> 1;
			size_t		bytes;
			uint64		nvals;
			int			first = produced;

			if (ngroups > (len - pos) / (uint64) bit_width)
				return false;
			bytes = (size_t) ngroups * (uint64) bit_width;	/* <= len - pos */
			nvals = ngroups * 8;
			if (!bounded)
				produced = bp_unpack(buf + pos, bit_width, nvals, produced, count,
									 out, false, 0, NULL);
			else
			{
				uint32		anyover = 0;
				int			k;

				produced = bp_unpack(buf + pos, bit_width, nvals, produced, count,
									 out, true, max_value, &anyover);
				if (unlikely(anyover))
					for (k = first; k < produced; k++)
						if (out[k] > max_value)
						{
							*over = out[k];
							return false;
						}
			}
			pos += bytes;
		}
		else					/* RLE run */
		{
			uint64		runlen = header >> 1;
			int			nbytes = (bit_width + 7) / 8;	/* <= 4 (bit_width <= 32) */
			uint32		val = 0;
			int			i;

			if ((size_t) nbytes > len - pos)
				return false;
			for (i = 0; i < nbytes; i++)
				val |= (uint32) buf[pos + i] << (8 * i);
			pos += nbytes;
			if (unlikely(val > max_value))
			{
				*over = val;
				return false;
			}
			while (runlen > 0 && produced < count)
			{
				out[produced++] = val;
				runlen--;
			}
		}
	}
	return true;
}

/* The unbounded decode: dictionary indices (bounded by the dictionary after) and
 * RLE booleans. */
static inline bool
rle_bitpack_decode(const uint8 *buf, size_t len, int bit_width,
				   int count, uint32 *out)
{
	uint32		over = 0;

	return rle_bitpack_decode_bounded(buf, len, bit_width, count, out,
									  PG_UINT32_MAX, &over);
}

/*
 * pq_decode_levels
 *		Decode `count` repetition or definition levels of a column whose maximum
 *		level is max_level, at the width that maximum implies.
 *
 *		A level above the maximum is not a level the column can have (#2332). A
 *		definition level above it fails the "== max_def" test that marks a value
 *		present, so the entry read as NULL and the page's values were matched to
 *		the wrong rows; a repetition level above it was taken for a continuation.
 *		Either way the file read without error and gave wrong rows, where pyarrow
 *		refuses it ("Malformed levels"). False, with *why naming the level, the
 *		maximum and the page's version, for the caller's XX001.
 */
static bool
pq_decode_levels(const uint8 *buf, size_t len, int max_level, int count,
				 uint32 *out, bool is_rep, bool is_v2, const char **why)
{
	uint32		over = 0;

	if (rle_bitpack_decode_bounded(buf, len, pq_bits_for(max_level), count, out,
								   (uint32) max_level, &over))
		return true;
	if (over > 0)
		*why = psprintf("A %s page holds %s level %u, above the column's maximum %s level of %d.",
						is_v2 ? "DATA_PAGE_V2" : "DATA_PAGE",
						is_rep ? "repetition" : "definition", over,
						is_rep ? "repetition" : "definition", max_level);
	return false;
}


/* -------------------------------------------------------------------------
 * Per-column import plan derived from the target tuple descriptor.
 * ------------------------------------------------------------------------- */
typedef struct PqColPlan
{
	Oid			typid;
	int16		typlen;
	bool		typbyval;
	int			expect_phys;	/* required Parquet physical type */
	int			time_unit;		/* PQ_TU_* when the source column is TIME/TIMESTAMP */
	int			type_length;	/* FIXED_LEN_BYTE_ARRAY width, for uuid/decimal */
	int			dec_scale;		/* DECIMAL scale, when the target is numeric */
	bool		is_decimal;		/* the bytes are a DECIMAL unscaled integer */
	bool		is_unsigned;	/* the INT32/INT64 bits are an unsigned value */
	bool		is_float16;		/* the 2-byte FLBA is a half, read into real or
								 * double precision (#2122) */
	int			ts_shift;		/* PQ_TS_*: a cast between wall time and instant */
	int32		typmod;			/* declared typmod of the target, or -1 */
	bool		coerce;			/* apply coerce_fn to each returned value */
	FmgrInfo	coerce_fn;		/* the type's length coercion function (#1790) */
	bool		text_input;		/* BYTE_ARRAY text parsed by in_fn (#2114) */
	FmgrInfo	in_fn;			/* the target type's input function */
	Oid			in_ioparam;		/* and its typioparam */
	const char *colname;		/* the leaf's Parquet name, for error messages */
} PqColPlan;

/*
 * A Parquet timestamp read into the OTHER PostgreSQL timestamp type is converted
 * as PostgreSQL's own cast would, in the session zone (#1706): a naive (not
 * UTC-adjusted) wall time into timestamptz, and an adjusted instant into
 * timestamp. The same-kind reads are left as they are.
 */
#define PQ_TS_NONE			0
#define PQ_TS_WALL_TO_INSTANT	1
#define PQ_TS_INSTANT_TO_WALL	2

static bool pq_ts_shift(int shift, Timestamp in, Timestamp *out);

/*
 * Convert a stored TIME/TIMESTAMP value to the microseconds PostgreSQL stores,
 * per the column's declared unit. Returns false if the conversion overflows.
 *
 * A column with no declared unit is read as microseconds: the target type is
 * microsecond-based and there is nothing else to go on.
 *
 * NANOS is divided rather than refused. PostgreSQL has no nanosecond timestamp,
 * so sub-microsecond precision cannot survive regardless; truncating yields the
 * right instant, whereas reading nanoseconds as microseconds is wrong by a factor
 * of 1000. C division truncates toward zero, so a pre-epoch value rounds toward
 * the epoch rather than toward negative infinity: a sub-microsecond difference,
 * and the same narrowing other readers apply.
 */
static bool
pq_scale_to_usecs(int unit, int64 v, int64 *out)
{
	switch (unit)
	{
		case PQ_TU_MILLIS:
			return !pg_mul_s64_overflow(v, INT64CONST(1000), out);
		case PQ_TU_NANOS:
			*out = v / INT64CONST(1000);
			return true;
		case PQ_TU_MICROS:
		case PQ_TU_NONE:
		default:
			*out = v;
			return true;
	}
}

/*
 * The DECIMAL precision and scale a file declares, and the PostgreSQL typmod they
 * map to. One implementation, used by both the schema-advice path and the bind
 * path, so a file can never be described one way and bound another. The bound
 * matters beyond tidiness: pq_decimal_to_numeric zero-fills about `scale` bytes
 * into a fixed buffer, so an unvalidated scale is a stack overflow.
 */
static inline bool
pq_decimal_bounds_ok(const PqSchemaCol *sc)
{
	return sc->precision >= 1 && sc->precision <= 38 &&
		sc->scale >= 0 && sc->scale <= sc->precision;
}

static inline int32
pq_decimal_typmod(const PqSchemaCol *sc)
{
	return (int32) (((sc->precision << 16) | (sc->scale & 0xffff)) + VARHDRSZ);
}

/*
 * Build a numeric Datum from a DECIMAL held in an INT32 or INT64. Parquet stores
 * that form as the plain little-endian integer, not as the big-endian bytes the
 * byte-array forms use, so it is widened into a big-endian buffer and handed to
 * the one conversion that knows about scale. Sign-extending into the buffer keeps
 * negatives correct: pq_decimal_to_numeric reads the top bit of the first byte.
 */
static bool pq_decimal_to_numeric(const uint8 *be, int len, int scale, Datum *out);

static bool
pq_int_decimal_to_numeric(int64 v, int width, int scale, Datum *out)
{
	uint8		be[8];
	int			i;

	Assert(width == 4 || width == 8);
	for (i = width - 1; i >= 0; i--)
	{
		be[i] = (uint8) (v & 0xff);
		v >>= 8;
	}
	return pq_decimal_to_numeric(be, width, scale, out);
}

/*
 * Build a numeric Datum from a DECIMAL stored as `len` big-endian two's-complement
 * bytes at the given scale -- the inverse of the exporter's numeric_to_int128 plus
 * its byte-swap, and the layout pyarrow writes for decimal128. Values up to 16
 * bytes (128 bits) are supported, which covers DECIMAL(38); a wider decimal256
 * returns false. The unscaled integer is turned into its canonical text form and
 * parsed by numeric_in, mirroring how the exporter went numeric -> text.
 */
static bool
pq_decimal_to_numeric(const uint8 *be, int len, int scale, Datum *out)
{
	unsigned __int128 mag = 0;
	__int128	val;
	bool		neg;
	char		digits[40];
	int			nd = 0;
	char		buf[64];
	int			bi = 0;
	int			i;

	if (len < 1 || len > 16)
		return false;
	/*
	 * Defence in depth against a crafted scale: the bind-time guard in
	 * pq_want_phys_for already rejects scale outside [0, precision<=38], but this
	 * function's zero-fill writes about scale bytes into a fixed buffer, so refuse
	 * anything it could not hold even if reached another way. A negative scale
	 * would also decode as an unscaled integer, a wrong value; reject it too.
	 */
	if (scale < 0 || scale > 38)
		return false;

	for (i = 0; i < len; i++)
		mag = (mag << 8) | be[i];

	/* interpret as two's complement of `len` bytes */
	neg = (be[0] & 0x80) != 0;
	if (len == 16)
		val = (__int128) mag;	/* full width: the bit pattern is the value */
	else if (neg)
		val = (__int128) mag - (((__int128) 1) << (8 * len));
	else
		val = (__int128) mag;

	{
		unsigned __int128 a = (val < 0) ? -(unsigned __int128) val
			: (unsigned __int128) val;

		if (a == 0)
			digits[nd++] = '0';
		while (a > 0)
		{
			digits[nd++] = (char) ('0' + (int) (a % 10));
			a /= 10;
		}
	}
	/* digits[] now holds the magnitude least-significant first */

	if (val < 0)
		buf[bi++] = '-';

	if (scale <= 0)
	{
		for (i = nd - 1; i >= 0; i--)
			buf[bi++] = digits[i];
	}
	else
	{
		int			intlen = nd - scale;	/* digits left of the point */
		int			k;

		if (intlen <= 0)
		{
			buf[bi++] = '0';
			buf[bi++] = '.';
			for (k = 0; k < -intlen; k++)
				buf[bi++] = '0';			/* leading fractional zeros */
			for (i = nd - 1; i >= 0; i--)
				buf[bi++] = digits[i];
		}
		else
		{
			for (i = nd - 1; i >= scale; i--)
				buf[bi++] = digits[i];
			buf[bi++] = '.';
			for (; i >= 0; i--)
				buf[bi++] = digits[i];
		}
	}
	buf[bi] = '\0';

	*out = DirectFunctionCall3(numeric_in, CStringGetDatum(buf),
							   ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1));
	return true;
}

/*
 * A physical value that does not fit the bound PostgreSQL type. On the data path
 * (strict) this is an error: the file is well-formed, the value simply cannot be
 * represented as the column's declared type, and silently substituting a wrapped
 * one would be a wrong answer. On the statistics path (not strict) it only means
 * the bounds cannot be trusted, so the caller declines to skip and reads the group.
 */
static Datum
pq_value_out_of_range(bool strict, bool *ok, int sqlerrcode, const char *typname,
					  int64 value)
{
	if (strict)
		ereport(ERROR,
				(errcode(sqlerrcode),
				 errmsg("value out of range for type %s", typname),
				 errdetail("The Parquet file stores " INT64_FORMAT
						   ", which cannot be represented as %s.",
						   value, typname)));
	*ok = false;
	return (Datum) 0;
}

/* pq_value_out_of_range for an unsigned INT64 value, which an int64 cannot print */
static Datum
pq_unsigned_out_of_range(bool strict, bool *ok, const char *typname, uint64 value)
{
	if (strict)
		ereport(ERROR,
				(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
				 errmsg("value out of range for type %s", typname),
				 errdetail("The Parquet file stores " UINT64_FORMAT
						   ", which cannot be represented as %s.",
						   value, typname)));
	*ok = false;
	return (Datum) 0;
}

/*
 * Is a BYTE_ARRAY cell bound to text valid in the server encoding (#1821)?
 *
 * A Parquet STRING is UTF-8 by the spec, but the bytes come from outside the
 * server, and text built from them unchecked holds whatever the writer put there:
 * invalid sequences that later queries choke on, or an embedded NUL that makes
 * the value read as a shorter string. COPY validates external text with
 * pg_verifymbstr for this reason, and so does pq_percent_decode for Hive partition
 * values; this is the same boundary for the cells themselves.
 *
 * Per value, on the decode path, so the common case is kept cheap: bytes that are
 * all 7-bit ASCII with no NUL are valid in every server encoding and need nothing
 * more. Only a value with a high bit or a NUL byte reaches the encoding's verifier.
 * Dictionary entries are decoded once per dictionary page, so a dictionary column
 * is checked once per distinct value.
 *
 * On an invalid value: raise 22021, naming the column and the first bad bytes in
 * core's format, when strict; otherwise set *ok false, so a caller decoding
 * statistics refuses to use them rather than raising.
 */
static bool
pq_text_cell_ok(const PqColPlan *plan, const char *s, int len, bool strict)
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
		return true;

	enc = GetDatabaseEncoding();
	valid = pg_encoding_verifymbstr(enc, s, len);
	if (valid == len)
		return true;
	if (!strict)
		return false;

	/* the bytes of the first bad character, at most 8, as report_invalid_encoding */
	bad = Min(pg_encoding_mblen(enc, s + valid), len - valid);
	bad = Min(bad, 8);
	for (i = 0; i < bad; i++)
		b += sprintf(b, i == 0 ? "0x%02x" : " 0x%02x", (unsigned char) s[valid + i]);

	ereport(ERROR,
			(errcode(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
			 errmsg("invalid byte sequence for encoding \"%s\" in Parquet column \"%s\": %s",
					GetDatabaseEncodingName(),
					plan->colname != NULL ? plan->colname : "?", buf)));
	return false;				/* not reached */
}

/*
 * An IEEE 754 half precision value, as its 16 bits, converted to a float4. Every
 * half is exactly representable in a float4 (11 significant bits against 24, and
 * exponents -24..15 against -149..127), so this is a re-encoding of the same value
 * and involves no float arithmetic, hence no rounding: the sign moves up, the
 * exponent is rebiased from 15 to 127, and the 10 mantissa bits become the top of
 * the 23. A subnormal half (exponent field 0) is a normal float4, so its mantissa
 * is shifted up to an implicit leading 1, the exponent falling with each shift.
 * The infinities and NaN keep their sign and payload (#2122).
 */
static float4
pq_half_to_float4(uint16 h)
{
	uint32		sign = (uint32) (h & 0x8000) << 16;
	uint32		exp = (h >> 10) & 0x1f;
	uint32		mant = h & 0x3ff;
	uint32		bits;
	float4		f;

	if (exp == 0x1f)
		bits = sign | 0x7f800000 | (mant << 13);	/* infinity or NaN */
	else if (exp != 0)
		bits = sign | ((exp + 127 - 15) << 23) | (mant << 13);
	else if (mant == 0)
		bits = sign;			/* +0 or -0 */
	else
	{
		/* subnormal: mant * 2^-24, normalized */
		exp = 127 - 14;
		while ((mant & 0x400) == 0)
		{
			mant <<= 1;
			exp--;
		}
		bits = sign | (exp << 23) | ((mant & 0x3ff) << 13);
	}
	memcpy(&f, &bits, sizeof(f));
	return f;
}

/*
 * Convert one PLAIN physical value at *p (advancing *p) to a target Datum.
 *
 * Several PostgreSQL types bind to a wider Parquet physical type, because Parquet
 * has no narrower one: int2 and date ride on INT32, time and the timestamps on
 * INT64. Those conversions are range-checked rather than cast, so an out-of-range
 * value raises instead of wrapping. See pq_value_out_of_range for what strict
 * selects.
 *
 * An unsigned column (UINT_32, UINT_64) is decoded unsigned (#1814). Its upper half
 * has the sign bit set, so a signed decode would return a negative number. bigint
 * holds every UINT_32 value and numeric every UINT_64 value; a narrower integer
 * target is range-checked like int2.
 */
static Datum
plain_value_to_datum(const PqColPlan *plan, const uint8 **p, const uint8 *end,
					 bool strict, bool *ok)
{
	const uint8 *cur = *p;

	*ok = true;
	switch (plan->expect_phys)
	{
		case PQ_INT32:
			{
				int32		v;

				if (cur + 4 > end)
				{
					*ok = false;
					return (Datum) 0;
				}
				memcpy(&v, cur, 4);
				*p = cur + 4;
				if (plan->is_decimal)
				{
					Datum		num;

					if (!pq_int_decimal_to_numeric((int64) v, 4,
												   plan->dec_scale, &num))
					{
						*ok = false;
						return (Datum) 0;
					}
					return num;
				}
				if (plan->is_unsigned &&
					(plan->typid == INT8OID || plan->typid == INT4OID ||
					 plan->typid == INT2OID))
				{
					uint32		u = (uint32) v;

					if (plan->typid == INT8OID)
						return Int64GetDatum((int64) u);
					if (u > (uint32) PG_INT32_MAX)
						return pq_value_out_of_range(strict, ok,
													 ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
													 plan->typid == INT2OID ? "smallint" : "integer",
													 (int64) u);
					/* non-negative now, so the int2 check below sees the real value */
				}
				if (plan->typid == INT2OID)
				{
					if (v < PG_INT16_MIN || v > PG_INT16_MAX)
						return pq_value_out_of_range(strict, ok,
													 ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
													 "smallint", (int64) v);
					return Int16GetDatum((int16) v);
				}
				if (plan->typid == TIMEOID)
				{
					int64		us;

					/* TIME_MILLIS: milliseconds since midnight, in an INT32 */
					if (!pq_scale_to_usecs(plan->time_unit, (int64) v, &us) ||
						us < INT64CONST(0) || us > USECS_PER_DAY)
						return pq_value_out_of_range(strict, ok,
													 ERRCODE_DATETIME_FIELD_OVERFLOW,
													 "time", (int64) v);
					return TimeADTGetDatum((TimeADT) us);
				}
				if (plan->typid == DATEOID)
				{
					int32		d;

					if (pg_sub_s32_overflow(v, PG_TO_UNIX_DAYS, &d) ||
						!IS_VALID_DATE((DateADT) d))
						return pq_value_out_of_range(strict, ok,
													 ERRCODE_DATETIME_FIELD_OVERFLOW,
													 "date", (int64) v);
					return DateADTGetDatum((DateADT) d);
				}
				/* an Iceberg int -> long promotion (pq_field_id_widens) */
				if (plan->typid == INT8OID)
					return Int64GetDatum((int64) v);
				return Int32GetDatum(v);
			}
		case PQ_INT64:
			{
				int64		v;

				if (cur + 8 > end)
				{
					*ok = false;
					return (Datum) 0;
				}
				memcpy(&v, cur, 8);
				*p = cur + 8;
				if (plan->is_decimal)
				{
					Datum		num;

					if (!pq_int_decimal_to_numeric(v, 8, plan->dec_scale, &num))
					{
						*ok = false;
						return (Datum) 0;
					}
					return num;
				}
				if (plan->is_unsigned && plan->typid == NUMERICOID)
				{
					char		buf[32];

					snprintf(buf, sizeof(buf), UINT64_FORMAT, (uint64) v);
					return DirectFunctionCall3(numeric_in, CStringGetDatum(buf),
											   ObjectIdGetDatum(InvalidOid),
											   Int32GetDatum(-1));
				}
				if (plan->is_unsigned && plan->typid == INT8OID && v < 0)
					return pq_unsigned_out_of_range(strict, ok, "bigint", (uint64) v);
				if (plan->typid == TIMESTAMPOID || plan->typid == TIMESTAMPTZOID)
				{
					int64		us;
					int64		t;
					const char *tn = (plan->typid == TIMESTAMPOID)
						? "timestamp" : "timestamp with time zone";

					if (!pq_scale_to_usecs(plan->time_unit, v, &us) ||
						pg_sub_s64_overflow(us, PG_TO_UNIX_USECS, &t) ||
						!IS_VALID_TIMESTAMP((Timestamp) t) ||
						(plan->ts_shift != PQ_TS_NONE &&
						 !pq_ts_shift(plan->ts_shift, (Timestamp) t, (Timestamp *) &t)))
						return pq_value_out_of_range(strict, ok,
													 ERRCODE_DATETIME_FIELD_OVERFLOW,
													 tn, v);
					return TimestampGetDatum((Timestamp) t);
				}
				if (plan->typid == TIMEOID)
				{
					int64		us;

					/* TimeADT is microseconds since midnight; nothing else is a time */
					if (!pq_scale_to_usecs(plan->time_unit, v, &us) ||
						us < INT64CONST(0) || us > USECS_PER_DAY)
						return pq_value_out_of_range(strict, ok,
													 ERRCODE_DATETIME_FIELD_OVERFLOW,
													 "time", v);
					return TimeADTGetDatum((TimeADT) us);
				}
				return Int64GetDatum(v);
			}
		case PQ_INT96:
			{
				/*
				 * The legacy INT96 timestamp (#1870): 8 bytes of nanoseconds into
				 * the day, then 4 bytes of Julian day number, both little-endian.
				 * Spark and Hive write it for an instant in UTC, and the reader
				 * takes every INT96 value that way. Impala writes wall time with
				 * no zone by default, so its values come out shifted; see
				 * docs/limitations.md. The nanoseconds are rounded down to whole microseconds; both parts
				 * are non-negative in a valid value, so that is the floor of the
				 * instant, before 1970 as after it.
				 */
				int64		nanos;
				int32		jday;
				int64		us;
				int64		t;
				const char *tn = (plan->typid == TIMESTAMPOID)
					? "timestamp" : "timestamp with time zone";

				if (cur + 12 > end)
				{
					*ok = false;
					return (Datum) 0;
				}
				memcpy(&nanos, cur, 8);
				memcpy(&jday, cur + 8, 4);
				*p = cur + 12;
				if (nanos < 0 || nanos >= USECS_PER_DAY * INT64CONST(1000) ||
					pg_mul_s64_overflow((int64) jday - POSTGRES_EPOCH_JDATE,
										USECS_PER_DAY, &t) ||
					pg_add_s64_overflow(t, nanos / 1000, &us) ||
					!IS_VALID_TIMESTAMP((Timestamp) us) ||
					(plan->ts_shift != PQ_TS_NONE &&
					 !pq_ts_shift(plan->ts_shift, (Timestamp) us, (Timestamp *) &us)))
				{
					/*
					 * Name both parts: either one can be the bad one, and the
					 * reader should be sent to the right field.
					 */
					if (strict)
						ereport(ERROR,
								(errcode(ERRCODE_DATETIME_FIELD_OVERFLOW),
								 errmsg("value out of range for type %s", tn),
								 errdetail("The Parquet file stores an INT96 timestamp of Julian day %d and " INT64_FORMAT " nanoseconds, which cannot be represented as %s.",
										   (int) jday, nanos, tn)));
					*ok = false;
					return (Datum) 0;
				}
				return TimestampGetDatum((Timestamp) us);
			}
		case PQ_FLOAT:
			{
				float4		v;

				if (cur + 4 > end)
				{
					*ok = false;
					return (Datum) 0;
				}
				memcpy(&v, cur, 4);
				*p = cur + 4;
				/* an Iceberg float -> double promotion (pq_field_id_widens) */
				if (plan->typid == FLOAT8OID)
					return Float8GetDatum((float8) v);
				return Float4GetDatum(v);
			}
		case PQ_DOUBLE:
			{
				float8		v;

				if (cur + 8 > end)
				{
					*ok = false;
					return (Datum) 0;
				}
				memcpy(&v, cur, 8);
				*p = cur + 8;
				return Float8GetDatum(v);
			}
		case PQ_BOOLEAN:
			/* PLAIN booleans are bit-packed; handled by the caller, not here */
			*ok = false;
			return (Datum) 0;
		case PQ_BYTE_ARRAY:
			{
				uint32		blen;
				text	   *t;

				if (cur + 4 > end)
				{
					*ok = false;
					return (Datum) 0;
				}
				memcpy(&blen, cur, 4);
				cur += 4;
				if (cur + blen > end)
				{
					*ok = false;
					return (Datum) 0;
				}
				if (plan->is_decimal)
				{
					Datum	   num;

					if (!pq_decimal_to_numeric(cur, (int) blen,
						   plan->dec_scale, &num))
					{
						*ok = false;
						return (Datum) 0;
					}
					*p = cur + blen;
					return num;
				}
				if (plan->typid == BYTEAOID)
				{
					bytea	   *b = (bytea *) palloc(blen + VARHDRSZ);

					SET_VARSIZE(b, blen + VARHDRSZ);
					memcpy(VARDATA(b), cur, blen);
					*p = cur + blen;
					return PointerGetDatum(b);
				}
				if (!pq_text_cell_ok(plan, (const char *) cur, (int) blen, strict))
				{
					*ok = false;
					return (Datum) 0;
				}
				if (plan->text_input)
				{
					/*
					 * numeric, json or jsonb held as text (#2114): the type's own
					 * input function parses it, exactly as a cast from text would.
					 * A statistic is never decoded this way (only fixed-width
					 * leaves skip groups), and a non-strict caller must not raise.
					 */
					char	   *str;
					Datum		d;

					if (!strict)
					{
						*ok = false;
						return (Datum) 0;
					}
					str = pnstrdup((const char *) cur, blen);
					d = InputFunctionCall((FmgrInfo *) &plan->in_fn, str,
										  plan->in_ioparam, -1);
					pfree(str);
					*p = cur + blen;
					return d;
				}
				t = cstring_to_text_with_len((const char *) cur, blen);
				*p = cur + blen;
				return PointerGetDatum(t);
			}
			case PQ_FIXED_LEN_BYTE_ARRAY:
			{
				int	   flen = plan->type_length;

				if (flen <= 0 || cur + flen > end)
				{
					*ok = false;
					return (Datum) 0;
				}
				if (plan->is_float16)
				{
					/* a little-endian half; the bind made flen 2 (#2122) */
					float4		v = pq_half_to_float4((uint16) (cur[0] | (cur[1] << 8)));

					*p = cur + 2;
					if (plan->typid == FLOAT8OID)
						return Float8GetDatum((float8) v);
					return Float4GetDatum(v);
				}
				if (plan->is_decimal)
				{
					Datum	   num;

					if (!pq_decimal_to_numeric(cur, flen, plan->dec_scale, &num))
					{
						*ok = false;
						return (Datum) 0;
					}
					*p = cur + flen;
					return num;
				}
				if (plan->typid == UUIDOID)
				{
					pg_uuid_t  *u;

					if (flen != UUID_LEN)
					{
						*ok = false;
						return (Datum) 0;
					}
					u = (pg_uuid_t *) palloc(sizeof(pg_uuid_t));
					memcpy(u->data, cur, UUID_LEN);
					*p = cur + flen;
					return UUIDPGetDatum(u);
				}
				/* plain fixed-width bytes -> bytea */
				{
					bytea	   *b = (bytea *) palloc(flen + VARHDRSZ);

					SET_VARSIZE(b, flen + VARHDRSZ);
					memcpy(VARDATA(b), cur, flen);
					*p = cur + flen;
					return PointerGetDatum(b);
				}
			}
		default:
			*ok = false;
			return (Datum) 0;
	}
}

/* parsed Parquet PageHeader (only the fields we use) */
typedef struct PqPageHeader
{
	int			type;
	int			uncompressed_size;
	int			compressed_size;
	int			num_values;		/* data page: values (rows) in the page */
	int			encoding;		/* data page value encoding */
	/* v2 only */
	int			def_levels_len;
	int			rep_levels_len;
	bool		is_compressed;	/* v2; default true */
	bool		is_v2;
	bool		bad_type;		/* a field had the wrong Thrift type (#1935) */
	bool		has_data_hdr;	/* a data page's own header struct (field 5 for
								 * DATA_PAGE, 8 for DATA_PAGE_V2) carried its
								 * required num_values (#2077) */
} PqPageHeader;

/*
 * One DataPageHeader (field 5) or DataPageHeaderV2 (field 8) as parsed. A page
 * header may carry several header structs. Each is parsed into its own PqDataHdr,
 * and parse_page_header copies only the one that matches the page's type into
 * the PqPageHeader, so a struct of another type cannot set the page's count.
 */
typedef struct PqDataHdr
{
	bool		has_num_values; /* its required num_values (field 1) was parsed */
	int			num_values;
	int			encoding;
	int			def_levels_len; /* v2 only */
	int			rep_levels_len; /* v2 only */
	bool		is_compressed;	/* v2 only; default true */
	int			nseen;			/* how many times the header carried this struct */
	bool		nv_repeated;	/* one occurrence gave num_values twice */
} PqDataHdr;

/*
 * Read a required i32 page header field of compact type ft, whether or not the
 * reader stores its value. A field of another type is
 * corrupt (#1935). Read anyway, a varint-shaped field such as an i64 kept the
 * parse in step, and a BOOL or UUID field had its next bytes taken as the value:
 * either way the page read without an error, where pyarrow refuses the header.
 * The field is required by parquet.thrift, so skipping it, as Thrift does, ends
 * in a refusal too. r->error stops the parse; bad_type tells the caller that a
 * larger read window cannot help.
 */
static int
pq_page_i32(TCReader *r, PqPageHeader *h, int ft)
{
	if (ft != TC_I32)
	{
		h->bad_type = true;
		r->error = true;
		return 0;
	}
	return (int) PgColumnarThriftZigzag(r);
}

/*
 * A struct page header field (data_page_header and the like) of another type is
 * corrupt too. These fields are optional in parquet.thrift, so Thrift, and so
 * pyarrow, skips one of the wrong type and fails later, if at all. When the
 * struct is the page's own header, pyarrow then fails too. A data page that also
 * carried a wrong-typed dictionary_page_header would be refused here where
 * pyarrow might read it. That is the safe direction.
 */
static bool
pq_page_struct(TCReader *r, PqPageHeader *h, int ft)
{
	if (ft != TC_STRUCT)
	{
		h->bad_type = true;
		r->error = true;
		return false;
	}
	return true;
}

static void
parse_data_page_header(TCReader *r, PqPageHeader *h, PqDataHdr *d, bool v2)
{
	int			lastId = 0;
	bool		nv_seen = false;	/* in this occurrence of the struct */

	for (;;)
	{
		int			ft,
					fid;

		PgColumnarThriftField(r, &ft, &fid, &lastId);
		if (ft == TC_STOP || r->error)
			break;
		if (!v2)
		{
			switch (fid)
			{
				case 1:
					if (nv_seen)
						d->nv_repeated = true;
					nv_seen = true;
					d->num_values = pq_page_i32(r, h, ft);
					d->has_num_values = true;
					break;
				case 2:
					d->encoding = pq_page_i32(r, h, ft);
					break;
				case 3:			/* definition_level_encoding: not stored */
				case 4:			/* repetition_level_encoding: not stored */
					(void) pq_page_i32(r, h, ft);
					break;
				default:
					PgColumnarThriftSkip(r, ft);
					break;
			}
		}
		else
		{
			switch (fid)
			{
				case 1:
					if (nv_seen)
						d->nv_repeated = true;
					nv_seen = true;
					d->num_values = pq_page_i32(r, h, ft);
					d->has_num_values = true;
					break;
				case 2:			/* num_nulls: not stored */
				case 3:			/* num_rows: not stored */
					(void) pq_page_i32(r, h, ft);
					break;
				case 4:
					d->encoding = pq_page_i32(r, h, ft);
					break;
				case 5:
					d->def_levels_len = pq_page_i32(r, h, ft);
					break;
				case 6:
					d->rep_levels_len = pq_page_i32(r, h, ft);
					break;
				case 7:

					/*
					 * is_compressed is optional. Thrift, and so pyarrow, skips a
					 * field of another type and keeps the default, true.
					 */
					if (ft == TC_BOOL_TRUE || ft == TC_BOOL_FALSE)
						d->is_compressed = (ft == TC_BOOL_TRUE);
					else
						PgColumnarThriftSkip(r, ft);
					break;
				default:
					PgColumnarThriftSkip(r, ft);
					break;
			}
		}
	}
}

/* parse a PageHeader; on return r->pos is just past the header (page data next) */
static void
parse_page_header(TCReader *r, PqPageHeader *h)
{
	int			lastId = 0;
	PqDataHdr	v1 = {0},
				v2 = {0};
	PqDataHdr  *d = NULL;
	int			dict_num_values = 0;

	memset(h, 0, sizeof(*h));
	h->is_compressed = true;
	v1.is_compressed = true;
	v2.is_compressed = true;
	for (;;)
	{
		int			ft,
					fid;

		PgColumnarThriftField(r, &ft, &fid, &lastId);
		if (ft == TC_STOP || r->error)
			break;
		switch (fid)
		{
			case 1:
				h->type = pq_page_i32(r, h, ft);
				break;
			case 2:
				h->uncompressed_size = pq_page_i32(r, h, ft);
				break;
			case 3:
				h->compressed_size = pq_page_i32(r, h, ft);
				break;
			case 5:				/* DataPageHeader (v1) */
				v1.nseen++;
				if (pq_page_struct(r, h, ft))
					parse_data_page_header(r, h, &v1, false);
				break;
			case 7:				/* DictionaryPageHeader */
				{
					int			dl = 0;

					if (!pq_page_struct(r, h, ft))
						break;
					for (;;)
					{
						int			dft,
									dfid;

						PgColumnarThriftField(r, &dft, &dfid, &dl);
						if (dft == TC_STOP || r->error)
							break;
						if (dfid == 1)
							dict_num_values = pq_page_i32(r, h, dft);
						else if (dfid == 2)	/* encoding: not stored */
							(void) pq_page_i32(r, h, dft);
						else
							PgColumnarThriftSkip(r, dft);
					}
					break;
				}
			case 8:				/* DataPageHeaderV2 */
				v2.nseen++;
				if (pq_page_struct(r, h, ft))
					parse_data_page_header(r, h, &v2, true);
				break;
			default:
				PgColumnarThriftSkip(r, ft);
				break;
		}
	}

	/*
	 * Take the page's count from the header struct of its own type only (#2077):
	 * field 5 for a DATA_PAGE, field 8 for a DATA_PAGE_V2, field 7 for a
	 * DICTIONARY_PAGE, as pyarrow does. Another struct in the same header is
	 * ignored. Otherwise a second struct with num_values 0 after a valid
	 * DataPageHeader made the page read as empty and dropped its values.
	 *
	 * A header that carries the page's own struct twice is refused. Each
	 * occurrence writes into the same PqDataHdr, so a second one with only
	 * num_values 0 would turn a page of 50 values into an empty page, and its
	 * values would be dropped. pyarrow refuses that file. It reads a header
	 * whose second struct is complete; this reader refuses it, which is
	 * stricter.
	 *
	 * For the same reason a page is refused when its own struct gives
	 * num_values (field 1) twice. The last value is kept, so a second
	 * num_values 0 would drop the page's values with no error. pyarrow reads
	 * such a file that way; this reader refuses it, which is stricter. A
	 * struct of another type is still ignored, whatever it holds.
	 */
	if (h->type == PQ_PAGE_DATA)
		d = &v1;
	else if (h->type == PQ_PAGE_DATA_V2)
	{
		d = &v2;
		h->is_v2 = true;
	}
	else if (h->type == PQ_PAGE_DICTIONARY)
		h->num_values = dict_num_values;
	if (d != NULL)
	{
		h->has_data_hdr = d->has_num_values && d->nseen == 1 && !d->nv_repeated;
		h->num_values = d->num_values;
		h->encoding = d->encoding;
		h->def_levels_len = d->def_levels_len;
		h->rep_levels_len = d->rep_levels_len;
		h->is_compressed = d->is_compressed;
	}
}

/* decode `n` PLAIN booleans (bit-packed) into Datums; false if buf is too short */
static bool
decode_plain_bools(const uint8 *buf, size_t buflen, int n, Datum *out)
{
	int			i;

	/*
	 * n bits occupy ceil(n/8) bytes. n comes from a page/dictionary header, so
	 * reject a count the source buffer cannot hold rather than over-reading it.
	 */
	if (n < 0 || ((size_t) n + 7) / 8 > buflen)
		return false;
	for (i = 0; i < n; i++)
		out[i] = BoolGetDatum((buf[i >> 3] >> (i & 7)) & 1);
	return true;
}

/* -------------------------------------------------------------------------
 * The DELTA and BYTE_STREAM_SPLIT value encodings (#2125).
 *
 * Each decoder re-encodes a page's present values as PLAIN, into a buffer the
 * PLAIN path then reads with plain_value_to_datum. So every type conversion, range
 * check and typmod rule stays in one place, and a new encoding adds only the
 * byte layout. The cost is one copy of a page's values, which is freed with the
 * page.
 *
 * Every count, length, width and offset below comes from the file. Each is
 * bounded against the bytes actually present before it is used, in 64-bit
 * arithmetic, so a malformed page is refused (the caller raises XX001 with the
 * reason in *why) and never read past.
 * ------------------------------------------------------------------------- */

/* The largest DELTA_BINARY_PACKED block accepted: writers use 128 to 2048. */
#define PQ_DELTA_MAX_BLOCK		((uint64) 1 << 31)

static const char *
pq_encoding_name(int enc)
{
	switch (enc)
	{
		case PQE_PLAIN:
			return "PLAIN";
		case PQE_GROUP_VAR_INT:
			return "GROUP_VAR_INT";
		case PQE_PLAIN_DICTIONARY:
			return "PLAIN_DICTIONARY";
		case PQE_RLE:
			return "RLE";
		case PQE_BIT_PACKED:
			return "BIT_PACKED";
		case PQE_DELTA_BINARY_PACKED:
			return "DELTA_BINARY_PACKED";
		case PQE_DELTA_LENGTH_BYTE_ARRAY:
			return "DELTA_LENGTH_BYTE_ARRAY";
		case PQE_DELTA_BYTE_ARRAY:
			return "DELTA_BYTE_ARRAY";
		case PQE_RLE_DICTIONARY:
			return "RLE_DICTIONARY";
		case PQE_BYTE_STREAM_SPLIT:
			return "BYTE_STREAM_SPLIT";
	}
	return NULL;
}

static const char *
pq_phys_name(int phys)
{
	switch (phys)
	{
		case PQ_BOOLEAN:
			return "BOOLEAN";
		case PQ_INT32:
			return "INT32";
		case PQ_INT64:
			return "INT64";
		case PQ_INT96:
			return "INT96";
		case PQ_FLOAT:
			return "FLOAT";
		case PQ_DOUBLE:
			return "DOUBLE";
		case PQ_BYTE_ARRAY:
			return "BYTE_ARRAY";
		case PQ_FIXED_LEN_BYTE_ARRAY:
			return "FIXED_LEN_BYTE_ARRAY";
	}
	return "unknown";
}

/* An unsigned LEB128 varint of at most 64 bits at buf[*pos]; false past len or 64 bits. */
static bool
pq_uleb128(const uint8 *buf, size_t len, size_t *pos, uint64 *out)
{
	uint64		v = 0;
	int			shift = 0;

	while (*pos < len)
	{
		uint8		b = buf[(*pos)++];

		/* the tenth byte may carry only bit 63 */
		if (shift == 63 && (b & 0x7e) != 0)
			return false;
		v |= (uint64) (b & 0x7f) << shift;
		if ((b & 0x80) == 0)
		{
			*out = v;
			return true;
		}
		shift += 7;
		if (shift > 63)
			return false;
	}
	return false;
}

static inline uint64
pq_unzigzag(uint64 v)
{
	return (v >> 1) ^ (~(v & 1) + 1);
}

/*
 * bw bits (0..64), least significant first, starting bitoff bits into p. The
 * caller has proven that every byte up to (bitoff + bw - 1) / 8 is in bounds.
 */
static inline uint64
pq_unpack_bits(const uint8 *p, uint64 bitoff, int bw)
{
	const uint8 *b = p + (bitoff >> 3);
	int			sh = (int) (bitoff & 7);
	int			got = 0;
	uint64		v = 0;

	while (got < bw)
	{
		v |= ((uint64) (*b++ >> sh)) << got;
		got += 8 - sh;
		sh = 0;
	}
	if (bw < 64)
		v &= (((uint64) 1) << bw) - 1;
	return v;
}

/*
 * DELTA_BINARY_PACKED: decode the whole stream at buf[0..len) into a palloc'd
 * array of int64, `width` 32 or 64 bits wide (a 32-bit value is sign-extended).
 * The header's value count must be at most maxcount. *consumed is the stream's
 * length, which DELTA_LENGTH_BYTE_ARRAY and DELTA_BYTE_ARRAY need to find what
 * follows it.
 *
 *   header:  <block size> <miniblocks per block> <total values> <first value, zigzag>
 *   block:   <min delta, zigzag> <one bit-width byte per miniblock> <miniblocks>
 *
 * Each miniblock holds block/miniblocks values, bit-packed at its width and
 * padded to a whole miniblock. A value is the previous one plus the min delta
 * plus the packed number, in two's complement at the type's width, so a delta
 * that overflows the type wraps as the writer wrapped it. The last block stops
 * after its last value: the bit-width bytes of its unused miniblocks are present,
 * their miniblocks are not.
 */
static bool
pq_delta_bp_decode(const uint8 *buf, size_t len, int width, int64 maxcount,
				   int64 **valsOut, int64 *countOut, size_t *consumed,
				   const char **why)
{
	size_t		pos = 0;
	uint64		block,
				nmini,
				total,
				first;
	uint64		vpm;
	uint64		remaining;
	uint64		last;
	int64	   *vals;
	int64		n = 0;

	if (!pq_uleb128(buf, len, &pos, &block) ||
		!pq_uleb128(buf, len, &pos, &nmini) ||
		!pq_uleb128(buf, len, &pos, &total) ||
		!pq_uleb128(buf, len, &pos, &first))
	{
		*why = "The DELTA_BINARY_PACKED header ends before its four varints do.";
		return false;
	}
	if (block == 0 || block % 128 != 0 || block > PQ_DELTA_MAX_BLOCK)
	{
		*why = "The DELTA_BINARY_PACKED block size is not a positive multiple of 128.";
		return false;
	}
	if (nmini == 0 || nmini > block || block % nmini != 0 ||
		(block / nmini) % 32 != 0)
	{
		*why = "The DELTA_BINARY_PACKED miniblock count does not divide the block into multiples of 32 values.";
		return false;
	}
	vpm = block / nmini;
	if (total > (uint64) maxcount)
	{
		*why = "The DELTA_BINARY_PACKED header declares more values than the page holds.";
		return false;
	}

	vals = palloc(sizeof(int64) * Max(total, 1));
	last = pq_unzigzag(first);
	if (total > 0)
		vals[n++] = (width == 32) ? (int64) (int32) (uint32) last : (int64) last;
	remaining = total > 0 ? total - 1 : 0;

	while (remaining > 0)
	{
		uint64		mindelta;
		const uint8 *widths;
		uint64		m;

		if (!pq_uleb128(buf, len, &pos, &mindelta))
		{
			*why = "A DELTA_BINARY_PACKED block ends before its minimum delta.";
			return false;
		}
		mindelta = pq_unzigzag(mindelta);
		if (nmini > len - pos)
		{
			*why = "A DELTA_BINARY_PACKED block's miniblock bit widths run past the page.";
			return false;
		}
		widths = buf + pos;
		pos += nmini;

		for (m = 0; m < nmini && remaining > 0; m++)
		{
			int			bw = widths[m];
			uint64		bytes;
			uint64		take;
			uint64		j;

			if (bw > width)
			{
				*why = "A DELTA_BINARY_PACKED miniblock is wider than its type.";
				return false;
			}
			bytes = vpm * (uint64) bw / 8;	/* vpm is a multiple of 32: exact */
			if (bytes > len - pos)
			{
				*why = "A DELTA_BINARY_PACKED miniblock runs past the page.";
				return false;
			}
			take = Min(vpm, remaining);
			for (j = 0; j < take; j++)
			{
				last = last + mindelta + pq_unpack_bits(buf + pos, j * (uint64) bw, bw);
				vals[n++] = (width == 32) ? (int64) (int32) (uint32) last : (int64) last;
			}
			pos += bytes;
			remaining -= take;
		}
		CHECK_FOR_INTERRUPTS();
	}

	*valsOut = vals;
	*countOut = n;
	*consumed = pos;
	return true;
}

/*
 * Re-encode `nnn` present values of a page in `enc` as PLAIN into out. npage is
 * the page's entry count, NULLs included, which bounds every count the encoded
 * stream declares. False, with *why set, when the values are malformed or the
 * encoding does not apply to the column's physical type.
 */
static bool
pq_values_to_plain(int enc, const PqColPlan *plan, const uint8 *buf, size_t len,
				   int nnn, int npage, StringInfo out, const char **why)
{
	int			phys = plan->expect_phys;
	int64		i;

	if (enc == PQE_DELTA_BINARY_PACKED)
	{
		int64	   *v;
		int64		n;
		size_t		used;

		if (phys != PQ_INT32 && phys != PQ_INT64)
		{
			*why = "DELTA_BINARY_PACKED applies only to INT32 and INT64 columns.";
			return false;
		}
		if (!pq_delta_bp_decode(buf, len, phys == PQ_INT32 ? 32 : 64, npage,
								&v, &n, &used, why))
			return false;
		if (n < nnn)
		{
			*why = "The DELTA_BINARY_PACKED stream holds fewer values than the page has present.";
			return false;
		}
		for (i = 0; i < nnn; i++)
		{
			if (phys == PQ_INT32)
			{
				int32		x = (int32) v[i];

				appendBinaryStringInfo(out, (const char *) &x, 4);
			}
			else
				appendBinaryStringInfo(out, (const char *) &v[i], 8);
		}
		return true;
	}

	if (enc == PQE_DELTA_LENGTH_BYTE_ARRAY)
	{
		int64	   *lens;
		int64		n;
		size_t		used;
		size_t		dpos;

		if (phys != PQ_BYTE_ARRAY)
		{
			*why = "DELTA_LENGTH_BYTE_ARRAY applies only to BYTE_ARRAY columns.";
			return false;
		}
		if (!pq_delta_bp_decode(buf, len, 32, npage, &lens, &n, &used, why))
			return false;
		if (n < nnn)
		{
			*why = "The DELTA_LENGTH_BYTE_ARRAY lengths are fewer than the page's present values.";
			return false;
		}
		dpos = used;
		for (i = 0; i < nnn; i++)
		{
			uint32		l;

			if (lens[i] < 0 || (uint64) lens[i] > len - dpos)
			{
				*why = "A DELTA_LENGTH_BYTE_ARRAY length runs past the page.";
				return false;
			}
			l = (uint32) lens[i];
			appendBinaryStringInfo(out, (const char *) &l, 4);
			appendBinaryStringInfo(out, (const char *) buf + dpos, l);
			dpos += l;
		}
		return true;
	}

	if (enc == PQE_DELTA_BYTE_ARRAY)
	{
		int64	   *pre;
		int64	   *suf;
		int64		npre,
					nsuf;
		size_t		used1,
					used2;
		size_t		dpos;
		int			prevoff = 0;	/* the previous value's bytes in out */
		int			prevlen = 0;

		if (phys != PQ_BYTE_ARRAY && phys != PQ_FIXED_LEN_BYTE_ARRAY)
		{
			*why = "DELTA_BYTE_ARRAY applies only to BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY columns.";
			return false;
		}
		if (!pq_delta_bp_decode(buf, len, 32, npage, &pre, &npre, &used1, why))
			return false;
		if (!pq_delta_bp_decode(buf + used1, len - used1, 32, npage,
								&suf, &nsuf, &used2, why))
			return false;
		if (npre < nnn || nsuf < nnn)
		{
			*why = "The DELTA_BYTE_ARRAY prefix or suffix lengths are fewer than the page's present values.";
			return false;
		}
		dpos = used1 + used2;
		for (i = 0; i < nnn; i++)
		{
			int64		vlen;

			if (pre[i] < 0 || pre[i] > prevlen)
			{
				*why = "A DELTA_BYTE_ARRAY prefix is longer than the value before it.";
				return false;
			}
			if (suf[i] < 0 || (uint64) suf[i] > len - dpos)
			{
				*why = "A DELTA_BYTE_ARRAY suffix runs past the page.";
				return false;
			}
			vlen = pre[i] + suf[i];
			if (phys == PQ_FIXED_LEN_BYTE_ARRAY && vlen != plan->type_length)
			{
				*why = "A DELTA_BYTE_ARRAY value is not the column's FIXED_LEN_BYTE_ARRAY width.";
				return false;
			}
			if (vlen > (int64) (MaxAllocSize / 2))
			{
				*why = "A DELTA_BYTE_ARRAY value is too long.";
				return false;
			}

			/*
			 * Enlarge first: the prefix is copied out of this same buffer, which
			 * enlargeStringInfo may move. It raises its own error past
			 * MaxAllocSize, so a page whose prefixes multiply its size is refused
			 * rather than allowed to grow without bound.
			 */
			enlargeStringInfo(out, (int) vlen + 4);
			if (phys == PQ_BYTE_ARRAY)
			{
				uint32		l = (uint32) vlen;

				memcpy(out->data + out->len, &l, 4);
				out->len += 4;
			}
			memcpy(out->data + out->len, out->data + prevoff, pre[i]);
			memcpy(out->data + out->len + pre[i], buf + dpos, suf[i]);
			prevoff = out->len;
			prevlen = (int) vlen;
			out->len += (int) vlen;
			out->data[out->len] = '\0';
			dpos += suf[i];
		}
		return true;
	}

	if (enc == PQE_BYTE_STREAM_SPLIT)
	{
		size_t		k;
		size_t		stride;
		size_t		j;

		/*
		 * K streams of `stride` bytes each: byte j of value i is at
		 * buf[j * stride + i]. stride is the number of values ENCODED, which is
		 * the page's present values; it comes from the length, so the length
		 * must divide into K whole streams.
		 */
		switch (phys)
		{
			case PQ_FLOAT:
			case PQ_INT32:
				k = 4;
				break;
			case PQ_DOUBLE:
			case PQ_INT64:
				k = 8;
				break;
			case PQ_FIXED_LEN_BYTE_ARRAY:
				if (plan->type_length <= 0)
				{
					*why = "A BYTE_STREAM_SPLIT FIXED_LEN_BYTE_ARRAY column has no width.";
					return false;
				}
				k = (size_t) plan->type_length;
				break;
			default:
				*why = "BYTE_STREAM_SPLIT applies only to FLOAT, DOUBLE, INT32, INT64 and FIXED_LEN_BYTE_ARRAY columns.";
				return false;
		}
		if (len % k != 0 || len / k < (size_t) nnn)
		{
			*why = "The BYTE_STREAM_SPLIT streams do not hold the page's present values.";
			return false;
		}
		stride = len / k;
		enlargeStringInfo(out, (int) (k * (size_t) nnn));
		for (i = 0; i < nnn; i++)
			for (j = 0; j < k; j++)
				out->data[out->len++] = (char) buf[j * stride + (size_t) i];
		out->data[out->len] = '\0';
		return true;
	}

	*why = "The encoding is not one this reader decodes.";
	return false;
}

/*
 * An open Parquet file, read on demand, behind a byte source (#393).
 *
 * Only the footer is held: `meta` is the serialized file metadata, and the
 * parsed PqFile's chunk statistics (PqChunk.stat_min and stat_max) point into
 * it, so it must outlive every consumer of those pointers, which means the whole
 * scan of this file. Page bytes are read as they are needed, so peak memory does
 * not scale with the file.
 *
 * Every one of those reads goes through pq_source_read, a positional read whose
 * callers have already bounded the offset. That makes it the one seam a remote
 * source has to replace, and the reason object storage touches three functions
 * rather than the reader.
 *
 * `ops` dispatches, and is never NULL: the local file path is an implementation
 * like any other, not a fallback the dispatcher tests for. That is deliberate.
 * A sentinel would leave the dispatch branch unexecuted by every existing test
 * until a remote source appeared, so the seam would ship unproven and the first
 * thing to exercise it would be network code. With pq_local_ops installed, every
 * Parquet read in the suite runs through the vtable. A remote implementation
 * lives in a separate, non-preloaded module so that nothing an object-store
 * client links is mapped into the postmaster. See PgColumnarObjStoreApi.
 */
typedef struct PqSource PqSource;
static void pq_source_close(PqSource *src);

typedef struct PqSourceOps
{
	const char *name;			/* for error messages: "file", "s3", ... */
	void		(*read) (PqSource *src, int64 off, void *buf, size_t n);
	void		(*close) (PqSource *src);
} PqSourceOps;

struct PqSource
{
	const PqSourceOps *ops;		/* the implementation; never NULL once opened */
	int			fd;				/* transient fd (pread), local only; -1 when none */
	void	   *priv;			/* remote implementation's own state */
	const PgColumnarObjStoreApi *api;	/* remote only; NULL for local */
	const char *path;			/* for error messages; palloc'd by the caller */
	int64		len;			/* file length in bytes */
	uint8	   *meta;			/* serialized footer metadata */
	uint32		metalen;

	/*
	 * Prefetch window (#393 M1). pq_source_prefetch fills it with ONE
	 * underlying read covering a whole column chunk, and pq_source_read serves
	 * any request that falls inside it from memory. Local sources skip it: the
	 * local path's read behaviour must not change, and stdio already buffers.
	 * The pgcolumnar.objstore_buffered GUC (dev) turns it off so the
	 * request-count suite measures the unbuffered arm in the same run.
	 */
	uint8	   *win;
	int64		winOff;
	int64		winLen;
	MemoryContext winCtx;		/* win lives here, not in a per-group context
								 * that resets under the window's feet */
};

/*
 * Read `n` bytes at `off` into `buf`. Every caller has already bounded `off` and
 * `n` against src->len; this reports the I/O failure that is left.
 */
static void
pq_source_read_local(PqSource *src, int64 off, void *buf, size_t n)
{
	char	   *p = (char *) buf;
	size_t		done = 0;

	Assert(off >= 0 && n <= (size_t) (src->len - off));
	while (done < n)
	{
		ssize_t		r = pg_pread(src->fd, p + done, n - done, (off_t) (off + done));

		if (r < 0)
		{
			if (errno == EINTR)
				continue;
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not read \"%s\": %m", src->path)));
		}
		if (r == 0)
			/* short of n before EOF: a truncated/corrupt Parquet file */
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("unexpected end of file in \"%s\"", src->path)));
		done += (size_t) r;
	}
}

static void
pq_source_close_local(PqSource *src)
{
	if (src->fd >= 0)
	{
		CloseTransientFile(src->fd);
		src->fd = -1;
	}
}

/*
 * The local file implementation. Named "file" because that is what appears in an
 * error message beside "s3".
 */
static const PqSourceOps pq_local_ops = {
	.name = "file",
	.read = pq_source_read_local,
	.close = pq_source_close_local,
};

/*
 * The remote implementation (#393): every call forwards to the object-store
 * module through the ABI. The module has already been resolved and the handle
 * opened by the time these can run, so src->api and src->priv are never NULL
 * here.
 */
static void
pq_source_read_remote(PqSource *src, int64 off, void *buf, size_t n)
{
	Assert(off >= 0 && n <= (size_t) (src->len - off));
	src->api->read((PgColumnarObjHandle *) src->priv, off, buf, n);
}

static void
pq_source_close_remote(PqSource *src)
{
	if (src->priv != NULL)
	{
		src->api->close((PgColumnarObjHandle *) src->priv);
		src->priv = NULL;
	}
}

static const PqSourceOps pq_remote_ops = {
	.name = "remote",
	.read = pq_source_read_remote,
	.close = pq_source_close_remote,
};

/* The dispatchers every caller uses. */
static void
pq_source_read(PqSource *src, int64 off, void *buf, size_t n)
{
	if (src->win != NULL &&
		off >= src->winOff &&
		(int64) (off + n) <= src->winOff + src->winLen)
	{
		memcpy(buf, src->win + (off - src->winOff), n);
		return;
	}
	src->ops->read(src, off, buf, n);
}

/*
 * Pull [off, off+n) into the window with one underlying read, so the per-page
 * reads that follow are served from memory. A remote-only, best-effort hint:
 * requests outside the window still work, they just cost a request each. The
 * clamp against src->len matters because callers pass the chunk extent plus a
 * page-header pad, which can run past the end of the last chunk.
 */
static void
pq_source_prefetch(PqSource *src, int64 off, int64 n)
{
	if (src->ops != &pq_remote_ops || !pgcolumnar_objstore_buffered)
		return;
	if (off < 0 || off >= src->len)
		return;
	n = Min(n, src->len - off);
	if (n <= 0 || n > (int64) MaxAllocSize)
		return;

	if (src->win != NULL)
	{
		pfree(src->win);
		src->win = NULL;
	}
	src->win = (uint8 *) MemoryContextAlloc(src->winCtx, (Size) n);
	src->ops->read(src, off, src->win, (size_t) n);
	src->winOff = off;
	src->winLen = n;
}


/*
 * Open a Parquet file and parse its footer. Reads the two magics and the footer,
 * never the body. The error texts match what the whole-file reader raised, so a
 * crafted file reports the same thing through either path.
 */
static void
pq_source_open_cfg(const char *path, PqSource *src, PqFile *pf,
				   const PgColumnarObjStoreConfig *cfg)
{
	uint8		tail[8];
	uint8		head[4];

	memset(src, 0, sizeof(*src));
	src->path = path;
	src->fd = -1;

	/*
	 * Set before anything below can raise, so an error path never leaves a
	 * source whose dispatch table is NULL.
	 */
	src->ops = &pq_local_ops;

	/*
	 * A remote path is not a filename (#393). Without this, AllocateFile reports
	 * "No such file or directory" for s3://bucket/key, which is true of the
	 * filesystem and useless to the reader.
	 *
	 * The module is loaded here and only here, on the first remote read.
	 *
	 * The two failures below are REPORTED SEPARATELY, and that is not cosmetic.
	 * They ask the operator for different things: one is "install a package",
	 * the other is "this build will never read that URL". Collapsing them also
	 * made the absent-module test inert, because a module that handles nothing
	 * yet produces the same message as no module at all, so the arm that moves
	 * the library aside passed whether or not the move succeeded.
	 */
	if (PgColumnarPathIsRemote(path))
	{
		const PgColumnarObjStoreApi *api = PgColumnarObjStoreGet();

		if (api == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("columnar: reading \"%s\" requires the object-store module",
							path),
					 errdetail("Object storage support is a separate library, "
							   "pgcolumnar_objstore, which is not installed."),
					 errhint("Install the pgcolumnar object-store package, or "
							 "use a local filesystem path.")));
		if (!api->handles_url(path))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("columnar: reading \"%s\" is not supported", path),
					 errdetail("The installed object-store module handles no "
							   "such URL scheme."),
					 errhint("Use a local filesystem path.")));

		/*
		 * The module raises on failure (connection refused, 404, a server
		 * ignoring Range), so a non-NULL handle with a length is the only way
		 * out of open. The window context is captured here: the source struct
		 * outlives the per-group decode contexts the prefetch runs under.
		 */
		src->winCtx = CurrentMemoryContext;
		src->api = api;
		/* the vended credential for THIS object (#1820), or a refusal */
		src->priv = (void *) api->open(path, PgColumnarObjStoreConfigFor(cfg, path),
									   &src->len);
		src->ops = &pq_remote_ops;
	}
	else
	{
		off_t		sz = 0;

		/* Race-free local open; see PgColumnarOpenLocalRegularFile. */
		src->fd = PgColumnarOpenLocalRegularFile(path, &sz);
		src->len = (int64) sz;
	}

	if (src->len < 12)
	{
		pq_source_close(src);
		ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("\"%s\" is not a Parquet file", path)));
	}

	/* "PAR1" opens the file, and closes it after the 4-byte footer length */
	pq_source_read(src, 0, head, 4);
	pq_source_read(src, src->len - 8, tail, 8);
	if (memcmp(head, "PAR1", 4) != 0 || memcmp(tail + 4, "PAR1", 4) != 0)
	{
		pq_source_close(src);
		ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("\"%s\" is not a Parquet file (bad magic)", path)));
	}
	memcpy(&src->metalen, tail, 4);

	/*
	 * The footer length is file-declared, so it is bounded before it sizes an
	 * allocation: it must fit between the leading magic and the 8-byte trailer,
	 * which also keeps it under MaxAllocSize on any file palloc could hold.
	 */
	if ((int64) src->metalen + 8 > src->len || src->metalen > MaxAllocSize)
	{
		pq_source_close(src);
		ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("\"%s\" has a corrupt Parquet footer", path)));
	}

	src->meta = (uint8 *) palloc(Max(src->metalen, 1));
	pq_source_read(src, src->len - 8 - src->metalen, src->meta, src->metalen);

	if (!parse_file_metadata(src->meta, src->metalen, pf))
	{
		pq_source_close(src);
		if (pf->bad_children >= 0)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("Parquet file \"%s\" has a malformed schema", path),
					 errdetail("Schema element \"%s\" has num_children " INT64_FORMAT "; a valid one is 0 or more.",
							   pf->elems[pf->bad_children].name,
							   pf->elems[pf->bad_children].num_children_stored)));
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("could not parse \"%s\" (unsupported or corrupt Parquet metadata)", path)));
	}
	{
		const PqSchemaCol *bad = pq_bad_repetition(pf);

		if (bad != NULL)
		{
			pq_source_close(src);
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("Parquet file \"%s\" has a malformed schema", path),
					 errdetail("Schema element \"%s\" has repetition_type " INT64_FORMAT "; a valid one is 0 (REQUIRED), 1 (OPTIONAL) or 2 (REPEATED).",
							   bad->name, bad->repetition)));
		}
	}
}

static void
pq_source_close(PqSource *src)
{
	if (src->win != NULL)
	{
		pfree(src->win);
		src->win = NULL;
		src->winLen = 0;
	}
	src->ops->close(src);
}

/*
 * The function-API entry points (read_parquet, import, schema) have no server
 * object and therefore no user mapping; they open with a NULL config, which
 * the module treats as ambient-allowed. Their gate is pg_read_server_files,
 * which already implies the postmaster's identity (#393 M4 design).
 */
static void
pq_source_open(const char *path, PqSource *src, PqFile *pf)
{
	pq_source_open_cfg(path, src, pf, NULL);
}


/*
 * Page headers are small thrift structures, but a v2 header can carry column
 * statistics whose min and max are values from the column, so the size is
 * file-controlled. Read a window and grow it rather than guessing: start well
 * above a typical header, and refuse past a cap instead of reading unboundedly
 * on a corrupt file.
 */
#define PQ_PAGE_HDR_WIN_MIN 4096
#define PQ_PAGE_HDR_WIN_MAX (16 * 1024 * 1024)

/*
 * The most pages with no values that may follow one another in a column chunk
 * (#2077). In the files tested, pyarrow wrote at most one between pages with
 * values. pyarrow 23 itself stops reading a chunk at a run of two or more.
 */
#define PQ_MAX_EMPTY_DATA_PAGE_RUN 16

/*
 * Parse the page header at `off`, returning its parsed form and encoded length.
 *
 * The thrift reader sets `error` both when the input is structurally wrong and
 * when it simply ran out of bytes, and those are indistinguishable from inside
 * the parse. They are separable from out here: if the window stopped short of
 * end of file, a failure may be truncation, so grow and retry; if the window
 * already reached end of file, or the cap, the header is corrupt.
 */
static bool
pq_read_page_header(PqSource *src, int64 off, PqPageHeader *h, size_t *hdrlenOut)
{
	int64		avail;
	size_t		win = PQ_PAGE_HDR_WIN_MIN;

	/*
	 * A page offset outside the file. In practice the reachable case is a
	 * negative offset from a crafted footer: the decode loop's own "pos < len"
	 * condition already stops before an offset past end of file, and the file is
	 * then rejected by the short-chunk check. The upper half is kept because it
	 * is pq_source_read's precondition, which that function asserts.
	 */
	if (off < 0 || off >= src->len)
		return false;
	avail = src->len - off;

	for (;;)
	{
		TCReader	hr;
		uint8	   *buf;
		size_t		n = (size_t) Min((int64) win, avail);

		buf = (uint8 *) palloc(n);
		pq_source_read(src, off, buf, n);
		hr.buf = buf;
		hr.len = n;
		hr.pos = 0;
		hr.error = false;
		parse_page_header(&hr, h);
		if (!hr.error)
		{
			*hdrlenOut = hr.pos;
			pfree(buf);
			return true;
		}
		pfree(buf);
		if (h->bad_type || (int64) n >= avail || win >= PQ_PAGE_HDR_WIN_MAX)
			return false;
		win *= 2;
	}
}

/*
 * Decode a whole column chunk into its Dremel entry sequence: defs[nEntries],
 * reps[nEntries], and vals[nPresent] (present entries, def == max_def, densely
 * packed in order). The caller pre-allocates the arrays to ch->num_values. A
 * flat scalar (max_rep 0, max_def <= 1) yields one entry per row; nested leaves
 * carry rep/def levels the assembler groups into arrays/composites.
 *
 * False means the chunk is malformed; *why then names the reason when one is
 * known, for the caller's XX001. A value encoding the reader does not decode is
 * not corruption, and raises 0A000 here with the encoding's name (#2125); ci and
 * rg are the column and row group for that message.
 */
static bool
decode_leaf_entries(PqSource *src, PqChunk *ch,
					PqColPlan *plan, int max_def, int max_rep,
					uint32 *defs, uint32 *reps, Datum *vals,
					int64 *nEntriesOut, int64 *nPresentOut,
					PqPageSel *sel, int ci, int rg, const char **why)
{
	int64		pos = ch->dict_page_offset ? ch->dict_page_offset
		: ch->data_page_offset;
	int64		nEntries = 0;
	int64		nPresent = 0;
	Datum	   *dict = NULL;
	int			dictCount = 0;
	int			nDictPages = 0;
	int			nEmptyRun = 0;

	/*
	 * One underlying read for the whole chunk (#393 M1): the page walk below is
	 * then served from the window instead of costing two ranged requests per
	 * page. The pad keeps the fixed-size page-header window reads near the
	 * chunk's tail inside the window; total_compressed_size is file-declared,
	 * so the prefetch clamps it against the object length rather than trusting
	 * it to size anything beyond one bounded allocation.
	 */
	if (ch->total_compressed_size > 0)
		pq_source_prefetch(src, pos,
						   ch->total_compressed_size + PQ_PAGE_HDR_WIN_MIN);

	while (nEntries < ch->num_values && pos < src->len)
	{
		PqPageHeader h;
		const uint8 *praw;
		uint8	   *pagebuf;
		size_t		hdrlen;
		StringInfoData dec;

		CHECK_FOR_INTERRUPTS();

		if (!pq_read_page_header(src, pos, &h, &hdrlen))
			return false;

		/*
		 * Progress. A data page claiming no values makes none toward
		 * ch->num_values, and a run of zero bytes parses as exactly that (a zero
		 * byte is a Thrift STOP, giving a v1 data page with num_values 0 and
		 * compressed_size 0), so such a file would otherwise walk the loop once
		 * per byte to end of file: unbounded work on a file the reader can now
		 * open at any size.
		 *
		 * A DICTIONARY page is exempt, because an empty one is legitimate: an
		 * all-null column written by pyarrow carries a dictionary page with zero
		 * entries, and rejecting it broke a file real writers produce. Progress
		 * is preserved instead by the format's own rule that a column chunk has
		 * at most one dictionary page, so a crafted run of them cannot walk the
		 * file either.
		 *
		 * A data page with no values is valid too (#2077): pyarrow writes one
		 * for a dictionary-encoded list column when it flushes pages often. It
		 * is decoded like any other data page and adds no entries, so the reader
		 * reads it where pyarrow does and refuses it where pyarrow does (a v1
		 * page of a nullable column with no body has no level length to read).
		 * A run of more than PQ_MAX_EMPTY_DATA_PAGE_RUN pages with no values is
		 * refused, so a crafted file cannot walk a large region a few bytes at a
		 * time. A page with values resets the run, and those pages are bounded
		 * by ch->num_values.
		 *
		 * A data page must carry its DataPageHeader with num_values (field 1,
		 * required), the only source of the page's value count. has_data_hdr
		 * is set where num_values is parsed, not where the struct starts, and
		 * only from the struct of the page's own type (parse_page_header): a
		 * page with no header, an empty header struct, a header without
		 * num_values, or only a struct of another type would otherwise parse
		 * as an empty page, and decoding it as one would drop its values
		 * silently. pyarrow refuses each of these
		 * on a DATA_PAGE. On a DATA_PAGE_V2 with no header at all, pyarrow
		 * 23.0.1 reads the page as empty and drops its values; this reader
		 * refuses it, which is stricter. A run of zero bytes, each a header
		 * with no fields, is refused at its first byte. A negative num_values
		 * is refused too, as pyarrow refuses it.
		 *
		 * Any other page type (INDEX_PAGE, or one this reader does not know)
		 * holds no values for the chunk. It counts toward the run and is
		 * stepped over below, as pyarrow steps over it.
		 */
		if (h.type == PQ_PAGE_DICTIONARY)
		{
			if (++nDictPages > 1)
				return false;
		}
		else if (h.type == PQ_PAGE_DATA || h.type == PQ_PAGE_DATA_V2)
		{
			if (!h.has_data_hdr || h.num_values < 0)
				return false;
			if (h.num_values > 0)
				nEmptyRun = 0;
			else if (++nEmptyRun > PQ_MAX_EMPTY_DATA_PAGE_RUN)
				return false;
		}
		else if (++nEmptyRun > PQ_MAX_EMPTY_DATA_PAGE_RUN)
			return false;

		/*
		 * v2 keeps its levels uncompressed at the front of the page, and both
		 * lengths are file-declared. Unchecked, a large def_levels_len reads past
		 * the page (now a tight per-page allocation, so immediately off the end),
		 * and compressed_size - levLen goes negative into a size_t, making every
		 * later bounds check meaningless. Bound the pair against the page before
		 * either is used.
		 */
		if (h.is_v2 &&
			(h.def_levels_len < 0 || h.rep_levels_len < 0 ||
			 (int64) h.def_levels_len + (int64) h.rep_levels_len >
			 (int64) h.compressed_size))
			return false;

		/*
		 * compressed_size is file-declared, so it is bounded against what is
		 * actually left after this header before it sizes the read. Every value
		 * decoded below is copied out of this buffer (plain_value_to_datum
		 * palloc's and memcpy's, including for the dictionary), so the page is
		 * freed at the end of the iteration and peak memory stays at one page.
		 */
		if (h.compressed_size < 0 ||
			(int64) h.compressed_size > src->len - pos - (int64) hdrlen)
			return false;

		/* a page that is neither a dictionary nor a data page: step over it */
		if (h.type != PQ_PAGE_DICTIONARY && h.type != PQ_PAGE_DATA &&
			h.type != PQ_PAGE_DATA_V2)
		{
			pos += hdrlen + h.compressed_size;
			continue;
		}

		/*
		 * A page selection (#2120): every data page must be where the offset
		 * index says, and must start at the row it says. A page not kept is
		 * stepped over without reading its body, once its row count, from its
		 * own header, matches the index; its rows get placeholder entries (a
		 * NULL, or for a REQUIRED column a value never returned), so every
		 * leaf's entries stay aligned by row. Any disagreement stops the walk,
		 * and the caller decodes the row group again whole.
		 */
		if (sel != NULL && h.type != PQ_PAGE_DICTIONARY)
		{
			int			k = sel->next++;

			if (k >= sel->npages || pos != sel->offset[k] ||
				nEntries != sel->first_row[k])
			{
				sel->mismatch = true;
				return false;
			}
			if (!sel->keep[k])
			{
				int64		pageRows = (k + 1 < sel->npages ? sel->first_row[k + 1]
										: sel->nrows) - sel->first_row[k];
				int64		e;

				if ((int64) h.num_values != pageRows ||
					nEntries + pageRows > ch->num_values)
				{
					sel->mismatch = true;
					return false;
				}
				for (e = 0; e < pageRows; e++)
				{
					defs[nEntries] = 0;
					reps[nEntries] = 0;
					nEntries++;
					if (max_def == 0)
						vals[nPresent++] = (Datum) 0;
				}
				sel->skipped++;
				pos += hdrlen + h.compressed_size;
				continue;
			}
		}

		pagebuf = (uint8 *) palloc(Max(h.compressed_size, 1));
		pq_source_read(src, pos + (int64) hdrlen, pagebuf,
					   (size_t) h.compressed_size);
		praw = pagebuf;

		initStringInfo(&dec);

		if (h.type == PQ_PAGE_DICTIONARY)
		{
			const uint8 *db;
			size_t		dblen;
			const uint8 *p;
			const uint8 *end;
			int			i;

			if (!PgColumnarParquetDecompress(ch->codec, praw, h.compressed_size,
							   h.uncompressed_size, &dec, &db, &dblen))
				return false;
			dictCount = h.num_values;
			dict = palloc(sizeof(Datum) * Max(dictCount, 1));
			p = db;
			end = db + dblen;
			if (plan->expect_phys == PQ_BOOLEAN)
			{
				if (!decode_plain_bools(db, dblen, dictCount, dict))
					return false;
			}
			else
				for (i = 0; i < dictCount; i++)
				{
					bool		ok;

					dict[i] = plain_value_to_datum(plan, &p, end, true, &ok);
					if (!ok)
						return false;
				}
			pos += hdrlen + h.compressed_size;
			pfree(pagebuf);
			pfree(dec.data);
			continue;
		}

		/* a data page (v1 or v2) */
		{
			int			npage = h.num_values;
			uint32	   *pdefs = NULL;
			uint32	   *preps = NULL;
			const uint8 *valbuf;
			size_t		vallen;
			int			i;
			int			nnn;
			Datum	   *pv;

			/*
			 * The page's entries must fit in what the chunk declared. Checked
			 * again below, after decoding; checked here too so that npage, which
			 * bounds every count an encoded value stream declares, is already
			 * bounded by ch->num_values when the decoders size anything by it.
			 */
			if (npage < 0 || nEntries + (int64) npage > ch->num_values)
				return false;

			if (h.is_v2)
			{
				const uint8 *levels = praw;
				int			levLen = h.def_levels_len + h.rep_levels_len;
				const uint8 *vraw = praw + levLen;
				int			vrawlen = h.compressed_size - levLen;

				if (max_rep > 0)
				{
					preps = palloc(sizeof(uint32) * npage);
					if (!pq_decode_levels(levels, h.rep_levels_len, max_rep,
										  npage, preps, true, true, why))
						return false;
				}
				if (max_def > 0)
				{
					pdefs = palloc(sizeof(uint32) * npage);
					if (!pq_decode_levels(levels + h.rep_levels_len,
										  h.def_levels_len, max_def,
										  npage, pdefs, false, true, why))
						return false;
				}
				if (h.is_compressed)
				{
					/* v2 stores levels uncompressed; the compressed body is the
					 * values, whose uncompressed size is the page total minus the
					 * (uncompressed) level bytes. */
					size_t		vusize = (h.uncompressed_size > levLen)
						? (size_t) (h.uncompressed_size - levLen) : 0;

					if (!PgColumnarParquetDecompress(ch->codec, vraw, vrawlen, vusize,
									   &dec, &valbuf, &vallen))
						return false;
				}
				else
				{
					valbuf = vraw;
					vallen = vrawlen;
				}
			}
			else
			{
				const uint8 *pb;
				size_t		pblen;
				size_t		off = 0;

				if (!PgColumnarParquetDecompress(ch->codec, praw, h.compressed_size,
								   h.uncompressed_size, &dec, &pb, &pblen))
					return false;
				/* v1: repetition levels first, then definition levels, both
				 * prefixed with a 4-byte length */
				if (max_rep > 0)
				{
					uint32		llen;

					if (off + 4 > pblen)
						return false;
					memcpy(&llen, pb + off, 4);
					off += 4;
					if (off + llen > pblen)
						return false;
					preps = palloc(sizeof(uint32) * npage);
					if (!pq_decode_levels(pb + off, llen, max_rep,
										  npage, preps, true, false, why))
						return false;
					off += llen;
				}
				if (max_def > 0)
				{
					uint32		llen;

					if (off + 4 > pblen)
						return false;
					memcpy(&llen, pb + off, 4);
					off += 4;
					if (off + llen > pblen)
						return false;
					pdefs = palloc(sizeof(uint32) * npage);
					if (!pq_decode_levels(pb + off, llen, max_def,
										  npage, pdefs, false, false, why))
						return false;
					off += llen;
				}
				valbuf = pb + off;
				vallen = pblen - off;
			}

			if (max_def > 0)
			{
				nnn = 0;
				for (i = 0; i < npage; i++)
					if (pdefs[i] == (uint32) max_def)
						nnn++;
			}
			else
				nnn = npage;

			pv = palloc(sizeof(Datum) * Max(nnn, 1));
			if (h.encoding == PQE_RLE_DICTIONARY || h.encoding == PQE_PLAIN_DICTIONARY)
			{
				uint32	   *idx;
				int			bw;

				/*
				 * Decode indices only when the page has coded values. An
				 * all-null page (nnn == 0) has zero indices and, for a column
				 * that is entirely null, an empty dictionary (dictCount == 0);
				 * the guards below would wrongly reject that valid case, so they
				 * apply only when nnn > 0. When nnn > 0 a dictCount >= 1 is
				 * required, which keeps (uint32) dictCount a valid bound.
				 */
				if (nnn > 0)
				{
					if (dict == NULL || vallen < 1 || dictCount < 1)
						return false;
					bw = valbuf[0];
					idx = palloc(sizeof(uint32) * nnn);
					if (!rle_bitpack_decode(valbuf + 1, vallen - 1, bw, nnn, idx))
						return false;
					for (i = 0; i < nnn; i++)
					{
					/*
					 * idx[i] is file-controlled and unsigned. The bounds test must
					 * be unsigned too: a signed comparison sign-extends any index
					 * with the high bit set (e.g. bit_width 32 yielding 0x80000000)
					 * into a negative int that slips past the check, and dict[idx]
					 * then reads far out of bounds. Compare as uint32 against a
					 * dictCount already proven >= 1 above.
					 */
						if (idx[i] >= (uint32) dictCount)
							return false;
						pv[i] = dict[idx[i]];
					}
				}
			}
			else if (h.encoding == PQE_PLAIN)
			{
				if (plan->expect_phys == PQ_BOOLEAN)
				{
					if (!decode_plain_bools(valbuf, vallen, nnn, pv))
						return false;
				}
				else
				{
					const uint8 *p = valbuf;
					const uint8 *end = valbuf + vallen;

					for (i = 0; i < nnn; i++)
					{
						bool		ok;

						pv[i] = plain_value_to_datum(plan, &p, end, true, &ok);
						if (!ok)
							return false;
					}
				}
			}
			else if (h.encoding == PQE_RLE && plan->expect_phys == PQ_BOOLEAN)
			{
				uint32		rlen;
				uint32	   *bits;

				if (vallen < 4)
					return false;
				memcpy(&rlen, valbuf, 4);
				if ((size_t) rlen + 4 > vallen)
					return false;
				bits = palloc(sizeof(uint32) * Max(nnn, 1));
				if (!rle_bitpack_decode(valbuf + 4, rlen, 1, nnn, bits))
					return false;
				for (i = 0; i < nnn; i++)
					pv[i] = BoolGetDatum(bits[i] != 0);
			}
			else if (h.encoding == PQE_DELTA_BINARY_PACKED ||
					 h.encoding == PQE_DELTA_LENGTH_BYTE_ARRAY ||
					 h.encoding == PQE_DELTA_BYTE_ARRAY ||
					 h.encoding == PQE_BYTE_STREAM_SPLIT)
			{
				/*
				 * Re-encoded as PLAIN and read by the PLAIN path (#2125). An
				 * all-null page has no encoded values to decode, as for the
				 * dictionary encodings above.
				 */
				if (nnn > 0)
				{
					StringInfoData pl;
					const uint8 *p;
					const uint8 *end;

					initStringInfo(&pl);
					if (!pq_values_to_plain(h.encoding, plan, valbuf, vallen,
											nnn, npage, &pl, why))
						return false;
					p = (const uint8 *) pl.data;
					end = p + pl.len;
					for (i = 0; i < nnn; i++)
					{
						bool		ok;

						pv[i] = plain_value_to_datum(plan, &p, end, true, &ok);
						if (!ok)
						{
							*why = psprintf("A %s value does not decode as the column's type.",
											pq_encoding_name(h.encoding));
							return false;
						}
					}
					pfree(pl.data);
				}
			}
			else if (pq_encoding_name(h.encoding) == NULL ||
					 h.encoding == PQE_BIT_PACKED ||
					 h.encoding == PQE_GROUP_VAR_INT)
			{
				const char *en = pq_encoding_name(h.encoding);

				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 en ? errmsg("Parquet encoding %s is not supported", en)
						 : errmsg("Parquet encoding %d is not supported", h.encoding),
						 errdetail("Column %d (\"%s\") in row group %d uses it for its values. The reader decodes PLAIN, PLAIN_DICTIONARY, RLE_DICTIONARY, RLE (booleans), DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY and BYTE_STREAM_SPLIT.",
								   ci, plan->colname ? plan->colname : "?", rg)));
			}
			else
			{
				/* a known encoding on a type it does not apply to */
				*why = psprintf("The page's values use %s, which does not apply to a %s column.",
								pq_encoding_name(h.encoding),
								pq_phys_name(plan->expect_phys));
				return false;
			}

			/*
			 * A page's value count must fit within what the chunk declared: the
			 * output arrays are sized to ch->num_values, while npage (h.num_values)
			 * is an independent file-controlled count. Reject a page that would
			 * push the running total past the chunk rather than overrunning them.
			 */
			if (npage < 0 || nEntries + (int64) npage > ch->num_values)
				return false;

			/* append this page's entries (levels) and present values */
			for (i = 0; i < npage; i++)
			{
				defs[nEntries] = (max_def > 0) ? pdefs[i] : 0;
				reps[nEntries] = (max_rep > 0) ? preps[i] : 0;
				nEntries++;
			}
			for (i = 0; i < nnn; i++)
				vals[nPresent++] = pv[i];
			pos += hdrlen + h.compressed_size;

			/*
			 * Both buffers are freed each iteration, which is what makes peak raw
			 * memory one page rather than one row group: groupCtx is only reset at
			 * the row-group boundary, so without this they would accumulate across
			 * every page of the chunk. Safe because each value is copied out of
			 * the page above (plain_value_to_datum palloc's and memcpy's, and the
			 * dictionary is built the same way), so nothing points into either
			 * buffer after this point.
			 */
			pfree(pagebuf);
			pfree(dec.data);
		}
	}
	*nEntriesOut = nEntries;
	*nPresentOut = nPresent;
	if (sel != NULL && sel->next != sel->npages)
	{
		sel->mismatch = true;
		return false;
	}
	return nEntries == ch->num_values;
}

/*
 * Map a target PostgreSQL scalar type to the Parquet physical type it must have
 * been written as. Returns -1 for an unsupported type.
 */
static int
pq_want_phys(Oid typid)
{
	switch (typid)
	{
		case INT2OID:
		case INT4OID:
		case DATEOID:
			return PQ_INT32;
		case INT8OID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
		case TIMEOID:
			return PQ_INT64;
		case FLOAT4OID:
			return PQ_FLOAT;
		case FLOAT8OID:
			return PQ_DOUBLE;
		case BOOLOID:
			return PQ_BOOLEAN;
		case TEXTOID:
		case VARCHAROID:
		case BYTEAOID:
			return PQ_BYTE_ARRAY;
		default:
			return -1;
	}
}

/*
 * The schema column for leaf lf, or NULL when lf is past the file's columns.
 * The bind sites below compute the wanted physical type before checking that
 * lf is in range, so this must tolerate an out-of-range index rather than read
 * past pf->leaves[].
 */
static const PqSchemaCol *
pq_leaf_sc(const PqFile *pf, int lf)
{
	return (lf >= 0 && lf < pf->ncols) ? pf->leaves[lf].sc : NULL;
}

/*
 * Does this leaf hold IEEE 754 half precision values (#2122)? The FLOAT16
 * annotation is defined on a FIXED_LEN_BYTE_ARRAY of length 2 only. A file that
 * puts it on anything else is treated as unannotated: it reads as bytea, and real
 * is refused at the bind rather than decoded from the wrong number of bytes.
 */
static bool
pq_is_float16(const PqSchemaCol *sc)
{
	return sc->is_float16 && sc->phys_type == PQ_FIXED_LEN_BYTE_ARRAY &&
		sc->type_length == 2;
}

/*
 * Copy the schema-derived decode parameters for one leaf onto its plan. Called at
 * each bind site once plan->typid and expect_phys are set. is_decimal keys off the
 * already-set typid, so the decoder only treats bytes as a DECIMAL when the target
 * really is numeric.
 */
static void
pq_plan_bind_schema(PqColPlan *plan, const PqSchemaCol *sc)
{
	plan->time_unit = sc->time_unit;
	plan->type_length = sc->type_length;
	plan->dec_scale = sc->scale;
	plan->is_decimal = (plan->typid == NUMERICOID &&
						sc->converted_type == PQ_CT_DECIMAL);
	plan->is_unsigned = (sc->is_unsigned &&
						 (sc->phys_type == PQ_INT32 || sc->phys_type == PQ_INT64));
	plan->is_float16 = (pq_is_float16(sc) &&
						(plan->typid == FLOAT4OID || plan->typid == FLOAT8OID));
	/*
	 * numeric, json and jsonb bound to a text column (#2114) are parsed by the
	 * type's input function. The typmod is applied afterwards, by the same
	 * length coercion as every other value (pq_plan_set_typmod).
	 */
	plan->text_input = (plan->expect_phys == PQ_BYTE_ARRAY && !plan->is_decimal &&
						(plan->typid == NUMERICOID || plan->typid == JSONOID ||
						 plan->typid == JSONBOID));
	if (plan->text_input)
	{
		Oid			infunc;

		getTypeInputInfo(plan->typid, &infunc, &plan->in_ioparam);
		fmgr_info(infunc, &plan->in_fn);
	}
	plan->ts_shift = PQ_TS_NONE;
	plan->colname = sc->name != NULL ? pstrdup(sc->name) : NULL;
	if (sc->is_timestamp && !sc->adjusted_utc && plan->typid == TIMESTAMPTZOID)
		plan->ts_shift = PQ_TS_WALL_TO_INSTANT;
	else if (sc->is_timestamp && sc->adjusted_utc && plan->typid == TIMESTAMPOID)
		plan->ts_shift = PQ_TS_INSTANT_TO_WALL;
	/* an INT96 timestamp is read as an instant in UTC (#1870), whatever it is
	 * annotated; Impala's wall-time INT96 is the documented exception */
	else if (sc->phys_type == PQ_INT96 && plan->typid == TIMESTAMPOID)
		plan->ts_shift = PQ_TS_INSTANT_TO_WALL;
}

/*
 * Record the target's declared typmod on a leaf plan (#1790). Called at each bind
 * site after pq_plan_bind_schema. The executor adds no length coercion above a scan
 * whose tuple descriptor already carries the typmod, so the reader must apply it
 * itself, as PostgreSQL's input functions do: numeric(p,s) rounds to scale s and
 * refuses an overflow, and varchar(n) refuses a longer value unless the excess is
 * spaces. The type's own length coercion function does exactly that when it is
 * called as an implicit (not explicit) cast.
 *
 * No coercion is set up when it can change no value: a DECIMAL whose scale equals
 * the declared scale and whose precision fits the declared precision, or a time or
 * timestamp at full microsecond precision. That keeps the per-value call off the
 * common path, and keeps row-group skipping, which must decline for a leaf whose
 * returned values can differ from its stored statistics.
 */
static void
pq_plan_set_typmod(PqColPlan *plan, int32 typmod, const PqSchemaCol *sc)
{
	Oid			funcid;

	plan->typmod = typmod;
	plan->coerce = false;
	if (typmod < 0)
		return;
	if (plan->is_decimal && pq_decimal_bounds_ok(sc) && typmod >= VARHDRSZ)
	{
		int32		tm = typmod - VARHDRSZ;
		int			precision = (tm >> 16) & 0xffff;
		int			scale = ((tm & 0x7ff) ^ 1024) - 1024;

		if (sc->scale == scale && sc->precision <= precision)
			return;
	}
	if ((plan->typid == TIMESTAMPOID || plan->typid == TIMESTAMPTZOID ||
		 plan->typid == TIMEOID) && typmod >= MAX_TIMESTAMP_PRECISION)
		return;
	if (find_typmod_coercion_function(plan->typid, &funcid) != COERCION_PATH_FUNC)
		return;
	fmgr_info(funcid, &plan->coerce_fn);
	plan->coerce = true;
}

/*
 * The two casts, from the primitives PostgreSQL's timestamp_timestamptz and
 * timestamptz_timestamp use, so they behave the same on every major (PG19 renamed
 * the exported helper, and PG15-18 export no timestamptz -> timestamp one).
 * false when the result is out of range.
 */
static bool
pq_ts_shift(int shift, Timestamp in, Timestamp *out)
{
	struct pg_tm tm;
	fsec_t		fsec;
	int			tz;

	if (TIMESTAMP_NOT_FINITE(in))
	{
		*out = in;
		return true;
	}
	if (shift == PQ_TS_WALL_TO_INSTANT)
	{
		if (timestamp2tm(in, NULL, &tm, &fsec, NULL, NULL) != 0)
			return false;
		tz = DetermineTimeZoneOffset(&tm, session_timezone);
		if (tm2timestamp(&tm, fsec, &tz, out) != 0)
			return false;
	}
	else
	{
		if (timestamp2tm(in, &tz, &tm, &fsec, NULL, NULL) != 0)
			return false;
		if (tm2timestamp(&tm, fsec, NULL, out) != 0)
			return false;
	}
	return IS_VALID_TIMESTAMP(*out);
}

/*
 * pq_want_phys_for's answer for a supported target type that this particular
 * column cannot hold: not -1, which means the target type is unsupported, and
 * equal to no physical type, so the bind's compatibility check refuses it.
 */
#define PQ_PHYS_NO_MATCH	INT_MAX

/*
 * The Parquet physical type a target PostgreSQL type must be stored as, for one
 * specific source column. `time` is column-dependent: Parquet spells
 * TIME_MILLIS as INT32 and TIME_MICROS/TIME_NANOS as INT64, so the same
 * PostgreSQL type binds to either width depending on the unit the file declares.
 * So are uuid (an FLBA of width 16 only), bytea (a BYTE_ARRAY or any FLBA),
 * real and double precision (also a FLOAT16 FLBA of width 2) and a DECIMAL's
 * numeric. An unsigned integer column also binds wider than its
 * physical type (#1814): bigint to a UINT_32 INT32, numeric to a UINT_64 INT64,
 * the types that hold every value. Everything else is a fixed mapping and falls
 * through to pq_want_phys().
 */
static int
pq_want_phys_for(Oid typid, const PqSchemaCol *sc)
{
	if (sc != NULL)
	{
		if (typid == TIMEOID &&
			sc->time_unit == PQ_TU_MILLIS && !sc->is_timestamp)
			return PQ_INT32;
		/* the legacy INT96 timestamp reads into either timestamp type (#1870) */
		if ((typid == TIMESTAMPTZOID || typid == TIMESTAMPOID) &&
			sc->phys_type == PQ_INT96)
			return PQ_INT96;
		if (sc->is_unsigned && typid == INT8OID && sc->phys_type == PQ_INT32)
			return PQ_INT32;
		if (sc->is_unsigned && typid == NUMERICOID && sc->phys_type == PQ_INT64)
			return PQ_INT64;
		/* uuid is a 16-byte fixed-length binary. An FLBA of any other width
		 * cannot hold one, so the bind refuses it as incompatible rather than
		 * leaving the decoder to fail on the first value (#1792). */
		if (typid == UUIDOID)
			return (sc->phys_type == PQ_FIXED_LEN_BYTE_ARRAY &&
					sc->type_length != UUID_LEN)
				? PQ_PHYS_NO_MATCH : PQ_FIXED_LEN_BYTE_ARRAY;
		/* bytea holds raw bytes of any width, so a fixed-length binary --
		 * Iceberg's fixed(L), for which parquet_schema advises bytea -- reads
		 * as one, its flen bytes copied as they are (#1792) */
		if (typid == BYTEAOID && sc->phys_type == PQ_FIXED_LEN_BYTE_ARRAY)
			return PQ_FIXED_LEN_BYTE_ARRAY;
		/* a FLOAT16 half reads into real, which holds every half exactly, or
		 * into double precision (#2122) */
		if ((typid == FLOAT4OID || typid == FLOAT8OID) && pq_is_float16(sc))
			return PQ_FIXED_LEN_BYTE_ARRAY;
		/* DECIMAL as fixed or variable big-endian two's-complement bytes, or as
		 * an INT32/INT64 holding the unscaled integer (what writers use for small
		 * precisions). precision and scale come straight from the footer, so they
		 * are bounded before the decoder trusts scale: an unvalidated scale drives
		 * pq_decimal_to_numeric's zero-fill. */
		if (typid == NUMERICOID && sc->converted_type == PQ_CT_DECIMAL &&
			pq_decimal_bounds_ok(sc) &&
			(sc->phys_type == PQ_FIXED_LEN_BYTE_ARRAY ||
			 sc->phys_type == PQ_BYTE_ARRAY ||
			 sc->phys_type == PQ_INT32 ||
			 sc->phys_type == PQ_INT64))
			return sc->phys_type;
		/*
		 * numeric, json and jsonb from a text column (#2114). export_parquet
		 * writes an unconstrained numeric, a numeric(p,s) with p above 38, json
		 * and jsonb as UTF8 strings, and other writers spell JSON as a string
		 * with the JSON annotation. The values are parsed by the type's input
		 * function (pq_plan_bind_schema), so NaN, the infinities and any scale
		 * come back exactly, and a value that is not one raises the type's own
		 * error. A DECIMAL that failed the rule above stays refused.
		 */
		if ((typid == NUMERICOID || typid == JSONOID || typid == JSONBOID) &&
			sc->phys_type == PQ_BYTE_ARRAY &&
			sc->converted_type != PQ_CT_DECIMAL)
			return PQ_BYTE_ARRAY;
	}
	return pq_want_phys(typid);
}

/*
 * Does a field-id bind read this leaf into a WIDER type than pq_want_phys_for
 * names? Iceberg's spec-legal type promotions, int -> long and float -> double,
 * leave the data files written before the promotion with the old physical type,
 * while the current schema (and so the output column) has the new one (#1789).
 * Both widenings are exact, and plain_value_to_datum performs them. Only a plain
 * integer qualifies: an INT32 that is a date, a time or a decimal is not an
 * Iceberg int. decimal(P,S) -> decimal(P',S) needs nothing here, because
 * pq_want_phys_for already binds a DECIMAL by the file's own physical type.
 *
 * The positional binders do not call this: they are not schema-evolution reads,
 * and keep their exact type map.
 */
static bool
pq_field_id_widens(const PqSchemaCol *sc, Oid typid)
{
	if (typid == INT8OID && sc->phys_type == PQ_INT32)
		return sc->time_unit == PQ_TU_NONE &&
			(sc->converted_type < 0 ||
			 sc->converted_type == PQ_CT_INT_8 ||
			 sc->converted_type == PQ_CT_INT_16 ||
			 sc->converted_type == PQ_CT_INT_32);
	return typid == FLOAT8OID && sc->phys_type == PQ_FLOAT;
}

/*
 * Infer the PostgreSQL column type a Parquet leaf should map to. This is the
 * inverse of the exporter's parquet_kind_for_type (pgcolumnar_parquet.c): it reads
 * the physical type plus the ConvertedType annotation, so a round-tripped file
 * reports the source column types. It is tolerant of files other writers produce
 * (both the millis and micros time/timestamp variants, INT_8/INT_32 widths) so
 * the schema view is useful for foreign Parquet too. Returns true and sets
 * the out-params typid and typmod on success; returns false for a leaf whose
 * type cannot be mapped to a supported scalar (the caller reports it unknown).
 */
static bool
pq_leaf_to_pgtype(const PqSchemaCol *sc, Oid *typid, int32 *typmod)
{
	int			ct = sc->converted_type;

	*typmod = -1;

	switch (sc->phys_type)
	{
		case PQ_BOOLEAN:
			*typid = BOOLOID;
			return true;
		case PQ_INT32:
			if (ct == PQ_CT_DECIMAL && pq_decimal_bounds_ok(sc))
			{
				*typid = NUMERICOID;
				*typmod = pq_decimal_typmod(sc);
				return true;
			}
			if (ct == PQ_CT_DATE)
				*typid = DATEOID;
			else if (sc->time_unit != PQ_TU_NONE && !sc->is_timestamp)
				*typid = TIMEOID;	/* TIME_MILLIS is physically INT32 */
			else if (ct == PQ_CT_INT_8 || ct == PQ_CT_INT_16)
				*typid = INT2OID;
			else if (sc->is_unsigned &&
					 ct != PQ_CT_UINT_8 && ct != PQ_CT_UINT_16)
				*typid = INT8OID;	/* UINT_32 reaches 2^32-1 (#1814) */
			else
				*typid = INT4OID;	/* INT_32, UINT_8, UINT_16 or unannotated */
			return true;
		case PQ_INT64:

			/*
			 * Advise a temporal type only when the unit converts to PostgreSQL's
			 * microseconds without loss. Millis and micros do. Nanos do not:
			 * PostgreSQL has no nanosecond type, so the advice stays bigint, which
			 * holds the stored value exactly and leaves the choice to the user.
			 * Declaring timestamp anyway is supported and decodes correctly, with
			 * the sub-microsecond digits truncated -- but that is a loss worth
			 * opting into rather than being advised into. float8 would be worse
			 * than either: a nanosecond timestamp of this era needs about 61 bits
			 * and a double carries 53, so it cannot even represent the value.
			 */
			if (ct == PQ_CT_DECIMAL && pq_decimal_bounds_ok(sc))
			{
				*typid = NUMERICOID;
				*typmod = pq_decimal_typmod(sc);
				return true;
			}
			/*
			 * A UTC-adjusted timestamp holds an instant, so advise timestamptz
			 * (#1807). Advising timestamp made a read convert the instant to a
			 * wall time in the session zone (PQ_TS_INSTANT_TO_WALL). The legacy
			 * TIMESTAMP_MILLIS/MICROS types are UTC-adjusted by definition.
			 */
			if (sc->time_unit == PQ_TU_MILLIS || sc->time_unit == PQ_TU_MICROS)
				*typid = !sc->is_timestamp ? TIMEOID
					: sc->adjusted_utc ? TIMESTAMPTZOID : TIMESTAMPOID;
			else if (sc->is_unsigned)
			{
				/* UINT_64 reaches 2^64-1, 20 digits (#1814) */
				*typid = NUMERICOID;
				*typmod = (int32) ((20 << 16) + VARHDRSZ);
			}
			else
				*typid = INT8OID;	/* INT_64, nanos, or unannotated */
			return true;
		case PQ_INT96:
			/* the legacy timestamp: an instant in UTC, as Spark writes it (#1870) */
			*typid = TIMESTAMPTZOID;
			return true;
		case PQ_FLOAT:
			*typid = FLOAT4OID;
			return true;
		case PQ_DOUBLE:
			*typid = FLOAT8OID;
			return true;
		case PQ_BYTE_ARRAY:
			/* UTF8/ENUM/JSON annotate string data; anything else is raw bytes */
			if (ct == PQ_CT_UTF8 || ct == PQ_CT_ENUM || ct == PQ_CT_JSON)
				*typid = TEXTOID;
			else
				*typid = BYTEAOID;
			return true;
		case PQ_FIXED_LEN_BYTE_ARRAY:
			if (ct == PQ_CT_DECIMAL && pq_decimal_bounds_ok(sc))
			{
				*typid = NUMERICOID;
				*typmod = pq_decimal_typmod(sc);
				return true;
			}
			if (pq_is_float16(sc))
			{
				/* a half: real holds every value exactly (#2122) */
				*typid = FLOAT4OID;
				return true;
			}
			if (ct < 0 && sc->type_length == 16)
			{
				/* the exporter writes uuid as an unannotated 16-byte FLBA */
				*typid = UUIDOID;
				return true;
			}
			*typid = BYTEAOID;
			return true;
		default:
			return false;
	}
}

/* -------------------------------------------------------------------------
 * Nested import assembly. A target column is one of three shapes, mirroring the
 * nested Parquet exporter: a scalar leaf, a 1-D array (LIST of one element leaf),
 * or a composite (group of scalar field leaves). Each leaf is decoded into its
 * full Dremel entry sequence (defs/reps/dense values), then rows are assembled
 * by walking the entries and grouping repeated runs (rep > 0) into arrays.
 * ------------------------------------------------------------------------- */
typedef enum
{
	IMP_SCALAR,
	IMP_LIST,
	IMP_STRUCT,
	IMP_NESTED					/* an Iceberg struct, list or map column (#2118) */
}			ImpKind;

struct NestNode;

/* one primitive leaf column: decoding plan + decoded entry stream + cursors */
typedef struct ImpLeaf
{
	PqColPlan	plan;
	int			max_def;
	int			max_rep;
	int			rep_def;		/* PqLeafInfo.rep_def */
	/* decoded per row group */
	uint32	   *defs;
	uint32	   *reps;
	Datum	   *vals;
	int64		nEntries;
	int64		nPresent;
	int64		ei;				/* entry cursor */
	int64		vi;				/* present-value cursor */
}			ImpLeaf;

typedef struct ImpTop
{
	ImpKind		kind;
	int			attno;			/* target attribute index (0-based) */
	int			firstLeaf;		/* index into leaves[] */
	int			nleaves;
	/* IMP_LIST */
	Oid			elemtype;
	int16		elemlen;
	bool		elembyval;
	char		elemalign;
	/* IMP_STRUCT */
	TupleDesc	structDesc;
	int		   *fieldLeaf;		/* [structDesc->natts] leaf index or -1 */
	int			nullDef;		/* present_def of the struct the composite
								 * stands for: a field def below it means
								 * that struct, or a parent, is NULL */
	/* IMP_NESTED: the bind tree, and every leaf it decodes (not a range) */
	struct NestNode *nest;
	int		   *nestLeaf;
	int			nNestLeaf;
}			ImpTop;

/*
 * The struct a composite target stands for: the deepest group that holds every
 * leaf it binds (#2079). The bound leaves are consecutive in schema order, so
 * the group that holds the first and the last holds all of them. Returns the
 * group's index in elems; 0, the root, means no struct holds them all.
 *
 * Every walk stops at the root (#2218). The root's parent is -1, so a walk that
 * went one step past it would read elems[-1] and loop or crash, and a looping
 * backend ignores statement_timeout and cancel. walk_schema and
 * parse_file_metadata set parent and tree_depth so that no file can send a walk
 * past the root; the stop makes a later mistake in either field give a wrong
 * answer or a refusal instead.
 */
static int
pq_struct_of_leaves(PqFile *pf, int first, int last)
{
	int			x = pf->elems[(int) (pf->leaves[first].sc - pf->elems)].parent;
	int			y = pf->elems[(int) (pf->leaves[last].sc - pf->elems)].parent;

	while (x > 0 && y > 0 && pf->elems[x].tree_depth > pf->elems[y].tree_depth)
		x = pf->elems[x].parent;
	while (x > 0 && y > 0 && pf->elems[y].tree_depth > pf->elems[x].tree_depth)
		y = pf->elems[y].parent;
	while (x > 0 && y > 0 && x != y)
	{
		x = pf->elems[x].parent;
		y = pf->elems[y].parent;
	}
	return (x > 0 && y > 0) ? x : 0;
}

/*
 * Take a leaf's next present value, applying the declared typmod when the row will
 * be returned (#1790). A row that a position or equality delete removes is still
 * assembled, to consume its values, but is not coerced: a value that breaks the
 * typmod in a deleted row must not fail the scan, since the row is not part of the
 * table.
 */
static inline Datum
pq_take_value(ImpLeaf *l, bool coerce)
{
	Datum		d = l->vals[l->vi++];

	if (coerce && l->plan.coerce)
		d = FunctionCall3(&l->plan.coerce_fn, d,
						  Int32GetDatum(l->plan.typmod), BoolGetDatum(false));
	return d;
}

/*
 * How build_imp_targets matches declared columns to the file's columns (#2109).
 *
 * PQ_MATCH_NAME, the default for read_parquet and the foreign table, binds each
 * declared column to the file column of the same name, compared byte for byte:
 * PostgreSQL has already folded an unquoted name to lower case, so a quoted
 * name keeps its case. PQ_MATCH_NAME_CI compares ASCII letters without case.
 * PQ_MATCH_POSITION is the binding every reader used before #2109, and
 * import_parquet still uses it: the declared columns are the file's leaf
 * columns, in file order, all of them.
 */
typedef enum PqMatchBy
{
	PQ_MATCH_NAME,
	PQ_MATCH_NAME_CI,
	PQ_MATCH_POSITION
} PqMatchBy;

/*
 * Parse a match_by value, case-insensitively. Returns false for any other
 * word, so each caller refuses it with its own SQLSTATE.
 */
static bool
pq_parse_match_by(const char *value, PqMatchBy *out)
{
	if (pg_strcasecmp(value, "name") == 0)
		*out = PQ_MATCH_NAME;
	else if (pg_strcasecmp(value, "name_ci") == 0)
		*out = PQ_MATCH_NAME_CI;
	else if (pg_strcasecmp(value, "position") == 0)
		*out = PQ_MATCH_POSITION;
	else
		return false;
	return true;
}

static bool
pq_name_eq(const char *a, const char *b, PqMatchBy match)
{
	if (a == NULL || b == NULL)
		return false;
	return match == PQ_MATCH_NAME_CI ? pg_strcasecmp(a, b) == 0 : strcmp(a, b) == 0;
}

/*
 * The names a declared column can bind by (#2109), one entry per schema
 * element: its name for a top-level column, and for a nested element its dotted
 * path from the top-level column ("s.name", "tags.list.element"), the name
 * parquet_schema lists for a leaf it lists on its own row. Each element also
 * records the range of leaves under it, which are consecutive because both the
 * elements and the leaves are in pre-order.
 */
typedef struct PqNameIndex
{
	char	  **path;			/* [nelems] the name to match; NULL for the root */
	int		   *first;			/* [nelems] first leaf under it, or -1 */
	int		   *nleaves;		/* [nelems] leaves under it */
} PqNameIndex;

static void
pq_build_name_index(PqFile *pf, PqNameIndex *ix)
{
	int			j;
	int			i;

	ix->path = palloc0(sizeof(char *) * Max(pf->nelems, 1));
	ix->first = palloc(sizeof(int) * Max(pf->nelems, 1));
	ix->nleaves = palloc0(sizeof(int) * Max(pf->nelems, 1));
	for (j = 0; j < pf->nelems; j++)
	{
		int			p = pf->elems[j].parent;
		const char *nm = pf->elems[j].name != NULL ? pf->elems[j].name : "";

		ix->first[j] = -1;
		if (j == 0)
			continue;
		/* a parent precedes its child in pre-order; anything else reads as top-level */
		if (p > 0 && p < j && ix->path[p] != NULL)
			ix->path[j] = psprintf("%s.%s", ix->path[p], nm);
		else
			ix->path[j] = pstrdup(nm);
	}
	for (i = 0; i < pf->ncols; i++)
	{
		int			x = (int) (pf->leaves[i].sc - pf->elems);

		/* stop at the root, as pq_struct_of_leaves does (#2218) */
		for (; x > 0; x = pf->elems[x].parent)
		{
			CHECK_FOR_INTERRUPTS();
			if (ix->first[x] < 0)
				ix->first[x] = i;
			ix->nleaves[x]++;
		}
	}
}

/*
 * Find the file column a declared name binds (#2109): a top-level column of
 * that name, or a nested element (a struct, a list, a leaf) whose dotted path is
 * that name. Sets *first and *nleaves to its leaf range and returns its index in
 * elems. A name that matches nothing raises 42703, and one that matches two
 * elements, by a duplicate name, by case under name_ci, or by a top-level name
 * that spells a nested path, raises 42702: binding either would be a guess.
 */
static int
pq_match_column(PqFile *pf, const PqNameIndex *ix, const char *name,
				PqMatchBy match, const char *path, int *first, int *nleaves)
{
	int			nfound = 0;
	int			found = -1;
	int			j;

	for (j = 1; j < pf->nelems; j++)
	{
		CHECK_FOR_INTERRUPTS();
		if (ix->nleaves[j] > 0 && pq_name_eq(ix->path[j], name, match))
		{
			nfound++;
			found = j;
			*first = ix->first[j];
			*nleaves = ix->nleaves[j];
		}
	}
	if (nfound == 0)
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_COLUMN),
				 errmsg("column \"%s\" is not in the Parquet file", name),
				 errdetail("The mismatched file is \"%s\".", path),
				 errhint("pgcolumnar.parquet_schema(path) lists the file's columns. "
						 "match_by 'position' binds the declared columns by position.")));
	if (nfound > 1)
		ereport(ERROR,
				(errcode(ERRCODE_AMBIGUOUS_COLUMN),
				 errmsg("column \"%s\" matches %d columns of the Parquet file",
						name, nfound),
				 errdetail("The mismatched file is \"%s\".", path)));
	return found;
}

/*
 * Build the target tree from the tuple descriptor and bind each leaf to a
 * Parquet leaf column (validating physical type and Dremel level bounds).
 * Returns the tops array; sets the leaves array and top count via out-params.
 * Every binding error names `path` in its DETAIL, so a read over a prefix or a
 * glob says which of its files does not match (#1902).
 *
 * Relation-free: on a binding error it just ereports, and any relation the caller
 * holds is released by transaction abort. This lets a caller with no relation (the
 * read_parquet function, the FDW) bind a descriptor against a file exactly as
 * import binds a target table's descriptor.
 *
 * caller names the entry point the user called, for the message that refuses a
 * type: the bind is shared, and a message naming another function sends the
 * reader to the wrong place (#1871).
 *
 * match says how a declared column finds its file column (#2109). By position,
 * the declared columns are every leaf column in file order. By name, each
 * declared column binds the column pq_match_column finds for its name, so any
 * subset in any order binds, and a leaf no declared column binds is never
 * decoded (pq_read_rows decodes only the leaves a top reads). tops[] stays in
 * declared order and each top's firstLeaf is the leaf's index in the file,
 * which is all pq_read_rows and the foreign table's skip and projection code
 * read.
 */
static ImpTop *
build_imp_targets(TupleDesc tupdesc, PqFile *pf, const char *path,
				  ImpLeaf **pleaves, int *ntops, const bool *skipAtt,
				  PqMatchBy match, const char *caller)
{
	int			natts = tupdesc->natts;
	ImpTop	   *tops = palloc0(sizeof(ImpTop) * Max(natts, 1));
	ImpLeaf    *leaves = palloc0(sizeof(ImpLeaf) * Max(pf->ncols, 1));
	int			nt = 0;
	int			lf = 0;
	int			i;
	bool		byName = (match != PQ_MATCH_POSITION);
	PqNameIndex ix = {0};
	int		   *boundBy = NULL;	/* by name: the attno binding each leaf, or -1 */

	if (byName)
	{
		pq_build_name_index(pf, &ix);
		boundBy = palloc(sizeof(int) * Max(pf->ncols, 1));
		for (i = 0; i < pf->ncols; i++)
			boundBy[i] = -1;
	}

#define IMP_FAIL(...) \
	ereport(ERROR, (errcode(ERRCODE_DATATYPE_MISMATCH), errmsg(__VA_ARGS__), \
					errdetail("The mismatched file is \"%s\".", path)))

	for (i = 0; i < natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);
		Oid			typid;
		Oid			elemtype;
		ImpTop	   *t;
		int			lfEnd = pf->ncols;	/* by name: the end of the column's leaves */
		int			celem = -1;
		const char *cname = NULL;

		if (att->attisdropped)
			continue;
		/*
		 * A column the file does not carry: a partition column, whose value comes
		 * from the directory name rather than from any leaf. Skipping it here is
		 * what keeps the "every leaf must be declared" identity intact, since it
		 * consumes no leaf.
		 */
		if (skipAtt != NULL && skipAtt[i])
			continue;
		typid = att->atttypid;
		t = &tops[nt];
		t->attno = i;

		/*
		 * By name: find the column, then bind it from its first leaf exactly as
		 * the positional walk would, inside its own leaf range [lf, lfEnd). A
		 * leaf two declared columns would bind is refused, since pq_read_rows
		 * consumes each leaf's values once.
		 */
		if (byName)
		{
			int			cfirst = 0;
			int			cn = 0;
			int			k;

			celem = pq_match_column(pf, &ix, NameStr(att->attname), match,
									path, &cfirst, &cn);
			for (k = cfirst; k < cfirst + cn; k++)
				if (boundBy[k] >= 0)
					ereport(ERROR,
							(errcode(ERRCODE_DUPLICATE_COLUMN),
							 errmsg("columns \"%s\" and \"%s\" both bind Parquet column \"%s\"",
									NameStr(TupleDescAttr(tupdesc, boundBy[k])->attname),
									NameStr(att->attname),
									ix.path[pf->leaves[k].sc - pf->elems]),
							 errdetail("The mismatched file is \"%s\".", path)));
			for (k = cfirst; k < cfirst + cn; k++)
				boundBy[k] = i;
			lf = cfirst;
			lfEnd = cfirst + cn;
			cname = ix.path[celem];
		}
		t->firstLeaf = lf;

		elemtype = get_element_type(typid);
		if (OidIsValid(elemtype))
		{
			/* 1-D array -> LIST(element) */
			int			want = pq_want_phys_for(elemtype, pq_leaf_sc(pf, lf));
			ImpLeaf    *l = &leaves[lf];

			if (want < 0)
				IMP_FAIL("array column \"%s\" has element type %s, which %s does not support",
						 NameStr(att->attname), format_type_be(elemtype), caller);
			if (byName && lfEnd - lf != 1)
				IMP_FAIL("array column \"%s\" binds Parquet column \"%s\", which holds %d leaf columns",
						 NameStr(att->attname), cname, lfEnd - lf);
			if (lf >= pf->ncols)
				IMP_FAIL("Parquet file has fewer columns than the target table");
			if (pf->leaves[lf].max_rep < 1)
				IMP_FAIL("target column \"%s\" is an array but the Parquet column is not repeated",
						 NameStr(att->attname));

			/*
			 * A leaf under two or more repeated levels (a list of lists, a list
			 * of maps) has no one-dimensional reading: the decode below builds
			 * one array per row from the outer level and would drop the inner
			 * list boundaries, [[1], [2, 3]] reading as {1,2,3} (#1917).
			 * PostgreSQL does not tell int[] from int[][] in a declared type, and
			 * this reader builds only one-dimensional arrays, so refuse it.
			 */
			if (pf->leaves[lf].max_rep > 1)
				IMP_FAIL("Parquet column for array \"%s\" is nested %d lists deep, but %s reads one list level into an array",
						 NameStr(att->attname), pf->leaves[lf].max_rep, caller);
			if (pf->leaves[lf].sc->phys_type != want)
				IMP_FAIL("Parquet column for array \"%s\" has incompatible physical type",
						 NameStr(att->attname));
			t->kind = IMP_LIST;
			t->nleaves = 1;
			t->elemtype = elemtype;
			get_typlenbyvalalign(elemtype, &t->elemlen, &t->elembyval, &t->elemalign);
			l->plan.typid = elemtype;
			get_typlenbyval(elemtype, &l->plan.typlen, &l->plan.typbyval);
			l->plan.expect_phys = want;
			pq_plan_bind_schema(&l->plan, pf->leaves[lf].sc);
			/* an array column's typmod is its element's */
			pq_plan_set_typmod(&l->plan, att->atttypmod, pf->leaves[lf].sc);
			l->max_def = pf->leaves[lf].max_def;
			l->max_rep = pf->leaves[lf].max_rep;
			l->rep_def = pf->leaves[lf].rep_def;
			lf++;
		}
		else if (get_typtype(typid) == TYPTYPE_COMPOSITE)
		{
			/* composite -> group of scalar field leaves */
			TupleDesc	td = lookup_rowtype_tupdesc(typid, att->atttypmod);
			int			a;

			/*
			 * By name, a composite binds a struct, a group and not a leaf, and
			 * each field must carry the name of the struct field it reads,
			 * below. Without that, a composite declared with two same-typed
			 * fields in the other order read them swapped.
			 */
			if (byName && pf->elems[celem].num_children <= 0)
			{
				ReleaseTupleDesc(td);
				IMP_FAIL("composite column \"%s\" binds Parquet column \"%s\", which is not a struct",
						 NameStr(att->attname), cname);
			}
			t->kind = IMP_STRUCT;
			t->structDesc = CreateTupleDescCopy(td);
			t->fieldLeaf = palloc(sizeof(int) * td->natts);
			for (a = 0; a < td->natts; a++)
			{
				Form_pg_attribute fa = TupleDescAttr(td, a);
				int			want;
				ImpLeaf    *l;

				if (fa->attisdropped)
				{
					t->fieldLeaf[a] = -1;
					continue;
				}
				want = pq_want_phys_for(fa->atttypid, pq_leaf_sc(pf, lf));
				if (want < 0)
				{
					ReleaseTupleDesc(td);
					IMP_FAIL("composite column \"%s\" field \"%s\" has type %s, which %s does not support",
							 NameStr(att->attname), NameStr(fa->attname),
							 format_type_be(fa->atttypid), caller);
				}
				if (byName && lf >= lfEnd)
				{
					ReleaseTupleDesc(td);
					IMP_FAIL("composite column \"%s\" has more fields than Parquet struct \"%s\" has leaf columns",
							 NameStr(att->attname), cname);
				}
				if (lf >= pf->ncols)
				{
					ReleaseTupleDesc(td);
					IMP_FAIL("Parquet file has fewer columns than the target table");
				}
				if (byName && !pq_name_eq(NameStr(fa->attname),
										  pf->leaves[lf].sc->name, match))
				{
					ReleaseTupleDesc(td);
					IMP_FAIL("composite column \"%s\" field \"%s\" does not match Parquet field \"%s\"",
							 NameStr(att->attname), NameStr(fa->attname),
							 ix.path[pf->leaves[lf].sc - pf->elems]);
				}
				if (pf->leaves[lf].max_rep != 0)
				{
					ReleaseTupleDesc(td);
					IMP_FAIL("Parquet column for composite field \"%s\" is unexpectedly repeated",
							 NameStr(fa->attname));
				}
				if (pf->leaves[lf].sc->phys_type != want)
				{
					ReleaseTupleDesc(td);
					IMP_FAIL("Parquet column for composite field \"%s\" has incompatible physical type",
							 NameStr(fa->attname));
				}
				l = &leaves[lf];
				l->plan.typid = fa->atttypid;
				get_typlenbyval(fa->atttypid, &l->plan.typlen, &l->plan.typbyval);
				l->plan.expect_phys = want;
				pq_plan_bind_schema(&l->plan, pf->leaves[lf].sc);
				pq_plan_set_typmod(&l->plan, fa->atttypmod, pf->leaves[lf].sc);
				l->max_def = pf->leaves[lf].max_def;
				l->max_rep = pf->leaves[lf].max_rep;
				t->fieldLeaf[a] = lf;
				lf++;
			}
			t->nleaves = lf - t->firstLeaf;
			if (byName && lf != lfEnd)
			{
				ReleaseTupleDesc(td);
				IMP_FAIL("composite column \"%s\" has %d fields, but Parquet struct \"%s\" has %d leaf columns",
						 NameStr(att->attname), t->nleaves, cname, lfEnd - t->firstLeaf);
			}

			/*
			 * The composite is NULL when the struct it stands for is NULL. That
			 * struct is the group holding all its leaves, not each leaf's own
			 * parent: in s struct<a, inner struct<b>>, a NULL inner is a NULL
			 * field b, not a NULL s. Leaves from more than one top-level column
			 * sit under no struct, so nothing says when the composite is NULL,
			 * and the reader refuses rather than guess.
			 */
			if (t->nleaves > 0)
			{
				int			g = pq_struct_of_leaves(pf, t->firstLeaf, lf - 1);

				if (g == 0)
				{
					ReleaseTupleDesc(td);
					IMP_FAIL("composite column \"%s\" binds Parquet columns that are not inside one struct",
							 NameStr(att->attname));
				}
				t->nullDef = pf->elems[g].present_def;
			}
			ReleaseTupleDesc(td);
		}
		else
		{
			/* plain scalar */
			int			want = pq_want_phys_for(typid, pq_leaf_sc(pf, lf));
			ImpLeaf    *l = &leaves[lf];

			if (want < 0)
				IMP_FAIL("column \"%s\" has type %s, which %s does not support",
						 NameStr(att->attname), format_type_be(typid), caller);
			if (byName && lfEnd - lf != 1)
				IMP_FAIL("column \"%s\" binds Parquet column \"%s\", a group of %d leaf columns",
						 NameStr(att->attname), cname, lfEnd - lf);
			if (lf >= pf->ncols)
				IMP_FAIL("Parquet file has fewer columns than the target table");
			if (pf->leaves[lf].max_rep != 0)
				IMP_FAIL("Parquet column for scalar \"%s\" is unexpectedly repeated",
						 NameStr(att->attname));
			if (pf->leaves[lf].sc->phys_type != want)
				IMP_FAIL("Parquet column %d physical type is not compatible with target column \"%s\" (%s)",
						 lf, NameStr(att->attname), format_type_be(typid));
			t->kind = IMP_SCALAR;
			t->nleaves = 1;
			l->plan.typid = typid;
			get_typlenbyval(typid, &l->plan.typlen, &l->plan.typbyval);
			l->plan.expect_phys = want;
			pq_plan_bind_schema(&l->plan, pf->leaves[lf].sc);
			pq_plan_set_typmod(&l->plan, att->atttypmod, pf->leaves[lf].sc);
			l->max_def = pf->leaves[lf].max_def;
			l->max_rep = pf->leaves[lf].max_rep;
			lf++;
		}
		nt++;
	}

	if (!byName && lf != pf->ncols)
		IMP_FAIL("Parquet file has %d leaf columns, target table expands to %d",
				 pf->ncols, lf);
#undef IMP_FAIL

	*pleaves = leaves;
	*ntops = nt;
	return tops;
}

static bool nest_bind_column(PqFile *pf, const char *path, ImpLeaf *leaves,
							 const PgColumnarNestSpec *sp,
							 const char *const *nm_names, const int *nm_ids,
							 int nm_count, const char *caller, void **treep,
							 ImpTop *t);

/*
 * Bind a tuple descriptor to a Parquet file by FIELD ID rather than by position
 * (#388 phase 3c). Each output attribute i is bound to the file leaf whose
 * field_id equals field_ids[i]; the file's other columns are not read. This is
 * projection, so -- unlike build_imp_targets -- it does not require the target to
 * expand to the file's full leaf count, and it reads columns in the output's
 * order, not the file's.
 *
 * Scope: flat top-level scalars. A requested id must resolve to exactly one
 * non-repeated scalar leaf of a compatible physical type; a nested/array output,
 * an absent id, a duplicate id, or a file with no ids at all is refused rather
 * than silently mis-bound, and so is an id carried by a group (a struct, list
 * or map: #1788). Reuses the same ImpTop/ImpLeaf output as the
 * positional binder, so pq_read_rows is unchanged.
 *
 * Name mapping (Iceberg schema.name-mapping.default): when a leaf carries no
 * field id, its id is looked up from the caller's (name -> id) table by the
 * leaf's own column name, synthesizing the id the file omitted -- exactly the
 * spec's "map field id to columns without field id". This lets a data file
 * written without field ids (an imported dataset) bind by name. A leaf that
 * does carry an id ignores the table. nm_count 0 disables it, preserving the
 * no-ids refusal. Its binding errors name `path` as build_imp_targets' do.
 */
static ImpTop *
build_imp_targets_by_field_id(TupleDesc tupdesc, PqFile *pf, const char *path,
							  const int *field_ids, int nfield,
							  const char *const *nm_names, const int *nm_ids,
							  int nm_count, bool missing_as_null,
							  const PgColumnarNestSpec *const *nested,
							  ImpLeaf **pleaves, int *ntops, const char *caller)
{
	void	   *ntree = NULL;	/* the file's tree, for nested columns (#2118) */
	int			natts = tupdesc->natts;
	ImpTop	   *tops = palloc0(sizeof(ImpTop) * Max(natts, 1));
	ImpLeaf    *leaves = palloc0(sizeof(ImpLeaf) * Max(pf->ncols, 1));
	int		   *eff_id = palloc(sizeof(int) * Max(pf->ncols, 1));
	int			nt = 0;
	int			fi = 0;
	int			outn = 0;
	bool		anyId = false;
	int			i;

#define IMP_FAIL(...) \
	ereport(ERROR, (errcode(ERRCODE_DATATYPE_MISMATCH), errmsg(__VA_ARGS__), \
					errdetail("The mismatched file is \"%s\".", path)))

	/* the effective id of each leaf: its own field id, or -- for an id-less
	 * TOP-LEVEL leaf and a supplied name mapping -- the id the mapping gives its
	 * name. Only top-level leaves are name-mapped (a nested struct child sharing
	 * a top-level name must not be bound), and a name that maps to an id some
	 * other leaf already carries natively is left unmapped, so a real field id
	 * always wins over a mapped one. */
	for (i = 0; i < pf->ncols; i++)
		eff_id[i] = pf->leaves[i].sc->field_id;
	if (nm_count > 0)
	{
		for (i = 0; i < pf->ncols; i++)
		{
			int			k;

			CHECK_FOR_INTERRUPTS();
			if (eff_id[i] >= 0 || pf->leaves[i].depth != 1 ||
				pf->leaves[i].sc->name == NULL)
				continue;
			for (k = 0; k < nm_count; k++)
				if (strcmp(nm_names[k], pf->leaves[i].sc->name) == 0)
				{
					int			j;
					bool		native = false;

					for (j = 0; j < pf->ncols; j++)
						if (pf->leaves[j].sc->field_id == nm_ids[k])
						{
							native = true;
							break;
						}
					if (!native)
						eff_id[i] = nm_ids[k];
					break;
				}
		}
	}
	for (i = 0; i < pf->ncols; i++)
		if (eff_id[i] >= 0)
		{
			anyId = true;
			break;
		}
	if (!anyId)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("the Parquet file carries no field ids; it cannot be read by field id"),
				 nm_count > 0
				 ? errhint("Its column names are not in the table's schema.name-mapping.default mapping.")
				 : errhint("Provide a schema.name-mapping.default mapping, or read it by column name: SELECT * FROM pgcolumnar.read_parquet(path) AS t(...).")));

	for (i = 0; i < natts; i++)
		if (!TupleDescAttr(tupdesc, i)->attisdropped)
			outn++;
	if (outn != nfield)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("field_ids has %d element(s) but the column definition list has %d column(s)",
						nfield, outn)));

	for (i = 0; i < natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);
		Oid			typid;
		int			req;
		int			found = -1;
		int			want;
		int			j;
		ImpTop	   *t;
		ImpLeaf    *l;

		if (att->attisdropped)
			continue;
		req = field_ids[fi++];
		typid = att->atttypid;

		/*
		 * A struct, list or map column the Iceberg side has bound (#2118). One
		 * that binds nothing in this file reads NULL, as an absent primitive
		 * does; an UNREAD one is never assembled (the scan does not read it).
		 */
		if (nested != NULL && nested[fi - 1] != NULL)
		{
			if (nested[fi - 1]->kind != PGC_NEST_UNREAD &&
				nest_bind_column(pf, path, leaves, nested[fi - 1],
								 nm_names, nm_ids, nm_count, caller, &ntree,
								 &tops[nt]))
			{
				tops[nt].attno = i;
				nt++;
			}
			continue;
		}

		if (OidIsValid(get_element_type(typid)) || type_is_rowtype(typid))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("field-id projection supports only scalar columns, but output column \"%s\" is not scalar",
							NameStr(att->attname))));

		/* the unique top-level leaf carrying this field id (its own, or one
		 * synthesized from the name mapping for an id-less file) */
		for (j = 0; j < pf->ncols; j++)
		{
			if (eff_id[j] == req)
			{
				if (found >= 0)
					ereport(ERROR,
							(errcode(ERRCODE_AMBIGUOUS_COLUMN),
							 errmsg("field id %d is not unique among the Parquet file's columns",
									req)));
				found = j;
			}
		}
		if (found < 0)
		{
			/*
			 * A struct, list or map carries its field id on a group, not a leaf
			 * (#1788). The file has the column, so it is neither absent nor null:
			 * it is nested, and field-id projection reads only scalars. A group
			 * with no id holds -1, so only a real id (>= 0) can match: without
			 * that, ARRAY[-1] named a list's or map's inner group as nested.
			 */
			for (j = 1; j < pf->nelems; j++)
			{
				PqSchemaCol *g = &pf->elems[j];

				if (g->num_children > 0 && g->field_id >= 0 &&
					g->field_id == req)
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("field id %d (requested for output column \"%s\") is a nested %s column; field-id projection supports only scalar columns",
									req, NameStr(att->attname),
									g->converted_type == PQ_CT_LIST ? "list" :
									(g->converted_type == PQ_CT_MAP ||
									 g->converted_type == PQ_CT_MAP_KEY_VALUE) ? "map" :
									"struct")));
			}

			/*
			 * The projected field id is not present in this file. Under
			 * Column Projection (Iceberg data files) that is not an error: the
			 * column resolves to null (a schema column added after the file was
			 * written, or a column the name mapping does not bind). Leave no
			 * top for this attribute -- pq_read_rows nulls every unbound output
			 * column per row -- so it reads as null while the bound columns
			 * return real data. When missing_as_null is off (read_parquet by
			 * field id, or a delete file's reserved ids) an absent id is a real
			 * error, kept as before.
			 */
			if (missing_as_null)
				continue;
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("no Parquet column has field id %d (requested for output column \"%s\")",
							req, NameStr(att->attname))));
		}

		/*
		 * Two output columns asking for the same id would bind twice to one file
		 * leaf, which pq_read_rows cannot serve (a leaf's cursor is consumed
		 * once) -- it would later fail deep in the decode and wrongly blame the
		 * file. Refuse it here with a message that names the real cause.
		 */
		{
			int			k;

			for (k = 0; k < nt; k++)
				if (tops[k].firstLeaf == found)
					ereport(ERROR,
							(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							 errmsg("field id %d is requested more than once; each output column must select a distinct field id",
									req)));
		}

		if (pf->leaves[found].max_rep != 0)
			IMP_FAIL("Parquet column with field id %d is repeated; field-id projection binds scalar columns",
					 req);
		want = pq_want_phys_for(typid, pq_leaf_sc(pf, found));
		if (want < 0)
			IMP_FAIL("output column \"%s\" has type %s, which %s does not support",
					 NameStr(att->attname), format_type_be(typid), caller);
		if (pq_field_id_widens(pf->leaves[found].sc, typid))
			want = pf->leaves[found].sc->phys_type;
		if (pf->leaves[found].sc->phys_type != want)
			IMP_FAIL("Parquet column with field id %d has a physical type incompatible with output column \"%s\" (%s)",
					 req, NameStr(att->attname), format_type_be(typid));

		t = &tops[nt];
		t->attno = i;
		t->kind = IMP_SCALAR;
		t->firstLeaf = found;
		t->nleaves = 1;
		l = &leaves[found];
		l->plan.typid = typid;
		get_typlenbyval(typid, &l->plan.typlen, &l->plan.typbyval);
		l->plan.expect_phys = want;
		pq_plan_bind_schema(&l->plan, pf->leaves[found].sc);
		pq_plan_set_typmod(&l->plan, att->atttypmod, pf->leaves[found].sc);
		l->max_def = pf->leaves[found].max_def;
		l->max_rep = pf->leaves[found].max_rep;
		nt++;
	}
#undef IMP_FAIL

	*pleaves = leaves;
	*ntops = nt;
	return tops;
}

/* strcmp comparator for list_sort over a List of cstrings */
static int
pq_list_str_cmp(const ListCell *a, const ListCell *b)
{
	return strcmp((const char *) lfirst(a), (const char *) lfirst(b));
}

/* does this string contain a glob metacharacter? */
static bool
pq_has_glob_meta(const char *s)
{
	return strpbrk(s, "*?[") != NULL;
}

/* case-insensitive test for a ".parquet" suffix */
static bool
pq_has_parquet_ext(const char *name)
{
	size_t		n = strlen(name);

	return n >= 8 && pg_strcasecmp(name + n - 8, ".parquet") == 0;
}

/*
 * Mirror the local directory walk's skip of `_SUCCESS`, `_temporary`, and
 * dot-hidden names (#619) for a listed prefix: a key is excluded when a path
 * segment BELOW the prefix the user named begins with '_' or '.', so a Spark
 * staging directory does not fold into a read. The prefix itself is not judged
 * (#1784): the local walk tests only the entries it finds below the directory
 * you name, so s3://b/_landing/ reads like /data/_landing/ does.
 *
 * `listUrl` ends in '/'. Its scheme is compared without case, because the
 * module accepts S3:// and returns keys as s3://. A key that does not start
 * with `listUrl` (the endpoint answered outside the prefix) is judged whole.
 */
static bool
pq_remote_key_hidden(const char *key, const char *listUrl)
{
	size_t		llen = strlen(listUrl);
	const char *sep = strstr(listUrl, "://");
	size_t		slen = (sep != NULL) ? (size_t) (sep - listUrl) + 3 : 0;
	const char *p = key;

	if (strlen(key) >= llen &&
		pg_strncasecmp(key, listUrl, slen) == 0 &&
		strncmp(key + slen, listUrl + slen, llen - slen) == 0)
	{
		p = key + llen;
		if (p[0] == '_' || p[0] == '.')
			return true;
	}
	while ((p = strchr(p, '/')) != NULL)
	{
		if (p[1] == '_' || p[1] == '.')
			return true;
		p++;
	}
	return false;
}

/*
 * Does a listed key match the remote pattern the user wrote? The scheme is
 * compared without case, as pq_remote_key_hidden does, because the module
 * accepts S3:// and returns keys as s3://. The rest is matched by fnmatch()
 * segment by segment, as the local glob() matches (#1784). The reader and
 * pgcolumnar.path_glob_matches both call this, so tier_partition's check
 * matches an s3:// key exactly as the reader does (#1957).
 */
static bool
pq_remote_glob_match(const char *pattern, const char *key)
{
	const char *sep = strstr(pattern, "://");
	size_t		slen = (sep != NULL) ? (size_t) (sep - pattern) + 3 : 0;

	if (strlen(key) < slen || pg_strncasecmp(key, pattern, slen) != 0)
		return false;
	return fnmatch(pattern + slen, key + slen, FNM_PATHNAME | FNM_PERIOD) == 0;
}

/*
 * Where a remote pattern starts (#1785). Only s3:// can be listed, so only an
 * s3:// URL can be a pattern, and only in its key: the text after the bucket.
 * The scheme, the bucket and anything an http(s) URL carries (a bracketed host,
 * a query string) are never pattern syntax. -> the first `*`, `?` or `[` in the
 * key, or NULL when the URL is not a pattern.
 */
static const char *
pq_remote_glob_start(const char *url)
{
	const char *key;

	if (pg_strncasecmp(url, "s3://", 5) != 0)
		return NULL;
	key = strchr(url + 5, '/');
	return (key != NULL) ? strpbrk(key + 1, "*?[") : NULL;
}

/*
 * Does a listed key name exactly the object the user wrote (#1785)? `*`, `?`
 * and `[` are legal in an S3 key, so a URL holding one may be an exact key, and
 * an object of that literal name is read rather than the pattern. The scheme is
 * compared without case, as pq_remote_glob_match does; the rest is compared
 * byte for byte, as S3 compares keys.
 */
static bool
pq_remote_key_is_literal(const char *url, const char *key)
{
	return pg_strncasecmp(url, key, 5) == 0 && strcmp(url + 5, key + 5) == 0;
}

/*
 * A local pattern is expanded by glob(3), which reads directories. To ask
 * whether glob(3) would return one path, without touching the filesystem,
 * path_glob_matches runs glob(3) itself over a tree in memory that holds only
 * that path (#1962). glob(3) then splits the pattern, unescapes it and calls
 * fnmatch with the reader's flags, so the answer is the reader's by
 * construction. Every name before the last is a directory; the last is a file,
 * or a directory when the path ends in '/'. A directory lists "." and "..", as
 * a real one does. The callbacks get no argument of their own, so the tree is
 * a static, set only while glob(3) runs. They neither allocate in a memory
 * context nor raise an error, so nothing jumps out of glob(3) and leaks its
 * memory. When any interrupt is pending they report every directory empty and
 * set pq_vcut, so a long walk stops soon. An answer from a walk cut short is
 * no answer: the caller then processes the interrupt and walks again. Most
 * interrupts raise no error, such as a request to log memory contexts, and a
 * false answer would let tier_partition overwrite a file a table reads (#1964
 * review).
 */
typedef struct PqVNode
{
	const char *name;			/* a component of the path; "" for the root */
	int			parent;			/* index of the parent; the root is its own */
	bool		isdir;
} PqVNode;

typedef struct PqVTree
{
	PqVNode    *nodes;
	int			n;
} PqVTree;

typedef struct PqVDir
{
	int			node;			/* the directory being listed */
	int			up;				/* stand-ins below node; 0 for node itself */
	int			next;			/* -2 for ".", -1 for "..", then a node index */
	int			depth;			/* the index of the name it is listed for */
	const char *stand;			/* a stand-in still to list, or NULL */
	struct dirent ent;
} PqVDir;

static const PqVTree *pq_vtree = NULL;
static bool pq_vcut = false;	/* a callback stopped for an interrupt */

/*
 * .* matches both . and .., so repeat('/.*', n) makes glob(3) walk 2^n paths,
 * and glibc keeps every path it returns in memory it mallocs, outside any
 * memory context (#1973). So the callbacks count the directory entries and
 * stats glob(3) asks for. Past PQ_GLOB_MAX_STEPS they set pq_vover and report
 * every directory empty, and the caller raises an error: no answer is given.
 * A pattern that does not fan out over . and .. takes a few steps per level,
 * so at most 128 levels stay far below the bound. Measured on PG18, a walk
 * stops at the bound after about 60 ms; repeat('/.*', 17) still answers, and
 * repeat('/.*', 18) is refused.
 */
#define PQ_GLOB_MAX_STEPS 1000000
static int	pq_vsteps = 0;
static bool pq_vover = false;	/* a callback stopped at PQ_GLOB_MAX_STEPS */

/*
 * A wildcard name, then a later name that matches "..", climbs out of
 * whatever directory the wildcard matched: /w/x/?/.?/a reads /w/x/a whenever
 * /w/x holds a directory of one letter (#1991). The tree holds no directory
 * a wildcard could match. So when the first walk finds no match, a second
 * walk runs in which each name of the pattern before the last one that can
 * match ".." is open. Any name glob(3) looks up there exists as a directory,
 * a stand-in, and a directory listed for a wildcard name there also lists one
 * stand-in that the wildcard matches. A stand-in has no node: a path below
 * one is its real ancestor plus a count of stand-ins, which ".." takes off one
 * by one. Names are counted as glob(3) builds its paths, one for each name of
 * the pattern, without empty names. The second walk only adds matches.
 *
 * Each . and .. and stand-in multiplies that walk, so it lists an entry the
 * name matches only once for each place it leads to: glob(3) expands every
 * path of one name before it lists any directory for the next, so a second
 * path to the same place would only repeat the first. The first walk lists
 * every entry, as before, so its bounds are unchanged.
 */
#define PQ_VSTAND 3				/* candidate names for each stand-in */
#define PQ_VSEEN 65536			/* places a second walk remembers */

typedef struct PqVOpen
{
	int			open;			/* names before this index are open */
	int			nnames;
	char	  **names;			/* the names of the pattern */
	char	  **stand;			/* PQ_VSTAND candidates for each open name */
	bool		reldot;			/* "." lists the first name of the pattern */
	uint64	   *seen;			/* places reached, PQ_VSEEN slots, 0 if free */
	int			nseen;
} PqVOpen;

static PqVOpen *pq_vo = NULL;	/* set during a second walk only */

/* count one step of the walk -> false once the walk must stop */
static bool
pq_vstep(void)
{
	if (++pq_vsteps > PQ_GLOB_MAX_STEPS)
		pq_vover = true;
	if (pq_vover)
		return false;
	if (pq_vtree == NULL || InterruptPending)
	{
		pq_vcut = true;
		return false;
	}
	return true;
}

/* the child of `dir` called name[0..len), or -1 */
static int
pq_vchild(const PqVTree *t, int dir, const char *name, size_t len)
{
	int			i;

	for (i = 1; i < t->n; i++)
		if (t->nodes[i].parent == dir && strlen(t->nodes[i].name) == len &&
			memcmp(t->nodes[i].name, name, len) == 0)
			return i;
	return -1;
}

/*
 * The node a path names, resolving "." and ".." as the kernel does; a path
 * with or without a leading '/' starts at the root. *up is set to the number
 * of stand-ins below that node the path ends in (PqVOpen). -> -1 with errno
 * set.
 */
static int
pq_vresolve(const char *p, int *up)
{
	const PqVTree *t = pq_vtree;
	int			cur = 0;
	int			depth = 0;		/* the names before this one */
	int			next;

	*up = 0;
	if (!pq_vstep())
	{
		errno = EINTR;
		return -1;
	}
	while (*p != '\0')
	{
		const char *e = strchrnul(p, '/');
		size_t		len = e - p;

		if (len == 0 || (len == 1 && p[0] == '.'))
			;
		else if (*up == 0 && !t->nodes[cur].isdir)
		{
			errno = ENOTDIR;
			return -1;
		}
		else if (len == 2 && p[0] == '.' && p[1] == '.')
		{
			if (*up > 0)
				(*up)--;
			else
				cur = t->nodes[cur].parent;
		}
		else if (*up == 0 && (next = pq_vchild(t, cur, p, len)) >= 0)
			cur = next;
		else if (pq_vo != NULL && depth < pq_vo->open)
			(*up)++;
		else
		{
			errno = ENOENT;
			return -1;
		}
		depth += (len > 0) ? 1 : 0;
		p = (*e == '/') ? e + 1 : e;
	}
	return cur;
}

static void *
pq_vopendir(const char *path)
{
	int			up;
	int			node = pq_vresolve(path, &up);
	PqVDir	   *d;
	int			depth = 0;
	const char *p;

	if (node < 0)
		return NULL;
	if (up == 0 && !pq_vtree->nodes[node].isdir)
	{
		errno = ENOTDIR;
		return NULL;
	}
	d = malloc(sizeof(PqVDir));
	if (d == NULL)
		return NULL;
	d->node = node;
	d->up = up;
	d->next = -2;
	d->stand = NULL;
	/* the index of the name this listing is for */
	for (p = path; *p != '\0'; p++)
		depth += (*p != '/' && (p == path || p[-1] == '/')) ? 1 : 0;
	if (pq_vo != NULL && pq_vo->reldot && strcmp(path, ".") == 0)
		depth = 0;
	d->depth = depth;
	if (pq_vo != NULL && depth < pq_vo->open)
	{
		int			k;

		/* a candidate no real entry of the directory already has */
		for (k = 0; k < PQ_VSTAND && d->stand == NULL; k++)
		{
			const char *c = pq_vo->stand[depth * PQ_VSTAND + k];

			if (c != NULL && (up > 0 || pq_vchild(pq_vtree, node, c, strlen(c)) < 0))
				d->stand = c;
		}
	}
	return d;
}

/*
 * Has a second walk already listed an entry, for the name at `depth`, that
 * leads to node `node` with `up` stand-ins below it? Records it if not. Once
 * the table is full, nothing more is recorded and every entry is listed.
 */
static bool
pq_vrepeat(int depth, int node, int up)
{
	uint64		key = (UINT64CONST(1) << 63) | ((uint64) depth << 42) |
		((uint64) up << 21) | (uint64) node;
	uint32		i = (uint32) ((key * UINT64CONST(0x9E3779B97F4A7C15)) >> 48);

	while (pq_vo->seen[i] != 0)
	{
		if (pq_vo->seen[i] == key)
			return true;
		i = (i + 1) % PQ_VSEEN;
	}
	if (pq_vo->nseen < PQ_VSEEN / 4 * 3)
	{
		pq_vo->seen[i] = key;
		pq_vo->nseen++;
	}
	return false;
}

static struct dirent *
pq_vreaddir(void *dirp)
{
	PqVDir	   *d = (PqVDir *) dirp;
	const PqVTree *t = pq_vtree;
	const char *name;
	int			node;
	int			to;				/* the node the entry leads to */
	int			toup;			/* and the stand-ins below it */

	for (;;)
	{
		if (!pq_vstep())
			return NULL;
		if (d->next == -2 || d->next == -1)
		{
			name = (d->next == -2) ? "." : "..";
			to = (d->next == -2 || d->up > 0) ? d->node : t->nodes[d->node].parent;
			toup = (d->next == -2) ? d->up : Max(d->up - 1, 0);
			node = (d->up > 0) ? -1 : to;	/* -1: a stand-in, or above one */
			d->next++;
			if (d->next == 0)
				d->next = 1;
		}
		else
		{
			while (d->up == 0 && d->next < t->n && t->nodes[d->next].parent != d->node)
				d->next++;
			if (d->up == 0 && d->next < t->n)
			{
				node = to = d->next++;
				toup = 0;
				name = t->nodes[node].name;
			}
			else if (d->stand != NULL)
			{
				node = -1;
				to = d->node;
				toup = d->up + 1;
				name = d->stand;
				d->stand = NULL;
			}
			else
				return NULL;
		}
		if (pq_vo == NULL || d->depth >= pq_vo->nnames ||
			fnmatch(pq_vo->names[d->depth], name, FNM_PERIOD) != 0 ||
			!pq_vrepeat(d->depth + 1, to, toup))
			break;
	}
	memset(&d->ent, 0, sizeof(d->ent));
	d->ent.d_ino = (node >= 0) ? node + 1 : t->n + 1;
	d->ent.d_type = (node < 0 || t->nodes[node].isdir) ? DT_DIR : DT_REG;
	strlcpy(d->ent.d_name, name, sizeof(d->ent.d_name));
	return &d->ent;
}

static void
pq_vclosedir(void *dirp)
{
	free(dirp);
}

static int
pq_vstat(const char *path, struct stat *st)
{
	int			up;
	int			node = pq_vresolve(path, &up);

	if (node < 0)
		return -1;
	memset(st, 0, sizeof(*st));
	st->st_ino = (up > 0) ? pq_vtree->n + up : node + 1;
	st->st_nlink = 1;
	st->st_mode = (up > 0 || pq_vtree->nodes[node].isdir) ? (S_IFDIR | 0755) : (S_IFREG | 0644);
	return 0;
}

/*
 * glibc glob(3) splits a pattern at its last '/' and, when the part before it
 * holds *, ? or [, calls itself on that part. So it calls itself once for
 * every '/' after the first *, ? or [, a '/' between literal names too, and
 * each call keeps a copy of the pattern on the stack. glibc fnmatch calls
 * itself for each * of an s3:// key. Measured with glibc 2.43, 128 levels in
 * a pattern of 4095 bytes use 0.7 MB of stack, and 2046 levels overflow an
 * 8 MB stack (#1964 review). PQ_GLOB_MAX_LEVELS bounds both.
 */
#define PQ_GLOB_MAX_LEVELS 128

/*
 * Refuse, with an error, a pattern of PATH_MAX bytes or more, or one whose
 * `levels` (counted by the caller) pass PQ_GLOB_MAX_LEVELS, before glibc
 * matches it. `what` names the level in the detail.
 */
static void
pq_glob_bound(const char *pattern, int levels, const char *what)
{
	if (strlen(pattern) >= PATH_MAX)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("glob pattern is too long to match: %zu bytes",
						strlen(pattern)),
				 errdetail("A glob pattern must be shorter than %d bytes.",
						   PATH_MAX)));
	if (levels > PQ_GLOB_MAX_LEVELS)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("glob pattern has too many levels to match: %d", levels),
				 errdetail("A glob pattern may have at most %d %s.",
						   PQ_GLOB_MAX_LEVELS, what)));
}

/*
 * Bound a local pattern before glob(3) runs: every '/' after the first *, ?
 * or [ is a call of glob(3) to itself. The reader and path_glob_matches both
 * call this (#1968): the reader on the folded form it globs
 * (pq_local_glob_fold), path_glob_matches on the pattern it is given.
 */
static void
pq_local_glob_bound(const char *pattern)
{
	int			levels = 0;
	const char *c;

	for (c = strpbrk(pattern, "*?["); c != NULL && *c != '\0'; c++)
		levels += (*c == '/') ? 1 : 0;
	pq_glob_bound(pattern, levels, "levels after the first *, ? or [");
}

/*
 * Is `s` empty or made only of '/' and "\/"? (pq_local_glob_fold)
 */
static bool
pq_only_seps(const char *s)
{
	while (*s != '\0')
	{
		if (s[0] == '/')
			s++;
		else if (s[0] == '\\' && s[1] == '/')
			s += 2;
		else
			return false;
	}
	return true;
}

/*
 * The folded form of a local pattern, which the reader bounds and globs: each
 * run of '/' becomes one '/', and a '.' name with a '/' after it is dropped.
 * open(2) and glob(3) read both spellings as the same file, so the files read
 * do not change, but the folded form can have far fewer levels: #1978's
 * tier_partition check reads a table on '<dir>/s[p]' || repeat('/.', 200) ||
 * '/a.parquet'. A '.' at the end is kept, as it makes the pattern match only
 * directories. So is a '.' that only '/' or "\/" follow: glob(3) matches a
 * pattern that ends in '/' against a file, so 'f/./' would read the file 'f'
 * once folded to 'f/' (#1977 review). A name followed by '..' is kept, as a
 * symbolic link before the '..' leads the kernel somewhere else. A '/' after
 * a backslash is not folded.
 * Unlike pq_local_path_fold, keeps x/..: a symlink x changes what is opened.
 */
static char *
pq_local_glob_fold(const char *pattern)
{
	char	   *out = palloc(strlen(pattern) + 1);
	char	   *o = out;
	const char *c = pattern;

	while (*c != '\0')
	{
		bool		escaped = (o > out && o[-1] == '\\');

		*o++ = *c;
		if (*c++ != '/' || escaped)
			continue;
		for (;;)
		{
			if (c[0] == '/')
				c++;
			else if (c[0] == '.' && c[1] == '/' && !pq_only_seps(c + 1))
				c += 2;
			else
				break;
		}
	}
	*o = '\0';
	return out;
}

/*
 * Bound an s3:// pattern before fnmatch runs: fnmatch calls itself for each *,
 * so they are bounded as glob(3)'s levels. The reader and path_glob_matches
 * both call this (#1972).
 */
static void
pq_remote_glob_bound(const char *pattern)
{
	int			stars = 0;
	const char *c;

	for (c = pattern; *c != '\0'; c++)
		stars += (*c == '*') ? 1 : 0;
	pq_glob_bound(pattern, stars, "* in an s3:// key");
}

/*
 * Write to `out`, which holds strlen(path) + 3 bytes, the lexical form of a
 * local path, as tier_partition's SQL folds it (#1965, #1978): a run of '/'
 * is one, a "." name is dropped, and a name is dropped with the ".." after
 * it. A ".." at the root stays at the root; one that starts a relative path
 * is kept. A trailing '/' is kept, an empty result is ".", and "" stays "".
 * A symbolic link is not resolved, so a ".." can fold to a path the kernel
 * would not reach; path_glob_matches only adds matches with this form
 * (#1982). It neither allocates nor raises an error.
 * Unlike pq_local_glob_fold, drops x/..: here over-refusing is the safe side.
 */
static void
pq_local_path_fold(const char *path, char *out)
{
	size_t		base = (path[0] == '/') ? 1 : 0;
	size_t		o = base;
	int			names = 0;		/* names in out */
	int			ups = 0;		/* of them, the leading ".." of a relative path */
	const char *p = path;

	if (path[0] == '\0')
	{
		out[0] = '\0';
		return;
	}
	if (base)
		out[0] = '/';
	while (*p != '\0')
	{
		const char *e = strchrnul(p, '/');
		size_t		n = e - p;
		bool		dotdot = (n == 2 && p[0] == '.' && p[1] == '.');

		if (n == 0 || (n == 1 && p[0] == '.'))
			;
		else if (dotdot && names > ups)
		{
			/* drop the last name, and the '/' before it */
			while (o > base && out[o - 1] != '/')
				o--;
			if (o > base)
				o--;
			names--;
		}
		else if (dotdot && base)
			;
		else
		{
			if (dotdot)
				ups++;
			if (o > base)
				out[o++] = '/';
			memcpy(out + o, p, n);
			o += n;
			names++;
		}
		p = (*e == '/') ? e + 1 : e;
	}
	if (o == 0)
		out[o++] = '.';
	if (p[-1] == '/' && out[o - 1] != '/')
		out[o++] = '/';
	out[o] = '\0';
}

/*
 * Add to the tree, as directories, the names a local pattern spells before
 * the name that holds its first *, ?, [ or backslash. glob(3) opens them as
 * written, and the tree holds only the path, so without them a glob that goes
 * down one and back up through a name that matches "..", such as
 * /w/sub/.?/a for /w/a, could not reach the path. Each is taken to exist,
 * which only adds matches (#1982). The array holds a node for every byte of
 * the pattern.
 */
static void
pq_vtree_seed(PqVTree *t, const char *pattern)
{
	const char *meta = strpbrk(pattern, "*?[\\");
	char	   *copy;
	char	   *end;
	char	   *p;
	int			cur = 0;

	if (meta == NULL)
		return;
	copy = pnstrdup(pattern, meta - pattern);
	end = strrchr(copy, '/');
	if (end == NULL)
		return;
	*end = '\0';
	for (p = copy; *p != '\0';)
	{
		char	   *e = strchrnul(p, '/');
		size_t		len = e - p;
		bool		last = (*e == '\0');

		*e = '\0';
		if (len >= sizeof(((struct dirent *) NULL)->d_name))
			return;
		if (len == 2 && p[0] == '.' && p[1] == '.')
			cur = t->nodes[cur].parent;
		else if (len > 0 && !(len == 1 && p[0] == '.'))
		{
			int			next = pq_vchild(t, cur, p, len);

			if (next < 0)
			{
				next = t->n++;
				t->nodes[next].name = p;
				t->nodes[next].parent = cur;
			}
			t->nodes[next].isdir = true;
			cur = next;
		}
		if (last)
			break;
		p = e + 1;
	}
}

/*
 * The end of the bracket expression that starts at `p`, just past its ']', or
 * NULL when it has none and glob(3) reads the '[' as itself.
 */
static const char *
pq_bracket_end(const char *p)
{
	const char *c = p + 1;

	if (*c == '!' || *c == '^')
		c++;
	if (*c == ']')
		c++;
	while (*c != '\0' && *c != ']')
	{
		if (c[0] == '[' && (c[1] == ':' || c[1] == '=' || c[1] == '.'))
		{
			const char *e = c + 2;

			while (*e != '\0' && !(e[0] == c[1] && e[1] == ']'))
				e++;
			if (*e == '\0')
				return NULL;
			c = e + 2;
		}
		else if (c[0] == '\\' && c[1] != '\0')
			c += 2;
		else
			c++;
	}
	return (*c == ']') ? c + 1 : NULL;
}

/*
 * Write to `out`, which holds strlen(name) + 1 bytes, the k-th name that the
 * glob name `name` matches as glob(3) matches it, with FNM_PERIOD: a * or a ?
 * stands for the k-th letter, and a bracket for the k-th byte it matches, or
 * its last. -> false when no such name is found, or it is "." or "..".
 */
static bool
pq_vstand_name(const char *name, int k, char *out)
{
	size_t		o = 0;
	const char *c = name;

	while (*c != '\0')
	{
		const char *end = (*c == '[') ? pq_bracket_end(c) : NULL;

		if (c[0] == '\\' && c[1] != '\0')
		{
			out[o++] = c[1];
			c += 2;
		}
		else if (*c == '*' || *c == '?')
		{
			out[o++] = "abc"[k];
			c++;
		}
		else if (end != NULL)
		{
			char	   *br = pnstrdup(c, end - c);
			char		one[2] = {0, 0};
			int			b;
			int			seen = 0;

			for (b = 1; b < 256; b++)
			{
				one[0] = (char) b;
				if (b == '/' || (o == 0 && b == '.') || fnmatch(br, one, 0) != 0)
					continue;
				if (seen == 0 || seen <= k)
					out[o] = (char) b;
				if (++seen > k)
					break;
			}
			pfree(br);
			if (seen == 0)
				return false;
			o++;
			c = end;
		}
		else
			out[o++] = *c++;
	}
	out[o] = '\0';
	return o > 0 && strcmp(out, ".") != 0 && strcmp(out, "..") != 0 &&
		o < sizeof(((struct dirent *) NULL)->d_name) &&
		fnmatch(name, out, FNM_PERIOD) == 0;
}

/*
 * The second walk of a pattern (PqVOpen), or NULL when it needs none: its
 * names before the last one that can match "..", as fnmatch with FNM_PERIOD
 * reads it, and that comes after a name holding *, ? or [, are open. Sets
 * *closed when a wildcard name it opens has no stand-in: the caller then
 * answers true.
 */
static PqVOpen *
pq_vopen_names(const char *pattern, bool *closed)
{
	char	   *copy = pstrdup(pattern);
	PqVOpen    *vo = palloc0(sizeof(PqVOpen));
	bool		wild = false;
	char	   *p;
	int			i;
	int			k;

	*closed = false;
	vo->names = palloc(sizeof(char *) * (strlen(pattern) + 1));
	for (p = strtok(copy, "/"); p != NULL; p = strtok(NULL, "/"))
		vo->names[vo->nnames++] = p;
	for (i = 0; i < vo->nnames; i++)
	{
		if (wild && fnmatch(vo->names[i], "..", FNM_PERIOD) == 0)
			vo->open = i;
		if (strpbrk(vo->names[i], "*?[") != NULL)
			wild = true;
	}
	if (vo->open == 0)
		return NULL;
	/* glob(3) lists "." for the first name of a relative pattern */
	vo->reldot = (pattern[0] != '/' && strpbrk(vo->names[0], "*?[") != NULL);
	vo->stand = palloc0(sizeof(char *) * vo->open * PQ_VSTAND);
	for (i = 0; i < vo->open; i++)
	{
		bool		any = false;

		if (strpbrk(vo->names[i], "*?[") == NULL)
			continue;
		for (k = 0; k < PQ_VSTAND; k++)
		{
			char	   *c = palloc(strlen(vo->names[i]) + 1);

			if (pq_vstand_name(vo->names[i], k, c))
			{
				vo->stand[i * PQ_VSTAND + k] = c;
				any = true;
			}
		}
		if (!any)
			*closed = true;
	}
	vo->seen = palloc(sizeof(uint64) * PQ_VSEEN);
	return vo;
}

/*
 * One walk of glob(3) over the tree; a second walk when `vo` is not NULL
 * (PqVOpen) -> does a path it returns match `path` (want is its lexical
 * form)? Past PQ_GLOB_MAX_STEPS the first walk raises an error, and a second
 * walk sets *over and answers false.
 */
static bool
pq_vwalk(const char *pattern, const char *path, const char *want,
		 PqVTree *tree, PqVOpen *vo, bool *over)
{
	glob_t		g;
	int			rc;
	int			attempt;
	bool		found = false;
	size_t		i;

	*over = false;
	for (attempt = 1;; attempt++)
	{
		memset(&g, 0, sizeof(g));
		g.gl_opendir = pq_vopendir;
		g.gl_readdir = pq_vreaddir;
		g.gl_closedir = pq_vclosedir;
		g.gl_stat = pq_vstat;
		g.gl_lstat = pq_vstat;
		pq_vcut = false;
		pq_vover = false;
		pq_vsteps = 0;
		if (vo != NULL)
		{
			memset(vo->seen, 0, sizeof(uint64) * PQ_VSEEN);
			vo->nseen = 0;
		}
		pq_vtree = tree;
		pq_vo = vo;
		rc = glob(pattern, GLOB_NOSORT | GLOB_ALTDIRFUNC, NULL, &g);
		pq_vtree = NULL;
		pq_vo = NULL;
		if (!pq_vover && !pq_vcut && (rc == 0 || rc == GLOB_NOMATCH))
			break;
		globfree(&g);
		if (pq_vover && vo != NULL)
		{
			*over = true;
			return false;
		}
		if (pq_vover)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("glob pattern walks too many paths to match: more than %d steps",
							PQ_GLOB_MAX_STEPS),
					 errdetail("A name such as .* matches both . and .., so each level of it doubles the walk.")));
		if (!pq_vcut)
			ereport(ERROR,
					(errcode(rc == GLOB_NOSPACE ? ERRCODE_OUT_OF_MEMORY : ERRCODE_INTERNAL_ERROR),
					 errmsg("could not match glob \"%s\" against path \"%s\": glob(3) returned %d",
							pattern, path, rc)));
		/* a cancel raises its error here; any other interrupt is processed */
		CHECK_FOR_INTERRUPTS();
		/* an interrupt that cannot be processed now cuts every walk short */
		if (attempt >= 100)
			ereport(ERROR,
					(errcode(ERRCODE_QUERY_CANCELED),
					 errmsg("could not match glob \"%s\" against path \"%s\": interrupted %d times",
							pattern, path, attempt)));
	}
	if (rc == 0)
	{
		/*
		 * glob(3) returns a name a glob reached through "." or ".." as it
		 * built it, such as /w/x/../a for /w/x/.?/a. Each is compared as
		 * returned, then in its lexical form with the target's (#1982). The
		 * buffer is malloc'd, so an error cannot leave glob(3)'s memory
		 * behind.
		 */
		size_t		longest = 0;
		char	   *got;

		for (i = 0; i < g.gl_pathc; i++)
			longest = Max(longest, strlen(g.gl_pathv[i]));
		got = malloc(longest + 3);
		if (got == NULL)
		{
			globfree(&g);
			ereport(ERROR,
					(errcode(ERRCODE_OUT_OF_MEMORY),
					 errmsg("out of memory")));
		}
		for (i = 0; i < g.gl_pathc && !found; i++)
		{
			found = (strcmp(g.gl_pathv[i], path) == 0);
			if (!found)
			{
				pq_local_path_fold(g.gl_pathv[i], got);
				found = (strcmp(got, want) == 0);
			}
		}
		free(got);
	}
	globfree(&g);
	return found;
}

/*
 * Would glob(pattern, GLOB_NOSORT) return exactly `path` if `path` existed,
 * for a pattern and a path that are absolute, or a path that is ""
 * (pq_local_glob_match)? A path with a name longer than a directory entry
 * holds cannot be opened, so it matches nothing. pq_local_glob_match refuses
 * a path of PATH_MAX bytes or more in the same way, and raises an error for
 * a pattern of PATH_MAX bytes or more, or with more than PQ_GLOB_MAX_LEVELS
 * slashes after its first *, ? or [, before glob(3) runs, as no answer can
 * be given safely. So does a walk of more than PQ_GLOB_MAX_STEPS
 * steps (#1973). It never answers false for a walk an interrupt cut short,
 * nor for a glob(3) error: it processes the interrupt and walks again, or
 * raises an error. A path glob(3) returns matches when it is `path` as
 * spelled, or when the two have the same lexical form (#1982). When the
 * first walk finds none, and a wildcard name comes before a name that can
 * match "..", a second walk with stand-ins for the directories the wildcard
 * could match decides (PqVOpen, #1991). It answers true when that walk
 * passes PQ_GLOB_MAX_STEPS, or a stand-in cannot be named.
 */
static bool
pq_local_glob_walk(const char *pattern, const char *path)
{
	char	   *copy;
	PqVTree		tree;
	int			cur = 0;
	char	   *p;
	bool		found;
	bool		over;
	bool		closed;
	PqVOpen    *vo;
	char	   *want;

	copy = pstrdup(path);
	p = copy;
	tree.nodes = palloc(sizeof(PqVNode) * (strlen(path) + strlen(pattern) + 2));
	tree.nodes[0].name = "";
	tree.nodes[0].parent = 0;
	tree.nodes[0].isdir = true;
	tree.n = 1;
	while (*p != '\0')
	{
		char	   *e = strchrnul(p, '/');
		size_t		len = e - p;
		bool		last = (*e == '\0');
		int			next;

		CHECK_FOR_INTERRUPTS();
		*e = '\0';
		if (len >= sizeof(((struct dirent *) NULL)->d_name))
			return false;
		if (len > 0)
		{
			/* anything below a name makes it a directory */
			tree.nodes[cur].isdir = true;
			if (len == 1 && p[0] == '.')
				next = cur;
			else if (len == 2 && p[0] == '.' && p[1] == '.')
				next = tree.nodes[cur].parent;
			else
			{
				next = pq_vchild(&tree, cur, p, len);
				if (next < 0)
				{
					next = tree.n++;
					tree.nodes[next].name = p;
					tree.nodes[next].parent = cur;
					tree.nodes[next].isdir = false;
				}
			}
			cur = next;
		}
		if (last)
			break;
		p = e + 1;
	}
	if (path[0] != '\0' && path[strlen(path) - 1] == '/')
		tree.nodes[cur].isdir = true;
	pq_vtree_seed(&tree, pattern);
	want = palloc(strlen(path) + 3);
	pq_local_path_fold(path, want);

	found = pq_vwalk(pattern, path, want, &tree, NULL, &over);
	if (!found && (vo = pq_vopen_names(pattern, &closed)) != NULL)
	{
		found = closed || pq_vwalk(pattern, path, want, &tree, vo, &over);
		/* a walk too long to finish is taken to match: refuse more, not less */
		found = found || over;
	}
	return found;
}

/*
 * A relative pattern or path names a path under the backend's working
 * directory, the data directory: the reader's glob(3), export_parquet's open
 * and the reader's open all start there. The tree roots every path at '/', so
 * a relative one is first resolved against DataDir, the name of that
 * directory (#2001). Otherwise a ".." above the pattern's first name would
 * have nowhere to go: ../d?ta/a.parquet would never reach a.parquet in a data
 * directory called data.
 * "" is left as it is: it names no file. -> a palloc'd copy, or `p` itself
 * when it is absolute or "".
 */
static const char *
pq_local_resolve(const char *p)
{
	if (p[0] == '/' || p[0] == '\0')
		return p;
	return psprintf("%s/%s", DataDir, p);
}

/*
 * Would glob(pattern, GLOB_NOSORT), the reader's call, return exactly `path`
 * if `path` existed? The bounds apply to the pattern and the path as given,
 * then each is resolved (pq_local_resolve) and pq_local_glob_walk answers.
 * A relative path resolved so is DataDir's spelling of the file, as an
 * absolute path under it would be. A relative pattern is read as glob(3)
 * reads it from the working directory only when DataDir names that directory
 * plainly, so the answer is true, matching every path, when it does not:
 * when DataDir holds *, ?, [ or a backslash, which a pattern reads as glob
 * syntax, or when it is not the working directory as getcwd(3) spells it (a
 * symbolic link in it, say), as ".." from the working directory then leads
 * somewhere DataDir/.. does not.
 */
static bool
pq_local_glob_match(const char *pattern, const char *path)
{
	char		cwd[MAXPGPATH];

	pq_local_glob_bound(pattern);
	if (strlen(path) >= PATH_MAX)
		return false;
	if (pattern[0] != '/' &&
		(strpbrk(DataDir, "*?[\\") != NULL ||
		 getcwd(cwd, sizeof(cwd)) == NULL || strcmp(cwd, DataDir) != 0))
		return true;
	return pq_local_glob_walk(pq_local_resolve(pattern), pq_local_resolve(path));
}

/*
 * pgcolumnar.path_glob_matches(pattern text, path text) -> would a foreign
 * table whose path is `pattern` expand it, as a glob, to `path`? An s3:// key
 * is matched by pq_remote_glob_match, the reader's own matcher; a local
 * pattern by glob(3), over the path alone (pq_local_glob_match). A pattern the
 * reader does not read as a glob matches nothing: a local path without *, ?
 * or [, an s3:// URL with none in its key, and any other remote URL. So does a
 * local pattern against a remote path. s3a:// and s3n:// read as s3://
 * (#1930). It reads no file and no object, so it needs no privilege (#1957).
 */
Datum
pgcolumnar_path_glob_matches(PG_FUNCTION_ARGS)
{
	const char *pattern = PgColumnarS3Alias(text_to_cstring(PG_GETARG_TEXT_PP(0)));
	const char *path = PgColumnarS3Alias(text_to_cstring(PG_GETARG_TEXT_PP(1)));

	if (PgColumnarPathIsRemote(pattern))
	{
		if (pq_remote_glob_start(pattern) == NULL || !PgColumnarPathIsRemote(path))
			PG_RETURN_BOOL(false);
		pq_remote_glob_bound(pattern);
		PG_RETURN_BOOL(pq_remote_glob_match(pattern, path));
	}
	PG_RETURN_BOOL(!PgColumnarPathIsRemote(path) && pq_has_glob_meta(pattern) &&
				   pq_local_glob_match(pattern, path));
}

/*
 * Refuse a bracketed (IPv6 literal) authority by name (#1785). The object-store
 * module parses hosts without IPv6 literal support, and before this check a
 * bracket in the host read as a glob character class and failed as a listing.
 */
static void
pq_remote_refuse_ipv6(const char *url)
{
	const char *sep = strstr(url, "://");
	const char *auth = (sep != NULL) ? sep + 3 : url;
	size_t		alen = strcspn(auth, "/");

	if (memchr(auth, '[', alen) != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar: IPv6 literal hosts are not supported: \"%s\"", url),
				 errhint("Name the endpoint by a host name or an IPv4 address.")));
}

/*
 * Whether a path produced by a directory listing or a glob expansion should be
 * handed to the reader.
 *
 * The test is not "is this a regular file" but "do we know what it is". A path we
 * cannot stat is kept, so the reader's open reports it by name with errno
 * (a dangling symlink, a parent that denies search, a symlink loop); dropping it
 * here would turn those into a query that succeeds with fewer rows, which is the
 * one failure a read surface must not produce.
 *
 * A directory is skipped: a foo.parquet directory is a normal thing to find in a
 * Hive-style tree, and before this it reached the parser as "not a Parquet file".
 * Any other non-regular entry is skipped too, and that exclusion is not
 * cosmetic: AllocateFile() on a FIFO blocks in open(2) until a writer appears,
 * and because the signal handlers are installed with SA_RESTART the open resumes
 * rather than failing with EINTR, so a query cancel does not reliably get the
 * backend back.
 */
static bool
pq_path_is_candidate(const char *path)
{
	struct stat st;

	if (stat(path, &st) != 0)
		return true;			/* unknown: let the caller's open report it */
	return S_ISREG(st.st_mode);
}

/*
 * The deepest directory nesting a resolved path may have. A bound is needed
 * because the walk below recurses, and a tree can be arbitrarily deep; erroring
 * is better than truncating, which would silently read fewer rows.
 */
#define PQ_MAX_WALK_DEPTH 32

/*
 * Collect the *.parquet files at or below `path`, descending into subdirectories.
 *
 * Symlinked directories are deliberately not followed. A symlink to an ancestor
 * makes the walk infinite, and detecting that properly means carrying the set of
 * visited (st_dev, st_ino) pairs down the recursion. Refusing to descend through
 * a directory symlink is a rule a user can predict, and it costs only the case of
 * a tree stitched together from links. A symlink to a FILE is still followed, as
 * before, so the common "link one file into a directory" layout keeps working.
 *
 * Each directory is closed before recursing into its children, so open
 * descriptors do not grow with depth.
 */
static void
pq_walk_dir(const char *path, int depth, List **files, int *skipped)
{
	DIR		   *dir;
	struct dirent *de;
	List	   *subdirs = NIL;
	ListCell   *lc;

	if (depth > PQ_MAX_WALK_DEPTH)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("directory tree under \"%s\" is nested deeper than %d levels",
						path, PQ_MAX_WALK_DEPTH)));

	dir = AllocateDir(path);
	if (dir == NULL)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not open directory \"%s\": %m", path)));

	while ((de = ReadDir(dir, path)) != NULL)
	{
		char	   *full;
		struct stat st;
		struct stat lst;

		if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0)
			continue;

		/*
		 * Skip names beginning with '_' or '.', the convention every engine in
		 * this ecosystem writes and reads: a Spark or Hive output directory
		 * carries _SUCCESS and a _temporary tree of in-progress task output, and
		 * reading that tree means reading files another writer is still producing.
		 * Hidden dotfiles are skipped for the same reason. This applies to
		 * directories and files alike, and only to a walk: a path named
		 * explicitly is still read.
		 */
		if (de->d_name[0] == '_' || de->d_name[0] == '.')
			continue;

		full = psprintf("%s/%s", path, de->d_name);

		/* a directory reached through a symlink: not followed, see above */
		if (lstat(full, &lst) == 0 && S_ISLNK(lst.st_mode) &&
			stat(full, &st) == 0 && S_ISDIR(st.st_mode))
		{
			pfree(full);
			continue;
		}
		if (stat(full, &st) == 0 && S_ISDIR(st.st_mode))
		{
			subdirs = lappend(subdirs, full);
			continue;
		}
		/* a plain entry: only *.parquet names are candidates */
		if (!pq_has_parquet_ext(de->d_name))
		{
			pfree(full);
			continue;
		}
		if (pq_path_is_candidate(full))
			*files = lappend(*files, full);
		else
		{
			(*skipped)++;
			pfree(full);
		}
	}
	FreeDir(dir);

	foreach(lc, subdirs)
		pq_walk_dir((char *) lfirst(lc), depth + 1, files, skipped);
}

/*
 * The reader expands a local pattern with glob(3) on the real filesystem
 * (#1984). Each real directory lists . and .., and .* matches both, so each
 * level of .* multiplies the walk, and glob(3) keeps what it finds in
 * memory it mallocs outside any memory context. glob(3) does not check for
 * interrupts either. So the reader passes it callbacks that wrap opendir,
 * readdir, stat and lstat and count each call as a step of the walk, under the
 * bound of path_glob_matches (PQ_GLOB_MAX_STEPS, #1973). Like that walk's
 * callbacks, they neither allocate in a memory context nor raise an error, so
 * nothing jumps out of glob(3) and leaks its memory. Past the bound they set
 * pq_rover; when an interrupt that raises an error is pending they set
 * pq_rcut. From then on they report every directory empty and every path
 * missing, so glob(3) returns soon. The caller then frees what glob(3) found and raises the error or
 * processes the interrupt: it never reads a list from a walk that stopped.
 * closedir is not a step, so every directory opened is closed.
 */
static int	pq_rsteps = 0;
static bool pq_rover = false;	/* a callback stopped at PQ_GLOB_MAX_STEPS */
static bool pq_rcut = false;	/* a callback stopped for an interrupt */

/*
 * -> true when an interrupt is pending that raises an error once processed: a
 * cancel, a statement_timeout or lock_timeout (both arrive as a cancel), a
 * termination, or a transaction_timeout. Other interrupts, such as
 * client_connection_check_interval, raise no error and recur. A walk cut for
 * one of them would be cut again on every attempt, so the walk leaves them
 * pending, and the first CHECK_FOR_INTERRUPTS after glob(3) processes them.
 */
static bool
pq_rerror_pending(void)
{
	if (!InterruptPending)
		return false;
	if (QueryCancelPending || ProcDiePending)
		return true;
#if PG_VERSION_NUM >= 170000
	if (TransactionTimeoutPending)
		return true;
#endif
	return false;
}

/* count one step of the reader's walk -> false once the walk must stop */
static bool
pq_rstep(void)
{
	if (pq_rover || pq_rcut)
		return false;
	if (++pq_rsteps > PQ_GLOB_MAX_STEPS)
	{
		pq_rover = true;
		return false;
	}
	if (pq_rerror_pending())
	{
		pq_rcut = true;
		return false;
	}
	return true;
}

static void *
pq_ropendir(const char *path)
{
	if (!pq_rstep())
	{
		errno = EINTR;
		return NULL;
	}
	return opendir(path);
}

static struct dirent *
pq_rreaddir(void *dirp)
{
	if (!pq_rstep())
		return NULL;
	return readdir((DIR *) dirp);
}

static void
pq_rclosedir(void *dirp)
{
	closedir((DIR *) dirp);
}

static int
pq_rstat(const char *path, struct stat *st)
{
	if (!pq_rstep())
	{
		errno = EINTR;
		return -1;
	}
	return stat(path, st);
}

static int
pq_rlstat(const char *path, struct stat *st)
{
	if (!pq_rstep())
	{
		errno = EINTR;
		return -1;
	}
	return lstat(path, st);
}

/*
 * glob(pattern, GLOB_NOSORT) on the real filesystem, bounded at
 * PQ_GLOB_MAX_STEPS steps with error 54000 (#1984). A walk an interrupt cut
 * short is never returned: the interrupt is processed, which raises the
 * error of a cancel or a statement_timeout. If it raises none, as when
 * interrupts are held off, the reader walks again, and after 100 cut walks
 * it fails with 57014. -> glob(3)'s return code, with `g` to be freed by the
 * caller.
 */
static int
pq_local_glob(const char *pattern, glob_t *g)
{
	int			rc;
	int			attempt;

	for (attempt = 1;; attempt++)
	{
		memset(g, 0, sizeof(*g));
		g->gl_opendir = pq_ropendir;
		g->gl_readdir = pq_rreaddir;
		g->gl_closedir = pq_rclosedir;
		g->gl_stat = pq_rstat;
		g->gl_lstat = pq_rlstat;
		pq_rsteps = 0;
		pq_rover = false;
		pq_rcut = false;
		rc = glob(pattern, GLOB_NOSORT | GLOB_ALTDIRFUNC, NULL, g);
		if (!pq_rover && !pq_rcut)
			return rc;
		globfree(g);
		if (pq_rover)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("glob pattern walks too many paths to match: more than %d steps",
							PQ_GLOB_MAX_STEPS),
					 errdetail("A name such as .* matches both . and .., so each level of it doubles the walk.")));
		/* a cancel raises its error here; any other interrupt is processed */
		CHECK_FOR_INTERRUPTS();
		/* an interrupt that cannot be processed now cuts every walk short */
		if (attempt >= 100)
			ereport(ERROR,
					(errcode(ERRCODE_QUERY_CANCELED),
					 errmsg("could not expand pattern \"%s\": interrupted %d times",
							pattern, attempt)));
	}
}

/*
 * Resolve a path option into the concrete file(s) to read, in a stable sorted
 * order:
 *   - a regular file            -> just that file
 *   - a directory               -> every *.parquet directly inside it
 *   - a glob pattern (* ? [)     -> its matches
 *   - anything else              -> the path as-is, so the caller's open raises
 *     the normal "could not open file" error for a genuine typo.
 * An empty directory or a non-matching glob is an error: the user named a set and
 * meant to read something. Returns a List of palloc'd cstrings.
 *
 * A REMOTE path is none of those things and must not reach any of them (#393).
 * This runs ahead of pq_source_open at every entry point, so without the check
 * below an s3:// key containing a glob metacharacter went to glob() against the
 * LOCAL filesystem and came back "no files match pattern" — the filesystem-miss
 * report for a remote path that the byte source exists to eliminate, arriving one
 * layer above the byte source. `*`, `?` and `[` are all legal in an S3 key, so
 * this is an ordinary key, not a crafted one.
 *
 * Only the key of an s3:// URL can be a pattern (#1785). Before, the whole URL
 * was tested, so a query string on an http URL and a bracketed IPv6 host both
 * failed as a listing, and an exact key holding a metacharacter read other
 * objects or none. A pattern now reads an object of exactly its name when one
 * exists, and expands only when none does.
 */
static List *
pq_resolve_paths(const char *path, const PgColumnarObjStoreConfig *cfg)
{
	struct stat st;
	List	   *files = NIL;

	/*
	 * s3a:// and s3n:// read as s3://, as in the Iceberg reader (#1930). Every
	 * Parquet read resolves its path here first, so the listing, the glob, the
	 * open and the module all see s3://, and so do the paths returned.
	 */
	path = PgColumnarS3Alias(path);

	if (PgColumnarPathIsRemote(path))
	{
		const char *meta;
		bool		hasGlob;
		size_t		plen = strlen(path);
		bool		isDir = (plen > 0 && path[plen - 1] == '/');
		const PgColumnarObjStoreApi *api;
		char	   *listUrl;
		char	  **keys;
		int			nkeys;
		int			i;

		pq_remote_refuse_ipv6(path);
		meta = pq_remote_glob_start(path);
		hasGlob = (meta != NULL);

		/*
		 * An exact key (no pattern, no trailing slash) is read as one object,
		 * with no LIST call: a point read stays a single GET (#619). A trailing
		 * slash lists every object under the prefix at any depth, like the local
		 * recursive directory walk; a glob lists the literal prefix before the
		 * first metacharacter and matches the pattern against the keys.
		 */
		if (!hasGlob && !isDir)
			return list_make1(pstrdup(path));

		api = PgColumnarObjStoreGet();
		if (api == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("columnar: expanding \"%s\" requires the object-store module",
							path),
					 errdetail("Object storage support is a separate library, "
							   "pgcolumnar_objstore, which is not installed.")));

		if (hasGlob)
		{
			const char *seg = meta;

			/* before the listing, as fnmatch below could overflow the stack */
			pq_remote_glob_bound(path);

			/* the prefix to list is the literal head up to the last '/' before
			 * the first metacharacter */
			while (seg > path && *seg != '/')
				seg--;
			listUrl = (*seg == '/')
				? pnstrdup(path, (seg - path) + 1) : pstrdup(path);
		}
		else
			listUrl = pstrdup(path);

		keys = api->list_objects(listUrl, PgColumnarObjStoreConfigFor(cfg, listUrl),
								 &nkeys);

		/*
		 * A pattern that names an existing object exactly reads that object
		 * alone (#1785), whatever its suffix, as an exact key without a
		 * metacharacter does. Only when no object has that literal name is it
		 * matched as a pattern, where a backslash escapes a metacharacter.
		 */
		if (hasGlob)
			for (i = 0; i < nkeys; i++)
				if (pq_remote_key_is_literal(path, keys[i]))
					return list_make1(keys[i]);

		for (i = 0; i < nkeys; i++)
		{
			if (!pq_has_parquet_ext(keys[i]))
				continue;

			/*
			 * A glob matches segment by segment, as the local glob() does: a '_'
			 * name matches, and a '.' name matches only when the pattern spells
			 * the dot (FNM_PERIOD), with no hidden-name skip of its own (#1784).
			 * A prefix skips hidden names below it, as the local walk does.
			 */
			if (hasGlob)
			{
				if (!pq_remote_glob_match(path, keys[i]))
					continue;
			}
			else if (pq_remote_key_hidden(keys[i], listUrl))
				continue;
			files = lappend(files, keys[i]);
		}
		if (files == NIL)
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_FILE),
					 errmsg("no objects under \"%s\" match", path)));
		list_sort(files, pq_list_str_cmp);
		return files;
	}

	if (stat(path, &st) == 0 && S_ISDIR(st.st_mode))
	{
		int			skipped = 0;

		pq_walk_dir(path, 0, &files, &skipped);
		if (files == NIL)
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_FILE),
					 errmsg("directory \"%s\" contains no .parquet files", path),
			/* say why a name the user can see in the listing did not count */
					 skipped > 0 ?
					 errdetail_plural("%d matching name is not a regular file.",
									  "%d matching names are not regular files.",
									  skipped, skipped) : 0));
		list_sort(files, pq_list_str_cmp);
		return files;
	}

	if (pq_has_glob_meta(path))
	{
		glob_t		g;
		int			rc;
		size_t		i;
		char	   *folded = pq_local_glob_fold(path);

		/*
		 * glob(3) calls itself for each level; bound them first (#1968), in
		 * the folded form that glob(3) then expands (#1977 review)
		 */
		pq_local_glob_bound(folded);
		/* and bound the walk of the real filesystem (#1984) */
		rc = pq_local_glob(folded, &g);
		if (rc == GLOB_NOMATCH || g.gl_pathc == 0)
		{
			globfree(&g);
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_FILE),
					 errmsg("no files match pattern \"%s\"", path)));
		}
		if (rc != 0)
		{
			globfree(&g);
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not expand pattern \"%s\"", path)));
		}
		for (i = 0; i < g.gl_pathc; i++)
			if (pq_path_is_candidate(g.gl_pathv[i]))
				files = lappend(files, pstrdup(g.gl_pathv[i]));
		globfree(&g);
		if (files == NIL)
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_FILE),
					 errmsg("pattern \"%s\" matched no regular files", path)));
		list_sort(files, pq_list_str_cmp);
		return files;
	}

	/* a plain path (possibly nonexistent): let the caller's open report it */
	return list_make1(pstrdup(path));
}

/*
 * Row sink for the shared reader: called once per assembled row with the row in
 * slot (already ExecStoreVirtualTuple'd). The sink must copy the row out, because
 * the caller resets the per-row memory immediately after; both table_tuple_insert
 * and tuplestore_puttupleslot do.
 */
typedef void (*PqRowSink) (TupleTableSlot *slot, void *arg);

typedef struct PqInsertSinkArg
{
	Relation	rel;
	CommandId	cid;
	PgColumnarImportState *ins; /* COPY FROM's INSERT path (#2364, #2367) */
	int64		stored;			/* rows written: a BEFORE trigger may skip one */
}			PqInsertSinkArg;

static void
pq_insert_sink(TupleTableSlot *slot, void *arg)
{
	PqInsertSinkArg *a = (PqInsertSinkArg *) arg;

	/*
	 * What COPY FROM does with the row (#2364, #2367): the BEFORE ROW triggers,
	 * the stored generated columns and the constraints, then the write, the
	 * index entries (#153) and the AFTER ROW triggers and foreign key checks.
	 * table_tuple_insert alone does only the write.
	 */
	if (PgColumnarImportRow(a->ins, a->rel, slot, a->cid))
		a->stored++;
}

static void
pq_tuplestore_sink(TupleTableSlot *slot, void *arg)
{
	tuplestore_puttupleslot((Tuplestorestate *) arg, slot);
}

/*
 * The shared row-producing core (Phase G scan core). For each row group it decodes
 * every leaf column into its Dremel entry stream, then assembles each row into slot
 * per the bound target tree (scalar, 1-D array from a LIST, composite from a group)
 * and hands it to sink. Returns the number of rows produced.
 *
 * groupCtx bounds each group's decoded streams; rowCtx bounds each row's transient
 * arrays/composites and is reset after the sink copies the row, so a large file
 * never accumulates O(rows) memory. Both import (insert sink) and read_parquet
 * (tuplestore sink) run through here, so their row semantics are identical.
 */
/*
 * A per-record leaf read must not run past the values that were decoded (#571).
 *
 * pq_check_row_groups bounds num_rows by num_values, which is one value per
 * record only for a FLAT column. A repeated (LIST) column's num_values counts
 * ELEMENTS, so a chunk with one record of eight elements has num_values 8 while
 * holding one record; num_rows up to 8 then passes that check yet drives the row
 * loop eight iterations, reading defs[]/vals[] past nEntries into the adjacent
 * allocation -- phantom rows built from out-of-bounds memory. num_values cannot
 * bound the row loop for a repeated column, so the record-level read is bounded
 * here, at each of the three entry points (scalar, list, struct field). The
 * list-continuation do/while already checks ei against nEntries itself.
 */
static inline void
pq_require_entry(const ImpLeaf *l)
{
	if (l->ei >= l->nEntries)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("Parquet file has a malformed row group"),
				 errdetail("A row reads value %ld of a column, past the %ld decoded (num_rows exceeds the record count).",
						   (long) l->ei, (long) l->nEntries)));
}

/* -------------------------------------------------------------------------
 * Iceberg nested columns (#2118). A struct reads into a composite, a list into a
 * one-dimensional array and a map into an array of a (key, value) composite,
 * with at most one repeated level on any leaf's path. The Iceberg side has
 * already checked each declaration against the current schema and refused the
 * shapes left out (PgColumnarNestSpec). Here each node is resolved in one data
 * file by its field id, and each row is assembled from the leaves' Dremel
 * levels. Whether a group is NULL, present, or (for a list or map) present and
 * empty comes from the file's own levels only, never from the Iceberg required
 * flags and never from a node's depth.
 * ------------------------------------------------------------------------- */
typedef struct NestNode
{
	PgColumnarNestKind kind;
	const char *path;			/* the column path, for messages */
	int			leaf;			/* PRIM: index into leaves[] */
	int			presentDef;		/* STRUCT: present at a def at or above this.
								 * LIST/MAP: not NULL at a def at or above it */
	int			elemDef;		/* LIST/MAP: an element exists at or above it */
	TupleDesc	desc;			/* STRUCT, and a MAP's entry composite */
	struct NestNode **child;	/* STRUCT: per attribute, NULL = reads NULL */
	struct NestNode *elem;		/* LIST: the element. MAP: the entry STRUCT */
	Oid			elemtype;		/* LIST/MAP: the array's element type */
	int16		elemlen;
	bool		elembyval;
	char		elemalign;
	int			witness;		/* STRUCT: a leaf decoded for its levels only,
								 * when no attribute binds a leaf; else -1 */
	int		   *lv;				/* every decoded leaf under this node */
	int			nlv;
} NestNode;

/* the file's schema tree as child lists, built once per file */
typedef struct NestTree
{
	PqFile	   *pf;
	const char *path;			/* the data file, for messages */
	int		   *kidOff;			/* [nelems + 1] into kids */
	int		   *kids;
	int		   *firstLeaf;		/* [nelems] first leaf under the element, or -1 */
	int		   *nLeaves;		/* [nelems] leaves under it (consecutive) */
	ImpLeaf    *leaves;
	bool	   *used;			/* [ncols] leaf already bound */
	const char *caller;
} NestTree;

static void
nest_tree_build(NestTree *nt, PqFile *pf, const char *path, ImpLeaf *leaves,
				const char *caller)
{
	int			n = Max(pf->nelems, 1);
	int		   *cnt = palloc0(sizeof(int) * (n + 1));
	int			j;
	int			i;

	nt->pf = pf;
	nt->path = path;
	nt->leaves = leaves;
	nt->caller = caller;
	nt->kidOff = palloc0(sizeof(int) * (n + 1));
	nt->kids = palloc(sizeof(int) * n);
	nt->firstLeaf = palloc(sizeof(int) * n);
	nt->nLeaves = palloc0(sizeof(int) * n);
	nt->used = palloc0(sizeof(bool) * Max(pf->ncols, 1));
	for (j = 1; j < pf->nelems; j++)
		if (pf->elems[j].parent >= 0 && pf->elems[j].parent < pf->nelems)
			nt->kidOff[pf->elems[j].parent + 1]++;
	for (j = 0; j < pf->nelems; j++)
		nt->kidOff[j + 1] += nt->kidOff[j];
	for (j = 1; j < pf->nelems; j++)
	{
		int			p = pf->elems[j].parent;

		if (p >= 0 && p < pf->nelems)
			nt->kids[nt->kidOff[p] + cnt[p]++] = j;
	}
	for (j = 0; j < pf->nelems; j++)
		nt->firstLeaf[j] = -1;
	for (i = 0; i < pf->ncols; i++)
	{
		int			x = (int) (pf->leaves[i].sc - pf->elems);

		/* stop at the root, as pq_struct_of_leaves does (#2218) */
		for (; x > 0; x = pf->elems[x].parent)
		{
			if (nt->firstLeaf[x] < 0)
				nt->firstLeaf[x] = i;
			nt->nLeaves[x]++;
		}
	}
	pfree(cnt);
}

/*
 * The child of group g carrying field id fid, or -1. Two children carrying it
 * is 42702, as at top level: binding either would be a guess.
 */
static int
nest_child_by_id(NestTree *nt, int g, int fid, const char *what)
{
	int			found = -1;
	int			k;

	for (k = nt->kidOff[g]; k < nt->kidOff[g + 1]; k++)
	{
		int			c = nt->kids[k];

		if (nt->pf->elems[c].field_id == fid)
		{
			if (found >= 0)
				ereport(ERROR,
						(errcode(ERRCODE_AMBIGUOUS_COLUMN),
						 errmsg("field id %d of %s is not unique among the Parquet group's children",
								fid, what),
						 errdetail("The mismatched file is \"%s\".", nt->path)));
			found = c;
		}
	}
	return found;
}

static int
nest_nkids(NestTree *nt, int g)
{
	return nt->kidOff[g + 1] - nt->kidOff[g];
}

static int
nest_leaf_of(NestTree *nt, int e)
{
	return (nt->pf->elems[e].num_children == 0) ? nt->firstLeaf[e] : -1;
}

static void
nest_lv_add(NestNode *n, const int *lv, int nlv)
{
	if (nlv <= 0)
		return;
	n->lv = (n->lv == NULL) ? palloc(sizeof(int) * nlv)
		: repalloc(n->lv, sizeof(int) * (n->nlv + nlv));
	memcpy(n->lv + n->nlv, lv, sizeof(int) * nlv);
	n->nlv += nlv;
}

/* bind leaf li for decoding as typid, the way a top-level field-id column is */
static void
nest_bind_leaf(NestTree *nt, int li, Oid typid, int32 typmod, const char *npath)
{
	PqFile	   *pf = nt->pf;
	const PqSchemaCol *sc = pf->leaves[li].sc;
	ImpLeaf    *l = &nt->leaves[li];
	int			want = pq_want_phys_for(typid, sc);

	if (nt->used[li])
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("a Parquet column is bound twice while reading nested field \"%s\"",
						npath),
				 errdetail("The data file is \"%s\".", nt->path)));
	if (want < 0)
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("nested field \"%s\" has type %s, which %s does not support",
						npath, format_type_be(typid), nt->caller),
				 errdetail("The mismatched file is \"%s\".", nt->path)));
	if (pq_field_id_widens(sc, typid))
		want = sc->phys_type;
	if (sc->phys_type != want)
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("the Parquet column of nested field \"%s\" has a physical type incompatible with %s",
						npath, format_type_be(typid)),
				 errdetail("The mismatched file is \"%s\".", nt->path)));
	l->plan.typid = typid;
	get_typlenbyval(typid, &l->plan.typlen, &l->plan.typbyval);
	l->plan.expect_phys = want;
	pq_plan_bind_schema(&l->plan, sc);
	pq_plan_set_typmod(&l->plan, typmod, sc);
	l->max_def = pf->leaves[li].max_def;
	l->max_rep = pf->leaves[li].max_rep;
	l->rep_def = pf->leaves[li].rep_def;
	nt->used[li] = true;
}

/*
 * A leaf decoded only for its levels (a witness, D4): the type the file's own
 * annotation maps to, whose values are never returned.
 */
static void
nest_bind_witness(NestTree *nt, int li, const char *npath)
{
	const PqSchemaCol *sc = nt->pf->leaves[li].sc;
	Oid			typid = InvalidOid;
	int32		typmod = -1;

	if (!pq_leaf_to_pgtype(sc, &typid, &typmod) ||
		pq_want_phys_for(typid, sc) != sc->phys_type)
	{
		if (sc->phys_type == PQ_BYTE_ARRAY || sc->phys_type == PQ_FIXED_LEN_BYTE_ARRAY)
			typid = BYTEAOID;
		else if (sc->phys_type == PQ_INT32)
			typid = INT4OID;
		else if (sc->phys_type == PQ_INT64)
			typid = INT8OID;
		else
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("cannot tell from the file whether nested field \"%s\" is NULL",
							npath),
					 errdetail("None of its declared fields is in the file \"%s\", and the column read for its levels has an unsupported type.",
							   nt->path)));
	}
	nest_bind_leaf(nt, li, typid, -1, npath);
}

static NestNode *nest_bind_node(NestTree *nt, const PgColumnarNestSpec *sp, int e);

#define NEST_KIND_FAIL(sp, what) \
	ereport(ERROR, (errcode(ERRCODE_DATATYPE_MISMATCH), \
					errmsg("the Parquet column of nested field \"%s\" is not a %s, as the Iceberg schema says", \
						   (sp)->path, (what)), \
					errdetail("The mismatched file is \"%s\".", nt->path)))

/*
 * The repeated group of a list or map at element e, checking the shape: a
 * group that is not itself repeated, holding exactly one repeated group. A
 * repeated column or group in the list's own place, or a repeated element, is
 * the legacy two-level encoding (0A000, Q3): Iceberg writers never emit it.
 */
static int
nest_repeated_child(NestTree *nt, const PgColumnarNestSpec *sp, int e, int elemId)
{
	PqSchemaCol *g = &nt->pf->elems[e];
	int			r;

	if (g->repetition == 2 ||
		(g->num_children == 1 && nt->pf->elems[nt->kids[nt->kidOff[e]]].repetition == 2 &&
		 sp->kind == PGC_NEST_LIST &&
		 (nt->pf->elems[nt->kids[nt->kidOff[e]]].num_children == 0 ||
		  (elemId >= 0 && nt->pf->elems[nt->kids[nt->kidOff[e]]].field_id == elemId))))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("nested field \"%s\" is a legacy two-level list in a data file; only the three-level list encoding can be read",
						sp->path),
				 errdetail("The data file is \"%s\".", nt->path)));
	if (g->num_children != 1)
		NEST_KIND_FAIL(sp, sp->kind == PGC_NEST_MAP ? "map" : "list");
	r = nt->kids[nt->kidOff[e]];
	if (nt->pf->elems[r].repetition != 2 || nt->pf->elems[r].num_children <= 0)
		NEST_KIND_FAIL(sp, sp->kind == PGC_NEST_MAP ? "map" : "list");
	return r;
}

static NestNode *
nest_bind_node(NestTree *nt, const PgColumnarNestSpec *sp, int e)
{
	PqFile	   *pf = nt->pf;
	PqSchemaCol *g = &pf->elems[e];
	NestNode   *n = palloc0(sizeof(NestNode));

	check_stack_depth();
	n->kind = sp->kind;
	n->path = sp->path;
	n->witness = -1;
	n->leaf = -1;

	switch (sp->kind)
	{
		case PGC_NEST_PRIM:
			{
				int			li = nest_leaf_of(nt, e);

				if (li < 0 || g->repetition == 2)
					NEST_KIND_FAIL(sp, "primitive");
				nest_bind_leaf(nt, li, sp->typid, sp->typmod, sp->path);
				n->leaf = li;
				nest_lv_add(n, &li, 1);
				break;
			}
		case PGC_NEST_STRUCT:
			{
				TupleDesc	td;
				int			a;

				if (g->num_children <= 0 || g->repetition == 2)
					NEST_KIND_FAIL(sp, "struct");
				td = lookup_rowtype_tupdesc(sp->typid, sp->typmod);
				n->desc = CreateTupleDescCopy(td);
				ReleaseTupleDesc(td);
				n->presentDef = g->present_def;
				n->child = palloc0(sizeof(NestNode *) * Max(n->desc->natts, 1));
				for (a = 0; a < n->desc->natts && a < sp->nchild; a++)
				{
					const PgColumnarNestSpec *cs = sp->child[a];
					int			c;

					if (cs == NULL)
						continue;
					c = nest_child_by_id(nt, e, cs->field_id, cs->path);
					if (c < 0)
						continue;	/* added after this file: NULL (D8) */
					n->child[a] = nest_bind_node(nt, cs, c);
					nest_lv_add(n, n->child[a]->lv, n->child[a]->nlv);
				}

				/*
				 * No declared field is in this file: one leaf under the group says
				 * when the struct is NULL (D4). Its first entry in a row carries
				 * the struct's presence; the row's other entries are skipped by
				 * rep, never read as more rows.
				 */
				if (n->nlv == 0)
				{
					if (nt->firstLeaf[e] < 0)
						NEST_KIND_FAIL(sp, "struct");
					n->witness = nt->firstLeaf[e];
					nest_bind_witness(nt, n->witness, sp->path);
					nest_lv_add(n, &n->witness, 1);
				}
				break;
			}
		case PGC_NEST_LIST:
			{
				const PgColumnarNestSpec *es = sp->child[0];
				int			r = nest_repeated_child(nt, sp, e, es->field_id);
				int			el;

				if (nest_nkids(nt, r) != 1)
					NEST_KIND_FAIL(sp, "list");
				el = nt->kids[nt->kidOff[r]];
				if (pf->elems[el].field_id >= 0 && pf->elems[el].field_id != es->field_id)
					NEST_KIND_FAIL(sp, "list");
				n->presentDef = g->present_def;
				n->elemDef = pf->elems[r].present_def;
				n->elem = nest_bind_node(nt, es, el);
				n->elemtype = get_element_type(sp->typid);
				get_typlenbyvalalign(n->elemtype, &n->elemlen, &n->elembyval, &n->elemalign);
				nest_lv_add(n, n->elem->lv, n->elem->nlv);
				break;
			}
		case PGC_NEST_MAP:
			{
				const PgColumnarNestSpec *ks = sp->child[0];
				const PgColumnarNestSpec *vs = sp->child[1];
				int			r = nest_repeated_child(nt, sp, e, -1);
				int			kc;
				int			vc;
				NestNode   *ent = palloc0(sizeof(NestNode));
				TupleDesc	td;

				if (nest_nkids(nt, r) != 2)
					NEST_KIND_FAIL(sp, "map");
				kc = nest_child_by_id(nt, r, ks->field_id, ks->path);
				vc = nest_child_by_id(nt, r, vs->field_id, vs->path);
				if (kc < 0 || vc < 0 || kc == vc)
					NEST_KIND_FAIL(sp, "map");

				/*
				 * A map key is REQUIRED in Parquet's MAP layout (6c). An OPTIONAL
				 * key breaks that rule whatever the declaration, and its levels
				 * could hold a NULL key, which no map has: refuse the file before
				 * any of its levels are read.
				 */
				if (pf->elems[kc].repetition != 0)
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("the key of map \"%s\" is not REQUIRED in the Parquet file",
									sp->path),
							 errdetail("The data file is \"%s\".", nt->path)));
				n->presentDef = g->present_def;
				n->elemDef = pf->elems[r].present_def;
				n->elemtype = get_element_type(sp->typid);
				get_typlenbyvalalign(n->elemtype, &n->elemlen, &n->elembyval, &n->elemalign);
				ent->kind = PGC_NEST_STRUCT;
				ent->path = sp->path;
				ent->witness = -1;
				ent->leaf = -1;
				td = lookup_rowtype_tupdesc(n->elemtype, -1);
				ent->desc = CreateTupleDescCopy(td);
				ReleaseTupleDesc(td);
				ent->presentDef = n->elemDef;
				ent->child = palloc0(sizeof(NestNode *) * Max(ent->desc->natts, 1));
				ent->child[sp->key_attno] = nest_bind_node(nt, ks, kc);
				ent->child[sp->value_attno] = nest_bind_node(nt, vs, vc);
				nest_lv_add(ent, ent->child[sp->key_attno]->lv, ent->child[sp->key_attno]->nlv);
				nest_lv_add(ent, ent->child[sp->value_attno]->lv, ent->child[sp->value_attno]->nlv);
				n->elem = ent;
				nest_lv_add(n, ent->lv, ent->nlv);
				break;
			}
		case PGC_NEST_UNREAD:
			elog(ERROR, "an unread nested column reached the reader");
	}
	return n;
}

/*
 * Bind one nested top-level column in this file (D7). Its group is found by
 * the column's field id among the root's children. Absent, the column reads
 * NULL (an added column), unless the file carries no ids and the name mapping
 * names the column, which is a nested column in an id-less file: refused, since
 * nested name mapping is out of scope. Returns NULL when there is nothing to
 * bind.
 */
static NestNode *
nest_bind_top(NestTree *nt, const PgColumnarNestSpec *sp,
			  const char *const *nm_names, const int *nm_ids, int nm_count)
{
	PqFile	   *pf = nt->pf;
	int			e = nest_child_by_id(nt, 0, sp->field_id, sp->path);
	int			k;

	if (e < 0)
	{
		for (k = 0; k < nm_count; k++)
		{
			int			j;

			if (nm_ids[k] != sp->field_id)
				continue;
			for (j = nt->kidOff[0]; j < nt->kidOff[1]; j++)
			{
				PqSchemaCol *c = &pf->elems[nt->kids[j]];

				if (c->field_id < 0 && c->name != NULL &&
					strcmp(c->name, nm_names[k]) == 0)
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("nested column \"%s\" cannot be read from a data file without field ids",
									sp->path),
							 errdetail("The data file \"%s\" carries no field ids, and the name mapping binds only top-level primitive columns.",
									   nt->path)));
			}
		}
		return NULL;
	}
	return nest_bind_node(nt, sp, e);
}

/* ---- assembly ----------------------------------------------------------- */

#define NEST_CORRUPT(n, ...) \
	ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), \
					errmsg("Parquet file has inconsistent levels in nested column \"%s\"", (n)->path), \
					errdetail(__VA_ARGS__)))

/*
 * Consume one unit of leaf li at repetition depth `depth`: one entry and every
 * following entry that repeats below it. A present value advances the value
 * cursor, so the leaf stays aligned whatever is skipped.
 */
static void
nest_skip_unit(ImpLeaf *l, int depth)
{
	pq_require_entry(l);
	do
	{
		if (l->defs[l->ei] == (uint32) l->max_def)
			l->vi++;
		l->ei++;
	} while (l->ei < l->nEntries && l->reps[l->ei] > (uint32) depth);
}

/*
 * Whether node n is present in the current entry, judged from its first leaf,
 * with every other leaf under it required to agree (D10): siblings that
 * disagree on a shared group's presence would assemble misaligned values.
 */
static bool
nest_present(NestNode *n, ImpLeaf *leaves, int threshold)
{
	ImpLeaf    *l0 = &leaves[n->lv[0]];
	bool		p;
	int			k;

	pq_require_entry(l0);
	p = l0->defs[l0->ei] >= (uint32) threshold;
	for (k = 1; k < n->nlv; k++)
	{
		ImpLeaf    *l = &leaves[n->lv[k]];

		pq_require_entry(l);
		if ((l->defs[l->ei] >= (uint32) threshold) != p)
			NEST_CORRUPT(n, "Sibling Parquet columns \"%s\" and \"%s\" disagree on whether a group is NULL.",
						 l0->plan.colname ? l0->plan.colname : "?",
						 l->plan.colname ? l->plan.colname : "?");
	}
	return p;
}

static Datum nest_assemble(NestNode *n, ImpLeaf *leaves, int depth, bool coerce,
						   bool *isnull);

static Datum
nest_assemble_list(NestNode *n, ImpLeaf *leaves, int depth, bool coerce,
				   bool *isnull)
{
	ImpLeaf    *l0 = &leaves[n->lv[0]];
	int64		cnt = 0;
	int			k;
	Datum	   *elems;
	bool	   *enulls;
	int			dims[1];
	int			lbs[1] = {1};
	int64		i;

	if (!nest_present(n, leaves, n->elemDef))
	{
		/*
		 * NULL, or present and empty (D4): one entry on each leaf, with no
		 * element after it. A continuation here is an element of a list that is
		 * NULL or empty (D10).
		 */
		bool		null = !nest_present(n, leaves, n->presentDef);

		for (k = 0; k < n->nlv; k++)
		{
			ImpLeaf    *l = &leaves[n->lv[k]];
			int64		at = l->ei;

			nest_skip_unit(l, depth);
			if (l->ei != at + 1)
				NEST_CORRUPT(n, "Parquet column \"%s\" holds an element of a list that is NULL or empty (row group entry " INT64_FORMAT ").",
							 l->plan.colname ? l->plan.colname : "?", at + 1);
		}
		*isnull = null;
		return null ? (Datum) 0 : PointerGetDatum(construct_empty_array(n->elemtype));
	}

	/*
	 * The row's elements: its first entry and every continuation (rep above
	 * depth). Every leaf under the list must hold the same count, and every
	 * continuation must be an element (def at or above elemDef): a continuation
	 * below it is an element of a list that is NULL or empty (D10). The arrays
	 * are sized by the elements counted here, which are entries actually decoded
	 * (D11).
	 */
	do
		cnt++;
	while (l0->ei + cnt < l0->nEntries && l0->reps[l0->ei + cnt] > (uint32) depth);
	for (k = 0; k < n->nlv; k++)
	{
		ImpLeaf    *l = &leaves[n->lv[k]];
		int64		c = 0;

		do
		{
			if (c > 0 && l->defs[l->ei + c] < (uint32) n->elemDef)
				NEST_CORRUPT(n, "Parquet column \"%s\" continues a list below its element level (row group entry " INT64_FORMAT ").",
							 l->plan.colname ? l->plan.colname : "?", l->ei + c + 1);
			c++;
		} while (l->ei + c < l->nEntries && l->reps[l->ei + c] > (uint32) depth);
		if (c != cnt)
			NEST_CORRUPT(n, "Sibling Parquet columns \"%s\" and \"%s\" hold " INT64_FORMAT " and " INT64_FORMAT " elements in one row.",
						 l0->plan.colname ? l0->plan.colname : "?",
						 l->plan.colname ? l->plan.colname : "?", cnt, c);
	}
	if (cnt > (int64) MaxArraySize)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("nested column \"%s\" holds " INT64_FORMAT " elements in one row, more than an array can hold",
						n->path, cnt)));
	elems = palloc(sizeof(Datum) * cnt);
	enulls = palloc(sizeof(bool) * cnt);
	for (i = 0; i < cnt; i++)
		elems[i] = nest_assemble(n->elem, leaves, depth + 1, coerce, &enulls[i]);
	dims[0] = (int) cnt;
	*isnull = false;
	return PointerGetDatum(construct_md_array(elems, enulls, 1, dims, lbs,
											  n->elemtype, n->elemlen,
											  n->elembyval, n->elemalign));
}

/*
 * Assemble node n from the current entries, consuming one unit at `depth` on
 * every leaf under it. coerce is false for a deleted row, which is assembled
 * only to consume its entries and whose values are not coerced (#1790).
 */
static Datum
nest_assemble(NestNode *n, ImpLeaf *leaves, int depth, bool coerce, bool *isnull)
{
	switch (n->kind)
	{
		case PGC_NEST_PRIM:
			{
				ImpLeaf    *l = &leaves[n->leaf];
				Datum		d = (Datum) 0;

				pq_require_entry(l);
				*isnull = (l->defs[l->ei] != (uint32) l->max_def);
				if (!*isnull)
					d = pq_take_value(l, coerce);
				l->ei++;
				return d;
			}
		case PGC_NEST_STRUCT:
			{
				int			natts = n->desc->natts;
				Datum	   *fv;
				bool	   *fn;
				int			a;

				if (!nest_present(n, leaves, n->presentDef))
				{
					int			k;

					for (k = 0; k < n->nlv; k++)
						nest_skip_unit(&leaves[n->lv[k]], depth);
					*isnull = true;
					return (Datum) 0;
				}
				fv = palloc(sizeof(Datum) * Max(natts, 1));
				fn = palloc(sizeof(bool) * Max(natts, 1));
				for (a = 0; a < natts; a++)
				{
					if (n->child[a] == NULL)
					{
						fv[a] = (Datum) 0;
						fn[a] = true;
					}
					else
						fv[a] = nest_assemble(n->child[a], leaves, depth, coerce, &fn[a]);
				}
				if (n->witness >= 0)
					nest_skip_unit(&leaves[n->witness], depth);
				*isnull = false;
				return HeapTupleGetDatum(heap_form_tuple(n->desc, fv, fn));
			}
		case PGC_NEST_LIST:
		case PGC_NEST_MAP:
			return nest_assemble_list(n, leaves, depth, coerce, isnull);
		case PGC_NEST_UNREAD:
			break;
	}
	elog(ERROR, "unexpected nested node kind %d", (int) n->kind);
	return (Datum) 0;
}

/*
 * Before a row group of a nested column is assembled (D10): every decoded leaf
 * starts at rep 0, and holds exactly num_rows rows (entries at rep 0), so no
 * entry is left over and none is read from a phantom row.
 */
static void
nest_check_group(const ImpTop *tp, ImpLeaf *leaves, int64 nrows, int rg)
{
	int			k;

	for (k = 0; k < tp->nNestLeaf; k++)
	{
		ImpLeaf    *l = &leaves[tp->nestLeaf[k]];
		int64		rows = 0;
		int64		i;

		if (l->nEntries > 0 && l->reps[0] != 0)
			NEST_CORRUPT(tp->nest, "Parquet column \"%s\" starts row group %d with a continuation (rep %u).",
						 l->plan.colname ? l->plan.colname : "?", rg, l->reps[0]);
		for (i = 0; i < l->nEntries; i++)
			if (l->reps[i] == 0)
				rows++;
		if (rows != nrows)
			NEST_CORRUPT(tp->nest, "Parquet column \"%s\" holds " INT64_FORMAT " rows in row group %d, which has " INT64_FORMAT ".",
						 l->plan.colname ? l->plan.colname : "?", rows, rg, nrows);
	}
}

/* after the row group: every entry and every present value was consumed */
static void
nest_check_group_end(const ImpTop *tp, ImpLeaf *leaves, int rg)
{
	int			k;

	for (k = 0; k < tp->nNestLeaf; k++)
	{
		ImpLeaf    *l = &leaves[tp->nestLeaf[k]];

		if (l->ei != l->nEntries || l->vi != l->nPresent)
			NEST_CORRUPT(tp->nest, "Parquet column \"%s\" in row group %d: " INT64_FORMAT " of " INT64_FORMAT " entries and " INT64_FORMAT " of " INT64_FORMAT " values were read.",
						 l->plan.colname ? l->plan.colname : "?", rg,
						 l->ei, l->nEntries, l->vi, l->nPresent);
	}
}

/*
 * Bind nested column sp into top t for this file. The file's tree is built on
 * the first nested column and kept in *treep. Returns false when the column
 * binds nothing in this file (it reads NULL).
 */
static bool
nest_bind_column(PqFile *pf, const char *path, ImpLeaf *leaves,
				 const PgColumnarNestSpec *sp,
				 const char *const *nm_names, const int *nm_ids, int nm_count,
				 const char *caller, void **treep, ImpTop *t)
{
	NestTree   *nt = (NestTree *) *treep;
	NestNode   *n;

	if (nt == NULL)
	{
		nt = palloc0(sizeof(NestTree));
		nest_tree_build(nt, pf, path, leaves, caller);
		*treep = nt;
	}
	n = nest_bind_top(nt, sp, nm_names, nm_ids, nm_count);
	if (n == NULL)
		return false;
	t->kind = IMP_NESTED;
	t->firstLeaf = -1;
	t->nleaves = 0;
	t->nest = n;
	t->nestLeaf = n->lv;
	t->nNestLeaf = n->nlv;
	return true;
}

static int64
pq_read_rows(PqFile *pf, PqSource *src,
			 ImpTop *tops, int ntops, ImpLeaf *leaves,
			 TupleTableSlot *slot, PqRowSink sink, void *sinkarg,
			 const bool *skipGroup, const bool *needTop,
			 const Datum *constVals, const bool *constHas,
			 const bool *constNull, int rgFrom, int rgTo,
			 const uint64 *skipPos, int nSkipPos, PqRowSel *rsel)
{
	int			natts = slot->tts_tupleDescriptor->natts;
	MemoryContext groupCtx;
	MemoryContext rowCtx;
	bool	   *needLeaf;
	int64		total = 0;
	int64		grpBase = 0;	/* file ordinal of row 0 of row group rgFrom */
	const bool *rowKeep;		/* rows kept by a page selection, or NULL */
	int			skipIdx = 0;	/* moving cursor into the sorted skipPos array */
	int			i;
	int			rg;
	int			t0;

	/*
	 * skipPos ordinals are file-relative, but grpBase starts at 0, so it is the
	 * true file ordinal only when this call covers the file from its first row
	 * group. Every skipPos caller passes rgFrom == 0 (whole file); the per-group
	 * FDW path passes skipPos == NULL. Pin that coupling: reading a subset of row
	 * groups with a skip set would need grpBase seeded to the ordinal of rgFrom.
	 */
	Assert(skipPos == NULL || rgFrom == 0);

	/*
	 * A row selection (#2120) describes one row group, and is only built for a
	 * group whose decoded columns are all flat scalars.
	 */
	Assert(rsel == NULL || (rgTo == rgFrom + 1 && skipPos == NULL));

	/*
	 * Projection pushdown: needTop[a] says whether tupdesc attribute a (0-based)
	 * is referenced by the scan, so target t is looked up as
	 * needTop[tops[t].attno], never as needTop[t]. The two differ once a declared
	 * column binds no target -- a dropped column, or an Iceberg column the data
	 * file predates -- and indexing by t then skipped the referenced column and
	 * read it as NULL (#2353). NULL means every column is needed (import and
	 * read_parquet, which materialize all declared columns). A leaf is decoded only if some
	 * needed top reads it, so an unreferenced column's chunk is never decompressed
	 * or decoded. Its slot value stays NULL, which is safe precisely because
	 * nothing above the scan reads it.
	 */
	needLeaf = (bool *) palloc0(sizeof(bool) * Max(pf->ncols, 1));
	for (t0 = 0; t0 < ntops; t0++)
	{
		int			li;

		if (needTop != NULL && !needTop[tops[t0].attno])
			continue;
		for (li = 0; li < tops[t0].nleaves; li++)
			needLeaf[tops[t0].firstLeaf + li] = true;
		for (li = 0; li < tops[t0].nNestLeaf; li++)
			needLeaf[tops[t0].nestLeaf[li]] = true;
	}

	groupCtx = AllocSetContextCreate(CurrentMemoryContext,
									 "columnar parquet read group",
									 ALLOCSET_DEFAULT_SIZES);
	rowCtx = AllocSetContextCreate(CurrentMemoryContext,
								   "columnar parquet read row",
								   ALLOCSET_DEFAULT_SIZES);

	for (rg = rgFrom; rg < rgTo; rg++)
	{
		PqRowGroup *g = &pf->rgs[rg];
		int64		n = g->num_rows;
		int64		r;
		int			t;
		MemoryContext oldCtx;

		/* row-group skipping (predicate pushdown): the group cannot match, so
		 * decode nothing and emit nothing. The executor still rechecks quals on
		 * the rows we do emit, so a missed skip only costs work, never rows.
		 * The file ordinal still advances past the group's rows (skipPos is only
		 * used on the no-pushdown iceberg path, but keep the accounting honest). */
		if (skipGroup != NULL && skipGroup[rg])
		{
			grpBase += n;
			continue;
		}

		/* decode every leaf column of this row group into its entry stream */
		rowKeep = (rsel != NULL) ? rsel->rowKeep : NULL;
decode_group:
		MemoryContextReset(groupCtx);
		oldCtx = MemoryContextSwitchTo(groupCtx);
		for (i = 0; i < pf->ncols; i++)
		{
			ImpLeaf    *l = &leaves[i];
			PqChunk    *ch = &g->chunks[i];
			int64		cap = Max(ch->num_values, 1);
			PqPageSel  *ps = (rowKeep != NULL) ? rsel->leafSel[i] : NULL;
			const char *why = NULL;

			if (!needLeaf[i])
				continue;		/* projected out: never decode this chunk */

			/*
			 * A codec this build cannot decode is refused by name (#2124): BROTLI,
			 * LZO, the Hadoop-framed LZ4, a number parquet.thrift does not define,
			 * or GZIP, ZSTD or LZ4_RAW without their library. It used to reach the
			 * page decoder and fail as "could not decode", naming neither the codec
			 * nor the file. Only a leaf the query reads is checked, so a file whose
			 * other columns use such a codec still reads. The codec is per column
			 * chunk, so each row group's chunk is checked. The check comes before
			 * the pallocs below, which are sized from the footer's num_values: a
			 * refused chunk allocates nothing.
			 */
			if (!PgColumnarParquetCodecBuilt(ch->codec))
			{
				const char *cname = PgColumnarParquetCodecName(ch->codec);

				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("Parquet file \"%s\" column \"%s\" is compressed with %s, which this build cannot decode",
								src->path,
								l->plan.colname ? l->plan.colname : "?",
								cname ? cname : psprintf("codec %d", ch->codec))));
			}

			l->defs = palloc(sizeof(uint32) * cap);
			l->reps = palloc(sizeof(uint32) * cap);
			l->vals = palloc(sizeof(Datum) * cap);
			l->ei = 0;
			l->vi = 0;
			if (ps != NULL)
			{
				ps->next = 0;
				ps->skipped = 0;
				ps->mismatch = false;
			}
			if (!decode_leaf_entries(src, ch, &l->plan,
									 l->max_def, l->max_rep,
									 l->defs, l->reps, l->vals,
									 &l->nEntries, &l->nPresent, ps,
									 i, rg, &why))
			{
				const char *att = "?";
				int			tp;

				/* the target column this leaf feeds, to name it (#2332) */
				for (tp = 0; tp < ntops; tp++)
				{
					int			nk;

					if (i >= tops[tp].firstLeaf &&
						i < tops[tp].firstLeaf + tops[tp].nleaves)
						att = NameStr(TupleDescAttr(slot->tts_tupleDescriptor,
													tops[tp].attno)->attname);
					for (nk = 0; nk < tops[tp].nNestLeaf; nk++)
						if (tops[tp].nestLeaf[nk] == i)
							att = NameStr(TupleDescAttr(slot->tts_tupleDescriptor,
														tops[tp].attno)->attname);
				}
				MemoryContextSwitchTo(oldCtx);

				/*
				 * The offset index disagreed with the pages (#2120): forget the
				 * selection and decode the whole group, as a file without a
				 * page index is read.
				 */
				if (ps != NULL && ps->mismatch)
				{
					rowKeep = NULL;
					rsel->fellBack = true;
					goto decode_group;
				}
				ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
								errmsg("could not decode Parquet column %d in row group %d",
									   i, rg),
								why ? errdetail("Column \"%s\" (Parquet leaf \"%s\"): %s",
												att,
												l->plan.colname ? l->plan.colname : "?",
												why) : 0));
			}
		}
		MemoryContextSwitchTo(oldCtx);
		for (t = 0; t < ntops; t++)
			if (tops[t].kind == IMP_NESTED &&
				(needTop == NULL || needTop[tops[t].attno]))
				nest_check_group(&tops[t], leaves, n, rg);
		if (rowKeep != NULL)
		{
			rsel->pagesSkipped = 0;
			for (i = 0; i < pf->ncols; i++)
				if (needLeaf[i] && rsel->leafSel[i] != NULL)
					rsel->pagesSkipped += rsel->leafSel[i]->skipped;
		}

		for (r = 0; r < n; r++)
		{
			MemoryContext rowOld;
			uint64		ord = (uint64) (grpBase + r);
			bool		deleted = false;

			/*
			 * A row the page index excluded (#2120): no predicate can hold for
			 * it, so it is not assembled. Its entries (placeholders where its
			 * page was not decoded) are consumed, which every decoded column
			 * holds as one entry per row, since a selection is only built
			 * when each of them is a flat scalar.
			 */
			if (rowKeep != NULL && !rowKeep[r])
			{
				for (t = 0; t < ntops; t++)
				{
					ImpLeaf    *l;

					if (needTop != NULL && !needTop[tops[t].attno])
						continue;
					l = &leaves[tops[t].firstLeaf];
					pq_require_entry(l);
					if (l->defs[l->ei] == (uint32) l->max_def)
						l->vi++;
					l->ei++;
				}
				continue;
			}

			/*
			 * Position deletes (#388 phase 4): the row is dropped if its file
			 * ordinal is in the sorted skipPos set. Ordinals ascend monotonically,
			 * so a single moving cursor over the sorted set suffices. Decided
			 * before the row is assembled, so a deleted row's values are not
			 * coerced to the declared typmod (#1790).
			 */
			if (skipPos != NULL)
			{
				while (skipIdx < nSkipPos && skipPos[skipIdx] < ord)
					skipIdx++;
				if (skipIdx < nSkipPos && skipPos[skipIdx] == ord)
				{
					deleted = true;
					skipIdx++;
				}
			}

			ExecClearTuple(slot);
			for (i = 0; i < natts; i++)
				slot->tts_isnull[i] = true;

			/*
			 * Columns whose value is the same for every row of this file, which
			 * today means partition columns read from the directory names. They
			 * are stamped before the file's own columns are decoded so a decoded
			 * column always wins if the two ever overlap.
			 */
			if (constHas != NULL)
			{
				for (i = 0; i < natts; i++)
				{
					if (constHas[i])
					{
						bool		null = constNull != NULL && constNull[i];

						slot->tts_values[i] = null ? (Datum) 0 : constVals[i];
						slot->tts_isnull[i] = null;
					}
				}
			}

			rowOld = MemoryContextSwitchTo(rowCtx);
			for (t = 0; t < ntops; t++)
			{
				ImpTop	   *tp = &tops[t];

				/* projected out: its leaves were not decoded, so it cannot be
				 * assembled and its slot value stays NULL. */
				if (needTop != NULL && !needTop[tp->attno])
					continue;

				if (tp->kind == IMP_NESTED)
				{
					bool		isnull;

					slot->tts_values[tp->attno] =
						nest_assemble(tp->nest, leaves, 0, !deleted, &isnull);
					slot->tts_isnull[tp->attno] = isnull;
				}
				else if (tp->kind == IMP_SCALAR)
				{
					ImpLeaf    *l = &leaves[tp->firstLeaf];
					bool		present;

					pq_require_entry(l);
					present = (l->defs[l->ei] == (uint32) l->max_def);

					slot->tts_values[tp->attno] = present ? pq_take_value(l, !deleted) : (Datum) 0;
					slot->tts_isnull[tp->attno] = !present;
					l->ei++;
				}
				else if (tp->kind == IMP_LIST)
				{
					ImpLeaf    *l = &leaves[tp->firstLeaf];
					uint32		def0;

					pq_require_entry(l);
					def0 = l->defs[l->ei];

					/*
					 * The levels come from the schema, not fixed values (#2079).
					 * Below rep_def - 1 the list or a parent is NULL; at
					 * rep_def - 1 the list is present and empty. bind refuses
					 * max_rep != 1, so rep_def is at least 1.
					 */
					if (def0 + 1 < (uint32) l->rep_def)
					{
						/* NULL array */
						slot->tts_isnull[tp->attno] = true;
						l->ei++;
					}
					else if (def0 + 1 == (uint32) l->rep_def)
					{
						/* empty array */
						ArrayType  *arr = construct_empty_array(tp->elemtype);

						slot->tts_values[tp->attno] = PointerGetDatum(arr);
						slot->tts_isnull[tp->attno] = false;
						l->ei++;
					}
					else
					{
						/* one or more elements (rep marks continuation) */
						Datum	   *elems = palloc(sizeof(Datum) * Max(l->nEntries - l->ei, 1));
						bool	   *enulls = palloc(sizeof(bool) * Max(l->nEntries - l->ei, 1));
						int			k = 0;
						int			dims[1];
						int			lbs[1] = {1};
						ArrayType  *arr;

						do
						{
							uint32		d = l->defs[l->ei];

							if (d == (uint32) l->max_def)
							{
								/*
								 * deleted is always false here: only the field-id readers pass
								 * skipPos, and they bind scalars and IMP_NESTED tops, never
								 * IMP_LIST (#1874, #2118).
								 */
								elems[k] = pq_take_value(l, !deleted);
								enulls[k] = false;
							}
							else
							{
								elems[k] = (Datum) 0;
								enulls[k] = true;
							}
							k++;
							l->ei++;
						} while (l->ei < l->nEntries && l->reps[l->ei] != 0);

						dims[0] = k;
						arr = construct_md_array(elems, enulls, 1, dims, lbs,
												 tp->elemtype, tp->elemlen,
												 tp->elembyval, tp->elemalign);
						slot->tts_values[tp->attno] = PointerGetDatum(arr);
						slot->tts_isnull[tp->attno] = false;
					}
				}
				else			/* IMP_STRUCT */
				{
					TupleDesc	sd = tp->structDesc;
					Datum	   *fv = palloc(sizeof(Datum) * sd->natts);
					bool	   *fn = palloc(sizeof(bool) * sd->natts);
					bool		structNull = false;
					int			a;

					for (a = 0; a < sd->natts; a++)
					{
						int			li = tp->fieldLeaf[a];
						ImpLeaf    *l;
						uint32		d;

						if (li < 0)
						{
							fv[a] = (Datum) 0;
							fn[a] = true;
							continue;
						}
						l = &leaves[li];
						pq_require_entry(l);
						d = l->defs[l->ei];

						/*
						 * Below the struct's own def, the struct or a parent of
						 * it is NULL, and every field agrees. A REQUIRED struct
						 * with no nullable parent has nullDef 0 and is never
						 * NULL: there a def of 0 is a NULL field (#2079).
						 */
						if (d < (uint32) tp->nullDef)
							structNull = true;
						if (d == (uint32) l->max_def)
						{
							/*
							 * deleted is always false here: only the field-id readers pass
							 * skipPos, and they bind scalars and IMP_NESTED tops, never
							 * IMP_STRUCT (#1874, #2118).
							 */
							fv[a] = pq_take_value(l, !deleted);
							fn[a] = false;
						}
						else
						{
							fv[a] = (Datum) 0;
							fn[a] = true;
						}
						l->ei++;
					}

					if (structNull)
						slot->tts_isnull[tp->attno] = true;
					else
					{
						HeapTuple	htup = heap_form_tuple(sd, fv, fn);

						slot->tts_values[tp->attno] = HeapTupleGetDatum(htup);
						slot->tts_isnull[tp->attno] = false;
					}
				}
			}

			ExecStoreVirtualTuple(slot);

			/*
			 * A deleted row was still fully assembled above, which consumes its
			 * values from the leaf streams; only the sink is withheld.
			 */
			if (!deleted)
			{
				sink(slot, sinkarg);
				total++;
			}
			MemoryContextSwitchTo(rowOld);
			MemoryContextReset(rowCtx);
			CHECK_FOR_INTERRUPTS();
		}
		for (t = 0; t < ntops; t++)
			if (tops[t].kind == IMP_NESTED &&
				(needTop == NULL || needTop[tops[t].attno]))
				nest_check_group_end(&tops[t], leaves, rg);
		grpBase += n;
	}

	MemoryContextDelete(groupCtx);
	MemoryContextDelete(rowCtx);
	return total;
}

/*
 * Read one file's rows into a sink, binding it against tupdesc. Factors the
 * slurp+validate+bind+read sequence shared by the multi-file loops so a directory
 * or glob reads each of its files through the same path a single file takes. The
 * per-file decode buffers are freed by the caller resetting the context this runs
 * in, so a large directory does not accumulate O(total bytes). Returns rows read.
 */
static int64
pq_read_file_into(const char *path, TupleDesc tupdesc, TupleTableSlot *slot,
				  PqRowSink sink, void *sinkarg,
				  const int *field_ids, int nfield,
				  const char *const *nm_names, const int *nm_ids, int nm_count,
				  bool missing_as_null,
				  const uint64 *skipPos, int nSkipPos,
				  const bool *needTop,
				  const PgColumnarNestSpec *const *nested,
				  const PgColumnarObjStoreConfig *cfg,
				  PqMatchBy match, const char *caller)
{
	PqSource	src;
	PqFile		pf;
	ImpTop	   *tops;
	ImpLeaf    *leaves;
	int			ntops;
	int64		n;

	pq_source_open_cfg(path, &src, &pf, cfg);
	pq_check_row_groups(&pf, path);
	if (field_ids != NULL)
		tops = build_imp_targets_by_field_id(tupdesc, &pf, path, field_ids, nfield,
											 nm_names, nm_ids, nm_count,
											 missing_as_null, nested, &leaves, &ntops,
											 caller);
	else
		tops = build_imp_targets(tupdesc, &pf, path, &leaves, &ntops, NULL,
								 match, caller);
	n = pq_read_rows(&pf, &src, tops, ntops, leaves,
					 slot, sink, sinkarg, NULL, needTop, NULL, NULL, NULL,
					 0, pf.nrowgroups, skipPos, nSkipPos, NULL);
	pq_source_close(&src);
	return n;
}

/*
 * Public entry (columnar_parquet_reader.h): read one Parquet file's rows into a
 * tuplestore, projected by field id, dropping rows whose 0-based file ordinal is
 * in the sorted skipPos set (Iceberg position deletes; NULL/0 = keep all). Thin
 * wrapper over the file-local read path so the Iceberg scan can read a data file
 * by field id and apply its deletes without reaching into the reader's internals.
 */
int64
PgColumnarReadParquetByFieldId(const char *path, TupleDesc tupdesc,
							   const int *field_ids, int nfield,
							   Tuplestorestate *tupstore, TupleTableSlot *slot,
							   const uint64 *skipPos, int nSkipPos,
							   const PgColumnarObjStoreConfig *cfg,
							   const char *caller)
{
	return pq_read_file_into(path, tupdesc, slot, pq_tuplestore_sink, tupstore,
							 field_ids, nfield, NULL, NULL, 0, false,
							 skipPos, nSkipPos, NULL, NULL, cfg,
							 PQ_MATCH_POSITION, caller);
}

/*
 * As PgColumnarReadParquetByFieldId, but with Iceberg Column Projection for a
 * data file: (a) a name mapping so a file whose columns carry no field ids
 * binds each id-less column by name from the (nm_names[k] -> nm_ids[k]) table,
 * and (b) a projected field id that is not present in the file resolves to null
 * (a column added to the schema after the file was written, or one the mapping
 * does not bind) rather than erroring. Used for the Iceberg data-file read; the
 * delete-file reads keep the plain entry, where a missing reserved id is a real
 * error.
 */
int64
PgColumnarReadParquetByFieldIdNM(const char *path, TupleDesc tupdesc,
								 const int *field_ids, int nfield,
								 const char *const *nm_names, const int *nm_ids,
								 int nm_count,
								 Tuplestorestate *tupstore, TupleTableSlot *slot,
								 const uint64 *skipPos, int nSkipPos,
								 const bool *needTop,
								 const PgColumnarNestSpec *const *nested,
								 const PgColumnarObjStoreConfig *cfg,
								 const char *caller)
{
	return pq_read_file_into(path, tupdesc, slot, pq_tuplestore_sink, tupstore,
							 field_ids, nfield, nm_names, nm_ids, nm_count,
							 true, skipPos, nSkipPos, needTop, nested, cfg,
							 PQ_MATCH_POSITION, caller);
}

/*
 * The name mapping of PgColumnarReadParquetByFieldIdNM with the missing-id rule
 * of PgColumnarReadParquetByFieldId: an id-less column binds by name, and a
 * requested id that still binds to nothing is an error. The Iceberg
 * equality-delete probe reads the data file's delete columns this way (#2088).
 */
int64
PgColumnarReadParquetByFieldIdNMStrict(const char *path, TupleDesc tupdesc,
									   const int *field_ids, int nfield,
									   const char *const *nm_names,
									   const int *nm_ids, int nm_count,
									   Tuplestorestate *tupstore,
									   TupleTableSlot *slot,
									   const PgColumnarObjStoreConfig *cfg,
									   const char *caller)
{
	return pq_read_file_into(path, tupdesc, slot, pq_tuplestore_sink, tupstore,
							 field_ids, nfield, nm_names, nm_ids, nm_count,
							 false, NULL, 0, NULL, NULL, cfg,
							 PQ_MATCH_POSITION, caller);
}

/*
 * pgcolumnar.import_parquet(rel regclass, path text) -> bigint
 */
Datum
pgcolumnar_import_parquet(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	char	   *path = text_to_cstring(PG_GETARG_TEXT_PP(1));
	Relation	rel;
	TupleDesc	tupdesc;
	TupleTableSlot *slot;
	PqInsertSinkArg sinkarg;
	int64		total = 0;
	List	   *files;
	ListCell   *lc;
	MemoryContext fileCtx;

	if (!has_privs_of_role(GetUserId(), ROLE_PG_READ_SERVER_FILES))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be superuser or a member of the pg_read_server_files role to read a server file")));

	/*
	 * The lock before the checks (#2476). Taking it accepts what committed while
	 * it waited, so a REVOKE or a policy that commits during the wait is seen.
	 * table_open below takes it again, after the paths are resolved.
	 */
	LockRelationOid(relid, RowExclusiveLock);

	/*
	 * INSERT on the target, before any file is opened (#559). The server-file
	 * role above governs reading a file; it says nothing about writing this
	 * relation, so without this a pg_read_server_files member could insert into
	 * any columnar table it cannot INSERT into. The parallel twin already checks
	 * this (columnar_parallel_copy.c:1294).
	 */
	{
		AclResult	ac = pg_class_aclcheck(relid, GetUserId(), ACL_INSERT);

		if (ac != ACLCHECK_OK)
			aclcheck_error(ac, OBJECT_TABLE, get_rel_name(relid));
	}

	/* RLS after the ACL check, matching core's ordering (#563). */
	PgColumnarRequireNoRowSecurity(relid);

	/* resolve the path (file, directory, or glob) before table_open. The
	 * function API has no server object, so a remote listing uses the ambient
	 * environment (cfg NULL), like the object opens on this path. */
	files = pq_resolve_paths(path, NULL);

	rel = table_open(relid, RowExclusiveLock);

	/*
	 * DOES IT HAVE STORAGE (#1263)? Not "is it columnar": import_parquet
	 * deliberately accepts a HEAP target and several suites rely on it
	 * (native_parquet_units imports into a plain `CREATE TABLE imp_ms (t
	 * timestamp)`), which is where it differs from import_arrow. Guarding on
	 * PgColumnarIsColumnarRelation here rejected those with 42809 and broke
	 * four suites.
	 *
	 * The property the crash actually needs is storage. A PARTITIONED table
	 * may carry relam = pgcolumnar from PostgreSQL 17 and has relfilenode 0;
	 * this function reached table_slot_create and the insert sink on it and
	 * took the backend down with SIGSEGV -- signal 11, on builds with asserts
	 * OFF as well, so it crashed production rather than answering wrong.
	 *
	 * RELKIND_HAS_STORAGE is the same predicate #1261 chose one level up, and
	 * for the same reason: it admits a matview and a heap and excludes the
	 * partitioned parent.
	 */
	if (!RELKIND_HAS_STORAGE(rel->rd_rel->relkind))
	{
		char		nm[NAMEDATALEN];

		strlcpy(nm, RelationGetRelationName(rel), NAMEDATALEN);
		table_close(rel, RowExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("cannot import into relation \"%s\"", nm),
				 errdetail("It has no storage of its own.")));
	}

	tupdesc = RelationGetDescr(rel);
	slot = table_slot_create(rel, NULL);

	sinkarg.rel = rel;
	sinkarg.cid = GetCurrentCommandId(true);
	sinkarg.stored = 0;
	sinkarg.ins = PgColumnarImportBegin(rel);
	/* insert every resolved file's rows; the per-file decode is bounded by
	 * fileCtx. Each file is bound against the target's descriptor, so a directory
	 * whose files disagree with the table errors rather than importing garbage. */
	fileCtx = AllocSetContextCreate(CurrentMemoryContext,
									"pgcolumnar import_parquet file",
									ALLOCSET_DEFAULT_SIZES);
	foreach(lc, files)
	{
		MemoryContext old = MemoryContextSwitchTo(fileCtx);

		(void) pq_read_file_into((char *) lfirst(lc), tupdesc, slot,
								   pq_insert_sink, &sinkarg, NULL, 0,
								   NULL, NULL, 0, false, NULL, 0, NULL, NULL, NULL,
								   PQ_MATCH_POSITION, "pgcolumnar.import_parquet");
		MemoryContextSwitchTo(old);
		MemoryContextReset(fileCtx);
	}
	MemoryContextDelete(fileCtx);

	PgColumnarImportEnd(sinkarg.ins);

	/* the rows written, as COPY counts them: not those a BEFORE trigger skipped */
	total = sinkarg.stored;

	ExecDropSingleTupleTableSlot(slot);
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

	PG_RETURN_INT64(total);
}

static Datum pq_read_parquet_srf(FunctionCallInfo fcinfo, PqMatchBy match,
								 bool fieldIdArg, bool hive);

static char *pq_partition_root(const char *path);
static bool *pq_hive_partition_mask(List *files, const char *root,
									TupleDesc tupdesc, int *ncols);
static int64 pq_read_file_partitioned(const char *file, const char *root,
									  TupleDesc tupdesc, TupleTableSlot *slot,
									  PqRowSink sink, void *sinkarg,
									  const bool *partMask, PqMatchBy match,
									  const char *caller);

/*
 * pgcolumnar.read_parquet(path text [, field_ids int[]]) returns setof record
 * pgcolumnar.read_parquet(path text, hive_partitioning boolean) returns setof record
 *
 * Stream a server-side Parquet file's rows in place, without importing. The caller
 * supplies a column definition list:
 *
 *   SELECT * FROM pgcolumnar.read_parquet('/data/f.parquet') AS t(id int, name text);
 *
 * Without field_ids, each declared column is bound to the file column of the
 * same name (#2109): any subset, in any order, and only those columns are read.
 * With field_ids, output column i is bound to the file column whose Parquet
 * field id equals field_ids[i] -- a projection that reads only those columns, in
 * the given order, regardless of the file's own column order (#388 phase 3c).
 * Superuser only (reads a server-side file); materialize-mode SRF.
 *
 * With hive_partitioning true (#2107), a declared column whose name is a
 * key=value directory component below the path's root reads its value from the
 * path (pq_hive_partition_mask), and the other columns bind by name as without
 * it. The three overloads share this entry; the second argument's type, not
 * the argument count, tells them apart.
 */
Datum
pgcolumnar_read_parquet(PG_FUNCTION_ARGS)
{
	bool		hiveArg = (PG_NARGS() >= 2 &&
						   get_fn_expr_argtype(fcinfo->flinfo, 1) == BOOLOID);

	return pq_read_parquet_srf(fcinfo, PQ_MATCH_NAME,
							   PG_NARGS() >= 2 && !hiveArg,
							   hiveArg && PG_GETARG_BOOL(1));
}

/*
 * pgcolumnar.read_parquet(path text, match_by text) returns setof record
 * pgcolumnar.read_parquet(path text, match_by text, hive_partitioning boolean)
 *
 * match_by is 'name' (the default above), 'name_ci' (ASCII letters compared
 * without case) or 'position', the binding every reader used before #2109: the
 * declared columns are all the file's leaf columns, in file order. A second
 * argument written as an untyped literal resolves to this overload, not to the
 * field_ids one, so '{1,2}' arrives here and is refused with a hint rather than
 * read some other way.
 *
 * The three-argument form combines a binding with hive_partitioning (#2107):
 * the partition columns are skipped by every binding, and the others bind as
 * match_by says.
 */
Datum
pgcolumnar_read_parquet_match(PG_FUNCTION_ARGS)
{
	char	   *value = text_to_cstring(PG_GETARG_TEXT_PP(1));
	PqMatchBy	match;

	if (!pq_parse_match_by(value, &match))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid match_by value \"%s\"", value),
				 errhint("match_by is 'name', 'name_ci' or 'position'. To read by field id, pass an integer array: read_parquet(path, ARRAY[...]).")));
	return pq_read_parquet_srf(fcinfo, match, false,
							   PG_NARGS() >= 3 && PG_GETARG_BOOL(2));
}

static Datum
pq_read_parquet_srf(FunctionCallInfo fcinfo, PqMatchBy match, bool fieldIdArg,
					bool hive)
{
	char	   *path = text_to_cstring(PG_GETARG_TEXT_PP(0));
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	TupleDesc	retdesc;
	Tuplestorestate *tupstore;
	TupleTableSlot *slot;
	MemoryContext oldContext;
	MemoryContext fileCtx;
	List	   *files;
	ListCell   *lc;
	int		   *field_ids = NULL;
	int			nfield = 0;
	char	   *root;
	bool	   *partMask = NULL;
	int			nPart = 0;

	/* optional field_ids int[]: switches binding from by-name to by-field-id */
	if (fieldIdArg && !PG_ARGISNULL(1))
	{
		ArrayType  *arr = PG_GETARG_ARRAYTYPE_P(1);
		Datum	   *elems;
		bool	   *nulls;
		int			k;

		if (ARR_HASNULL(arr))
			ereport(ERROR,
					(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
					 errmsg("field_ids must not contain NULL")));
		deconstruct_array(arr, INT4OID, sizeof(int32), true, TYPALIGN_INT,
						  &elems, &nulls, &nfield);
		if (nfield == 0)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("field_ids must not be empty")));
		field_ids = (int *) palloc(sizeof(int) * nfield);
		for (k = 0; k < nfield; k++)
			field_ids[k] = DatumGetInt32(elems[k]);
	}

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
				 errmsg("pgcolumnar.read_parquet requires a column definition list"),
				 errhint("Call it as SELECT * FROM pgcolumnar.read_parquet(path) AS t(col1 type1, ...).")));

	files = pq_resolve_paths(path, NULL);
	root = pq_partition_root(path);

	oldContext = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	retdesc = CreateTupleDescCopy(retdesc);
	tupstore = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = retdesc;
	MemoryContextSwitchTo(oldContext);

	slot = MakeSingleTupleTableSlot(retdesc, &TTSOpsVirtual);
	if (hive)
		partMask = pq_hive_partition_mask(files, root, retdesc, &nPart);

	/* read each resolved file into the one tuplestore; the per-file decode is
	 * bounded by fileCtx, reset between files. Every file is bound against the
	 * same declared descriptor, so a mismatched file in a directory errors. */
	fileCtx = AllocSetContextCreate(CurrentMemoryContext,
									"pgcolumnar read_parquet file",
									ALLOCSET_DEFAULT_SIZES);
	foreach(lc, files)
	{
		MemoryContext old = MemoryContextSwitchTo(fileCtx);

		if (field_ids != NULL)
			(void) pq_read_file_into((char *) lfirst(lc), retdesc, slot,
									 pq_tuplestore_sink, tupstore, field_ids, nfield,
									 NULL, NULL, 0, false, NULL, 0, NULL, NULL, NULL,
									 match, "pgcolumnar.read_parquet");
		else
			(void) pq_read_file_partitioned((char *) lfirst(lc), root, retdesc,
											slot, pq_tuplestore_sink, tupstore,
											partMask, match,
											"pgcolumnar.read_parquet");
		MemoryContextSwitchTo(old);
		MemoryContextReset(fileCtx);
	}
	MemoryContextDelete(fileCtx);
	ExecDropSingleTupleTableSlot(slot);

	PG_RETURN_NULL();
}

/*
 * Advance *cursor past the schema subtree that starts there (pre-order) and
 * return how many leaves it holds. walk_schema has already walked this tree at
 * open, so it is well formed; the stack check guards the recursion all the same.
 */
static int
pq_skip_subtree(const PqFile *pf, int *cursor)
{
	int			nchild;
	int			nleaf = 0;
	int			c;

	check_stack_depth();
	if (*cursor >= pf->nelems)
		return 0;
	nchild = pf->elems[(*cursor)++].num_children;
	if (nchild == 0)
		return 1;
	for (c = 0; c < nchild; c++)
		nleaf += pq_skip_subtree(pf, cursor);
	return nleaf;
}

/*
 * The type a leaf reads as when read_parquet takes it as one declared column:
 * its scalar type, or that type's array type when the leaf repeats once. NULL
 * when the leaf has no mapping, and for a leaf under two or more repeated levels
 * (a list of lists), which no declared type reads faithfully.
 */
static char *
pq_leaf_read_type(const PqLeafInfo *leaf)
{
	Oid			typid;
	int32		typmod;

	if (!pq_leaf_to_pgtype(leaf->sc, &typid, &typmod))
		return NULL;
	if (leaf->max_rep == 0)
		return format_type_extended(typid, typmod, FORMAT_TYPE_TYPEMOD_GIVEN);
	if (leaf->max_rep == 1 && OidIsValid(get_array_type(typid)))
		return format_type_extended(get_array_type(typid), typmod,
									FORMAT_TYPE_TYPEMOD_GIVEN);
	return NULL;
}

/*
 * Does read_parquet read the top-level column `top` as ONE declared column
 * (#1893)? Its leaves are pf->leaves[first .. first + nleaf - 1]. If so, set
 * *type to the type to declare and return true:
 *
 *   - a scalar leaf: its PostgreSQL type (NULL when it has no mapping), or its
 *     array type for a top-level repeated primitive, the legacy two-level list;
 *   - a list of one scalar leaf: that type's array type, e.g. bigint[];
 *   - a struct of scalar fields: "composite (a bigint, b text)", the field list
 *     of the composite type to create.
 *
 * Return false for any other nesting: a map, a list of structs, a struct of a
 * struct, a struct holding a list. read_parquet reads such a column as one
 * declared column per leaf, bound by the leaf's dotted path (#2109) or by
 * position, and parquet_schema lists
 * it that way (pq_schema_leaf_rows).
 */
static bool
pq_describe_top(const PqFile *pf, const PqSchemaCol *top, int first, int nleaf,
				char **type)
{
	Oid			typid;
	int32		typmod;
	int			i;
	StringInfoData buf;

	*type = NULL;
	if (top->num_children == 0)
	{
		*type = pq_leaf_read_type(&pf->leaves[first]);
		return true;
	}

	if (top->repetition == 2 ||
		top->converted_type == PQ_CT_MAP || top->converted_type == PQ_CT_MAP_KEY_VALUE)
		return false;

	/*
	 * A list of one scalar leaf: the leaf sits in the repeated group right
	 * under the column (depth 3), or is that group itself (depth 2). A deeper
	 * single leaf is a list of a one-field struct or a struct holding a list;
	 * those read the same way, but as a leaf, so they list by the leaf's path.
	 */
	if (nleaf == 1 && pf->leaves[first].max_rep == 1 && pf->leaves[first].depth <= 3)
	{
		*type = pq_leaf_read_type(&pf->leaves[first]);
		return *type != NULL;
	}

	/* a struct whose children are all non-repeated scalar leaves with a type */
	if (nleaf != top->num_children)
		return false;
	for (i = first; i < first + nleaf; i++)
		if (pf->leaves[i].max_rep != 0 || pf->leaves[i].depth != 2 ||
			!pq_leaf_to_pgtype(pf->leaves[i].sc, &typid, &typmod))
			return false;

	initStringInfo(&buf);
	appendStringInfoString(&buf, "composite (");
	for (i = first; i < first + nleaf; i++)
	{
		const PqSchemaCol *f = pf->leaves[i].sc;

		(void) pq_leaf_to_pgtype(f, &typid, &typmod);
		appendStringInfo(&buf, "%s%s %s", i > first ? ", " : "",
						 quote_identifier(f->name != NULL ? f->name : ""),
						 format_type_extended(typid, typmod, FORMAT_TYPE_TYPEMOD_GIVEN));
	}
	appendStringInfoChar(&buf, ')');
	*type = buf.data;
	return true;
}

/* one parquet_schema row */
static void
pq_schema_row(Tuplestorestate *tupstore, TupleDesc retdesc, const char *name,
			  const char *type, bool nullable, int field_id)
{
	Datum		values[4];
	bool		nulls[4] = {false, false, false, false};

	values[0] = CStringGetTextDatum(name);
	if (type != NULL)
		values[1] = CStringGetTextDatum(type);
	else
		nulls[1] = true;
	values[2] = BoolGetDatum(nullable);
	/* field_id (#388): NULL when the writer emitted none; 0 is a real id */
	if (field_id >= 0)
		values[3] = Int32GetDatum(field_id);
	else
		nulls[3] = true;
	tuplestore_putvalues(tupstore, retdesc, values, nulls);
}

/*
 * List the schema subtree at *cursor one row per leaf (#1893 review), for a
 * column read_parquet reads as one declared column per leaf. Each row is named
 * by the leaf's path from the top-level column, joined with dots, as Parquet's
 * path_in_schema names the column chunk ("m.key_value.key"). Its type is the
 * leaf's read type, its field_id the leaf's own. It is nullable when an OPTIONAL
 * element sits on the path above the first repeated one: below that, a null
 * makes an array element null, not the declared column.
 */
static void
pq_schema_leaf_rows(const PqFile *pf, int *cursor, int *lf, const char *prefix,
					bool nullable, bool repeated,
					Tuplestorestate *tupstore, TupleDesc retdesc)
{
	const PqSchemaCol *e;
	const char *ename;
	char	   *name;
	int			c;

	check_stack_depth();
	if (*cursor >= pf->nelems || *lf >= pf->ncols)
		return;					/* walk_schema accepted the tree, so unreachable */
	e = &pf->elems[(*cursor)++];
	ename = e->name != NULL ? e->name : "";
	name = prefix != NULL ? psprintf("%s.%s", prefix, ename) : pstrdup(ename);
	if (!repeated && e->repetition == 1)
		nullable = true;
	if (e->repetition == 2)
		repeated = true;

	if (e->num_children == 0)
	{
		pq_schema_row(tupstore, retdesc, name, pq_leaf_read_type(&pf->leaves[*lf]),
					  nullable, e->field_id);
		(*lf)++;
		return;
	}
	for (c = 0; c < e->num_children; c++)
		pq_schema_leaf_rows(pf, cursor, lf, name, nullable, repeated,
							tupstore, retdesc);
}

/*
 * pgcolumnar.parquet_schema(path text)
 *     -> table(column_name text, data_type text, nullable bool, field_id int)
 *
 * Read a server-side Parquet file's footer and report its columns with the
 * PostgreSQL type each maps to (see pq_leaf_to_pgtype). This is the schema half
 * of the external-Parquet scan core: it shares the file open/parse and type
 * inference the data path will use, and lets a caller inspect a file (and the
 * round-trip test confirm exported types) without importing it. A leaf whose
 * physical type has no supported mapping is reported with data_type NULL.
 *
 * The rows are the column definition list read_parquet needs, one declared
 * column per row (#1893). A top-level column read_parquet reads as one column
 * (a scalar, a list of a scalar, a struct of scalars) is one row under its own
 * name; see pq_describe_top. Other nesting reads leaf by leaf, so it is one row
 * per leaf, named by the leaf's path; see pq_schema_leaf_rows.
 */
Datum
pgcolumnar_parquet_schema(PG_FUNCTION_ARGS)
{
	char	   *path = text_to_cstring(PG_GETARG_TEXT_PP(0));
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	PqSource	src;
	PqFile		pf;
	TupleDesc	retdesc;
	Tuplestorestate *tupstore;
	MemoryContext oldContext;
	int			i;
	int			cursor;
	int			lf;

	if (!has_privs_of_role(GetUserId(), ROLE_PG_READ_SERVER_FILES))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be superuser or a member of the pg_read_server_files role to read a server file")));

	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) ||
		!(rsinfo->allowedModes & SFRM_Materialize))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("set-valued function called in context that cannot accept a set")));

	/* describe the first resolved file; a directory/glob is assumed uniform */
	path = (char *) linitial(pq_resolve_paths(path, NULL));

	/* the schema lives in the footer, so the body is never read */
	pq_source_open(path, &src, &pf);
	pq_source_close(&src);

	retdesc = CreateTemplateTupleDesc(4);
	TupleDescInitEntry(retdesc, 1, "column_name", TEXTOID, -1, 0);
	TupleDescInitEntry(retdesc, 2, "data_type", TEXTOID, -1, 0);
	TupleDescInitEntry(retdesc, 3, "nullable", BOOLOID, -1, 0);
	TupleDescInitEntry(retdesc, 4, "field_id", INT4OID, -1, 0);

	oldContext = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	tupstore = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = retdesc;
	MemoryContextSwitchTo(oldContext);

	/*
	 * One row per top-level column, the root's children in pre-order (#1893);
	 * a column read_parquet reads leaf by leaf gets one row per leaf.
	 */
	cursor = 1;
	lf = 0;
	for (i = 0; i < pf.ntop && cursor < pf.nelems; i++)
	{
		PqSchemaCol *sc = &pf.elems[cursor];
		int			start = cursor;
		int			first = lf;
		int			nleaf = pq_skip_subtree(&pf, &cursor);
		char	   *type;

		lf += nleaf;
		if (nleaf == 0 || lf > pf.ncols)
			break;				/* walk_schema accepted the tree, so unreachable */

		if (!pq_describe_top(&pf, sc, first, nleaf, &type))
		{
			int			leaf = first;

			cursor = start;
			pq_schema_leaf_rows(&pf, &cursor, &leaf, NULL, false, false,
								tupstore, retdesc);
			cursor = start;
			(void) pq_skip_subtree(&pf, &cursor);
			continue;
		}

		/*
		 * A scalar is nullable iff it is OPTIONAL somewhere above the leaf. A
		 * nested column is nullable iff the column itself is OPTIONAL: a null
		 * list element or struct field does not make the column value null.
		 */
		pq_schema_row(tupstore, retdesc, sc->name != NULL ? sc->name : "", type,
					  sc->num_children == 0 ? pf.leaves[first].max_def > 0
					  : sc->repetition == 1,
					  sc->field_id);
	}

	PG_RETURN_NULL();
}

/* -------------------------------------------------------------------------
 * Parquet foreign-data wrapper (Phase G). A foreign table over a single Parquet
 * file: its column definitions are bound against the file's leaves exactly as
 * read_parquet's column list is, and rows are produced through the same scan
 * core. Read-only, superuser (reads a server-side file). The single required
 * table option is "path". Projection and predicate pushdown are a follow-on; this
 * surface returns full rows and lets the executor project and filter.
 *
 *   CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet;
 *   CREATE FOREIGN TABLE ft (id int, name text) SERVER pq
 *       OPTIONS (path '/data/f.parquet');
 * ------------------------------------------------------------------------- */

/*
 * per-scan state: streaming, one row group at a time (#620). Begin resolves the
 * file list and prunes but decodes nothing; each refill decodes the next
 * non-skipped row group of the current file into a bounded one-group tuplestore,
 * which Iterate drains. Memory is one row group, not the whole file, and a LIMIT
 * stops the scan after the groups it consumed. readslot is a minimal-tuple slot
 * the tuplestore drains into; each row is then copied into the scan slot, whose
 * ops are not guaranteed to be minimal-tuple.
 *
 * The whole-file materialize is retained only for read_parquet, which is an
 * SFRM_Materialize SRF (see pq_read_file_into); this cursor is the FDW's.
 */
typedef struct PqPred PqPred;	/* a compiled restriction clause (#2120) */

typedef struct PqFdwScanState
{
	Tuplestorestate *tupstore;	/* holds one decoded row group at a time */
	TupleTableSlot *readslot;
	TupleTableSlot *rowslot;	/* virtual slot pq_read_rows assembles into */

	/* the scan-wide inputs, resolved once in Begin and reused across refills */
	List	   *files;			/* resolved paths, after pq_resolve_paths */
	int			nfiles;
	char	   *path;			/* the table's declared path option */
	TupleDesc	tupdesc;
	PqMatchBy	match;			/* the match_by option (#2109) */
	PgColumnarObjStoreConfig oscfg;
	ForeignScanState *node;		/* for projection/skip pushdown helpers */
	MemoryContext fileCtx;		/* per-file decode buffers; reset per file */

	/* partition machinery, compiled once, applied to each file */
	char	   *partRoot;		/* the path's partition root (pq_partition_root) */
	bool	   *partMask;
	bool		partInferred;	/* partMask came from hive_partitioning (#2107) */
	int			nPart;
	List	   *partQuals;
	TupleTableSlot *partSlot;
	ExprContext *partEcontext;	/* private per-file ExprContext (#2625) */

	/* the streaming cursor */
	int			fileIdx;		/* next file to open (0..nfiles) */
	bool		srcOpen;		/* is src/pf below a live open file */
	int			curRg;			/* next row group of the open file to decode */
	PqSource	src;			/* the open file's source (remote handle here) */
	PqFile		pf;				/* the open file's footer */
	ImpTop	   *tops;
	ImpLeaf    *leaves;
	int			ntops;
	bool	   *skipGroup;		/* per-group predicate-pushdown skip, this file */
	bool	   *needTop;		/* projection: which attributes to decode */
	Datum	   *partVals;		/* this file's partition-column values */
	bool	   *partHas;
	bool	   *partNull;

	int			groupsTotal;	/* row groups across all files */
	int			groupsSkipped;	/* skipped by predicate pushdown */
	int			groupsDecoded;	/* row groups actually decoded (work done, #620) */
	int			colsTotal;		/* top-level columns (same across files) */
	int			colsRead;		/* decoded after projection pushdown */
	int			filesRead;		/* files the path resolved to, after pruning */
	int			filesPruned;	/* dropped by a partition predicate, never opened */

	/* #2120: the open file's compiled predicates, and what they skipped */
	PqPred	   *preds;
	int			npreds;
	MemoryContext selCtx;		/* a row group's page selection; reset per group */
	int			groupsBloomSkipped; /* of groupsSkipped, by a bloom filter only */
	int			bloomProbed;	/* bloom filters consulted */
	int			pageIndexGroups;	/* row groups whose page index was consulted */
	int64		pagesSkipped;	/* data pages not decoded, over every column */
}			PqFdwScanState;

/* a named option of a foreign table, or NULL if unset */
static char *
pqfdw_get_option(Oid foreigntableid, const char *name)
{
	ForeignTable *ft = GetForeignTable(foreigntableid);
	ListCell   *lc;

	foreach(lc, ft->options)
	{
		DefElem    *def = (DefElem *) lfirst(lc);

		if (strcmp(def->defname, name) == 0)
			return defGetString(def);
	}
	return NULL;
}

/*
 * The table's path option, with s3a:// and s3n:// rewritten to s3:// (#1930).
 * pq_resolve_paths rewrites them too, but the scan also keeps this path as the
 * Hive partition root, which must be spelled as the resolved files are: a root
 * of s3a://b/t/ would match no s3://b/t/... file, and the components above the
 * root would then count as partition values.
 */
static char *
pqfdw_get_path(Oid foreigntableid)
{
	return (char *) PgColumnarS3Alias(pqfdw_get_option(foreigntableid, "path"));
}

/*
 * The match_by table option (#2109): 'name' when unset. The validator refused
 * any other word when the option was set, so a failed parse here means the
 * catalog was written around it, and it is refused the same way.
 */
static PqMatchBy
pqfdw_match_by(Oid foreigntableid)
{
	char	   *raw = pqfdw_get_option(foreigntableid, "match_by");
	PqMatchBy	match = PQ_MATCH_NAME;

	if (raw != NULL && !pq_parse_match_by(raw, &match))
		ereport(ERROR,
				(errcode(ERRCODE_FDW_INVALID_ATTRIBUTE_VALUE),
				 errmsg("invalid value for option \"match_by\": \"%s\"", raw),
				 errhint("Valid values are \"name\", \"name_ci\" and \"position\".")));
	return match;
}

/*
 * The hive_partitioning table option (#2107): false when unset. The validator
 * refused any other value, so a failed parse means the catalog was written
 * around it, and it is refused the same way.
 */
static bool
pqfdw_hive_partitioning(Oid foreigntableid)
{
	char	   *raw = pqfdw_get_option(foreigntableid, "hive_partitioning");
	bool		on = false;

	if (raw != NULL && !parse_bool(raw, &on))
		ereport(ERROR,
				(errcode(ERRCODE_FDW_INVALID_ATTRIBUTE_VALUE),
				 errmsg("invalid value for option \"hive_partitioning\": \"%s\"", raw),
				 errhint("Valid values are \"true\" and \"false\".")));
	return on;
}

/*
 * Hive-style partitioning: a path like /data/events/dt=2026-01-01/region=eu/f.parquet
 * carries column values in its directory names. Here the columns are DECLARED,
 * through the partition_columns table option. Inference guesses which components
 * are partitions, and a wrong guess silently changes which rows a query returns,
 * so it is opt-in: the hive_partitioning option (#2107, pq_hive_partition_mask),
 * which still infers only columns the table declares.
 *
 * Returns a natts-sized mask of which attributes are partition columns, and NULL
 * when the option is unset. Unknown names are an error: a typo must not silently
 * degrade into "no partitioning".
 */
static bool *
pqfdw_partition_mask(Oid foreigntableid, TupleDesc tupdesc, int *ncols)
{
	char	   *raw = pqfdw_get_option(foreigntableid, "partition_columns");
	List	   *names = NIL;
	ListCell   *lc;
	bool	   *mask;

	*ncols = 0;
	if (raw == NULL)
		return NULL;

	if (!SplitIdentifierString(pstrdup(raw), ',', &names))
		ereport(ERROR,
				(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
				 errmsg("\"partition_columns\" is not a valid comma-separated column list")));

	mask = (bool *) palloc0(sizeof(bool) * Max(tupdesc->natts, 1));
	foreach(lc, names)
	{
		char	   *nm = (char *) lfirst(lc);
		int			i;
		bool		found = false;

		for (i = 0; i < tupdesc->natts; i++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, i);

			if (att->attisdropped)
				continue;
			if (strcmp(NameStr(att->attname), nm) == 0)
			{
				if (mask[i])
					ereport(ERROR,
							(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
							 errmsg("column \"%s\" is listed twice in \"partition_columns\"",
									nm)));
				mask[i] = true;
				(*ncols)++;
				found = true;
				break;
			}
		}
		if (!found)
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_COLUMN),
					 errmsg("column \"%s\" named in \"partition_columns\" does not exist",
							nm)));
	}
	if (*ncols == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
				 errmsg("\"partition_columns\" cannot be empty")));
	return mask;
}

/*
 * The marker Hive and Spark write for a null partition value. A directory named
 * dt=__HIVE_DEFAULT_PARTITION__ means the column is null for those rows, not that
 * it holds that string, and every reader in this ecosystem treats it that way.
 */
#define PQ_HIVE_NULL_PARTITION "__HIVE_DEFAULT_PARTITION__"

/*
 * Percent-decode a partition value.
 *
 * A path component cannot contain a slash, and an equals sign in a value would be
 * ambiguous against the key separator, so writers percent-encode those and any
 * character they consider unsafe. Decoding is therefore part of reading the value,
 * not a nicety: a value written as a%3Db is the string "a=b", and reading it
 * literally gives a different value with no error.
 *
 * Only a well-formed %XX with two hex digits is decoded. A stray percent is left
 * alone rather than treated as an error, because a value that legitimately
 * contains one and was written by something that does not encode is more likely
 * than a corrupt path.
 *
 * Two things the decoding itself must refuse, because percent-encoding can carry
 * any byte and the value ends up in a PostgreSQL text datum:
 *
 * - An embedded NUL. Everything downstream is a C string, so %00 would truncate
 *   the value silently; for a typed column the short text usually fails to parse,
 *   but for text or varchar it lands as a quietly different value. The explicit
 *   check below is for the diagnosis, not the detection: pg_verifymbstr also
 *   rejects an embedded NUL, verified by removing this check and watching the
 *   same file fail with "invalid byte sequence for encoding UTF8: 0x00". This
 *   message names the file and says what is wrong with it, so it is kept, but no
 *   test can isolate it from the encoding check and none claims to.
 * - A byte sequence invalid in the server encoding. textin does not validate
 *   encoding, so %FF in a UTF-8 database would admit invalid text that then flows
 *   into result sets, comparisons and indexes. PostgreSQL validates
 *   externally-sourced text at the boundary for this reason, which is what COPY
 *   does with pg_verifymbstr, and this is the same boundary.
 *
 * The hex tests are ASCII-only rather than the ctype macros, whose behaviour is
 * locale-dependent in principle.
 */
static inline bool
pq_is_hex(char c)
{
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') ||
		(c >= 'A' && c <= 'F');
}

static inline int
pq_hex_val(char c)
{
	if (c >= '0' && c <= '9')
		return c - '0';
	if (c >= 'a' && c <= 'f')
		return c - 'a' + 10;
	return c - 'A' + 10;
}

static char *
pq_percent_decode(const char *src, const char *file)
{
	char	   *out = palloc(strlen(src) + 1);
	const char *in = src;
	char	   *o = out;

	while (*in != '\0')
	{
		if (in[0] == '%' && pq_is_hex(in[1]) && pq_is_hex(in[2]))
		{
			int			b = (pq_hex_val(in[1]) << 4) | pq_hex_val(in[2]);

			if (b == 0)
				ereport(ERROR,
						(errcode(ERRCODE_FDW_INVALID_DATA_TYPE),
						 errmsg("partition value in \"%s\" contains an encoded null byte",
								file)));
			*o++ = (char) b;
			in += 3;
		}
		else
			*o++ = *in++;
	}
	*o = '\0';

	/* the same check COPY makes on text arriving from outside the server */
	pg_verifymbstr(out, o - out, false);
	return out;
}

/*
 * The part of a file's path after the partition root, or NULL when the file
 * does not start with the root. A remote scheme is compared without case: the
 * root folds it (pq_partition_root), and so does every key a listing returns,
 * but an exact key is read as written, with no LIST (pq_resolve_paths), so its
 * path can keep S3:// or HTTPS:// while its root is s3:// or https://. After
 * the scheme the comparison keeps case, as S3 keys and local paths do.
 */
static const char *
pq_partition_rel(const char *root, const char *file)
{
	size_t		rootlen = strlen(root);
	const char *colon = strstr(root, "://");
	size_t		schemelen = 0;

	if (colon != NULL && PgColumnarPathIsRemote(root))
		schemelen = (colon - root) + 3;
	if (strlen(file) < rootlen ||
		pg_strncasecmp(file, root, schemelen) != 0 ||
		strncmp(file + schemelen, root + schemelen, rootlen - schemelen) != 0)
		return NULL;
	return file + rootlen;
}

/*
 * The directory part of a file's path below the partition root, as a palloc'd
 * string of '/'-separated components (possibly empty), or NULL when the file
 * is not under the root and `strict` is false.
 *
 * Only the directory components between the declared root and the file are
 * partition components. Scanning the whole absolute path would let a component
 * above the root decide a column (a root under /exports/region=eu would set
 * "region" for every file), and would let a file literally named
 * dt=2026-01-02.parquet set "dt" from its own basename.
 */
static char *
pq_partition_dirs(const char *root, const char *file, bool strict)
{
	const char *rel = pq_partition_rel(root, file);
	char	   *work;
	char	   *base;

	/*
	 * Every file comes from listing the root or is the root itself
	 * (pq_resolve_paths and pq_partition_root fold, alias and unescape the
	 * path the same way), so each starts with it. Should one not, its whole
	 * path would count, and a key=value above the root would silently change
	 * the rows: refuse when the columns are read from the path. The hint with
	 * hive_partitioning off passes strict = false, as a hint must never fail
	 * a read that would succeed without it.
	 */
	if (rel == NULL)
	{
		if (!strict)
			return NULL;
		elog(ERROR, "file \"%s\" is not under the partition root \"%s\"",
			 file, root);
	}
	work = pstrdup(rel);
	base = strrchr(work, '/');
	if (base != NULL)
		*base = '\0';			/* drop the file name itself */
	else
		*work = '\0';			/* the file sits directly in the root */
	return work;
}

/*
 * The partition root of a path option or read_parquet argument (#2107): the
 * path itself for a file, a directory or a prefix, and for a pattern the literal
 * head up to the last '/' before the first glob character. A file the pattern
 * matches starts with that head, so the components after it are the ones the
 * pattern walked, and only those can be partition components. Before #2107 the
 * foreign table used the whole pattern as its root, which no file starts with,
 * so every component of the absolute path counted, including those above it.
 *
 * A local pattern is globbed in its folded form (pq_local_glob_fold), so the
 * files it returns start with the folded head, and the root is taken from that.
 */
static char *
pq_partition_root(const char *path)
{
	const char *p;
	const char *meta;

	path = PgColumnarS3Alias(path);
	if (PgColumnarPathIsRemote(path))
	{
		/* the scheme matches in any case, and the listed keys spell it lowercase */
		char	   *lc = pstrdup(path);
		char	   *c;

		for (c = lc; *c != '\0' && *c != ':'; c++)
			*c = pg_tolower((unsigned char) *c);
		path = lc;
		meta = pq_remote_glob_start(path);
	}
	else if (pq_has_glob_meta(path))
	{
		/*
		 * glob(3) reads a backslash as quoting the next character and returns
		 * the names unquoted, so the root is the head before the first
		 * unquoted metacharacter, with its quoting removed: the files of
		 * a\b/x?.parquet start with ab/, not a\b/.
		 */
		const char *c;
		char	   *head;
		char	   *o;

		path = pq_local_glob_fold(path);
		meta = NULL;
		for (c = path; *c != '\0'; c++)
		{
			if (*c == '\\' && c[1] != '\0')
				c++;
			else if (strchr("*?[", *c) != NULL)
			{
				meta = c;
				break;
			}
		}
		if (meta != NULL)
		{
			for (p = meta; p > path && *p != '/'; p--)
				;
			meta = (*p == '/') ? p + 1 : path;
		}
		else
			meta = path + strlen(path);
		head = o = palloc(meta - path + 1);
		for (c = path; c < meta; c++)
		{
			if (*c == '\\' && c + 1 < meta)
				c++;
			*o++ = *c;
		}
		*o = '\0';
		return head;
	}
	else
		meta = NULL;
	if (meta == NULL)
		return pstrdup(path);
	for (p = meta; p > path && *p != '/'; p--)
		;
	return pnstrdup(path, (*p == '/') ? (p - path) + 1 : 0);
}

/*
 * The partition columns hive_partitioning infers (#2107): every declared column
 * whose name is the key of a key=value directory component, below the root, of
 * any of the files. Keys are taken from all the files, not the first, so the
 * answer does not depend on listing order; a file that then lacks one of them
 * is refused by pqfdw_partition_values, naming it. Nothing is opened: the paths
 * alone decide, so the mask is ready before the first file is, and the foreign
 * table can prune on it.
 *
 * Returns a natts-sized mask, or NULL when no declared column is a key, in which
 * case the read is an ordinary one. Keys no declared column names are ignored,
 * as a column the query does not declare is.
 */
static bool *
pq_hive_partition_mask(List *files, const char *root, TupleDesc tupdesc,
					   int *ncols)
{
	bool	   *mask = (bool *) palloc0(sizeof(bool) * Max(tupdesc->natts, 1));
	ListCell   *lc;

	*ncols = 0;
	foreach(lc, files)
	{
		char	   *work = pq_partition_dirs(root, (const char *) lfirst(lc), true);
		char	   *save = NULL;
		char	   *comp;

		for (comp = strtok_r(work, "/", &save); comp != NULL;
			 comp = strtok_r(NULL, "/", &save))
		{
			char	   *eq = strchr(comp, '=');
			int			i;

			if (eq == NULL || eq == comp)
				continue;
			for (i = 0; i < tupdesc->natts; i++)
			{
				Form_pg_attribute att = TupleDescAttr(tupdesc, i);

				if (att->attisdropped || mask[i])
					continue;
				if (strlen(NameStr(att->attname)) == (size_t) (eq - comp) &&
					strncmp(NameStr(att->attname), comp, eq - comp) == 0)
				{
					mask[i] = true;
					(*ncols)++;
				}
			}
		}
		pfree(work);
	}
	if (*ncols == 0)
	{
		pfree(mask);
		return NULL;
	}
	return mask;
}

/* error context for a partition value that does not convert (#2107) */
typedef struct PqPartCastArg
{
	const char *file;
	const char *column;
	const char *value;
}			PqPartCastArg;

static void
pq_partition_cast_context(void *arg)
{
	PqPartCastArg *a = (PqPartCastArg *) arg;

	errcontext("partition column \"%s\" value \"%s\" in file \"%s\"",
			   a->column, a->value, a->file);
}

/*
 * Read one file's partition values out of its path.
 *
 * Every declared partition column must appear as a `name=value` directory
 * component, and a file that is missing one is an error rather than a null: a
 * tree that does not match what the table declares is a mistake worth reporting,
 * not rows with holes in them. Values are converted with the column's own input
 * function, so the declared type decides what a directory name means, and a value
 * that will not convert raises through the normal input-function error, with a
 * context line naming the file, the column and the value (#2107).
 *
 * The value text is percent-decoded (see pq_percent_decode). Hive percent-encodes
 * characters that cannot appear in a path component, so a value written as a%3Db
 * is read as the string "a=b".
 *
 * inferred says the mask came from hive_partitioning rather than from the
 * partition_columns option, for the hint of the missing-component error.
 */
static void
pqfdw_partition_values(const char *root, const char *file, TupleDesc tupdesc,
					   const bool *partMask, Datum *vals, bool *have,
					   bool *isnull, bool inferred)
{
	char	   *work = pq_partition_dirs(root, file, true);
	char	   *comp;
	char	   *save = NULL;
	int			i;

	for (i = 0; i < tupdesc->natts; i++)
	{
		have[i] = false;
		isnull[i] = false;
	}

	for (comp = strtok_r(work, "/", &save); comp != NULL;
		 comp = strtok_r(NULL, "/", &save))
	{
		char	   *eq = strchr(comp, '=');
		char	   *key;

		if (eq == NULL || eq == comp)
			continue;
		key = pnstrdup(comp, eq - comp);

		for (i = 0; i < tupdesc->natts; i++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, i);

			if (!partMask[i] || att->attisdropped)
				continue;
			if (strcmp(NameStr(att->attname), key) != 0)
				continue;
			{
				/* not "text": -Wshadow, the SQL type of that name */
				char	   *decoded = pq_percent_decode(eq + 1, file);

				/*
				 * The null marker is checked after decoding, so a value that
				 * spells it out through escapes is treated the same way a writer
				 * that emitted it plainly would be.
				 */
				if (strcmp(decoded, PQ_HIVE_NULL_PARTITION) == 0)
				{
					vals[i] = (Datum) 0;
					isnull[i] = true;
				}
				else
				{
					Oid			infunc;
					Oid			ioparam;
					PqPartCastArg cast = {file, NameStr(att->attname), decoded};
					ErrorContextCallback cb;

					cb.callback = pq_partition_cast_context;
					cb.arg = &cast;
					cb.previous = error_context_stack;
					error_context_stack = &cb;
					getTypeInputInfo(att->atttypid, &infunc, &ioparam);
					vals[i] = OidInputFunctionCall(infunc, decoded, ioparam,
												   att->atttypmod);
					error_context_stack = cb.previous;
					isnull[i] = false;
				}
				have[i] = true;
			}
			break;
		}
	}

	for (i = 0; i < tupdesc->natts; i++)
	{
		if (partMask[i] && !have[i])
			ereport(ERROR,
					(errcode(ERRCODE_FDW_INVALID_DATA_TYPE),
					 errmsg("file \"%s\" has no \"%s=\" directory component",
							file, NameStr(TupleDescAttr(tupdesc, i)->attname)),
					 inferred ?
					 errhint("With hive_partitioning, every file must carry a directory component for each partition key another file of the path has.") :
					 errhint("Every file under a partitioned path must carry a directory component for each column in \"partition_columns\".")));
	}
}

/*
 * A partition column that the file also holds as a top-level column (#2107).
 * Which value would the row get? Spark refuses this ("Found duplicate column(s)
 * in the data schema and the partition schema"), and so does this reader: a
 * precedence rule would pick one silently, and either choice reads some tree
 * wrong. The check is by name, whatever the binding, because the clash is about
 * the meaning of the name, not about where a leaf sits.
 *
 * Names compare as match_by binds them (#2109): under name_ci a file column
 * "Region" is the column a declared region would bind if it were not a
 * partition column, so it clashes with the key region just as "region" does.
 * By name and by position the comparison is exact.
 */
static void
pq_partition_collision(const PqFile *pf, TupleDesc tupdesc, const bool *partMask,
					   const char *file, bool inferred, PqMatchBy match)
{
	int			j;
	int			i;

	for (j = 1; j < pf->nelems; j++)
	{
		if (pf->elems[j].parent != 0 || pf->elems[j].name == NULL)
			continue;
		for (i = 0; i < tupdesc->natts; i++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, i);

			if (!partMask[i] || att->attisdropped)
				continue;
			if (pq_name_eq(NameStr(att->attname), pf->elems[j].name, match))
				ereport(ERROR,
						(errcode(ERRCODE_AMBIGUOUS_COLUMN),
						 errmsg("column \"%s\" is both a Hive partition key and a column of Parquet file \"%s\"",
								NameStr(att->attname), file),
						 errdetail("The file's column is \"%s\".", pf->elems[j].name),
						 inferred ?
						 errhint("Read the file's column without hive_partitioning, or rename one of the two.") :
						 errhint("Leave the column out of \"partition_columns\" to read the file's column, or rename one of the two.")));
		}
	}
}

/*
 * Detection without inference (#2107). With hive_partitioning off, a declared
 * column that the file does not hold but that is a key=value directory component
 * below the root is refused by the binder as any missing column is. That
 * refusal gets a context line naming the key and the option: the reader saw the
 * tree is partitioned, and says so, but does not read the column from the path
 * unasked. A file column counts as held when the binding would find it by its
 * name (name_ci compares without case). -> the first such column's name, or
 * NULL.
 */
static const char *
pq_hive_hint_column(const PqFile *pf, TupleDesc tupdesc, const char *root,
					const char *file, PqMatchBy match)
{
	char	   *work = pq_partition_dirs(root, file, false);
	char	   *save = NULL;
	char	   *comp;

	if (work == NULL)
		return NULL;

	for (comp = strtok_r(work, "/", &save); comp != NULL;
		 comp = strtok_r(NULL, "/", &save))
	{
		char	   *eq = strchr(comp, '=');
		int			i;
		int			j;

		if (eq == NULL || eq == comp)
			continue;
		*eq = '\0';
		for (i = 0; i < tupdesc->natts; i++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, i);
			bool		inFile = false;

			if (att->attisdropped || strcmp(NameStr(att->attname), comp) != 0)
				continue;
			for (j = 1; j < pf->nelems && !inFile; j++)
				inFile = (pf->elems[j].parent == 0 &&
						  pq_name_eq(pf->elems[j].name, comp, match));
			if (!inFile)
				return NameStr(att->attname);
		}
	}
	return NULL;
}

typedef struct PqHiveHintArg
{
	const char *column;
	const char *how;
}			PqHiveHintArg;

static void
pq_hive_hint_context(void *arg)
{
	PqHiveHintArg *a = (PqHiveHintArg *) arg;

	errcontext("\"%s\" is a Hive partition key in the path; read it with %s",
			   a->column, a->how);
}

/*
 * read_parquet's per-file read when it binds by column list rather than by field
 * id (#2107): pq_read_file_into's sequence, plus the partition values of the
 * file's path when partMask is set, or the Hive-key context line on a binding
 * error when it is not. The values are read before the file is opened, so a
 * file missing a key or holding a bad value is refused without any I/O.
 */
static int64
pq_read_file_partitioned(const char *file, const char *root, TupleDesc tupdesc,
						 TupleTableSlot *slot, PqRowSink sink, void *sinkarg,
						 const bool *partMask, PqMatchBy match,
						 const char *caller)
{
	PqSource	src;
	PqFile		pf;
	ImpTop	   *tops;
	ImpLeaf    *leaves;
	int			ntops;
	int64		n;
	Datum	   *vals = NULL;
	bool	   *have = NULL;
	bool	   *isnull = NULL;

	if (partMask != NULL)
	{
		vals = (Datum *) palloc0(sizeof(Datum) * Max(tupdesc->natts, 1));
		have = (bool *) palloc0(sizeof(bool) * Max(tupdesc->natts, 1));
		isnull = (bool *) palloc0(sizeof(bool) * Max(tupdesc->natts, 1));
		pqfdw_partition_values(root, file, tupdesc, partMask, vals, have,
							   isnull, true);
	}
	pq_source_open_cfg(file, &src, &pf, NULL);
	pq_check_row_groups(&pf, file);
	if (partMask != NULL)
	{
		pq_partition_collision(&pf, tupdesc, partMask, file, true, match);
		tops = build_imp_targets(tupdesc, &pf, file, &leaves, &ntops, partMask,
								 match, caller);
	}
	else
	{
		PqHiveHintArg hint = {pq_hive_hint_column(&pf, tupdesc, root, file, match),
		"hive_partitioning => true"};
		ErrorContextCallback cb;

		cb.callback = pq_hive_hint_context;
		cb.arg = &hint;
		cb.previous = error_context_stack;
		if (hint.column != NULL)
			error_context_stack = &cb;
		tops = build_imp_targets(tupdesc, &pf, file, &leaves, &ntops, NULL,
								 match, caller);
		error_context_stack = cb.previous;
	}
	n = pq_read_rows(&pf, &src, tops, ntops, leaves, slot, sink, sinkarg,
					 NULL, NULL, vals, have, isnull, 0, pf.nrowgroups, NULL, 0, NULL);
	pq_source_close(&src);
	return n;
}

/*
 * Is `funcid` safe to execute per file during Parquet partition pruning before
 * opening files or running row-level filters (#2625)? It must be neither
 * volatile nor non-leakproof, so it cannot raise input-dependent errors or
 * produce side effects on files whose rows are dropped by another qual.
 */
static bool
pqfdw_func_is_safe(Oid funcid)
{
	if (!OidIsValid(funcid))
		return false;
	if (func_volatile(funcid) == PROVOLATILE_VOLATILE)
		return false;
	if (!get_func_leakproof(funcid))
		return false;
	return true;
}

/*
 * Return true if `node` contains anything unsafe to compile and evaluate per
 * file in pqfdw_partition_excludes_file() (#2625):
 *   - SubPlans / AlternativeSubPlans / SubLinks: ExecInitQual would register
 *     duplicate SubPlanState entries on node->ss.ps.subPlan and run the subplan
 *     both during pruning and in ExecScan (wrong rows when volatile, since
 *     contain_volatile_functions does not descend into SubPlan->plan);
 *   - PARAM_EXEC parameters, which may lazily trigger an InitPlan during file
 *     pruning before row-level filters run (PARAM_EXTERN bind parameters are
 *     already evaluated and remain prunable);
 *   - any volatile, set-returning, or non-leakproof function/operator (even on
 *     constants or inside CASE / OR branches, which contain_leaked_vars allows);
 *   - any expression node outside the small pure/leakproof subset below
 *     (CoerceViaIO, ArrayCoerceExpr, CoerceToDomain, multidimensional
 *     ArrayExpr, etc.).
 */
static bool
pqfdw_qual_unsafe_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;

	switch (nodeTag(node))
	{
		case T_Var:
		case T_Const:
		case T_SQLValueFunction:
		case T_RelabelType:
		case T_CollateExpr:
		case T_BoolExpr:
		case T_BooleanTest:
		case T_NullTest:
		case T_CaseExpr:
		case T_CaseWhen:
		case T_CaseTestExpr:
		case T_CoalesceExpr:
		case T_RowExpr:
		case T_List:
			break;

		case T_Param:
			if (((Param *) node)->paramkind != PARAM_EXTERN)
				return true;
			break;

		case T_ArrayExpr:
			if (((ArrayExpr *) node)->multidims)
				return true;
			break;

		case T_FuncExpr:
			{
				FuncExpr   *expr = (FuncExpr *) node;

				if (expr->funcretset || !pqfdw_func_is_safe(expr->funcid))
					return true;
			}
			break;

		case T_OpExpr:
		case T_DistinctExpr:
		case T_NullIfExpr:
			{
				OpExpr	   *expr = (OpExpr *) node;
				Oid			opfuncid = OidIsValid(expr->opfuncid)
				? expr->opfuncid : get_opcode(expr->opno);

				if (expr->opretset || !pqfdw_func_is_safe(opfuncid))
					return true;
			}
			break;

		case T_ScalarArrayOpExpr:
			{
				ScalarArrayOpExpr *expr = (ScalarArrayOpExpr *) node;
				Oid			opfuncid = OidIsValid(expr->opfuncid)
				? expr->opfuncid : get_opcode(expr->opno);

				if (!pqfdw_func_is_safe(opfuncid))
					return true;
			}
			break;

		case T_RowCompareExpr:
			{
				RowCompareExpr *expr = (RowCompareExpr *) node;
				ListCell   *op_lc;

				foreach(op_lc, expr->opnos)
				{
					if (!pqfdw_func_is_safe(get_opcode(lfirst_oid(op_lc))))
						return true;
				}
			}
			break;

		default:
			return true;
	}

	return expression_tree_walker(node, pqfdw_qual_unsafe_walker, context);
}

/*
 * Compile the quals that a file's partition values alone can safely decide
 * (#2625).
 *
 * A clause qualifies only when every Var it reads is a partition column AND it
 * holds no volatile function, no SubPlan, no PARAM_EXEC, and no non-leakproof
 * or error-raising expression. Anything else stays in ExecScan.
 */
static List *
pqfdw_partition_quals(ForeignScanState *node, TupleDesc tupdesc,
					  const bool *partMask)
{
	ForeignScan *fs = (ForeignScan *) node->ss.ps.plan;
	List	   *compiled = NIL;
	ListCell   *lc;

	foreach(lc, fs->scan.plan.qual)
	{
		Node	   *clause = (Node *) lfirst(lc);
		Bitmapset  *attrs = NULL;
		bool		partitionOnly = true;
		int			x = -1;

		pull_varattnos(clause, fs->scan.scanrelid, &attrs);
		if (bms_is_empty(attrs))
		{
			bms_free(attrs);
			continue;			/* no columns at all: not ours to decide */
		}
		while ((x = bms_next_member(attrs, x)) >= 0)
		{
			int			attno = x + FirstLowInvalidHeapAttributeNumber;

			/* whole-row or system column: cannot be decided from the path */
			if (attno < 1 || attno > tupdesc->natts || !partMask[attno - 1])
			{
				partitionOnly = false;
				break;
			}
		}
		bms_free(attrs);
		if (!partitionOnly)
			continue;
		if (contain_volatile_functions(clause) ||
			contain_subplans(clause) ||
			pqfdw_qual_unsafe_walker(clause, NULL))
			continue;			/* not safely decidable once per file */

		compiled = lappend(compiled, ExecInitQual(list_make1(clause),
												 (PlanState *) node));
	}
	return compiled;
}

/*
 * Whether the compiled partition quals exclude this file outright.
 *
 * Pruning happens before the file is opened, so a pruned file costs no I/O at
 * all, and its row groups never reach the EXPLAIN counters. Evaluation runs in
 * a private per-scan ExprContext reset on every file so expression temporaries
 * do not accumulate across large partition trees and ExecScan's per-tuple
 * context is never disturbed (#2625).
 */
static bool
pqfdw_partition_excludes_file(ExprContext *econtext, TupleTableSlot *slot,
							  List *partQuals, TupleDesc tupdesc,
							  Datum *vals, bool *have, const bool *isnull)
{
	ListCell   *lc;
	int			i;
	bool		excluded = false;

	if (partQuals == NIL)
		return false;

	ResetExprContext(econtext);
	ExecClearTuple(slot);
	for (i = 0; i < tupdesc->natts; i++)
	{
		slot->tts_values[i] = (have[i] && !isnull[i]) ? vals[i] : (Datum) 0;
		slot->tts_isnull[i] = !have[i] || isnull[i];
	}
	ExecStoreVirtualTuple(slot);

	econtext->ecxt_scantuple = slot;
	foreach(lc, partQuals)
	{
		if (!ExecQual((ExprState *) lfirst(lc), econtext))
		{
			excluded = true;
			break;
		}
	}
	ExecClearTuple(slot);
	econtext->ecxt_scantuple = NULL;
	ResetExprContext(econtext);
	return excluded;
}

static void
pqfdwGetForeignRelSize(PlannerInfo *root, RelOptInfo *baserel, Oid foreigntableid)
{
	char	   *path = pqfdw_get_path(foreigntableid);
	struct stat st;
	double		rows = 1000.0;

	/*
	 * Estimate row count from the file size without reading it: a generic
	 * bytes-per-row divisor. Only a planning ballpark; the executor reads the
	 * real rows. The stat() is gated on pg_read_server_files -- the same bar the
	 * scan enforces (#330) -- so a planner without that role cannot use the EXPLAIN
	 * estimate to probe whether a server-side path exists or how big it is, and a
	 * role that can read the file gets the size-derived estimate rather than the
	 * flat default.
	 */
	if (has_privs_of_role(GetUserId(), ROLE_PG_READ_SERVER_FILES) &&
		path != NULL && stat(path, &st) == 0 && st.st_size > 0)
		rows = Max(1.0, (double) st.st_size / 64.0);
	baserel->rows = rows;
}

static void
pqfdwGetForeignPaths(PlannerInfo *root, RelOptInfo *baserel, Oid foreigntableid)
{
	Cost		startup_cost = 0;
	Cost		total_cost = baserel->rows;

	add_path(baserel, (Path *)
			 COLUMNAR_CREATE_FOREIGNSCAN_PATH(root, baserel,
											  NULL, /* default pathtarget */
											  baserel->rows,
											  startup_cost, total_cost,
											  NIL,	/* no pathkeys */
											  NULL, /* no outer rel */
											  NULL, /* no extra plan */
											  NIL));
}

static ForeignScan *
pqfdwGetForeignPlan(PlannerInfo *root, RelOptInfo *baserel, Oid foreigntableid,
					ForeignPath *best_path, List *tlist, List *scan_clauses,
					Plan *outer_plan)
{
	Bitmapset  *attrs = NULL;
	List	   *needed = NIL;
	int			x = -1;

	/*
	 * Clause evaluation stays with the executor; pushdown here is row-group
	 * skipping only (see pqfdw_compute_skip), so every clause is still recheckable
	 * and must remain in the plan's qual.
	 */
	scan_clauses = extract_actual_clauses(scan_clauses, false);

	/*
	 * Projection pushdown: record which columns the scan actually needs -- the
	 * ones its output target references plus the ones its local quals read. This
	 * is computed here, not at execution time, because the executor may hand the
	 * scan a physical (all-column) target list; reltarget is the true minimal set,
	 * empty for count(*). The attnos travel to BeginForeignScan as fdw_private.
	 */
	pull_varattnos((Node *) baserel->reltarget->exprs, baserel->relid, &attrs);
	pull_varattnos((Node *) scan_clauses, baserel->relid, &attrs);
	while ((x = bms_next_member(attrs, x)) >= 0)
		needed = lappend_int(needed,
							 (int) (x + FirstLowInvalidHeapAttributeNumber));

	return make_foreignscan(tlist, scan_clauses, baserel->relid,
							NIL, needed, NIL, NIL, outer_plan);
}

/* the top (target column) bound to attribute attno0, or NULL */
static ImpTop *
pqfdw_top_for_attno(ImpTop *tops, int ntops, int attno0)
{
	int			t;

	for (t = 0; t < ntops; t++)
		if (tops[t].attno == attno0)
			return &tops[t];
	return NULL;
}

/* -------------------------------------------------------------------------
 * Skipping by text statistics, bloom filters and the page index (#2120).
 *
 * Every rule below is one-sided: it may decline to skip a group or a page that
 * holds no match (reading more), and must never skip one that holds a match.
 * Anything it cannot prove, it does not skip.
 * ------------------------------------------------------------------------- */

static bool pqfdw_clause_excludes_group(ImpLeaf *leaf, PqChunk *ch, int strategy,
										bool varLeft, Const *con, Oid opfamily,
										Oid collid, bool typedOrder);

/* the largest bloom filter, offset index or column index the reader loads */
#define PQ_INDEX_MAX_BYTES	(16 * 1024 * 1024)

/* Parquet's order for BYTE_ARRAY: unsigned bytes, then the shorter first */
static int
pq_bytes_cmp(const uint8 *a, uint32 alen, const uint8 *b, uint32 blen)
{
	int			c = memcmp(a, b, Min(alen, blen));

	if (c != 0)
		return c;
	return (alen < blen) ? -1 : (alen > blen) ? 1 : 0;
}

/*
 * May a text or bytea comparison under this operator family and collation be
 * decided by comparing bytes? Parquet orders BYTE_ARRAY statistics as unsigned
 * bytes, and the reader returns a text cell's bytes unchanged.
 *
 * - bytea compares as bytes in every family it has.
 * - text_pattern_ops compares as bytes whatever the collation.
 * - text_ops equality, under a deterministic collation, is byte equality.
 *   Under a nondeterministic one ('a' = 'A' case-insensitively) it is not.
 * - text_ops ordering is byte order only under the C collation (or POSIX). In
 *   any other collation 'a' < 'B' while the bytes say 'B' < 'a', so byte bounds
 *   would skip a group holding matches.
 */
static bool
pq_bytes_decide(const ImpLeaf *leaf, int strategy, Oid opfamily, Oid collid)
{
	if (leaf->plan.typid == BYTEAOID)
		return opfamily == BYTEA_BTREE_FAM_OID;
	if (leaf->plan.typid != TEXTOID && leaf->plan.typid != VARCHAROID)
		return false;
	if (opfamily == TEXT_PATTERN_BTREE_FAM_OID)
		return true;
	if (opfamily != TEXT_BTREE_FAM_OID || !OidIsValid(collid))
		return false;
	if (strategy == BTEqualStrategyNumber)
		return get_collation_isdeterministic(collid);
	return COLUMNAR_COLLATION_IS_C(collid);
}

/* the constant's bytes, when it is of a type the column's bytes compare with */
static bool
pq_const_bytes(const ImpLeaf *leaf, Const *con, const uint8 **b, uint32 *blen)
{
	struct varlena *v;

	if (con->constisnull)
		return false;
	if (leaf->plan.typid == BYTEAOID ? con->consttype != BYTEAOID
		: (con->consttype != TEXTOID && con->consttype != VARCHAROID))
		return false;
	v = pg_detoast_datum_packed((struct varlena *) DatumGetPointer(con->constvalue));
	*b = (const uint8 *) VARDATA_ANY(v);
	*blen = (uint32) VARSIZE_ANY_EXHDR(v);
	return true;
}

/*
 * The byte-order skip for a BYTE_ARRAY column bound to text, varchar or bytea.
 * A bound is used only when it came from min_value/max_value (the deprecated
 * min/max were compared as signed bytes by old writers), the file declares the
 * column's order as TYPE_ORDER, and the writer did not flag it inexact (a
 * truncated max_value is below the values it was cut from). A typmod that can
 * change a value (varchar(n)) or a decimal never skips.
 */
static bool
pqfdw_bytes_excludes(ImpLeaf *leaf, PqChunk *ch, int strategy, bool varLeft,
					 Const *con, Oid opfamily, Oid collid, bool typedOrder)
{
	bool		haveMin = ch->has_min && ch->min_new && !ch->min_inexact;
	bool		haveMax = ch->has_max && ch->max_new && !ch->max_inexact;
	const uint8 *c;
	uint32		clen;

	if (!typedOrder || leaf->plan.coerce || leaf->plan.is_decimal)
		return false;
	if (!haveMin && !haveMax)
		return false;
	if (!pq_bytes_decide(leaf, strategy, opfamily, collid))
		return false;
	if (!pq_const_bytes(leaf, con, &c, &clen))
		return false;
	if (haveMin && haveMax &&
		pq_bytes_cmp(ch->stat_min, ch->stat_min_len,
					 ch->stat_max, ch->stat_max_len) > 0)
		return false;

	if (!varLeft)
	{
		if (strategy == BTLessStrategyNumber)
			strategy = BTGreaterStrategyNumber;
		else if (strategy == BTLessEqualStrategyNumber)
			strategy = BTGreaterEqualStrategyNumber;
		else if (strategy == BTGreaterStrategyNumber)
			strategy = BTLessStrategyNumber;
		else if (strategy == BTGreaterEqualStrategyNumber)
			strategy = BTLessEqualStrategyNumber;
	}

#define PQ_MINC() pq_bytes_cmp(ch->stat_min, ch->stat_min_len, c, clen)
#define PQ_MAXC() pq_bytes_cmp(ch->stat_max, ch->stat_max_len, c, clen)
	switch (strategy)
	{
		case BTLessStrategyNumber:
			return haveMin && PQ_MINC() >= 0;
		case BTLessEqualStrategyNumber:
			return haveMin && PQ_MINC() > 0;
		case BTEqualStrategyNumber:
			return (haveMin && PQ_MINC() > 0) || (haveMax && PQ_MAXC() < 0);
		case BTGreaterEqualStrategyNumber:
			return haveMax && PQ_MAXC() < 0;
		case BTGreaterStrategyNumber:
			return haveMax && PQ_MAXC() <= 0;
		default:
			return false;
	}
#undef PQ_MINC
#undef PQ_MAXC
}

/* ---- xxHash64, as the Parquet bloom filter specification requires (seed 0) */
#define PQ_XXH_P1 UINT64CONST(11400714785074694791)
#define PQ_XXH_P2 UINT64CONST(14029467366897019727)
#define PQ_XXH_P3 UINT64CONST(1609587929392839161)
#define PQ_XXH_P4 UINT64CONST(9650029242287828579)
#define PQ_XXH_P5 UINT64CONST(2870177450012600261)

static inline uint64
pq_rotl64(uint64 x, int r)
{
	return (x << r) | (x >> (64 - r));
}

static inline uint64
pq_le64(const uint8 *p)
{
	return (uint64) p[0] | ((uint64) p[1] << 8) | ((uint64) p[2] << 16) |
		((uint64) p[3] << 24) | ((uint64) p[4] << 32) | ((uint64) p[5] << 40) |
		((uint64) p[6] << 48) | ((uint64) p[7] << 56);
}

static inline uint32
pq_le32(const uint8 *p)
{
	return (uint32) p[0] | ((uint32) p[1] << 8) | ((uint32) p[2] << 16) |
		((uint32) p[3] << 24);
}

static inline uint64
pq_xxh_round(uint64 acc, uint64 lane)
{
	acc += lane * PQ_XXH_P2;
	acc = pq_rotl64(acc, 31);
	return acc * PQ_XXH_P1;
}

static inline uint64
pq_xxh_merge(uint64 acc, uint64 v)
{
	acc ^= pq_xxh_round(0, v);
	return acc * PQ_XXH_P1 + PQ_XXH_P4;
}

static uint64
pq_xxhash64(const uint8 *p, size_t len)
{
	const uint8 *end = p + len;
	uint64		h;

	if (len >= 32)
	{
		uint64		v1 = PQ_XXH_P1 + PQ_XXH_P2;
		uint64		v2 = PQ_XXH_P2;
		uint64		v3 = 0;
		uint64		v4 = (uint64) 0 - PQ_XXH_P1;

		do
		{
			v1 = pq_xxh_round(v1, pq_le64(p));
			v2 = pq_xxh_round(v2, pq_le64(p + 8));
			v3 = pq_xxh_round(v3, pq_le64(p + 16));
			v4 = pq_xxh_round(v4, pq_le64(p + 24));
			p += 32;
		} while (p + 32 <= end);
		h = pq_rotl64(v1, 1) + pq_rotl64(v2, 7) + pq_rotl64(v3, 12) +
			pq_rotl64(v4, 18);
		h = pq_xxh_merge(h, v1);
		h = pq_xxh_merge(h, v2);
		h = pq_xxh_merge(h, v3);
		h = pq_xxh_merge(h, v4);
	}
	else
		h = PQ_XXH_P5;
	h += (uint64) len;
	while (p + 8 <= end)
	{
		h ^= pq_xxh_round(0, pq_le64(p));
		h = pq_rotl64(h, 27) * PQ_XXH_P1 + PQ_XXH_P4;
		p += 8;
	}
	if (p + 4 <= end)
	{
		h ^= (uint64) pq_le32(p) * PQ_XXH_P1;
		h = pq_rotl64(h, 23) * PQ_XXH_P2 + PQ_XXH_P3;
		p += 4;
	}
	while (p < end)
	{
		h ^= (uint64) (*p) * PQ_XXH_P5;
		h = pq_rotl64(h, 11) * PQ_XXH_P1;
		p++;
	}
	h ^= h >> 33;
	h *= PQ_XXH_P2;
	h ^= h >> 29;
	h *= PQ_XXH_P3;
	h ^= h >> 32;
	return h;
}

/* the split-block filter's eight salts (BloomFilter.md) */
static const uint32 pq_sbbf_salt[8] = {
	0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU,
	0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U
};

/*
 * Can the filter hold a value with this hash? The block is chosen by the high
 * 32 bits, and each of its eight 32-bit words must have the bit the low 32 bits
 * select with that word's salt. false means the value is certainly absent.
 */
static bool
pq_sbbf_may_contain(const uint8 *bits, uint32 nbytes, uint64 hash)
{
	uint64		nblocks = nbytes / 32;
	uint64		block = ((hash >> 32) * nblocks) >> 32;
	uint32		key = (uint32) hash;
	int			i;

	for (i = 0; i < 8; i++)
	{
		uint32		word = pq_le32(bits + block * 32 + i * 4);
		uint32		mask = (uint32) 1 << ((key * pq_sbbf_salt[i]) >> 27);

		if ((word & mask) == 0)
			return false;
	}
	return true;
}

/* where the footer starts: an index or filter must end at or before it */
static int64
pq_footer_start(const PqSource *src)
{
	return src->len - 8 - (int64) src->metalen;
}

/*
 * Read [off, off+len) of the file into a new buffer, or NULL when the range is
 * not inside the body (after the leading magic, before the footer) or is larger
 * than PQ_INDEX_MAX_BYTES. Never an error: a reader that cannot use an index
 * reads as if the file had none.
 */
static uint8 *
pq_read_region(PqSource *src, int64 off, int64 len)
{
	uint8	   *buf;

	if (off < 4 || len <= 0 || len > PQ_INDEX_MAX_BYTES ||
		off > pq_footer_start(src) - len)
		return NULL;
	buf = (uint8 *) palloc(len);
	pq_source_read(src, off, buf, (size_t) len);
	return buf;
}

/* a union struct holding exactly its field 1, an empty struct (BLOCK, XXHASH,
 * UNCOMPRESSED): anything else is an algorithm this reader does not know */
static bool
pq_union_is_first(TCReader *r)
{
	int			lastId = 0;
	int			nfields = 0;
	bool		ok = true;

	for (;;)
	{
		int			ft,
					fid;

		PgColumnarThriftField(r, &ft, &fid, &lastId);
		if (ft == TC_STOP || r->error)
			break;
		if (fid != 1 || ft != TC_STRUCT)
			ok = false;
		nfields++;
		PgColumnarThriftSkip(r, ft);
	}
	return ok && nfields == 1 && !r->error;
}

/*
 * Load one column chunk's bloom filter: its BloomFilterHeader, then numBytes of
 * bitset. Returns false, and the caller probes nothing, when the filter is
 * absent, out of the file's body, of an algorithm, hash or compression other
 * than the specification's one, or not a whole number of 32-byte blocks.
 */
static bool
pq_bloom_load(PqSource *src, const PqChunk *ch, const uint8 **bitsOut,
			  uint32 *nbytesOut)
{
	int64		off = ch->bloom_offset;
	int64		avail;
	int64		winlen;
	uint8	   *win;
	TCReader	r;
	int			lastId = 0;
	int64		nbytes = -1;
	bool		algo = false,
				hash = false,
				comp = false;

	if (off < 4 || off >= pq_footer_start(src))
		return false;
	avail = pq_footer_start(src) - off;

	/* with a declared length, the whole filter is one read; else the header first */
	if (ch->bloom_length > 0)
	{
		if (ch->bloom_length > avail)
			return false;
		winlen = ch->bloom_length;
	}
	else
		winlen = Min(avail, 256);
	win = pq_read_region(src, off, winlen);
	if (win == NULL)
		return false;

	r.buf = win;
	r.len = (size_t) winlen;
	r.pos = 0;
	r.error = false;
	for (;;)
	{
		int			ft,
					fid;

		PgColumnarThriftField(&r, &ft, &fid, &lastId);
		if (ft == TC_STOP || r.error)
			break;
		if (fid == 1 && ft == TC_I32)
			nbytes = PgColumnarThriftZigzag(&r);
		else if (fid == 2 && ft == TC_STRUCT)
			algo = pq_union_is_first(&r);
		else if (fid == 3 && ft == TC_STRUCT)
			hash = pq_union_is_first(&r);
		else if (fid == 4 && ft == TC_STRUCT)
			comp = pq_union_is_first(&r);
		else
			PgColumnarThriftSkip(&r, ft);
	}
	if (r.error || !algo || !hash || !comp)
		return false;
	if (nbytes < 32 || nbytes % 32 != 0 || nbytes > PQ_INDEX_MAX_BYTES ||
		nbytes > avail - (int64) r.pos)
		return false;

	if (ch->bloom_length > 0)
	{
		if ((int64) r.pos + nbytes > winlen)
			return false;
		*bitsOut = win + r.pos;
	}
	else
	{
		uint8	   *bits = pq_read_region(src, off + (int64) r.pos, nbytes);

		if (bits == NULL)
			return false;
		*bitsOut = bits;
	}
	*nbytesOut = (uint32) nbytes;
	return true;
}

/*
 * The xxHash64 of the PLAIN encoding of a constant, as the column's writer
 * hashed its values, when the constant's equality with the column is exactly
 * equality of those encodings. Returns false when the reader cannot say so, and
 * the bloom filter is then not consulted.
 *
 * - text, varchar and bytea: the value's bytes (pq_bytes_decide settles the
 *   collation).
 * - int4 or int8 on INT32, int8 on INT64: the integer, when it fits the physical
 *   type. Unsigned columns are left out.
 * - date on DATE (INT32): days since 1970-01-01.
 * - timestamp and timestamptz on a TIMESTAMP of the same kind, in MICROS or
 *   MILLIS: units since 1970-01-01 00:00 (a constant that is not a whole number
 *   of milliseconds is not hashed).
 * Floats never: -0 and +0 are equal and hash differently, and NaN has many
 * encodings.
 */
static bool
pq_bloom_hash(const ImpLeaf *leaf, const PqSchemaCol *sc, Const *con,
			  Oid opno, Oid opfamily, Oid collid, uint64 *hashOut)
{
	const PqColPlan *plan = &leaf->plan;
	uint8		buf[8];
	int64		v;

	if (con->constisnull || plan->coerce || plan->is_decimal ||
		plan->is_unsigned || plan->ts_shift != PQ_TS_NONE || sc->is_unsigned)
		return false;

	switch (plan->expect_phys)
	{
		case PQ_BYTE_ARRAY:
			{
				const uint8 *b;
				uint32		blen;

				if (!pq_bytes_decide(leaf, BTEqualStrategyNumber, opfamily, collid) ||
					!pq_const_bytes(leaf, con, &b, &blen))
					return false;
				*hashOut = pq_xxhash64(b, blen);
				return true;
			}
		case PQ_INT32:
		case PQ_INT64:
			break;
		default:
			return false;
	}

	if (plan->typid == INT4OID || plan->typid == INT8OID)
	{
		if (opfamily != INTEGER_BTREE_FAM_OID || sc->time_unit != PQ_TU_NONE ||
			sc->converted_type == PQ_CT_DATE)
			return false;
		if (con->consttype == INT2OID)
			v = DatumGetInt16(con->constvalue);
		else if (con->consttype == INT4OID)
			v = DatumGetInt32(con->constvalue);
		else if (con->consttype == INT8OID)
			v = DatumGetInt64(con->constvalue);
		else
			return false;
	}
	else if (plan->typid == DATEOID && plan->expect_phys == PQ_INT32 &&
			 sc->converted_type == PQ_CT_DATE)
	{
		DateADT		d;

		if (con->consttype != DATEOID ||
			opno != lookup_type_cache(DATEOID, TYPECACHE_EQ_OPR)->eq_opr)
			return false;
		d = DatumGetDateADT(con->constvalue);
		if (DATE_NOT_FINITE(d))
			return false;
		v = (int64) d + (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE);
	}
	else if ((plan->typid == TIMESTAMPOID || plan->typid == TIMESTAMPTZOID) &&
			 plan->expect_phys == PQ_INT64 && sc->is_timestamp &&
			 (sc->time_unit == PQ_TU_MICROS || sc->time_unit == PQ_TU_MILLIS))
	{
		Timestamp	ts;
		int64		us;

		if (con->consttype != plan->typid ||
			opno != lookup_type_cache(plan->typid, TYPECACHE_EQ_OPR)->eq_opr)
			return false;
		ts = DatumGetTimestamp(con->constvalue);
		if (TIMESTAMP_NOT_FINITE(ts) ||
			pg_add_s64_overflow(ts, (int64) (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) *
								USECS_PER_DAY, &us))
			return false;
		if (sc->time_unit == PQ_TU_MILLIS)
		{
			if (us % 1000 != 0)
				return false;
			us /= 1000;
		}
		v = us;
	}
	else
		return false;

	if (plan->expect_phys == PQ_INT32)
	{
		uint32		u;

		if (v < PG_INT32_MIN || v > PG_INT32_MAX)
			return false;
		u = (uint32) (int32) v;
		buf[0] = u & 0xff;
		buf[1] = (u >> 8) & 0xff;
		buf[2] = (u >> 16) & 0xff;
		buf[3] = (u >> 24) & 0xff;
		*hashOut = pq_xxhash64(buf, 4);
	}
	else
	{
		uint64		u = (uint64) v;
		int			i;

		for (i = 0; i < 8; i++)
			buf[i] = (u >> (8 * i)) & 0xff;
		*hashOut = pq_xxhash64(buf, 8);
	}
	return true;
}

/* one pushable restriction clause on one flat file column, compiled per file */
typedef enum PqPredKind
{
	PQP_CMP,					/* col op const, op a btree comparison */
	PQP_IN,						/* col = ANY (const array) */
	PQP_ISNULL,
	PQP_NOTNULL
} PqPredKind;

struct PqPred
{
	PqPredKind	kind;
	int			leaf;			/* index into leaves[] and chunks[] */
	int			strategy;		/* PQP_CMP and PQP_IN (always equality) */
	bool		varLeft;
	Oid			opno;
	Oid			opfamily;
	Oid			collid;
	bool		strict;			/* the operator returns NULL for a NULL input */
	Const	   *con;			/* PQP_CMP */
	Const	   *vals;			/* PQP_IN: the array's non-NULL elements */
	int			nvals;
	uint64	   *hashes;			/* bloom hashes of con / vals, or NULL */
};

/* strip a binary-compatible relabel (varchar read through text's operators) */
static Node *
pq_strip_relabel(Node *n)
{
	while (n != NULL && IsA(n, RelabelType))
		n = (Node *) ((RelabelType *) n)->arg;
	return n;
}

/* the first btree comparison interpretation of opno: strategy and family */
static int
pq_btree_strategy(Oid opno, Oid *opfamily)
{
	List	   *interp = PgColumnarGetOpInterpretation(opno);
	ListCell   *ic;

	foreach(ic, interp)
	{
		PgColumnarOpInterpretation *o = (PgColumnarOpInterpretation *) lfirst(ic);
		int			s = PgColumnarOpInterpStrategy(o);

		if (s >= BTLessStrategyNumber && s <= BTGreaterStrategyNumber)
		{
			*opfamily = o->opfamily_id;
			return s;
		}
	}
	return 0;
}

/*
 * The file leaf a qual's Var reads, when the Var is a top-level column bound
 * to one flat scalar leaf. A relabel is looked through only on a BYTE_ARRAY
 * leaf, whose bytes a varchar and a text read alike.
 */
static int
pq_pred_leaf(Node *n, ImpTop *tops, int ntops, ImpLeaf *leaves)
{
	Node	   *bare = pq_strip_relabel(n);
	Var		   *var;
	ImpTop	   *top;

	if (bare == NULL || !IsA(bare, Var))
		return -1;
	var = (Var *) bare;
	if (var->varattno < 1)
		return -1;
	top = pqfdw_top_for_attno(tops, ntops, var->varattno - 1);
	if (top == NULL || top->kind != IMP_SCALAR)
		return -1;
	if (leaves[top->firstLeaf].max_rep != 0)
		return -1;
	if (bare != n && leaves[top->firstLeaf].plan.expect_phys != PQ_BYTE_ARRAY)
		return -1;
	return top->firstLeaf;
}

/*
 * Compile the scan's restriction clauses into the predicates every skip below
 * reads: col op const, col = ANY (const array), col IS [NOT] NULL. Only Const
 * operands are pushable, so the list holds for every rescan of this file.
 */
static PqPred *
pqfdw_compile_preds(ForeignScanState *node, PqFile *pf, ImpTop *tops,
					int ntops, ImpLeaf *leaves, int *npredsOut)
{
	ForeignScan *fs = (ForeignScan *) node->ss.ps.plan;
	List	   *quals = fs->scan.plan.qual;
	PqPred	   *preds = palloc0(sizeof(PqPred) * Max(list_length(quals), 1));
	int			np = 0;
	ListCell   *lc;

	foreach(lc, quals)
	{
		Node	   *q = (Node *) lfirst(lc);
		PqPred	   *pr = &preds[np];

		memset(pr, 0, sizeof(*pr));
		if (IsA(q, OpExpr) && list_length(((OpExpr *) q)->args) == 2)
		{
			OpExpr	   *op = (OpExpr *) q;
			Node	   *larg = (Node *) linitial(op->args);
			Node	   *rarg = (Node *) lsecond(op->args);

			if (IsA(rarg, Const) && (pr->leaf = pq_pred_leaf(larg, tops, ntops, leaves)) >= 0)
			{
				pr->con = (Const *) rarg;
				pr->varLeft = true;
			}
			else if (IsA(larg, Const) && (pr->leaf = pq_pred_leaf(rarg, tops, ntops, leaves)) >= 0)
			{
				pr->con = (Const *) larg;
				pr->varLeft = false;
			}
			else
				continue;
			pr->kind = PQP_CMP;
			pr->opno = op->opno;
			pr->collid = op->inputcollid;
			pr->strategy = pq_btree_strategy(op->opno, &pr->opfamily);
			pr->strict = op_strict(op->opno);
			if (pr->strategy == 0)
				continue;
			np++;
		}
		else if (IsA(q, ScalarArrayOpExpr))
		{
			ScalarArrayOpExpr *sa = (ScalarArrayOpExpr *) q;
			Node	   *arr;
			ArrayType  *at;
			Oid			etype;
			int16		elen;
			bool		ebyval;
			char		ealign;
			Datum	   *elems;
			bool	   *enulls;
			int			ne;
			int			k;

			if (!sa->useOr || list_length(sa->args) != 2)
				continue;
			arr = (Node *) lsecond(sa->args);
			if (!IsA(arr, Const) || ((Const *) arr)->constisnull)
				continue;
			if ((pr->leaf = pq_pred_leaf((Node *) linitial(sa->args), tops, ntops, leaves)) < 0)
				continue;
			pr->strategy = pq_btree_strategy(sa->opno, &pr->opfamily);
			if (pr->strategy != BTEqualStrategyNumber)
				continue;
			at = DatumGetArrayTypeP(((Const *) arr)->constvalue);
			etype = ARR_ELEMTYPE(at);
			get_typlenbyvalalign(etype, &elen, &ebyval, &ealign);
			deconstruct_array(at, etype, elen, ebyval, ealign, &elems, &enulls, &ne);
			pr->vals = palloc0(sizeof(Const) * Max(ne, 1));
			for (k = 0; k < ne; k++)
			{
				Const	   *c;

				if (enulls[k])
					continue;	/* col = NULL is never true */
				c = &pr->vals[pr->nvals++];
				c->xpr.type = T_Const;
				c->consttype = etype;
				c->consttypmod = -1;
				c->constcollid = ((Const *) arr)->constcollid;
				c->constlen = elen;
				c->constvalue = elems[k];
				c->constisnull = false;
				c->constbyval = ebyval;
				c->location = -1;
			}
			if (pr->nvals == 0)
				continue;
			pr->kind = PQP_IN;
			pr->varLeft = true;
			pr->opno = sa->opno;
			pr->collid = sa->inputcollid;
			pr->strict = op_strict(sa->opno);
			np++;
		}
		else if (IsA(q, NullTest) && !((NullTest *) q)->argisrow)
		{
			NullTest   *nt = (NullTest *) q;

			if ((pr->leaf = pq_pred_leaf((Node *) nt->arg, tops, ntops, leaves)) < 0)
				continue;
			pr->kind = (nt->nulltesttype == IS_NULL) ? PQP_ISNULL : PQP_NOTNULL;
			np++;
		}
	}

	/* the bloom hashes, once per file: equality and IN only */
	for (int i = 0; i < np; i++)
	{
		PqPred	   *pr = &preds[i];
		const PqSchemaCol *sc = pf->leaves[pr->leaf].sc;
		bool		ok = true;

		if (pr->kind == PQP_CMP && pr->strategy == BTEqualStrategyNumber)
		{
			pr->hashes = palloc(sizeof(uint64));
			ok = pq_bloom_hash(&leaves[pr->leaf], sc, pr->con, pr->opno,
							   pr->opfamily, pr->collid, &pr->hashes[0]);
		}
		else if (pr->kind == PQP_IN)
		{
			pr->hashes = palloc(sizeof(uint64) * pr->nvals);
			for (int k = 0; k < pr->nvals && ok; k++)
				ok = pq_bloom_hash(&leaves[pr->leaf], sc, &pr->vals[k], pr->opno,
								   pr->opfamily, pr->collid, &pr->hashes[k]);
		}
		else
			ok = false;
		if (!ok)
			pr->hashes = NULL;
	}

	*npredsOut = np;
	return preds;
}

/*
 * Does the min/max of a group or a page (in *ch) exclude every row the
 * predicate could match? nullCount and nrows describe the same span when
 * known (nullCount -1 when not). allNull says the span holds only NULLs.
 */
static bool
pqfdw_pred_excludes(const PqPred *pr, ImpLeaf *leaf, PqChunk *ch, bool typedOrder,
					int64 nullCount, bool allNull)
{
	switch (pr->kind)
	{
		case PQP_ISNULL:
			/* a REQUIRED column holds no NULL; else the writer's count says */
			return leaf->max_def == 0 || nullCount == 0;
		case PQP_NOTNULL:
			return allNull;
		case PQP_CMP:
			if (allNull && pr->strict)
				return true;
			return pqfdw_clause_excludes_group(leaf, ch, pr->strategy, pr->varLeft,
											   pr->con, pr->opfamily, pr->collid,
											   typedOrder);
		case PQP_IN:
			if (allNull && pr->strict)
				return true;
			for (int k = 0; k < pr->nvals; k++)
				if (!pqfdw_clause_excludes_group(leaf, ch, BTEqualStrategyNumber, true,
												 &pr->vals[k], pr->opfamily,
												 pr->collid, typedOrder))
					return false;
			return true;
	}
	return false;
}

/*
 * Does the chunk's bloom filter prove every value an equality or IN predicate
 * names absent? *probed is set when a filter was read and consulted.
 */
static bool
pqfdw_bloom_excludes(PqSource *src, const PqPred *pr, const PqChunk *ch,
					 bool *probed)
{
	const uint8 *bits;
	uint32		nbytes;
	int			n = (pr->kind == PQP_IN) ? pr->nvals : 1;

	if (pr->hashes == NULL || ch->bloom_offset < 0)
		return false;
	if (!pq_bloom_load(src, ch, &bits, &nbytes))
		return false;
	*probed = true;
	for (int k = 0; k < n; k++)
		if (pq_sbbf_may_contain(bits, nbytes, pr->hashes[k]))
			return false;
	return true;
}

/* a parsed OffsetIndex for one chunk */
typedef struct PqOffsetIndex
{
	int			npages;
	int64	   *offset;
	int64	   *size;
	int64	   *first_row;
} PqOffsetIndex;

/* a parsed ColumnIndex for one chunk; min/max point into its buffer */
typedef struct PqColumnIndex
{
	int			npages;
	bool	   *null_page;
	const uint8 **min;
	uint32	   *minlen;
	const uint8 **max;
	uint32	   *maxlen;
	int64	   *null_count;		/* NULL when the writer gave none */
} PqColumnIndex;

/* a list header whose count fits the bytes left: every element takes one */
static int
pq_list_count(TCReader *r, int *etype)
{
	uint32		n = PgColumnarThriftListHeader(r, etype);

	if (r->error || n > r->len - r->pos)
	{
		r->error = true;
		return -1;
	}
	return (int) n;
}

/*
 * Load and check a chunk's OffsetIndex. The pages must start at row 0, in
 * ascending rows below the group's row count and ascending offsets, each inside
 * the chunk. Returns false for anything else: the leaf is then decoded whole.
 * The page walk checks each page against this again (PqPageSel).
 */
static bool
pq_offset_index_load(PqSource *src, const PqChunk *ch, int64 nrows, PqOffsetIndex *oi)
{
	uint8	   *buf;
	TCReader	r;
	int			lastId = 0;
	int64		cstart;
	int64		cend;

	oi->npages = -1;
	if (ch->oi_offset < 0 || ch->oi_length <= 0)
		return false;
	buf = pq_read_region(src, ch->oi_offset, ch->oi_length);
	if (buf == NULL)
		return false;
	r.buf = buf;
	r.len = (size_t) ch->oi_length;
	r.pos = 0;
	r.error = false;
	for (;;)
	{
		int			ft,
					fid;

		PgColumnarThriftField(&r, &ft, &fid, &lastId);
		if (ft == TC_STOP || r.error)
			break;
		if (fid == 1 && ft == TC_LIST && oi->npages < 0)
		{
			int			etype;
			int			n = pq_list_count(&r, &etype);

			if (n < 1 || etype != TC_STRUCT)
				return false;
			oi->npages = n;
			oi->offset = palloc(sizeof(int64) * n);
			oi->size = palloc(sizeof(int64) * n);
			oi->first_row = palloc(sizeof(int64) * n);
			for (int k = 0; k < n && !r.error; k++)
			{
				int			pLast = 0;
				int			have = 0;

				for (;;)
				{
					int			pft,
								pfid;

					PgColumnarThriftField(&r, &pft, &pfid, &pLast);
					if (pft == TC_STOP || r.error)
						break;
					if (pfid >= 1 && pfid <= 3 && (pft == TC_I64 || pft == TC_I32))
					{
						int64		v = PgColumnarThriftZigzag(&r);

						if (pfid == 1)
							oi->offset[k] = v;
						else if (pfid == 2)
							oi->size[k] = v;
						else
							oi->first_row[k] = v;
						have |= 1 << pfid;
					}
					else
						PgColumnarThriftSkip(&r, pft);
				}
				if (have != 0x0e)
					return false;
			}
		}
		else
			PgColumnarThriftSkip(&r, ft);
	}
	if (r.error || oi->npages < 1)
		return false;

	cstart = ch->dict_page_offset > 0 ? Min(ch->dict_page_offset, ch->data_page_offset)
		: ch->data_page_offset;
	if (pg_add_s64_overflow(cstart, ch->total_compressed_size, &cend))
		return false;
	for (int k = 0; k < oi->npages; k++)
	{
		if (oi->offset[k] < cstart || oi->size[k] <= 0 ||
			oi->offset[k] > cend - oi->size[k])
			return false;
		if (oi->first_row[k] < 0 || oi->first_row[k] >= nrows)
			return false;
		if (k == 0 ? oi->first_row[k] != 0
			: (oi->first_row[k] < oi->first_row[k - 1] ||
			   oi->offset[k] < oi->offset[k - 1] + oi->size[k - 1]))
			return false;
	}
	return true;
}

/* Load and check a chunk's ColumnIndex against its page count. */
static bool
pq_column_index_load(PqSource *src, const PqChunk *ch, int npages, PqColumnIndex *ci)
{
	uint8	   *buf;
	TCReader	r;
	int			lastId = 0;
	int			nnull = -1,
				nmin = -1,
				nmax = -1,
				ncnt = -1;

	if (ch->ci_offset < 0 || ch->ci_length <= 0)
		return false;
	buf = pq_read_region(src, ch->ci_offset, ch->ci_length);
	if (buf == NULL)
		return false;
	memset(ci, 0, sizeof(*ci));
	ci->npages = npages;
	r.buf = buf;
	r.len = (size_t) ch->ci_length;
	r.pos = 0;
	r.error = false;
	for (;;)
	{
		int			ft,
					fid;
		int			etype;
		int			n;

		PgColumnarThriftField(&r, &ft, &fid, &lastId);
		if (ft == TC_STOP || r.error)
			break;
		if (ft != TC_LIST || fid < 1 || fid > 5 || fid == 4)
		{
			PgColumnarThriftSkip(&r, ft);
			continue;
		}
		n = pq_list_count(&r, &etype);
		if (n != npages)
			return false;
		if (fid == 1)
		{
			/* list<bool>: one byte each, 1 for true (compact protocol) */
			if (etype != TC_BOOL_TRUE && etype != TC_BOOL_FALSE)
				return false;
			ci->null_page = palloc(sizeof(bool) * n);
			for (int k = 0; k < n; k++)
			{
				if (r.pos >= r.len)
					return false;
				ci->null_page[k] = (r.buf[r.pos++] == 1);
			}
			nnull = n;
		}
		else if (fid == 2 || fid == 3)
		{
			const uint8 **v = palloc(sizeof(uint8 *) * n);
			uint32	   *vl = palloc(sizeof(uint32) * n);

			if (etype != TC_BINARY)
				return false;
			for (int k = 0; k < n && !r.error; k++)
				v[k] = PgColumnarThriftBytes(&r, &vl[k]);
			if (fid == 2)
			{
				ci->min = v;
				ci->minlen = vl;
				nmin = n;
			}
			else
			{
				ci->max = v;
				ci->maxlen = vl;
				nmax = n;
			}
		}
		else
		{
			if (etype != TC_I64 && etype != TC_I32)
				return false;
			ci->null_count = palloc(sizeof(int64) * n);
			for (int k = 0; k < n && !r.error; k++)
				ci->null_count[k] = PgColumnarThriftZigzag(&r);
			ncnt = n;
		}
	}
	if (r.error || nnull != npages || nmin != npages || nmax != npages)
		return false;
	if (ncnt >= 0 && ncnt != npages)
		return false;
	return true;
}

/*
 * Build the page selection for row group rg (#2120), or NULL to decode it whole.
 *
 * Each predicate on a decoded column whose chunk has both a column index and an
 * offset index excludes the rows of every page whose bounds exclude it. A row
 * survives only if no predicate excluded its page. Then each decoded column
 * with an offset index decodes only the pages that hold a surviving row. Only
 * row groups whose decoded columns are all flat scalars are selected, so one
 * entry is one row in every column.
 *
 * *consulted is set when a page index was loaded for some predicate.
 */
static PqRowSel *
pqfdw_page_select(PqSource *src, PqFile *pf, int rg, ImpTop *tops, int ntops,
				  ImpLeaf *leaves, const bool *needTop, const PqPred *preds,
				  int npreds, bool *consulted)
{
	PqRowGroup *g = &pf->rgs[rg];
	int64		n = g->num_rows;
	bool	   *needLeaf;
	bool	   *rowKeep = NULL;
	bool		dropped = false;
	PqRowSel   *rsel;

	if (npreds == 0 || n <= 0)
		return NULL;
	needLeaf = palloc0(sizeof(bool) * Max(pf->ncols, 1));
	for (int t = 0; t < ntops; t++)
	{
		if (needTop != NULL && !needTop[tops[t].attno])
			continue;
		if (tops[t].kind != IMP_SCALAR || leaves[tops[t].firstLeaf].max_rep != 0)
			return NULL;
		needLeaf[tops[t].firstLeaf] = true;
	}
	for (int i = 0; i < pf->ncols; i++)
		if (needLeaf[i] && g->chunks[i].num_values != n)
			return NULL;

	for (int p = 0; p < npreds; p++)
	{
		const PqPred *pr = &preds[p];
		PqChunk    *ch = &g->chunks[pr->leaf];
		PqOffsetIndex oi;
		PqColumnIndex ci;
		bool		typed = pf->typed_order != NULL && pf->typed_order[pr->leaf];

		/* a predicate on a column not decoded cannot have its index checked */
		if (!needLeaf[pr->leaf])
			continue;
		if (!pq_offset_index_load(src, ch, n, &oi) ||
			!pq_column_index_load(src, ch, oi.npages, &ci))
			continue;
		*consulted = true;
		for (int k = 0; k < oi.npages; k++)
		{
			PqChunk		pg;
			int64		from = oi.first_row[k];
			int64		to = (k + 1 < oi.npages) ? oi.first_row[k + 1] : n;
			bool		allNull = ci.null_page[k];

			memset(&pg, 0, sizeof(pg));
			pg.has_min = pg.has_max = !allNull;
			pg.min_new = pg.max_new = true;
			pg.stat_min = ci.min[k];
			pg.stat_min_len = ci.minlen[k];
			pg.stat_max = ci.max[k];
			pg.stat_max_len = ci.maxlen[k];
			if (pg.stat_min == NULL || pg.stat_max == NULL)
				pg.has_min = pg.has_max = false;
			if (!pqfdw_pred_excludes(pr, &leaves[pr->leaf], &pg, typed,
									 ci.null_count != NULL ? ci.null_count[k] : -1,
									 allNull))
				continue;
			if (rowKeep == NULL)
			{
				rowKeep = palloc(sizeof(bool) * n);
				memset(rowKeep, true, sizeof(bool) * n);
			}
			for (int64 r = from; r < to; r++)
				rowKeep[r] = false;
			if (to > from)
				dropped = true;
		}
	}
	if (!dropped)
		return NULL;

	rsel = palloc0(sizeof(PqRowSel));
	rsel->rowKeep = rowKeep;
	rsel->leafSel = palloc0(sizeof(PqPageSel *) * pf->ncols);
	for (int i = 0; i < pf->ncols; i++)
	{
		PqOffsetIndex oi;
		PqPageSel  *ps;

		if (!needLeaf[i] || !pq_offset_index_load(src, &g->chunks[i], n, &oi))
			continue;
		ps = palloc0(sizeof(PqPageSel));
		ps->npages = oi.npages;
		ps->offset = oi.offset;
		ps->first_row = oi.first_row;
		ps->nrows = n;
		ps->keep = palloc0(sizeof(bool) * oi.npages);
		for (int k = 0; k < oi.npages; k++)
		{
			int64		to = (k + 1 < oi.npages) ? oi.first_row[k + 1] : n;

			for (int64 r = oi.first_row[k]; r < to && !ps->keep[k]; r++)
				ps->keep[k] = rowKeep[r];
		}
		rsel->leafSel[i] = ps;
	}
	return rsel;
}

/*
 * Decide whether a single row group can be skipped for the qual `col op const`
 * (with the Var on varLeft). Conservative: returns true only when the group's
 * min/max prove no row can match. Anything uncertain -- missing stats, an
 * unsupported physical type, a mismatched constant type, a non-btree operator --
 * returns false (do not skip). Restricted to fixed-width ordered physical types,
 * whose statistics decode unambiguously.
 */
static bool
pqfdw_clause_excludes_group(ImpLeaf *leaf, PqChunk *ch, int strategy,
							bool varLeft, Const *con, Oid opfamily,
							Oid collid, bool typedOrder)
{
	TypeCacheEntry *tce;
	FmgrInfo	cross;
	FmgrInfo   *vsConst;
	const uint8 *p;
	bool		ok;
	Datum		minD;
	Datum		maxD;
	int			phys = leaf->plan.expect_phys;

	/* text and bytea compare as bytes, under the rules in pqfdw_bytes_excludes */
	if (phys == PQ_BYTE_ARRAY)
		return pqfdw_bytes_excludes(leaf, ch, strategy, varLeft, con, opfamily,
									collid, typedOrder);

	if (!ch->has_min || !ch->has_max)
		return false;
	/* only fixed-width ordered stats decode without ambiguity */
	if (phys != PQ_INT32 && phys != PQ_INT64 &&
		phys != PQ_FLOAT && phys != PQ_DOUBLE)
		return false;
	if (con->constisnull)
		return false;
	/*
	 * A wall time is not monotonic in its instant across a spring-forward gap, so
	 * converted statistics need not bound the converted rows (#1706): never skip.
	 */
	if (leaf->plan.ts_shift != PQ_TS_NONE)
		return false;
	/*
	 * A declared typmod that can change a value (#1790): numeric(18,1) returns a
	 * stored 99.99 as 100.0, beyond the stored max, so the statistics need not
	 * bound the returned rows: never skip.
	 */
	if (leaf->plan.coerce)
		return false;

	tce = lookup_type_cache(leaf->plan.typid, TYPECACHE_CMP_PROC_FINFO);
	if (!OidIsValid(tce->cmp_proc_finfo.fn_oid))
		return false;

	/*
	 * The statistics are compared with the constant through the operator family's
	 * comparison function for (column type, constant type), as the native zone-map
	 * path does (#1712). A bare integer literal is int4, so requiring the column's
	 * own type left `WHERE id > 150000` on a bigint column skipping nothing. A
	 * family with no such function, or no family, means no skip.
	 *
	 * Except a timestamp column against a timestamptz constant: the comparison
	 * converts each statistic, a wall time, to an instant in the session zone,
	 * which is not monotonic across a spring-forward gap. In New York a group
	 * holding 02:00, 02:30 and 03:00 has max 07:00Z but a row at 07:30Z, so
	 * `ts > '07:15+00'` would skip it (OffgridwithJD's review of #1737). Never
	 * skip that pair. A timestamptz column and a timestamp constant is safe: the
	 * statistics are instants, and only the one constant is converted.
	 */
	if (leaf->plan.typid == TIMESTAMPOID && con->consttype == TIMESTAMPTZOID)
		return false;
	if (con->consttype == leaf->plan.typid)
		vsConst = &tce->cmp_proc_finfo;
	else
	{
		Oid			proc = OidIsValid(opfamily)
			? get_opfamily_proc(opfamily, leaf->plan.typid, con->consttype, BTORDER_PROC)
			: InvalidOid;

		if (!OidIsValid(proc))
			return false;
		fmgr_info(proc, &cross);
		vsConst = &cross;
	}

	p = ch->stat_min;
	minD = plain_value_to_datum(&leaf->plan, &p, p + ch->stat_min_len, false, &ok);
	if (!ok)
		return false;
	p = ch->stat_max;
	maxD = plain_value_to_datum(&leaf->plan, &p, p + ch->stat_max_len, false, &ok);
	if (!ok)
		return false;

#define PQ_CMP(a, b) \
	DatumGetInt32(FunctionCall2Coll(&tce->cmp_proc_finfo, InvalidOid, (a), (b)))

	/*
	 * Every test below assumes min <= max, and the decoded statistics may not
	 * satisfy that. plain_value_to_datum() narrows a Parquet INT32 to int16 when
	 * the column is bound to a PG int2, so a group holding 30000 and 40000
	 * decodes to min=30000, max=-25536. An unsigned column is decoded unsigned
	 * (#1814), so its own statistics do not invert; but an old writer may have
	 * ordered its deprecated min/max signed, and a group straddling the sign
	 * boundary then decodes inverted, as can a corrupt file. Refuse to skip on an
	 * interval we cannot trust: the data path applies the identical narrowing, so
	 * those rows are real matches and dropping them would be an unsound skip that
	 * the executor's recheck can never recover.
	 */
	if (PQ_CMP(minD, maxD) > 0)
		return false;

	/* normalize `const op var` to `var op' const` by flipping the strategy */
	if (!varLeft)
	{
		switch (strategy)
		{
			case BTLessStrategyNumber:
				strategy = BTGreaterStrategyNumber;
				break;
			case BTLessEqualStrategyNumber:
				strategy = BTGreaterEqualStrategyNumber;
				break;
			case BTGreaterStrategyNumber:
				strategy = BTLessStrategyNumber;
				break;
			case BTGreaterEqualStrategyNumber:
				strategy = BTLessEqualStrategyNumber;
				break;
				/* BTEqual is symmetric */
		}
	}

	/*
	 * Float and double statistics do not describe NaN. parquet.thrift's
	 * TypeDefinedOrder compatibility rules exclude NaN from min/max, and require
	 * that a NaN-valued min or max be ignored outright. PostgreSQL instead orders
	 * NaN above every other value and treats NaN = NaN as true, so a group that
	 * holds a NaN advertises finite bounds while its NaN row still satisfies
	 * col > c, col >= c and col = 'NaN'. Skipping on those would drop rows that
	 * never reach the executor's recheck, so refuse them. col < c and col <= c
	 * stay sound, because a NaN row cannot satisfy those either.
	 *
	 * The +/-0 clauses in the same spec block need no handling: PostgreSQL
	 * compares -0 and +0 as equal, which is exactly what those rules require.
	 */
	if (phys == PQ_FLOAT || phys == PQ_DOUBLE)
	{
		float8		lo = (phys == PQ_FLOAT)
			? (float8) DatumGetFloat4(minD) : DatumGetFloat8(minD);
		float8		hi = (phys == PQ_FLOAT)
			? (float8) DatumGetFloat4(maxD) : DatumGetFloat8(maxD);
		/* the constant is read by ITS type, which may not be the column's */
		float8		c = (con->consttype == FLOAT4OID)
			? (float8) DatumGetFloat4(con->constvalue)
			: (con->consttype == FLOAT8OID)
			? DatumGetFloat8(con->constvalue)
			: 0.0;

		if (isnan(lo) || isnan(hi))
			return false;
		if (strategy == BTGreaterStrategyNumber ||
			strategy == BTGreaterEqualStrategyNumber)
			return false;
		if (strategy == BTEqualStrategyNumber && isnan(c))
			return false;
	}

	/*
	 * The column's value is always the FIRST argument: a cross-type comparison
	 * function is defined for (column type, constant type) only.
	 */
#define PQ_VS(a) \
	DatumGetInt32(FunctionCall2Coll(vsConst, InvalidOid, (a), con->constvalue))

	switch (strategy)
	{
		case BTLessStrategyNumber:	/* col < const: skip if min >= const */
			return PQ_VS(minD) >= 0;
		case BTLessEqualStrategyNumber: /* col <= const: skip if min > const */
			return PQ_VS(minD) > 0;
		case BTEqualStrategyNumber: /* col = const: skip if const outside [min,max] */
			return PQ_VS(minD) > 0 || PQ_VS(maxD) < 0;
		case BTGreaterEqualStrategyNumber:	/* col >= const: skip if max < const */
			return PQ_VS(maxD) < 0;
		case BTGreaterStrategyNumber:	/* col > const: skip if max <= const */
			return PQ_VS(maxD) <= 0;
		default:
			return false;
	}
#undef PQ_VS
#undef PQ_CMP
}

/*
 * Compute the per-row-group skip mask from the scan's compiled predicates
 * (pqfdw_compile_preds), the file's statistics and its bloom filters.
 * skipGroup[rg] becomes true when some predicate proves the group empty.
 * Returns the number of groups marked skippable; *bloomSkipped counts those
 * only a bloom filter excluded, and *bloomProbed the filters consulted.
 *
 * Statistics first, for every predicate: a bloom filter costs a read, and is
 * consulted only for a group the statistics could not exclude (#2120).
 *
 * Only Const operands are pushable, so the mask cannot change between rescans;
 * that is what lets BeginForeignScan compute it once and ReScanForeignScan merely
 * rewind. Adding Param support would invalidate that and require recomputing the
 * mask (and re-reading the file) on each rescan.
 *
 * leaves[] and rgs[rg].chunks[] are both indexed by top->firstLeaf. That is valid
 * because build_imp_targets() sets firstLeaf to the bound leaf's index in
 * pf->leaves[], which is its column chunk's index in each row group, whether it
 * bound by position or by name (#2109).
 */
static int
pqfdw_compute_skip(PqSource *src, PqFile *pf, ImpLeaf *leaves,
				   const PqPred *preds, int npreds, bool *skipGroup,
				   int *bloomSkipped, int *bloomProbed)
{
	int			skipped = 0;
	int			rg;
	MemoryContext bloomCtx = NULL;

	for (rg = 0; rg < pf->nrowgroups; rg++)
	{
		PqRowGroup *g = &pf->rgs[rg];
		int			p;

		skipGroup[rg] = false;
		for (p = 0; p < npreds && !skipGroup[rg]; p++)
		{
			const PqPred *pr = &preds[p];
			PqChunk    *ch = &g->chunks[pr->leaf];
			bool		typed = pf->typed_order != NULL && pf->typed_order[pr->leaf];
			bool		allNull = ch->has_null_count && g->num_rows > 0 &&
				ch->null_count == g->num_rows && ch->num_values == g->num_rows;

			if (pqfdw_pred_excludes(pr, &leaves[pr->leaf], ch, typed,
									ch->has_null_count ? ch->null_count : -1,
									allNull))
				skipGroup[rg] = true;
		}
		for (p = 0; p < npreds && !skipGroup[rg]; p++)
		{
			const PqPred *pr = &preds[p];
			bool		probed = false;
			MemoryContext old;

			if (pr->hashes == NULL)
				continue;
			if (bloomCtx == NULL)
				bloomCtx = AllocSetContextCreate(CurrentMemoryContext,
												 "pgcolumnar parquet bloom filter",
												 ALLOCSET_DEFAULT_SIZES);
			old = MemoryContextSwitchTo(bloomCtx);
			if (pqfdw_bloom_excludes(src, pr, &g->chunks[pr->leaf], &probed))
			{
				skipGroup[rg] = true;
				(*bloomSkipped)++;
			}
			MemoryContextSwitchTo(old);
			MemoryContextReset(bloomCtx);
			if (probed)
				(*bloomProbed)++;
		}
		if (skipGroup[rg])
			skipped++;
	}
	if (bloomCtx != NULL)
		MemoryContextDelete(bloomCtx);
	return skipped;
}

/*
 * Turn the plan-time needed-attribute list (fdw_private, built in GetForeignPlan)
 * into the per-attribute bool array pq_read_rows reads (indexed by tupdesc
 * attribute, as the Iceberg FDW builds it: #2353). A column not in the list is
 * left false and never decoded. A whole-row reference (attno 0) forces every
 * column, and a scan that needs nothing (count(*)) decodes nothing. *nNeeded
 * counts the bound targets that will be decoded.
 */
static bool *
pqfdw_compute_needed(ForeignScanState *node, ImpTop *tops, int ntops,
					 int *nNeeded)
{
	ForeignScan *fs = (ForeignScan *) node->ss.ps.plan;
	List	   *needed = (List *) fs->fdw_private;
	int			natts = RelationGetDescr(node->ss.ss_currentRelation)->natts;
	bool	   *needTop = (bool *) palloc0(sizeof(bool) * Max(natts, 1));
	bool		wholeRow = list_member_int(needed, 0);
	int			t;
	int			cnt = 0;

	for (t = 0; t < ntops; t++)
	{
		if (wholeRow || list_member_int(needed, tops[t].attno + 1))
		{
			needTop[tops[t].attno] = true;
			cnt++;
		}
	}
	*nNeeded = cnt;
	return needTop;
}

/*
 * Resolve the object-store configuration for a foreign table (#393 M4):
 * endpoint and region from the SERVER options, the credential triple from the
 * scanning user's USER MAPPING (else the PUBLIC mapping), probed without
 * erroring because a mapping is optional here, unlike postgres_fdw. Ambient
 * (environment) credentials are a privilege: a superuser, or a mapping a
 * superuser marked credentials_required 'false'.
 */
static void
pqfdw_objstore_config(Oid foreigntableid, PgColumnarObjStoreConfig *cfg)
{
	PgColumnarObjStoreConfigForServer(GetForeignTable(foreigntableid)->serverid, cfg);
}

/*
 * The resolution itself, keyed by server, so the writer that tier_partition
 * uses resolves exactly what a read of the foreign partition will (#1795).
 */
void
PgColumnarObjStoreConfigForServer(Oid serverid, PgColumnarObjStoreConfig *cfg)
{
	ForeignServer *server = GetForeignServer(serverid);
	HeapTuple	tp;
	List	   *umoptions = NIL;
	bool		credRequired = true;
	ListCell   *lc;

	memset(cfg, 0, sizeof(*cfg));

	foreach(lc, server->options)
	{
		DefElem    *def = (DefElem *) lfirst(lc);

		if (strcmp(def->defname, "endpoint") == 0)
			cfg->endpoint = defGetString(def);
		else if (strcmp(def->defname, "region") == 0)
			cfg->region = defGetString(def);
	}

	tp = SearchSysCache2(USERMAPPINGUSERSERVER,
						 ObjectIdGetDatum(GetUserId()),
						 ObjectIdGetDatum(server->serverid));
	if (!HeapTupleIsValid(tp))
		tp = SearchSysCache2(USERMAPPINGUSERSERVER,
							 ObjectIdGetDatum(InvalidOid),
							 ObjectIdGetDatum(server->serverid));
	if (HeapTupleIsValid(tp))
	{
		Datum		datum;
		bool		isnull;

		datum = SysCacheGetAttr(USERMAPPINGUSERSERVER, tp,
								Anum_pg_user_mapping_umoptions, &isnull);
		if (!isnull)
			umoptions = untransformRelOptions(datum);
		ReleaseSysCache(tp);
	}

	foreach(lc, umoptions)
	{
		DefElem    *def = (DefElem *) lfirst(lc);

		if (strcmp(def->defname, "access_key_id") == 0)
			cfg->akid = defGetString(def);
		else if (strcmp(def->defname, "secret_access_key") == 0)
			cfg->secret = defGetString(def);
		else if (strcmp(def->defname, "session_token") == 0)
			cfg->token = defGetString(def);
		else if (strcmp(def->defname, "role_arn") == 0)
			cfg->role_arn = defGetString(def);
		else if (strcmp(def->defname, "credentials_required") == 0)
			credRequired = defGetBoolean(def);
	}

	/* the validator refuses this pair; a catalog UPDATE could still store it */
	if (cfg->akid != NULL && cfg->role_arn != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: the user mapping for server \"%s\" sets both "
						"\"access_key_id\" and \"role_arn\"", server->servername)));

	/*
	 * The validator cannot see across ALTER statements, so the pairing is
	 * enforced here: half a credential is a misconfiguration, not a fallback
	 * to somebody else's identity.
	 */
	if ((cfg->akid == NULL) != (cfg->secret == NULL))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("columnar: the user mapping for server \"%s\" carries "
						"only half a credential", server->servername),
				 errhint("Set both access_key_id and secret_access_key, or "
						 "neither.")));

	cfg->allow_ambient = superuser() || !credRequired;
}

static bool
pqfdw_open_next_file(PqFdwScanState *st)
{
	MemoryContext old;

	/* close a previously open file and drop its per-file decode buffers */
	if (st->srcOpen)
	{
		pq_source_close(&st->src);
		st->srcOpen = false;
	}
	MemoryContextReset(st->fileCtx);

	/*
	 * The source and its footer, targets, and prefetch window are allocated in
	 * fileCtx so they outlive a single Iterate call (the window's winCtx is the
	 * context current at open). fileCtx lives until the next file is opened.
	 */
	old = MemoryContextSwitchTo(st->fileCtx);
	while (st->fileIdx < st->nfiles)
	{
		char	   *file = (char *) list_nth(st->files, st->fileIdx);
		int			nNeeded;

		st->fileIdx++;

		/*
		 * Partition pruning, before the file is opened: a file whose directory
		 * values fail a partition-only qual costs no I/O at all.
		 */
		if (st->partMask != NULL)
		{
			st->partVals = (Datum *) palloc0(sizeof(Datum) * Max(st->tupdesc->natts, 1));
			st->partHas = (bool *) palloc0(sizeof(bool) * Max(st->tupdesc->natts, 1));
			st->partNull = (bool *) palloc0(sizeof(bool) * Max(st->tupdesc->natts, 1));
			pqfdw_partition_values(st->partRoot, file, st->tupdesc, st->partMask,
								   st->partVals, st->partHas, st->partNull,
								   st->partInferred);
			if (pqfdw_partition_excludes_file(st->partEcontext, st->partSlot,
											  st->partQuals, st->tupdesc,
											  st->partVals, st->partHas,
											  st->partNull))
			{
				st->filesPruned++;
				MemoryContextReset(st->fileCtx);	/* drop this file's part arrays */
				continue;
			}
		}
		else
		{
			st->partVals = NULL;
			st->partHas = NULL;
			st->partNull = NULL;
		}

		st->filesRead++;
		pq_source_open_cfg(file, &st->src, &st->pf, &st->oscfg);
		pq_check_row_groups(&st->pf, file);
		if (st->partMask != NULL)
		{
			pq_partition_collision(&st->pf, st->tupdesc, st->partMask, file,
								   st->partInferred, st->match);
			st->tops = build_imp_targets(st->tupdesc, &st->pf, file, &st->leaves,
										 &st->ntops, st->partMask, st->match,
										 "the pgcolumnar_parquet foreign-data wrapper");
		}
		else
		{
			/* a binding error names a Hive key the table did not ask for */
			PqHiveHintArg hint = {pq_hive_hint_column(&st->pf, st->tupdesc,
													  st->partRoot, file,
													  st->match),
			"the table option hive_partitioning 'true'"};
			ErrorContextCallback cb;

			cb.callback = pq_hive_hint_context;
			cb.arg = &hint;
			cb.previous = error_context_stack;
			if (hint.column != NULL)
				error_context_stack = &cb;
			st->tops = build_imp_targets(st->tupdesc, &st->pf, file, &st->leaves,
										 &st->ntops, NULL, st->match,
										 "the pgcolumnar_parquet foreign-data wrapper");
			error_context_stack = cb.previous;
		}

		/* projection: decode only referenced columns (same set each file) */
		st->needTop = pqfdw_compute_needed(st->node, st->tops, st->ntops, &nNeeded);
		st->colsTotal = st->ntops;
		st->colsRead = nNeeded;

		st->groupsTotal += st->pf.nrowgroups;
		st->skipGroup = (bool *) palloc0(sizeof(bool) * Max(st->pf.nrowgroups, 1));
		st->preds = pqfdw_compile_preds(st->node, &st->pf, st->tops, st->ntops,
										st->leaves, &st->npreds);
		st->groupsSkipped += pqfdw_compute_skip(&st->src, &st->pf, st->leaves,
												st->preds, st->npreds, st->skipGroup,
												&st->groupsBloomSkipped,
												&st->bloomProbed);
		st->curRg = 0;
		st->srcOpen = true;
		MemoryContextSwitchTo(old);
		return true;
	}

	MemoryContextSwitchTo(old);
	return false;			/* no more files */
}

/*
 * Decode the next non-skipped row group of the scan into the one-group
 * tuplestore, opening and advancing files as needed. Returns false only when
 * every group of every file has been decoded. This is the streaming producer:
 * memory is bounded to a single row group, and a LIMIT that stops the scan
 * leaves the remaining groups and files untouched.
 */
static bool
pqfdw_refill(PqFdwScanState *st)
{
	/* open the first file lazily on the first refill */
	if (!st->srcOpen && !pqfdw_open_next_file(st))
		return false;

	for (;;)
	{
		while (st->curRg < st->pf.nrowgroups)
		{
			int			rg = st->curRg++;
			MemoryContext old;
			PqRowSel   *rsel;
			bool		consulted = false;

			/* predicate pushdown: a group that cannot match decodes nothing */
			if (st->skipGroup != NULL && st->skipGroup[rg])
				continue;

			/* the page index: which pages of this group can hold a match (#2120) */
			MemoryContextReset(st->selCtx);
			old = MemoryContextSwitchTo(st->selCtx);
			rsel = pqfdw_page_select(&st->src, &st->pf, rg, st->tops, st->ntops,
									 st->leaves, st->needTop, st->preds,
									 st->npreds, &consulted);
			MemoryContextSwitchTo(old);
			if (consulted)
				st->pageIndexGroups++;

			tuplestore_clear(st->tupstore);
			old = MemoryContextSwitchTo(st->fileCtx);
			(void) pq_read_rows(&st->pf, &st->src, st->tops, st->ntops, st->leaves,
								st->rowslot, pq_tuplestore_sink, st->tupstore,
								st->skipGroup, st->needTop,
								st->partVals, st->partHas, st->partNull,
								rg, rg + 1, NULL, 0, rsel);
			MemoryContextSwitchTo(old);
			if (rsel != NULL)
				st->pagesSkipped += rsel->pagesSkipped;
			st->groupsDecoded++;
			return true;		/* one group's rows are buffered */
		}

		/* the open file is drained; advance (open_next_file closes it) */
		if (!pqfdw_open_next_file(st))
			return false;
	}
}

static void
pqfdwBeginForeignScan(ForeignScanState *node, int eflags)
{
	Relation	rel = node->ss.ss_currentRelation;
	TupleDesc	tupdesc = RelationGetDescr(rel);
	char	   *path;
	PqFdwScanState *st;
	List	   *files;
	bool	   *partMask;
	int			nPart;

	/* nothing to do for a plan-only (EXPLAIN without ANALYZE) invocation */
	if (eflags & EXEC_FLAG_EXPLAIN_ONLY)
		return;

	if (!has_privs_of_role(GetUserId(), ROLE_PG_READ_SERVER_FILES))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be superuser or a member of the pg_read_server_files role to read a server file")));

	st = (PqFdwScanState *) palloc0(sizeof(PqFdwScanState));
	pqfdw_objstore_config(RelationGetRelid(rel), &st->oscfg);

	path = pqfdw_get_path(RelationGetRelid(rel));
	if (path == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
				 errmsg("foreign table \"%s\" has no \"path\" option",
						RelationGetRelationName(rel))));

	files = pq_resolve_paths(path, &st->oscfg);

	st->node = node;
	st->tupdesc = tupdesc;
	st->path = path;
	st->files = files;
	st->nfiles = list_length(files);

	st->partRoot = pq_partition_root(path);
	partMask = pqfdw_partition_mask(RelationGetRelid(rel), tupdesc, &nPart);
	if (partMask == NULL && pqfdw_hive_partitioning(RelationGetRelid(rel)))
	{
		/* inferred from the listed paths, before any file is opened (#2107) */
		partMask = pq_hive_partition_mask(files, st->partRoot, tupdesc, &nPart);
		st->partInferred = (partMask != NULL);
	}
	st->partMask = partMask;
	st->match = pqfdw_match_by(RelationGetRelid(rel));
	st->nPart = nPart;
	if (partMask != NULL)
	{
		/* compiled once, in the scan's own context, and reused for every file */
		st->partQuals = pqfdw_partition_quals(node, tupdesc, partMask);
		if (st->partQuals != NIL)
		{
			st->partSlot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsVirtual);
			st->partEcontext = CreateExprContext(node->ss.ps.state);
		}
	}

	/*
	 * One decoded row group at a time. Not randomAccess: ReScan re-streams from
	 * the top rather than rewinding a whole-file buffer, which is the point of
	 * not holding the whole file.
	 */
	st->tupstore = tuplestore_begin_heap(false, false, work_mem);
	st->readslot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsMinimalTuple);
	st->rowslot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsVirtual);

	st->fileCtx = AllocSetContextCreate(CurrentMemoryContext,
										"pgcolumnar parquet fdw file",
										ALLOCSET_DEFAULT_SIZES);
	st->selCtx = AllocSetContextCreate(CurrentMemoryContext,
									   "pgcolumnar parquet fdw page selection",
									   ALLOCSET_DEFAULT_SIZES);
	st->fileIdx = 0;
	st->srcOpen = false;
	st->curRg = 0;

	node->fdw_state = st;
}

static TupleTableSlot *
pqfdwIterateForeignScan(ForeignScanState *node)
{
	PqFdwScanState *st = (PqFdwScanState *) node->fdw_state;
	TupleTableSlot *slot = node->ss.ss_ScanTupleSlot;

	if (st == NULL)
		return ExecClearTuple(slot);

	/*
	 * Drain one row into our minimal-tuple readslot, then copy it into the scan
	 * slot (a heap-tuple slot: table_slot_callbacks() hands foreign tables
	 * TTSOpsHeapTuple, which cannot receive a minimal tuple directly). When the
	 * one-group tuplestore is empty, decode the next row group; when every group
	 * of every file is decoded, the scan is done.
	 *
	 * The fetch must run in a context that outlives the row. ForeignNext() calls
	 * us in ecxt_per_tuple_memory, and ExecScan resets that before every fetch --
	 * including the no-qual fast path. Whenever tuplestore_gettupleslot hands the
	 * slot a palloc'd tuple it also hands over ownership (TTS_FLAG_SHOULDFREE),
	 * and the slot frees it on its next store. Allocated in the per-tuple context
	 * that pointer is already reclaimed by then, so the next store frees wiped
	 * memory and corrupts the allocator. That happens for a spilled tuplestore
	 * even with copy=false (readtup palloc's and sets should_free), so pin the
	 * context rather than the copy flag.
	 */
	for (;;)
	{
		MemoryContext oldcxt;
		bool		got;

		oldcxt = MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);
		got = tuplestore_gettupleslot(st->tupstore, true, false, st->readslot);
		MemoryContextSwitchTo(oldcxt);

		if (got)
			return ExecCopySlot(slot, st->readslot);

		if (!pqfdw_refill(st))
			return ExecClearTuple(slot);
	}
}

static void
pqfdwReScanForeignScan(ForeignScanState *node)
{
	PqFdwScanState *st = (PqFdwScanState *) node->fdw_state;

	if (st == NULL)
		return;

	/*
	 * Re-stream from the top: close any open file, drop its decode buffers,
	 * empty the one-group tuplestore, and reset the cursor. The per-scan work
	 * counters reset too, so EXPLAIN ANALYZE reports one scan's work, not the
	 * sum over rescans (the eager model computed them once and rewound for free;
	 * streaming re-decodes, which is the deliberate trade for bounded memory).
	 */
	if (st->srcOpen)
	{
		pq_source_close(&st->src);
		st->srcOpen = false;
	}
	if (st->fileCtx != NULL)
		MemoryContextReset(st->fileCtx);
	if (st->tupstore != NULL)
		tuplestore_clear(st->tupstore);
	st->fileIdx = 0;
	st->curRg = 0;
	st->groupsTotal = 0;
	st->groupsSkipped = 0;
	st->groupsDecoded = 0;
	st->filesRead = 0;
	st->filesPruned = 0;
	st->groupsBloomSkipped = 0;
	st->bloomProbed = 0;
	st->pageIndexGroups = 0;
	st->pagesSkipped = 0;
	/* colsTotal/colsRead are set per opened file; clear them too so a rescan
	 * that opens zero files (every file partition-pruned on a nested loop's
	 * inner side) does not leave the prior scan's column counts in EXPLAIN. */
	st->colsTotal = 0;
	st->colsRead = 0;
}

static void
pqfdwEndForeignScan(ForeignScanState *node)
{
	PqFdwScanState *st = (PqFdwScanState *) node->fdw_state;

	if (st == NULL)
		return;

	if (st->srcOpen)
	{
		pq_source_close(&st->src);
		st->srcOpen = false;
	}

	/* drop the slots first: a non-copied fetch leaves readslot pointing into the
	 * tuplestore's own memory, which tuplestore_end() releases */
	if (st->readslot != NULL)
	{
		ExecDropSingleTupleTableSlot(st->readslot);
		st->readslot = NULL;
	}
	if (st->rowslot != NULL)
	{
		ExecDropSingleTupleTableSlot(st->rowslot);
		st->rowslot = NULL;
	}
	if (st->partSlot != NULL)
	{
		ExecDropSingleTupleTableSlot(st->partSlot);
		st->partSlot = NULL;
	}
	if (st->partEcontext != NULL)
	{
		FreeExprContext(st->partEcontext, true);
		st->partEcontext = NULL;
	}
	if (st->tupstore != NULL)
	{
		tuplestore_end(st->tupstore);
		st->tupstore = NULL;
	}
}

static void
pqfdwExplainForeignScan(ForeignScanState *node, ExplainState *es)
{
	PqFdwScanState *st = (PqFdwScanState *) node->fdw_state;

	/* only populated once the scan has begun (EXPLAIN ANALYZE) */
	if (st == NULL)
		return;
	ExplainPropertyInteger("Row Groups", NULL, st->groupsTotal, es);
	ExplainPropertyInteger("Row Groups Skipped", NULL, st->groupsSkipped, es);
	ExplainPropertyInteger("Row Groups Decoded", NULL, st->groupsDecoded, es);
	ExplainPropertyInteger("Columns Read", NULL, st->colsRead, es);
	ExplainPropertyInteger("Columns Total", NULL, st->colsTotal, es);
	ExplainPropertyInteger("Files", NULL, st->filesRead, es);
	if (st->filesPruned > 0)
		ExplainPropertyInteger("Files Pruned", NULL, st->filesPruned, es);

	/*
	 * #2120. Shown only when a scan consulted a bloom filter or a page index,
	 * so a scan of a file with neither prints what it always printed. The
	 * bloom count is the part of Row Groups Skipped that only a filter
	 * excluded; Pages Skipped counts data pages not decoded, over every
	 * decoded column.
	 */
	if (st->bloomProbed > 0)
		ExplainPropertyInteger("Row Groups Skipped by Bloom Filter", NULL,
							   st->groupsBloomSkipped, es);
	if (st->pageIndexGroups > 0)
		ExplainPropertyInteger("Pages Skipped", NULL, st->pagesSkipped, es);
}

Datum
pgcolumnar_parquet_fdw_handler(PG_FUNCTION_ARGS)
{
	FdwRoutine *r = makeNode(FdwRoutine);

	r->GetForeignRelSize = pqfdwGetForeignRelSize;
	r->GetForeignPaths = pqfdwGetForeignPaths;
	r->GetForeignPlan = pqfdwGetForeignPlan;
	r->BeginForeignScan = pqfdwBeginForeignScan;
	r->IterateForeignScan = pqfdwIterateForeignScan;
	r->ReScanForeignScan = pqfdwReScanForeignScan;
	r->ExplainForeignScan = pqfdwExplainForeignScan;
	r->EndForeignScan = pqfdwEndForeignScan;

	PG_RETURN_POINTER(r);
}

/*
 * Option validator: the accepted options are "path", "partition_columns",
 * "match_by" (#2109) and "hive_partitioning" (#2107) on a foreign table.
 * Server, wrapper, and user-mapping objects take no options.
 */
/*
 * A server's endpoint or region, or a user mapping's credential, holding a CR
 * or LF (#2410). Each goes into an S3 request header or the request's
 * authority, where a CR or LF would end the header and put what follows on the
 * wire as one of its own. Refused at CREATE and ALTER (the validator sees the
 * merged list on ALTER). The message names the option and never echoes its
 * value: most of these are credentials.
 */
static void
pq_refuse_option_ctl(DefElem *def)
{
	if (strpbrk(defGetString(def), "\r\n") != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("\"%s\" option may not contain CR or LF", def->defname)));
}

Datum
pgcolumnar_parquet_fdw_validator(PG_FUNCTION_ARGS)
{
	List	   *options = untransformRelOptions(PG_GETARG_DATUM(0));
	Oid			catalog = PG_GETARG_OID(1);
	ListCell   *lc;
	bool		hiveOn = false;
	bool		hasKeys = false;
	bool		hasRoleArn = false;
	bool		hasPartCols = false;

	foreach(lc, options)
	{
		DefElem    *def = (DefElem *) lfirst(lc);

		if (catalog == ForeignTableRelationId && strcmp(def->defname, "path") == 0)
		{
			if (defGetString(def)[0] == '\0')
				ereport(ERROR,
						(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
						 errmsg("\"path\" option cannot be empty")));
		}
		else if (catalog == ForeignTableRelationId &&
				 strcmp(def->defname, "match_by") == 0)
		{
			PqMatchBy	match;

			if (!pq_parse_match_by(defGetString(def), &match))
				ereport(ERROR,
						(errcode(ERRCODE_FDW_INVALID_ATTRIBUTE_VALUE),
						 errmsg("invalid value for option \"match_by\": \"%s\"",
								defGetString(def)),
						 errhint("Valid values are \"name\", \"name_ci\" and \"position\".")));
		}
		else if (catalog == ForeignTableRelationId &&
				 strcmp(def->defname, "hive_partitioning") == 0)
		{
			if (!parse_bool(defGetString(def), &hiveOn))
				ereport(ERROR,
						(errcode(ERRCODE_FDW_INVALID_ATTRIBUTE_VALUE),
						 errmsg("invalid value for option \"hive_partitioning\": \"%s\"",
								defGetString(def)),
						 errhint("Valid values are \"true\" and \"false\".")));
		}
		else if (catalog == ForeignTableRelationId &&
				 strcmp(def->defname, "partition_columns") == 0)
		{
			List	   *names = NIL;

			hasPartCols = true;

			if (defGetString(def)[0] == '\0')
				ereport(ERROR,
						(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
						 errmsg("\"partition_columns\" option cannot be empty")));
			if (!SplitIdentifierString(pstrdup(defGetString(def)), ',', &names) ||
				names == NIL)
				ereport(ERROR,
						(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
						 errmsg("\"partition_columns\" is not a valid comma-separated column list")));
		}
		else if (catalog == ForeignServerRelationId &&
				 (strcmp(def->defname, "endpoint") == 0 ||
				  strcmp(def->defname, "region") == 0))
		{
			/*
			 * Non-secret connection config only (#393 M4). srvoptions is
			 * world-readable, which is exactly why nothing secret is accepted
			 * here.
			 */
			if (defGetString(def)[0] == '\0')
				ereport(ERROR,
						(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
						 errmsg("\"%s\" option cannot be empty", def->defname)));
			pq_refuse_option_ctl(def);
			if (strcmp(def->defname, "endpoint") == 0 &&
				pg_strncasecmp(defGetString(def), "http://", 7) != 0 &&
				pg_strncasecmp(defGetString(def), "https://", 8) != 0)
				ereport(ERROR,
						(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
						 errmsg("\"endpoint\" must be an http:// or https:// URL")));

			/*
			 * The endpoint's port, by the parser the module connects with
			 * (#2412), so a bad port fails when the server is defined rather
			 * than on its first read. 22023, as the module's read-time
			 * refusal of the same endpoint is.
			 *
			 * Not when the authority carries userinfo: the colon in "u:p@"
			 * would be read as the port, and this would call it an invalid
			 * port. The module's read-time guard refuses userinfo by name
			 * (#995), before it reads the port.
			 */
			if (strcmp(def->defname, "endpoint") == 0)
			{
				const char *ep = defGetString(def);
				bool		tls = (pg_strncasecmp(ep, "https://", 8) == 0);
				const char *auth = ep + (tls ? 8 : 7);

				if (memchr(auth, '@', strcspn(auth, "/")) == NULL &&
					PgColumnarAuthorityPort(auth, tls ? 443 : 80, NULL) < 0)
					ereport(ERROR,
							(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							 errmsg("\"endpoint\" option has an invalid port"),
							 errdetail("A port is a decimal number from 1 to 65535, "
									   "and only a \"/\" may follow it.")));
			}
		}
		else if (catalog == UserMappingRelationId &&
				 (strcmp(def->defname, "access_key_id") == 0 ||
				  strcmp(def->defname, "secret_access_key") == 0 ||
				  strcmp(def->defname, "session_token") == 0))
		{
			/* secrets live HERE and only here: pg_user_mapping is protected */
			if (defGetString(def)[0] == '\0')
				ereport(ERROR,
						(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
						 errmsg("\"%s\" option cannot be empty", def->defname)));
			pq_refuse_option_ctl(def);
		}
		else if (catalog == UserMappingRelationId &&
				 strcmp(def->defname, "credentials_required") == 0)
		{
			/*
			 * password_required's shape: setting it false hands the mapped
			 * role the postmaster's ambient identity, so only a superuser may
			 * do that. defGetBoolean also rejects a non-boolean value.
			 */
			if (!defGetBoolean(def) && !superuser())
				ereport(ERROR,
						(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
						 errmsg("only a superuser may set \"credentials_required\" to false"),
						 errdetail("It permits the mapped role to use the "
								   "server process's ambient credentials.")));
		}
		else if (catalog == UserMappingRelationId &&
				 strcmp(def->defname, "role_arn") == 0)
		{
			/*
			 * The role a mapping assumes with the SERVER's web identity token
			 * (#2123). Every role that trusts the server's token can be assumed
			 * with it, so naming one spends the server's identity: only a
			 * superuser may write it, as with credentials_required 'false'. It
			 * is honoured only where the mapping may use the server's identity
			 * at all (allow_ambient), which the module checks on every resolve.
			 */
			if (!superuser())
				ereport(ERROR,
						(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
						 errmsg("only a superuser may set \"role_arn\""),
						 errdetail("It assumes a role with the server process's "
								   "web identity token.")));
			if (defGetString(def)[0] == '\0')
				ereport(ERROR,
						(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
						 errmsg("\"role_arn\" option cannot be empty")));
			pq_refuse_option_ctl(def);
			hasRoleArn = true;
		}
		else
			ereport(ERROR,
					(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
					 errmsg("invalid option \"%s\"", def->defname),
					 errhint("Foreign tables accept \"path\", \"partition_columns\", \"match_by\" and \"hive_partitioning\"; "
							 "servers accept \"endpoint\" and \"region\"; user mappings "
							 "accept \"access_key_id\", \"secret_access_key\", "
							 "\"session_token\", \"role_arn\" and \"credentials_required\".")));
		if (catalog == UserMappingRelationId &&
			strcmp(def->defname, "access_key_id") == 0)
			hasKeys = true;
	}

	/*
	 * Keys and a role in one mapping (#2123): which would win is a guess the
	 * administrator should not have to make, so neither does. Refused at CREATE
	 * and at ALTER, which passes the whole new option list here.
	 */
	if (hasKeys && hasRoleArn)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("a user mapping cannot set both \"access_key_id\" and \"role_arn\""),
				 errhint("Use the keys, or the role assumed with the server's "
						 "web identity, not both.")));

	/*
	 * hive_partitioning infers the partition columns and partition_columns
	 * names them: two answers to one question (#2107). The validator sees the
	 * whole resulting list on CREATE and on ALTER, so the pair is refused here.
	 */
	if (hiveOn && hasPartCols)
		ereport(ERROR,
				(errcode(ERRCODE_FDW_INCONSISTENT_DESCRIPTOR_INFORMATION),
				 errmsg("options \"hive_partitioning\" and \"partition_columns\" cannot both be set"),
				 errhint("hive_partitioning 'true' infers the partition columns from the path; partition_columns names them.")));

	PG_RETURN_VOID();
}
