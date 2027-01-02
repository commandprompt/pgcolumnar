/*-------------------------------------------------------------------------
 *
 * pgcolumnar_reader.c
 *		The columnar reader: a sequential scan that reads all columns of all
 *		stripes and reconstructs rows (spec 4, 6). Also holds the value-stream
 *		codec shared with the writer.
 *
 * The native format encodes value streams per vector and optionally block-
 * compresses them; the reader reverses both. Each chunk carries an exists
 * (null bitmap) stream of one bit per row (a validity bitmap); present rows
 * draw their value from the value stream in order.
 *
 *-------------------------------------------------------------------------
 */
#include "columnar.h"
#include "columnar_encdesc.h"

#include "columnar_delete_vector.h"
#include "columnar_cid_registry.h"
#include "columnar_metadata.h"
#include "columnar_reader.h"
#include "columnar_storage.h"
#include "columnar_write_state.h"
#include "fmgr.h"
#include "access/detoast.h"
#include "access/htup_details.h"
#include "access/nbtree.h"
#include "access/relscan.h"
#include "access/tupmacs.h"
#include "access/xact.h"
#include "catalog/pg_am.h"
#include "commands/defrem.h"
#include "miscadmin.h"
#include "parser/parse_coerce.h"
#include "storage/procarray.h"
#include "utils/lsyscache.h"
#include "utils/rangetypes.h"
#include "port/atomics.h"
#include "port/pg_bitutils.h"
#include "storage/predicate.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/typcache.h"

/*
 * One pushed-down comparison predicate used for chunk-group skipping. Built
 * from a scan key of the form "column btree-op constant" (spec 9). The
 * comparison proc is the column type's default btree comparison, matching the
 * proc used to build the stored min/max, so skipping is conservative and
 * correct: a group is skipped only when its min/max prove no row can match.
 */
typedef struct SkipPredicate
{
	int			attidx;			/* 0-based column index */
	StrategyNumber strategy;	/* BTLess/LessEqual/Equal/GreaterEqual/Greater */
	Datum		compareValue;	/* the constant */
	FmgrInfo	cmpFn;			/* column type's default btree comparison */
	Oid			collation;
	bool		searchArray;	/* compare against any value in arrayValues */
	Datum	   *arrayValues;	/* non-NULL elements, in read context */
	int			arrayValueCount;

	/* bloom-filter probe for equality (I7, gap 25): set for a hashable equality
	 * predicate on a safe collation, matching how the filter was built */
	bool		hasHash;
	FmgrInfo	hashFn;
	Oid			hashCollation;

	/*
	 * How many groups this predicate has excluded (#403 item 4). Drives the
	 * evaluation order: the loop breaks on the first exclusion, so trying the
	 * predicate that usually excludes first saves the catalog probes the others
	 * would have made on a group that is thrown away anyway.
	 */
	uint64		excludes;
	bool		runtimeFilter;	/* owned by the join runtime filter */

	/*
	 * Range overlap and containment (#1144). These operators live in a GiST
	 * opfamily, so get_op_opfamily_strategy against the btree family returns
	 * InvalidStrategy and the qual never became a key at all -- measured: 0
	 * pushed-down filters, 0 zone map probes, 199,881 rows removed after
	 * decoding. The zone map's min/max cannot answer them either, because the
	 * range btree ordering sorts by lower bound and does not bound overlap.
	 *
	 * What answers them is the least lower bound and the greatest upper bound of
	 * the unit. The first comes from the stored `minimum`, which is a whole
	 * RANGE value and therefore carries its own inclusivity; the second is the
	 * max_upper column P1 added, which stores the VALUE only.
	 *
	 * BECAUSE max_upper CARRIES NO INCLUSIVITY, the upper-side test is
	 * deliberately conservative: it prunes on a strict inequality, and on
	 * equality only when the probe's own bound makes it safe. The case it gives
	 * up is a unit ending exactly where the probe begins, which is a
	 * measure-zero coincidence on the corpora this was measured against.
	 */
	bool		rangePred;
	int			rangeKind;		/* PGC_RANGE_OVERLAP or PGC_RANGE_CONTAINS_ELEM */
	RangeBound	probeLower;		/* the probe's bounds, for OVERLAP */
	RangeBound	probeUpper;
	bool		probeEmpty;
	Datum		probeElem;		/* the probed point, for CONTAINS_ELEM */
	FmgrInfo	elemCmpFn;		/* the range's ELEMENT comparison */
	Oid			elemCollation;
	bool		elemByVal;
	int16		elemLen;
	TypeCacheEntry *rangeTce;	/* to deserialize the stored minimum */
} SkipPredicate;

struct PgColumnarReadState
{
	Relation	rel;
	Snapshot	snapshot;
	Snapshot	metaSnapshot;	/* catalog reads: sees our own writes (spec 9) */
	TupleDesc	tupdesc;
	int			natts;
	uint64		storageId;

	/*
	 * Per-column "missing" value for columns added by ALTER TABLE ADD COLUMN
	 * after a stripe was written (spec 6). Such a stripe has no chunk for the
	 * new column; the reader then produces the attribute's missing value
	 * (attmissingval when the add carried a constant default, otherwise NULL),
	 * matching the semantics heap gives via its fast-default mechanism.
	 */
	Datum	   *missingValues;		/* [natts] */
	bool	   *missingIsnull;		/* [natts] */

	Bitmapset  *projectedColumns;	/* 0-based; NULL means all columns */

	/*
	 * Column projection (#338). colWanted[c] is true when column c must actually
	 * be read and decoded; it is the flattened form of projectedColumns, so the
	 * per-row and per-chunk tests are an array index rather than a bitmapset
	 * probe. A NULL projectedColumns means every column is wanted, which is what
	 * every caller outside the custom scan and the vectorized aggregates passes,
	 * so those paths keep reading whole groups exactly as before.
	 */
	bool	   *colWanted;			/* [natts] */
	bool		allColumnsWanted;	/* true when colWanted is all true */

	/*
	 * The same projection as a list of indices, so the per-row producer can be
	 * bounded by what the query reads instead of by the relation's width. Guard
	 * in the loop body, which is what colWanted alone allows, still walks every
	 * column of the relation once per row: at 1,600 columns that was ~1.4 ns per
	 * column per row paid on columns nothing above the scan ever looks at, and a
	 * scan of a wide table cost ~30x a heap scan of the same data for it. Only
	 * valid when allColumnsWanted is false; the all-wanted case keeps its
	 * straight 0..natts loop, where this would be the same walk with one more
	 * indirection.
	 */
	int		   *wantedCols;			/* [nWanted], ascending; NULL if all wanted */
	int			nWanted;

	SkipPredicate *predicates;		/* [numPredicates], in readContext */
	int		   *predOrder;		/* [numPredicates]: indices, most selective first */
	int			numPredicates;

	/*
	 * Optional restriction to a set of row groups (issue #149). When
	 * restrictGroups is non-NULL only groups whose groupNumber appears in it are
	 * read; the rest are passed over without their bytes being touched, exactly as
	 * a zone-map non-match is. Sorted ascending, in readContext, so the claim loop
	 * can binary search. The metadata aggregate path uses this to scan only the
	 * row groups that have deleted rows, folding the others from their zone maps.
	 */
	uint64	   *restrictGroups;		/* [numRestrictGroups], sorted, or NULL */
	int			numRestrictGroups;

	bool		started;
	bool		exhausted;

	ParallelTableScanDesc parallelScan;

	/*
	 * Parallel scan work claiming (gap 23). When non-NULL, this shared atomic
	 * hands out the next row group across all workers; each worker scans the row
	 * groups it claims. NULL for a serial scan, which walks rowGroupIndex.
	 */
	pg_atomic_uint32 *parallelCounter;

	/* current group row count and position, shared by the native producer */
	uint64		groupRowCount;
	uint64		rowInGroup;

	/* chunk-group skip counters over the groups reached so far (spec 9) */
	uint64		groupsRead;
	uint64		groupsSkipped;
	uint64		groupsDeleted;	/* skipped because every row is deleted (#2704) */
	uint64		runtimeGroupsRemoved;
	int			runtimePredicateStart;
	int			runtimePredicateCount;

	/*
	 * Native format (PGCN v1) read state. The scan reads row groups and column
	 * chunks from the native catalog. The current row group's bytes are read into
	 * nativeBuffer -- which is reused across groups and lives in readContext, not
	 * groupContext (#768) -- whole, or only the projected columns'
	 * ranges (#338); nativeValidity[c] points at each column chunk's validity
	 * bitmap and nativeValueCursor[c] advances through its uncompressed values.
	 * Both stay NULL for a column that was not read.
	 */
	List	   *rowGroupList;		/* NativeRowGroupMetadata*, in groupListContext */
	/*
	 * The row-group list's own context (#734). A rescan REUSES the read state
	 * rather than ending and re-opening it, so anything the (re)start allocates
	 * in readContext lives for every rescan that follows. This list and its
	 * per-group metadata are rebuilt on each start, so they need a context a
	 * rescan can reset; readContext itself cannot be reset, since the read state
	 * and its missing values live there too.
	 */
	MemoryContext groupListContext;
	int			rowGroupIndex;		/* next row group to load */
	int			groupIndexEnd;		/* > 0: a serial scan stops before this index
									 * (PgColumnarReadRestartAtGroup, #2104) */
	char	  **nativeGroupStartCursor;	/* [natts] value cursors as the group
										 * load left them: a rewind (#2104) */
	char	  **nativeCheckpoints;	/* PgColumnarReadSkipTo's saved cursors,
									 * [(row / stride) * natts + c] (#2104) */
	bool	   *nativeCheckpointSet;
	NativeRowGroupMetadata *nativeGroup;
	char	   *nativeBuffer;		/* whole current row group; points into nativeBufferMem */

	/*
	 * The group buffer is REUSED across row groups rather than palloc'd per
	 * group (#768). It lives in readContext, not groupContext, so the per-group
	 * reset does not hand it back, and it only ever grows.
	 *
	 * Measured on 1,000,000 rows of 128-character text, non-assert: the
	 * per-group buffer is stripe_row_limit x row width, which at the default
	 * stripe_row_limit = 150000 is 19.8 MB. Allocated and freed per group it is
	 * far past ALLOC_CHUNK_LIMIT, so it is its own malloc block, glibc returns
	 * it to the kernel on free, and the next group faults every page back in:
	 * 73,301 minor faults per query, 1.29 GB of anonymous memory for a 528 MB
	 * column. Holding one buffer takes that to 1,513 faults and 467.6 -> 385.2
	 * ms, 17.6%, on the same table with nothing else changed.
	 *
	 * The trade is resident memory: the buffer stays at the largest group's size
	 * for the life of the read state instead of being returned between groups.
	 * Only pages actually touched are ever resident either way -- a projected
	 * read still reads only the wanted ranges -- so the cost is bounded by what
	 * the scan already touched rather than by the allocation.
	 *
	 * Holding a pointer across the per-group reset is safe because readContext
	 * is never reset, only deleted: the read state struct itself lives in it, so
	 * a reset would destroy the struct that holds this pointer (see the rescan
	 * note on rowGroupList above, which relies on the same invariant).
	 * PgColumnarRescanRead clears nativeBuffer but deliberately leaves
	 * nativeBufferMem and nativeBufferCap alone, so a rescan reuses the buffer
	 * rather than paying for it again -- which is the case that gains most.
	 */
	char	   *nativeBufferMem;	/* reused group buffer, in readContext */
	Size		nativeBufferCap;	/* its allocated size, grow-only */
	char	  **nativeValidity;		/* [natts]; NULL if the column is absent */
	char	  **nativeValueCursor;	/* [natts]; advancing values cursor */
	char	  **nativeValueEnd;		/* [natts]; one past the last value byte, for bounds */

	/*
	 * Per-vector (1024-row) skipping within a loaded group (Phase D5b). When any
	 * predicate's per-vector zone map rules a vector out, its rows are neither
	 * decoded nor emitted. nativeSkipVec[v] flags a ruled-out vector;
	 * nativeVecRawLen[c][v] is column c's decoded byte length for vector v, used to
	 * step the value cursor past a skipped vector. Both NULL when per-vector
	 * skipping is inactive (no predicates or no per-vector zone maps).
	 */
	bool	   *nativeSkipVec;		/* [nativeVectorCount] or NULL */
	int			nativeVectorCount;
	uint32	  **nativeVecRawLen;	/* [natts][nativeVectorCount] or NULL */
	uint32	   *nativeVecStart;		/* [nativeVectorCount+1] cumulative row spans */
	int			nativeCurVec;		/* vector containing rowInGroup */
	uint64		vectorsSkipped;		/* for EXPLAIN */
	uint64		vectorsDecoded;		/* for EXPLAIN; see PgColumnarGroupStats */
	uint64		vectorDecodes;		/* (vector, column) pairs; see PgColumnarGroupStats */
	uint64		vectorsRuledOutByValue;	/* subset of vectorsSkipped; #452 1b-ii */

	/*
	 * Late materialization (#452 Phase 1a). Rows whose qual columns were decoded,
	 * the qual then rejected them, and whose remaining projected columns were
	 * therefore never built -- their cursors advanced without a
	 * MemoryContextAlloc or a memcpy. For EXPLAIN.
	 */
	uint64		rowsFilteredEarly;

	/*
	 * Late materialization for an UNPRUNABLE qual (#452 phase 2). When the qual
	 * is not a SkipPredicate (numPredicates == 0) these carry the executor's
	 * per-row filter into the group load, so a vector no row can pass is masked
	 * BEFORE its payload columns are decoded. All NULL on every non-filtered read
	 * path -- the fold path and PgColumnarReadNextRow both leave them NULL -- and
	 * that NULL is what turns the between-pass evaluator off. nativeQualValues
	 * and nativeQualNulls are the scan slot's own arrays, the same ones the
	 * filter reads when it stores the slot as a virtual tuple.
	 */
	const bool *nativeQualCols;			/* [natts] executor qual columns, or NULL */
	PgColumnarRowFilter nativeQualFilter;	/* the node's qual (counts rejects), or NULL */
	PgColumnarRowFilter nativeQualFilterNoCount; /* same qual, no InstrCountFiltered1 */
	void	   *nativeQualFilterArg;
	Datum	   *nativeQualValues;		/* scan slot tts_values, or NULL */
	bool	   *nativeQualNulls;		/* scan slot tts_isnull, or NULL */
	bool		nativeQualCounted;		/* the phase-2 evaluator counted this group's rejects */

	/*
	 * Did loading this group skip the DECODE of any vector (#512)?
	 *
	 * False always, today: pgcolumnar_native_decode_chunk takes no skip mask and
	 * produces every vector. It exists so the batch fold can refuse a group it
	 * cannot read safely the day that changes -- see PgColumnarReadFoldGroupInfo
	 * and the check in columnar_vector.c.
	 */
	bool		decodeSkippedVectors;

	/*
	 * Native delete visibility (Phase D6b): the current row group's combined
	 * delete mask (one bit per row-in-group, set = deleted), from
	 * pgcolumnar.delete_vector keyed by group number. NULL when the group has no
	 * deletes.
	 */
	char	   *nativeDeleteMask;
	uint32		nativeDeleteMaskLen;
	/* return deleted rows too, flagged; the index build asks for this (#1341) */
	bool		emitDeleted;
	bool		lastRowDeleted;

	/*
	 * With emitDeleted, a row deleted under THIS snapshot too is dead to every
	 * transaction, and is not returned (#1407). The index build passes one that
	 * sees only transactions older than every running snapshot.
	 */
	Snapshot	deadHorizon;
	char	   *deadMask;
	uint32		deadMaskLen;

	MemoryContext readContext;		/* whole scan */
	MemoryContext stripeContext;	/* reset per stripe */
	MemoryContext groupContext;		/* reset per chunk group (decompressed) */
	MemoryContext rowContext;		/* reset per row */
	MemoryContext skipContext;		/* scratch for skip-list evaluation */

	/*
	 * #744: this scan's zone_map handle, so the skip loop resolves the relation
	 * and the index once instead of once per chunk group per predicate column.
	 * Per-scan rather than static: see the comment on the type.
	 */
	PgColumnarZoneMapSession zmSession;
};

static void pgcolumnar_build_predicates(PgColumnarReadState *readState,
									  int nkeys, ScanKey keys);
static int64 pgcolumnar_next_group_index(PgColumnarReadState *readState);

/* qsort comparator for the row group restriction set */
static int
pgcolumnar_uint64_cmp(const void *a, const void *b)
{
	uint64		x = *(const uint64 *) a;
	uint64		y = *(const uint64 *) b;

	return (x < y) ? -1 : (x > y) ? 1 : 0;
}

/*
 * pgcolumnar_group_is_restricted_in
 *		Is this group number in the read state's restriction set? Binary search
 *		over the sorted array set by PgColumnarReadRestrictToGroups. Only called
 *		when restrictGroups is non-NULL.
 */
static bool
pgcolumnar_group_is_restricted_in(PgColumnarReadState *rs, uint64 groupNumber)
{
	int			lo = 0;
	int			hi = rs->numRestrictGroups - 1;

	while (lo <= hi)
	{
		int			mid = lo + (hi - lo) / 2;

		if (rs->restrictGroups[mid] == groupNumber)
			return true;
		else if (rs->restrictGroups[mid] < groupNumber)
			lo = mid + 1;
		else
			hi = mid - 1;
	}
	return false;
}

/* -------------------------------------------------------------------------
 * value stream codec (shared with the writer)
 * ------------------------------------------------------------------------- */

/*
 * PgColumnarEncodeValue
 *		Append a non-null value to a column's value stream. Fixed-length
 *		values are stored as their raw bytes; varlena values are detoasted
 *		and stored with a full 4-byte header so the reader can size them.
 */
void
PgColumnarEncodeValue(StringInfo buf, Form_pg_attribute att, Datum value)
{
	PgColumnarEncodeValueByLen(buf, att->attbyval, att->attlen, value);
}


/*
 * PgColumnarEncodeValueByLen
 *		The same encoding, for a value with no Form_pg_attribute of its own.
 *
 * A range column's zone map records the greatest upper bound among its values
 * (#1144), and that bound is a value of the range's SUBTYPE: a timestamptz for
 * a tstzrange column. There is no attribute to describe it, only the element
 * type's byval and len out of the type cache. Splitting the body rather than
 * copying it keeps ONE encoding: a second copy is a second thing to keep in step
 * with the reader.
 */
void
PgColumnarEncodeValueByLen(StringInfo buf, bool byval, int16 len, Datum value)
{
	if (byval)
	{
		char		tmp[8];

		Assert(len >= 1 && len <= 8);
		store_att_byval(tmp, value, len);
		appendBinaryStringInfo(buf, tmp, len);
	}
	else if (len > 0)
	{
		appendBinaryStringInfo(buf, DatumGetPointer(value), len);
	}
	else if (len == -1)
	{
		struct varlena *detoasted =
			pg_detoast_datum((struct varlena *) DatumGetPointer(value));

		appendBinaryStringInfo(buf, (char *) detoasted, VARSIZE(detoasted));
		if ((Pointer) detoasted != DatumGetPointer(value))
			pfree(detoasted);
	}
	else
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar phase 1 does not support column type with attlen %d",
						len)));
	}
}

/*
 * PgColumnarDecodeValue
 *		Read one value from a column's value stream, advancing *cursor.
 *		By-reference values are copied into targetContext so they outlive the
 *		stripe buffer's next reset.
 */
Datum
PgColumnarDecodeValue(Form_pg_attribute att, char **cursor, const char *end,
					MemoryContext targetContext)
{
	return PgColumnarDecodeValueByLen(att->attbyval, att->attlen, cursor, end,
									  targetContext);
}


/*
 * PgColumnarDecodeValueByLen
 *		The same decoding, for a value with no Form_pg_attribute of its own.
 *
 * The zone map's range upper bound (#1144) is a value of the range's ELEMENT
 * type, described only by the type cache's byval and len. Splitting the body
 * rather than copying it keeps ONE decoding beside the one encoding.
 */
Datum
PgColumnarDecodeValueByLen(bool byval, int16 len, char **cursor, const char *end,
						   MemoryContext targetContext)
{
	char	   *p = *cursor;
	Datum		result;

	if (byval)
	{
		if (p + len > end)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("pgcolumnar: fixed-length value runs past the value stream end")));
		result = fetch_att(p, true, len);
		*cursor = p + len;
	}
	else if (len > 0)
	{
		char	   *copy;

		if (p + len > end)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("pgcolumnar: fixed-length value runs past the value stream end")));
		copy = MemoryContextAlloc(targetContext, len);
		memcpy(copy, p, len);
		result = PointerGetDatum(copy);
		*cursor = p + len;
	}
	else
	{
		Size		len = PgColumnarVarSizeAnyUnalignedBounded(p, end);
		char	   *copy = MemoryContextAlloc(targetContext, len);

		memcpy(copy, p, len);
		result = PointerGetDatum(copy);
		*cursor = p + len;
	}

	return result;
}

/*
 * pgcolumnar_skip_value
 *		Advance one column's cursor past a present value WITHOUT building it.
 *
 * The whole of late materialization (#452) is the difference between this and
 * PgColumnarDecodeValue directly above: same cursor arithmetic, no
 * MemoryContextAlloc and no memcpy. For a rejected row that is the entire cost
 * avoided, and it is why the feature needs neither batching nor random access --
 * the cursor still walks every row, it just stops copying the ones nothing will
 * read.
 *
 * Deliberately mirrors PgColumnarDecodeValue's three cases in the same order,
 * and sits next to it so a change to that cursor arithmetic cannot miss this.
 */
static inline void
pgcolumnar_skip_value(Form_pg_attribute att, char **cursor, const char *end)
{
	char	   *p = *cursor;

	if (att->attbyval || att->attlen > 0)
	{
		if (p + att->attlen > end)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("pgcolumnar: fixed-length value runs past the value stream end")));
		*cursor = p + att->attlen;
	}
	else
		*cursor = p + PgColumnarVarSizeAnyUnalignedBounded(p, end);
}

/*
 * pgcolumnar_row_read_column / pgcolumnar_row_skip_column
 *		One column of the current row: build its value, or step past it.
 *
 * Extracted from the producer's loop so late materialization (#452) can visit
 * the columns in two groups without restating the rules. The order of the tests
 * is load-bearing and is preserved exactly: not-projected is checked BEFORE
 * absent-from-this-group, because both leave nativeValidity NULL and they mean
 * different things -- falling through would hand back an ADD COLUMN default for
 * a column that was simply never fetched.
 *
 * Must be called with the row context current, and only from the producer, which
 * owns rowInGroup.
 */
static inline void
pgcolumnar_row_read_column(PgColumnarReadState *rs, int c, Datum *values, bool *nulls)
{
	Form_pg_attribute att = TupleDescAttr(rs->tupdesc, c);
	char	   *vbits = rs->nativeValidity[c];

	if (!rs->colWanted[c])
	{
		values[c] = (Datum) 0;
		nulls[c] = true;
		return;
	}
	if (vbits == NULL)
	{
		values[c] = rs->missingValues[c];
		nulls[c] = rs->missingIsnull[c];
		return;
	}

	if ((vbits[rs->rowInGroup >> 3] >> (rs->rowInGroup & 7)) & 1)
	{
		/* Fast path (#289): inline the attbyval decode, as the loop always has. */
		if (att->attbyval)
		{
			char	   *p = rs->nativeValueCursor[c];

			/*
			 * BOUNDED, which the inlined copy of this decode was not. The
			 * general path below has always refused a value running past the
			 * stream end; this one trusted the bitmap to stop first. #1130
			 * gives a corrupt catalog a new way to say "every row is present"
			 * -- the NO_VALIDITY flag on a chunk whose values are short --
			 * and a synthesized all-ones bitmap then walks this cursor off the
			 * end of the stream. The guard in pgcolumnar_native_load_group
			 * checks the descriptor's value COUNTS against the row count; it
			 * cannot check bytes, because the encoded bytes are what the
			 * decoder is about to produce.
			 */
			if (p + att->attlen > rs->nativeValueEnd[c])
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("pgcolumnar: fixed-length value runs past the value stream end")));

			values[c] = fetch_att(p, true, att->attlen);
			rs->nativeValueCursor[c] = p + att->attlen;
		}
		else
			values[c] = PgColumnarDecodeValue(att, &rs->nativeValueCursor[c],
											rs->nativeValueEnd[c], rs->rowContext);
		nulls[c] = false;
	}
	else
	{
		values[c] = (Datum) 0;
		nulls[c] = true;
	}
}

static inline void
pgcolumnar_row_skip_column(PgColumnarReadState *rs, int c, Datum *values, bool *nulls)
{
	Form_pg_attribute att = TupleDescAttr(rs->tupdesc, c);
	char	   *vbits = rs->nativeValidity[c];

	/*
	 * Nothing above the scan may read this column for this row: the row is
	 * either about to be discarded or is deleted. An explicit NULL rather than a
	 * stale Datum, so a reader that does look finds an obvious value.
	 */
	values[c] = (Datum) 0;
	nulls[c] = true;

	/* No cursor to advance: never fetched, or absent from this group entirely. */
	if (!rs->colWanted[c] || vbits == NULL)
		return;

	if ((vbits[rs->rowInGroup >> 3] >> (rs->rowInGroup & 7)) & 1)
		pgcolumnar_skip_value(att, &rs->nativeValueCursor[c], rs->nativeValueEnd[c]);
}

/*
 * pgcolumnar_set_wanted_cols
 *		Flatten colWanted into the ascending list of indices the per-row loops
 *		iterate, so they are bounded by the projection rather than by the width
 *		of the relation.
 *
 * Built once per reader, beside colWanted and from colWanted, so the two cannot
 * disagree: every site that changes the projection calls this immediately after.
 * Left NULL when every column is wanted, which is both the common case and the
 * one where the list would buy nothing.
 */
static void
pgcolumnar_set_wanted_cols(PgColumnarReadState *readState)
{
	int			pc;

	/*
	 * PgColumnarReadSetProjection may call this over an earlier projection, and
	 * frees what it replaces for the same reason it bms_frees the old bitmap.
	 * The field is palloc0'd with the read state, so the first call frees
	 * nothing.
	 */
	if (readState->wantedCols != NULL)
		pfree(readState->wantedCols);
	readState->wantedCols = NULL;
	readState->nWanted = 0;

	if (readState->allColumnsWanted)
		return;

	readState->wantedCols = palloc(sizeof(int) * readState->natts);
	for (pc = 0; pc < readState->natts; pc++)
	{
		if (readState->colWanted[pc])
			readState->wantedCols[readState->nWanted++] = pc;
	}
}

/*
 * pgcolumnar_row_fill_unwanted
 *		Give every column of the row the answer an unprojected column gets, in
 *		one pass, so the caller can then write over just the wanted ones.
 *
 * This is exactly what the per-column `else` branches of
 * pgcolumnar_row_read_column and pgcolumnar_row_skip_column write -- a zero
 * Datum and an explicit NULL -- so a producer that memsets and then visits only
 * wantedCols leaves values[] and nulls[] byte for byte what the full walk left.
 * The point is the bound, not the semantics: the walk it replaces costs ~1.4 ns
 * per column per row, where two memsets over the same arrays are a few hundred
 * sequential stores.
 *
 * values is cleared as well as nulls. With nulls[c] true nothing may read
 * values[c], so leaving it alone would be defensible -- but the per-row context
 * is reset under this, which would make a surviving Datum a dangling pointer
 * rather than merely stale, and `ExecStoreVirtualTuple` advertises every
 * attribute as valid. The clear is what the old loop did; it costs ~2% of what
 * that loop cost (measured), and it buys the property that nothing downstream
 * can tell the difference.
 */
static inline void
pgcolumnar_row_fill_unwanted(PgColumnarReadState *rs, Datum *values, bool *nulls)
{
	memset(values, 0, sizeof(Datum) * rs->natts);
	memset(nulls, true, sizeof(bool) * rs->natts);
}

/* -------------------------------------------------------------------------
 * sequential scan
 * ------------------------------------------------------------------------- */

PgColumnarReadState *
PgColumnarBeginRead(Relation rel, Snapshot snapshot,
				  ParallelTableScanDesc parallelScan,
				  Bitmapset *projectedColumns, int nkeys, ScanKey keys)
{
	return PgColumnarBeginReadWithStorage(rel, snapshot, PgColumnarStorageId(rel),
										RelationGetDescr(rel), parallelScan,
										projectedColumns, nkeys, keys);
}

PgColumnarReadState *
PgColumnarBeginReadWithStorage(Relation rel, Snapshot snapshot,
							 uint64 storageId, TupleDesc tupdesc,
							 ParallelTableScanDesc parallelScan,
							 Bitmapset *projectedColumns, int nkeys, ScanKey keys)
{
	PgColumnarReadState *readState;
	MemoryContext readContext;
	MemoryContext oldContext;

	/*
	 * A reader that no scan and no statement started, such as an export that PL/pgSQL
	 * calls in an assignment, can find marks of earlier statements still in memory. It
	 * returned the deleted rows (#2760). The metadata snapshot below sees this write.
	 */
	PgColumnarFlushKeptDeleteVectors(RelationGetRelid(rel));

	readContext = AllocSetContextCreate(CurrentMemoryContext,
										"columnar read",
										ALLOCSET_DEFAULT_SIZES);
	oldContext = MemoryContextSwitchTo(readContext);

	readState = palloc0(sizeof(PgColumnarReadState));
	readState->rel = rel;
	readState->snapshot = snapshot;
	readState->metaSnapshot = PgColumnarCatalogSnapshot(snapshot);
	readState->tupdesc = tupdesc;
	readState->natts = readState->tupdesc->natts;
	readState->storageId = storageId;

	/*
	 * Reject a native data format version this build does not understand before
	 * any bytes are decoded (#240). The metapage version was already checked when
	 * PgColumnarStorageId read the metapage; this is the independent data-format
	 * stamp, catching a future encoding change that keeps the metapage layout.
	 */
	PgColumnarCheckNativeFormatVersion(storageId, RelationGetRelationName(rel));

	/*
	 * Refuse a snapshot older than a whole-table rewrite of this relation
	 * (#2298): it would read none of the rewritten rows. Here rather than in
	 * PgColumnarBeginRead, so a projection scan, which names its own storage
	 * id, is judged by the base relation's rewrite too.
	 */
	PgColumnarCheckRewriteSnapshot(rel, snapshot);

	/*
	 * A serializable read locks the whole relation for SSI, as heap's sequential
	 * scan does, and each write checks it (#2498). PredicateLockRelation is a
	 * no-op for a non-MVCC snapshot or outside SERIALIZABLE, but it cannot take a
	 * missing one. ANALYZE reads without a snapshot, and heap's takes no lock
	 * either (#2769).
	 */
	if (snapshot != NULL)
		PredicateLockRelation(rel, snapshot);

	/*
	 * Resolve each column's missing value once, for stripes that predate an
	 * ADD COLUMN and therefore carry no chunk for the column (spec 6). A table
	 * with no added-with-default columns yields all-NULL here.
	 */
	readState->missingValues = palloc0(sizeof(Datum) * readState->natts);
	readState->missingIsnull = palloc0(sizeof(bool) * readState->natts);
	{
		int			mc;

		for (mc = 0; mc < readState->natts; mc++)
			readState->missingValues[mc] =
				getmissingattr(readState->tupdesc, mc + 1,
							   &readState->missingIsnull[mc]);
	}

	readState->projectedColumns = bms_copy(projectedColumns);

	/*
	 * Flatten the projection (#338). A NULL bitmap means "all columns" -- that is
	 * how pgcolumnar_projected_columns reports a whole-row Var, any system column,
	 * and a query referencing no column at all (count(*)), and it is what every
	 * caller that does not compute a projection passes.
	 */
	readState->colWanted = palloc(sizeof(bool) * readState->natts);
	readState->allColumnsWanted = (projectedColumns == NULL ||
								   !pgcolumnar_enable_column_projection);
	{
		int			pc;

		for (pc = 0; pc < readState->natts; pc++)
			readState->colWanted[pc] = readState->allColumnsWanted ||
				bms_is_member(pc, projectedColumns);
	}
	pgcolumnar_set_wanted_cols(readState);

	readState->started = false;
	readState->exhausted = false;
	readState->runtimeGroupsRemoved = 0;
	readState->parallelScan = parallelScan;
	readState->readContext = readContext;
	readState->stripeContext = AllocSetContextCreate(readContext,
													 "columnar read stripe",
													 ALLOCSET_DEFAULT_SIZES);
	readState->groupContext = AllocSetContextCreate(readContext,
													"columnar read group",
													ALLOCSET_DEFAULT_SIZES);
	readState->rowContext = AllocSetContextCreate(readContext,
												  "columnar read row",
												  ALLOCSET_DEFAULT_SIZES);
	readState->skipContext = AllocSetContextCreate(readContext,
												   "columnar read skip",
												   ALLOCSET_DEFAULT_SIZES);
	readState->groupListContext = AllocSetContextCreate(readContext,
														"columnar read group list",
														ALLOCSET_SMALL_SIZES);

	if (pgcolumnar_enable_qual_pushdown)
		pgcolumnar_build_predicates(readState, nkeys, keys);

	MemoryContextSwitchTo(oldContext);
	return readState;
}


/*
 * pgcolumnar_make_predicates
 *		Translate ScanKeys into skip predicates for chunk-group filtering
 *		(spec 9), into caller-provided storage. Only simple btree comparison keys
 *		on an orderable column are used; anything else is ignored, so skipping
 *		stays conservative. Returns how many were built.
 *
 *		Separate from the read state so the PLANNER can build the same predicates
 *		to estimate how much a scan would prune (#461) without constructing a
 *		scan. The planner and the executor must decide "can this group match" by
 *		the same rule -- pricing a discount by one rule and taking it by another
 *		is how a plan gets chosen for a saving it never realises.
 */
static int
pgcolumnar_make_predicates(SkipPredicate *out, int nkeys, ScanKey keys,
						   TupleDesc tupdesc, int natts, MemoryContext cx)
{
	int			i;
	int			n = 0;

	if (nkeys <= 0 || keys == NULL)
		return 0;

	for (i = 0; i < nkeys; i++)
	{
		ScanKey		key = &keys[i];
		int			attidx;
		Form_pg_attribute att;
		TypeCacheEntry *tce;
		Oid			colType;
		Oid			argType;
		bool		crossType;

		/*
		 * Only plain "column op const" comparison keys are usable.
		 *
		 * SK_SEARCHARRAY is accepted only by the dedicated equality arm below.
		 * Its sk_argument is an array, not a scalar; allowing it to fall through
		 * would pass an array header to the column's scalar comparison function.
		 */
		if (key->sk_flags & (SK_ISNULL | SK_ROW_HEADER | SK_ROW_MEMBER |
							 SK_ROW_END | SK_SEARCHNULL | SK_SEARCHNOTNULL |
							 SK_ORDER_BY))
			continue;
		if ((key->sk_flags & SK_SEARCHARRAY) &&
			(key->sk_flags != SK_SEARCHARRAY ||
			 key->sk_strategy != BTEqualStrategyNumber))
			continue;
		if (key->sk_attno < 1 || key->sk_attno > natts)
			continue;
		/*
		 * A range overlap or containment key (#1144). It carries no btree
		 * strategy -- those operators are GiST -- so it is recognised by the
		 * private flag and built here rather than falling through the
		 * strategy check below, which would drop it.
		 */
		if (key->sk_flags & PGC_SK_RANGE)
		{
			SkipPredicate *p = &out[n];
			Form_pg_attribute rangeAtt;
			TypeCacheEntry *rtce;
			TypeCacheEntry *etce;

			if (key->sk_attno < 1 || key->sk_attno > natts)
				continue;
			rangeAtt = TupleDescAttr(tupdesc, key->sk_attno - 1);
			if (!type_is_range(rangeAtt->atttypid))
				continue;

			rtce = lookup_type_cache(rangeAtt->atttypid, TYPECACHE_RANGE_INFO);
			if (rtce->rngelemtype == NULL)
				continue;
			etce = lookup_type_cache(rtce->rngelemtype->type_id,
									 TYPECACHE_CMP_PROC_FINFO);
			if (!OidIsValid(etce->cmp_proc_finfo.fn_oid))
				continue;

			memset(p, 0, sizeof(SkipPredicate));
			p->attidx = key->sk_attno - 1;
			p->rangePred = true;
			p->rangeKind = key->sk_strategy;
			p->rangeTce = rtce;
			/*
			 * THE RANGE'S OWN COLLATION, not the element type's. A range
			 * compares under the collation it was DECLARED with, which the
			 * type cache carries as rng_collation; the element type's
			 * typcollation is a different value. Taking the element's made
			 * the writer summarise under one ordering and the reader prune
			 * under another, and the scan MISSED ROWS -- a wrong answer
			 * rather than an error. Unreachable with a built-in range type,
			 * whose subtypes are all non-collatable. Found by @jdatcmd.
			 */
			p->elemCollation = rtce->rng_collation;
			p->elemByVal = etce->typbyval;
			p->elemLen = etce->typlen;
			fmgr_info_copy(&p->elemCmpFn, &etce->cmp_proc_finfo, cx);

			if (key->sk_strategy == PGC_RANGE_OVERLAP)
			{
				RangeType  *probe = DatumGetRangeTypeP(key->sk_argument);

				range_deserialize(rtce, probe, &p->probeLower, &p->probeUpper,
								  &p->probeEmpty);
				/*
				 * An EMPTY probe overlaps nothing at all, so every unit could be
				 * skipped -- but the executor's own qual will return no rows
				 * anyway and a predicate that excludes everything is exactly the
				 * shape a mistake hides in. It is left unbuilt.
				 */
				if (p->probeEmpty)
					continue;
			}
			else if (key->sk_strategy == PGC_RANGE_CONTAINS_ELEM)
				p->probeElem = key->sk_argument;
			else
				continue;

			n++;
			continue;
		}

		if (key->sk_strategy < BTLessStrategyNumber ||
			key->sk_strategy > BTGreaterStrategyNumber)
			continue;

		attidx = key->sk_attno - 1;
		att = TupleDescAttr(tupdesc, attidx);

		/*
		 * Compare BASE types when deciding whether this key is cross-type
		 * (#483).
		 *
		 * A domain is not a different type for comparison purposes: it shares
		 * its base type's ordering, its comparison proc, and its physical
		 * representation. But a column declared over a domain has the domain's
		 * OID in atttypid while the constant beside it has the base type's, so
		 * comparing the OIDs directly called every such key cross-type, and the
		 * opfamily has no ordering proc for (domain, base). #478's fallback then
		 * dropped the key, which is right for a genuinely uncomparable pair and
		 * wrong here.
		 *
		 * The effect was that a domain column pruned NOTHING. Measured on
		 * identical values in one table over 20 row groups: int and bigint each
		 * removed 19 groups, a domain over either removed 0, and all three
		 * reported the filter as pushed down. The answers stayed correct because
		 * the executor re-applies the qual; the table was simply read whole.
		 *
		 * Both sides are resolved, not just the column, so that a domain
		 * compared against a value of a DIFFERENT domain over the same base type
		 * is also recognised as same-type rather than falling into the
		 * opfamily lookup that has no entry for either OID.
		 *
		 * This changes no comparison semantics. The cmp and hash procs come from
		 * lookup_type_cache(att->atttypid) below, which already resolves a domain
		 * through GetDefaultOpClass to its base type's procs, and the WRITER
		 * builds zone maps and bloom filters from that same expression
		 * (columnar_write_state.c). Reader and writer therefore agree on the
		 * ordering and the hash by construction, before and after this change.
		 */
		colType = getBaseType(att->atttypid);
		argType = OidIsValid(key->sk_subtype)
			? getBaseType(key->sk_subtype) : InvalidOid;

		crossType = (OidIsValid(argType) && argType != colType);

		/*
		 * Nor is a pair of types that are both binary-coercible to the type the
		 * column's default btree opclass orders (#1433). A comparison on a cidr
		 * column resolves to inet's operator and a varchar column's to text's,
		 * so the key arrives with a column of cidr and an argument of inet. The
		 * two share one representation and the opclass's ordering, but
		 * network_ops registers an ordering proc only for (inet, inet), so the
		 * opfamily lookup below found nothing and the key was dropped: the
		 * column pruned nothing, as a domain did before #483.
		 *
		 * The column's own cmp and hash procs, from lookup_type_cache below,
		 * are the opclass's (network_cmp and hashinet for cidr, bttextcmp and
		 * hashtext for varchar). The writer builds the zone maps and bloom
		 * filters with those same procs, so treating the key as same-type keeps
		 * reader and writer in agreement, the bloom probe included.
		 *
		 * Not when the opclass orders a polymorphic type: two different enums
		 * are each binary-coercible to anyenum without sharing an ordering.
		 */
		if (crossType)
		{
			Oid			opclass = GetDefaultOpClass(colType, BTREE_AM_OID);
			Oid			inType = OidIsValid(opclass)
				? get_opclass_input_type(opclass) : InvalidOid;

			if (OidIsValid(inType) && !IsPolymorphicType(inType) &&
				(colType == inType || IsBinaryCoercible(colType, inType)) &&
				(argType == inType || IsBinaryCoercible(argType, inType)))
				crossType = false;
		}

		tce = lookup_type_cache(att->atttypid,
								TYPECACHE_CMP_PROC_FINFO |
								TYPECACHE_HASH_PROC_FINFO);
		if (!OidIsValid(tce->cmp_proc_finfo.fn_oid))
			continue;

		/*
		 * A cross-type key needs the comparison proc for the PAIR of types, not
		 * the column type's default one (#477).
		 *
		 * This used to skip the key outright, with the comment "avoid cross-type
		 * comparisons that our column cmp proc cannot do". That was correct about
		 * the proc and wrong about the remedy: handing an int4 Datum to
		 * btint8cmp would read a value that is not there, so refusing was right,
		 * but refusing meant an int8 column compared against a bare integer
		 * literal skipped NOTHING. Measured on identical data in two columns:
		 * `idi > 16000` removed 7 chunk groups of 10, `seq > 16000` removed 0,
		 * and `seq > 16000::bigint` removed 7. That is ordinary SQL, not an edge
		 * case, and EXPLAIN still reported the filter as pushed down because that
		 * counter counts scan keys rather than predicates able to exclude.
		 *
		 * btree opfamilies carry exactly this: integer_ops supplies btint84cmp
		 * for (int8, int4). Ask the column's default opfamily for the ordering
		 * proc over both types, and where it has none, keep skipping the key --
		 * which is the old behaviour, still correct, now the fallback rather than
		 * the rule.
		 */
		if (crossType)
		{
			Oid			opclass = GetDefaultOpClass(colType, BTREE_AM_OID);
			Oid			opfamily;
			Oid			cmpProc;

			if (!OidIsValid(opclass))
				continue;

			/*
			 * Not a timestamp column against a timestamptz constant (#1738).
			 * timestamp_cmp_timestamptz turns the column's value into an instant
			 * in the session zone, and across a spring-forward gap that is not
			 * order-preserving: in New York on 2024-03-10 the nonexistent 02:30
			 * is read as standard time, 07:30Z, while 03:00 is 07:00Z. A group
			 * whose max is 03:00 then looked wholly below 07:15Z although its
			 * 02:30 row is above it, and was skipped. The reverse pair converts
			 * the constant once, and the date pairs carry no zone, so both stay.
			 */
			if (colType == TIMESTAMPOID && argType == TIMESTAMPTZOID)
				continue;
			opfamily = get_opclass_family(opclass);
			cmpProc = get_opfamily_proc(opfamily, colType, argType,
										BTORDER_PROC);
			if (!OidIsValid(cmpProc))
				continue;
			fmgr_info_cxt(cmpProc, &out[n].cmpFn,
						  cx);
		}
		else
			fmgr_info_copy(&out[n].cmpFn, &tce->cmp_proc_finfo,
						   cx);

		out[n].attidx = attidx;
		out[n].strategy = key->sk_strategy;
		out[n].compareValue = key->sk_argument;
		out[n].collation = att->attcollation;
		out[n].searchArray = (key->sk_flags & SK_SEARCHARRAY) != 0;

		if (out[n].searchArray)
		{
			MemoryContext old = MemoryContextSwitchTo(cx);
			ArrayType  *arr = DatumGetArrayTypePCopy(key->sk_argument);
			Datum	   *elems;
			bool	   *nulls;
			int			nelems;
			int			j;
			int			kept = 0;
			int16		elmlen;
			bool		elmbyval;
			char		elmalign;

			Assert(ARR_ELEMTYPE(arr) == key->sk_subtype);
			get_typlenbyvalalign(ARR_ELEMTYPE(arr), &elmlen, &elmbyval,
								&elmalign);
			deconstruct_array(arr, ARR_ELEMTYPE(arr), elmlen, elmbyval,
							  elmalign, &elems, &nulls, &nelems);
			for (j = 0; j < nelems; j++)
				if (!nulls[j])
					elems[kept++] = elems[j];
			/*
			 * The only producer emits SEARCHARRAY after proving at least two
			 * distinct non-NULL values; zero/one-value arrays take earlier paths.
			 */
			Assert(kept >= 2);
			out[n].arrayValues = elems;
			out[n].arrayValueCount = kept;
			MemoryContextSwitchTo(old);
		}

		/*
		 * For an equality predicate on a hashable column with a safe collation,
		 * enable the bloom-filter probe (I7, gap 25), matching how the filter was
		 * built. The scan key already matches the column collation (a
		 * differently collated predicate is not pushed; see PgColumnarBuildScanKeys),
		 * so hashing the constant under the column collation is consistent.
		 *
		 * NOT for a cross-type key (#477). The filter was built by hashing
		 * COLUMN-type values, so hashing an int4 constant with the int8 hash proc
		 * probes a slot the writer never set and the group is skipped although it
		 * may hold the row: a wrong answer, where the min/max path above is only
		 * ever conservative. Cross-type equality therefore keeps min/max pruning
		 * and forgoes the bloom probe.
		 */
		out[n].hasHash = false;
		if (!crossType &&
			key->sk_strategy == BTEqualStrategyNumber &&
			OidIsValid(tce->hash_proc_finfo.fn_oid) &&
			PgColumnarCollationIsDeterministic(att->attcollation))
		{
			out[n].hasHash = true;
			fmgr_info_copy(&out[n].hashFn,
						   &tce->hash_proc_finfo, cx);
			out[n].hashCollation = att->attcollation;
		}
		n++;
	}

	return n;
}

/*
 * pgcolumnar_build_predicates
 *		Fill a read state's skip predicates from its scan keys. Runs in
 *		readContext.
 */
static void
pgcolumnar_build_predicates(PgColumnarReadState *readState, int nkeys, ScanKey keys)
{
	if (nkeys <= 0 || keys == NULL)
		return;

	readState->predicates = palloc0(sizeof(SkipPredicate) * nkeys);
	readState->predOrder = palloc0(sizeof(int) * nkeys);
	readState->numPredicates =
		pgcolumnar_make_predicates(readState->predicates, nkeys, keys,
								   readState->tupdesc, readState->natts,
								   readState->readContext);

	/*
	 * Seed the evaluation order with the order the keys arrived in, which is
	 * attribute order rather than anything to do with selectivity, and let the
	 * scan reorder it from what actually excludes (#403 item 4).
	 */
	for (int i = 0; i < readState->numPredicates; i++)
		readState->predOrder[i] = i;
}


/*
 * PgColumnarReadSetScanKeys
 *		Replace the skip predicates built from the scan keys, before the read
 *		starts. The custom scan freezes a stable operand such as "x > f($1)" only
 *		when it first runs (#2065), after it opened this read with the keys it
 *		could build without calling anything. A runtime range attached in the
 *		meantime is kept, after the new predicates.
 */
void
PgColumnarReadSetScanKeys(PgColumnarReadState *readState, int nkeys, ScanKey keys)
{
	SkipPredicate runtime[2];
	int			nruntime = readState->runtimePredicateCount;
	MemoryContext oldContext;

	Assert(!readState->started);
	Assert(nruntime <= 2);
	if (nruntime > 0)
		memcpy(runtime, readState->predicates + readState->runtimePredicateStart,
			   sizeof(SkipPredicate) * nruntime);

	oldContext = MemoryContextSwitchTo(readState->readContext);
	readState->predicates = palloc0(sizeof(SkipPredicate) * (Max(nkeys, 0) + nruntime));
	readState->predOrder = palloc0(sizeof(int) * (Max(nkeys, 0) + nruntime));
	readState->numPredicates = 0;
	if (pgcolumnar_enable_qual_pushdown && nkeys > 0 && keys != NULL)
		readState->numPredicates =
			pgcolumnar_make_predicates(readState->predicates, nkeys, keys,
									   readState->tupdesc, readState->natts,
									   readState->readContext);
	readState->runtimePredicateStart = readState->numPredicates;
	if (nruntime > 0)
		memcpy(readState->predicates + readState->numPredicates, runtime,
			   sizeof(SkipPredicate) * nruntime);
	readState->numPredicates += nruntime;
	for (int i = 0; i < readState->numPredicates; i++)
		readState->predOrder[i] = i;
	MemoryContextSwitchTo(oldContext);
}

/*
 * PgColumnarReadSetRuntimeRange
 *		Attach or replace the two conservative bounds derived from a fully
 *		spooled hash-join build side.  The bounds use the same predicate builder
 *		as ordinary scan keys, so cross-type comparison and domain handling have
 *		exactly one implementation.
 */
bool
PgColumnarReadSetRuntimeRange(PgColumnarReadState *readState,
							  AttrNumber attno, Oid subtype,
							  Datum minimum, Datum maximum)
{
	ScanKeyData keys[2];
	SkipPredicate built[2];
	SkipPredicate *predicates;
	int		   *order;
	int			oldCount = readState->numPredicates;
	int			start = readState->runtimePredicateStart;
	int			builtCount;
	MemoryContext oldContext;

	MemSet(keys, 0, sizeof(keys));
	MemSet(built, 0, sizeof(built));
	/*
	 * ScanKeyEntryInitialize with InvalidOid procedure is legal only for a
	 * NULL-search key.  The predicate builder reads these six fields only.
	 */
	keys[0].sk_flags = 0;
	keys[0].sk_attno = attno;
	keys[0].sk_strategy = BTGreaterEqualStrategyNumber;
	keys[0].sk_subtype = subtype;
	keys[0].sk_argument = minimum;
	keys[1].sk_flags = 0;
	keys[1].sk_attno = attno;
	keys[1].sk_strategy = BTLessEqualStrategyNumber;
	keys[1].sk_subtype = subtype;
	keys[1].sk_argument = maximum;

	builtCount = pgcolumnar_make_predicates(built, 2, keys,
										readState->tupdesc,
										readState->natts,
										readState->readContext);
	if (builtCount != 2)
		return false;

	if (readState->runtimePredicateCount == 2)
	{
		built[0].runtimeFilter = true;
		built[1].runtimeFilter = true;
		readState->predicates[start] = built[0];
		readState->predicates[start + 1] = built[1];
		return true;
	}

	oldContext = MemoryContextSwitchTo(readState->readContext);
	predicates = palloc0(sizeof(SkipPredicate) * (oldCount + 2));
	order = palloc0(sizeof(int) * (oldCount + 2));
	if (oldCount > 0)
	{
		memcpy(predicates, readState->predicates,
			   sizeof(SkipPredicate) * oldCount);
		memcpy(order, readState->predOrder, sizeof(int) * oldCount);
	}
	built[0].runtimeFilter = true;
	built[1].runtimeFilter = true;
	predicates[oldCount] = built[0];
	predicates[oldCount + 1] = built[1];
	order[oldCount] = oldCount;
	order[oldCount + 1] = oldCount + 1;
	readState->predicates = predicates;
	readState->predOrder = order;
	readState->numPredicates = oldCount + 2;
	readState->runtimePredicateStart = oldCount;
	readState->runtimePredicateCount = 2;
	MemoryContextSwitchTo(oldContext);
	return true;
}

void
PgColumnarReadClearRuntimeRange(PgColumnarReadState *readState)
{
	if (readState == NULL || readState->runtimePredicateCount == 0)
		return;
	readState->numPredicates = readState->runtimePredicateStart;
	readState->runtimePredicateCount = 0;
}


uint64
PgColumnarRuntimeGroupsRemoved(PgColumnarReadState *readState)
{
	return readState == NULL ? 0 : readState->runtimeGroupsRemoved;
}

/*
 * pgcolumnar_group_can_match
 *		Decide whether a chunk group could contain a row satisfying every
 *		pushed-down predicate, using the stored per-chunk min/max (spec 9). A
 *		return of false means the group can be skipped. Missing min/max, or a
 *		non-orderable column, is treated conservatively as "may match".
 */

/*
 * pgcolumnar_setup_group
 *		Position on a chunk group: decompress each projected column's value
 *		stream into the group context and point the column cursors at the
 *		decompressed bytes and the (uncompressed) exists bytes. Non-projected
 *		columns are left un-decoded (column projection, spec 9).
 */

/*
 * pgcolumnar_position_group
 *		Advance from the current groupIndex to the next chunk group that could
 *		match the pushed-down predicates, skipping groups whose min/max rule
 *		them out (spec 9). Returns true when positioned on a readable group,
 *		false when the stripe has no more matching groups.
 */

/*
 * pgcolumnar_load_stripe
 *		Read a stripe's metadata and data into memory and position at its
 *		first chunk group.
 */

/*
 * pgcolumnar_read_start
 *		Lazily load the stripe list on the first fetch. Every parallel
 *		participant loads the group list; work is claimed per group in
 *		pgcolumnar_next_group_index from phs_nallocated, the same way the
 *		custom scan claims from its DSM counter. The old first-wins use of
 *		that counter left one backend (usually the leader) to read every
 *		group and the launched workers idle.
 */
static void
pgcolumnar_read_start(PgColumnarReadState *readState)
{
	if (readState->started)
		return;

	readState->started = true;

	if (!readState->exhausted)
	{
		/*
		 * Into groupListContext, not readContext (#734). Built fresh on every
		 * start, and a rescan is a start: in readContext the previous list and
		 * its per-group metadata were simply dropped, so a LATERAL scan
		 * accumulated one list per outer row. Measured at ~165 bytes a rescan
		 * above what re-executing any node costs.
		 */
		MemoryContext oldContext = MemoryContextSwitchTo(readState->groupListContext);

		/* ANALYZE and VACUUM start a reader for each group (#2661) */
		if (readState->restrictGroups != NULL && readState->numRestrictGroups == 1)
			readState->rowGroupList =
				PgColumnarReadOneRowGroup(readState->storageId,
										  readState->restrictGroups[0],
										  readState->metaSnapshot);
		else
			readState->rowGroupList =
				PgColumnarReadRowGroupList(readState->storageId,
										 readState->metaSnapshot);
		readState->rowGroupIndex = 0;
		MemoryContextSwitchTo(oldContext);
	}
}


/*
 * pgcolumnar_chunk_validity_bytes
 *		How many bytes of validity bitmap THIS chunk stored: 0 when it held no
 *		null and therefore wrote none (#1130), and the row group's
 *		ceil(rowCount / 8) otherwise.
 *
 *		A PROPERTY OF ONE CHUNK, not of the row group. One column can hold nulls
 *		while its neighbour does not, so every reader that used to derive the
 *		size once per group asks this once per chunk instead. Three of them read
 *		the same chunk -- the group scan, the coalesced fetch read, and the
 *		per-column fetch path -- and they MUST agree, because the coalesced read
 *		hands the per-column loop a pointer and a length it computed itself.
 *		They agree by calling this rather than by each repeating the condition.
 */
static inline int
pgcolumnar_chunk_validity_bytes(const NativeColumnChunkMetadata *cc,
								int validityBytes)
{
	return PgColumnarEncdescOmitsValidity(cc->encodingDescriptor,
										  cc->encodingDescriptorLen)
		? 0 : validityBytes;
}

/*
 * pgcolumnar_chunk_value_bytes
 *		The value stream that follows a chunk's validity bitmap, as a uint32.
 *
 *		page_length is uint64 in the catalog. Both decode entry points used to
 *		cast (page_length - validityBytes) to uint32. Adding 2^32 to page_length
 *		leaves the low 32 bits unchanged, so an index fetch silently read the
 *		original stream and returned the row. A sequential scan already refused
 *		(the chunk no longer fitted its row group). Refuse here so a fetch cannot
 *		truncate.
 */
static uint32
pgcolumnar_chunk_value_bytes(uint64 pageLength, int validityBytes, int attnum)
{
	uint64		vbytes;

	if (validityBytes < 0)
		validityBytes = 0;
	if ((uint64) validityBytes > pageLength)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar chunk for column %d has a validity bitmap longer than the chunk",
						attnum)));
	vbytes = pageLength - (uint64) validityBytes;
	if (vbytes > (uint64) PG_UINT32_MAX)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar chunk for column %d is too large to decode",
						attnum),
				 errdetail("Value stream is " UINT64_FORMAT " bytes.", vbytes)));
	return (uint32) vbytes;
}

/*
 * pgcolumnar_native_decode_chunk
 *		Reconstruct a native column chunk's raw present-value stream (D4) from its
 *		encoding descriptor. The on-disk values region is the per-1024-value-vector
 *		encoded streams concatenated, optionally block-compressed as a whole. This
 *		reverses the block codec, then decodes each vector with PgColumnarDecodeChunk
 *		into one raw buffer byte-identical to what the writer buffered, so the
 *		per-row producer walks it exactly as it walks the D2b baseline. Allocated
 *		in the group context. The descriptor lengths are cross-checked so a corrupt
 *		chunk cannot drive a decoder past its buffers.
 */
static char *
pgcolumnar_native_decode_chunk(MemoryContext cx, Form_pg_attribute att,
							 char *values, uint32 valuesLen,
							 const char *desc, uint32 descLen, int blockCodec,
							 uint32 **outVecRawLen, int *outVecCount,
							 const bool *skipVec, int *outVecDecoded,
							 Size *outRawTotal)
{
	int			decodedCount = 0;
	uint32		vectorCount;
	uint32		v;
	const char *dp;
	uint64		encTotal = 0;
	uint64		rawTotal = 0;
	uint64		entriesEnd;
	uint32		sharedTableLen = 0;
	const char *sharedTable = NULL;
	const char *encRegion;
	const char *encCursor;
	char	   *rawBuf;
	char	   *rawCursor;
	uint32	   *vecRawLen;
	MemoryContext decodeScratch;

	if (descLen < COLUMNAR_NATIVE_ENCDESC_HEADER_LEN ||
		!PgColumnarEncdescVersionSupported(desc))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("pgcolumnar: unrecognized native encoding descriptor")));
	vectorCount = PgColumnarEncdescReadVectorCount(desc);

	/*
	 * Version 2 (E3b) appends a trailing region { uint32 sharedTableLen, bytes }
	 * after the per-vector entries: the chunk-shared FSST symbol table. Locate and
	 * validate it, so FSST vectors can be decoded against it.
	 */
	entriesEnd = (uint64) COLUMNAR_NATIVE_ENCDESC_HEADER_LEN +
		(uint64) vectorCount * COLUMNAR_NATIVE_ENCDESC_ENTRY_LEN;
	if ((uint64) descLen < entriesEnd + COLUMNAR_NATIVE_ENCDESC_SHARED_LEN_BYTES)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("pgcolumnar: native encoding descriptor length mismatch")));
	memcpy(&sharedTableLen, desc + entriesEnd, sizeof(uint32));
	if ((uint64) descLen != entriesEnd + COLUMNAR_NATIVE_ENCDESC_SHARED_LEN_BYTES +
		(uint64) sharedTableLen)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("pgcolumnar: native encoding descriptor length mismatch")));
	if (sharedTableLen > 0)
		sharedTable = desc + entriesEnd + COLUMNAR_NATIVE_ENCDESC_SHARED_LEN_BYTES;

	/* first pass: total encoded and raw lengths across the vectors */
	dp = desc + COLUMNAR_NATIVE_ENCDESC_HEADER_LEN;
	for (v = 0; v < vectorCount; v++)
	{
		PgColumnarEncdescEntry e;

		dp = PgColumnarEncdescReadEntry(dp, &e);
		encTotal += e.encLen;
		rawTotal += e.rawLen;
	}

	/*
	 * The decode's intermediates -- the decompressed encoded region and each
	 * vector's decoded buffer (memcpy'd into rawBuf below) -- are scratch, not
	 * results, but were allocated in cx. On the scan path cx is a group context
	 * reset every group so it did not matter; on the by-row-number fetch path cx
	 * is the statement-scoped cache entry that is NOT reset, so the scratch stayed
	 * live and roughly tripled the entry's measured size, pushing a wide group's
	 * projected prefix over the 32 MB fetch cap and forcing a re-decode on every
	 * fetch (#353). Put the scratch in a child context and delete it before
	 * returning, so cx keeps only rawBuf and vecRawLen.
	 */
	decodeScratch = AllocSetContextCreate(cx, "columnar decode scratch",
										  ALLOCSET_DEFAULT_SIZES);

	/* reverse the block codec to recover the concatenated encoded region */
	if (blockCodec != COLUMNAR_COMPRESSION_NONE)
		encRegion = PgColumnarDecompressValueStream(values, valuesLen, blockCodec,
												  (uint32) encTotal,
												  decodeScratch);
	else
	{
		if ((uint64) valuesLen != encTotal)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("pgcolumnar: native chunk length does not match descriptor")));
		encRegion = values;
	}

	/* second pass: decode each vector into one raw present-value buffer */
	rawBuf = MemoryContextAlloc(cx, rawTotal > 0 ? rawTotal : 1);
	vecRawLen = (uint32 *) MemoryContextAlloc(cx,
											  sizeof(uint32) * (vectorCount > 0 ? vectorCount : 1));
	rawCursor = rawBuf;
	encCursor = encRegion;
	dp = desc + COLUMNAR_NATIVE_ENCDESC_HEADER_LEN;
	for (v = 0; v < vectorCount; v++)
	{
		uint8		encType;
		uint32		valueCount;
		uint32		rawLen;
		uint32		encLen;
		PgColumnarEncdescEntry e;

		dp = PgColumnarEncdescReadEntry(dp, &e);
		encType = e.type;
		valueCount = e.valueCount;
		rawLen = e.rawLen;
		encLen = e.encLen;

		vecRawLen[v] = rawLen;
		if (rawLen > 0)
		{
			/*
			 * #452 phase 1b-i. A vector the caller's zone maps ruled out is not
			 * decoded: no PgColumnarDecodeChunk, no memcpy. Both cursors still
			 * advance by the descriptor's lengths, so every later vector lands
			 * at the same offset it would have without the skip, and vecRawLen
			 * still reports the full raw length so the row producer steps over
			 * the gap exactly as before.
			 *
			 * This LEAVES A HOLE in rawBuf: those rawLen bytes are whatever
			 * palloc handed back. That is safe only because nothing reads them.
			 * The row producer steps past skipped vectors, and the vectorized
			 * fold refuses a group whose decode skipped anything (#512, #523) --
			 * it reads this buffer directly and re-checks every value, so it
			 * would otherwise re-check uninitialized memory and return a wrong
			 * aggregate silently. Do not relax that guard without giving the
			 * fold the mask.
			 */
			if (skipVec != NULL && skipVec[v])
			{
				/*
				 * Poisoned in assert builds, and this is not decoration. Reading
				 * a hole is undefined behaviour whose SYMPTOM is data-dependent:
				 * whatever palloc last left here is usually rejected by the
				 * reader's own scan-key recheck, so a consumer that wrongly reads
				 * holes returns the right answer on most data and a wrong one on
				 * some. That is unfalsifiable by a test.
				 *
				 * A fixed poison makes the bug deterministic instead: the value
				 * is the same on every run, so a consumer that reads it can be
				 * caught by a predicate the poison satisfies. test/native_vecdecode.sh
				 * does exactly that, and without this the check passes against a
				 * fold that reads every hole.
				 */
#ifdef USE_ASSERT_CHECKING
				memset(rawCursor, 0xA5, rawLen);
#endif
				rawCursor += rawLen;
			}
			else
			{
				/*
				 * Current for the call too (#2749): some decoders take a work
				 * array with plain palloc and do not free it. Left in cx, the
				 * one of decode_dod doubled the size of a cached column.
				 */
				MemoryContext old = MemoryContextSwitchTo(decodeScratch);
				char	   *rawVec = PgColumnarDecodeChunk(encCursor, encLen, encType,
														 att, valueCount, rawLen,
														 sharedTable, sharedTableLen,
														 decodeScratch);

				MemoryContextSwitchTo(old);
				memcpy(rawCursor, rawVec, rawLen);
				rawCursor += rawLen;
				decodedCount++;
			}
		}
		else if (!(skipVec != NULL && skipVec[v]))
		{
			/*
			 * An empty vector costs no decode, but it is not a saving either,
			 * and the group's vectors have to add up: the suite asserts decoded
			 * plus skipped is the vector count, and a rawLen == 0 vector that
			 * counted as neither would break that arithmetic on any column with
			 * an all-NULL vector.
			 */
			decodedCount++;
		}
		encCursor += encLen;
	}

	if (outVecRawLen != NULL)
		*outVecRawLen = vecRawLen;
	if (outVecCount != NULL)
		*outVecCount = (int) vectorCount;
	if (outRawTotal != NULL)
		*outRawTotal = (Size) rawTotal;
	/*
	 * Reported from the loop that did the work, never derived from the mask the
	 * caller passed in. Deriving it is the first thing anyone writes here and it
	 * makes the counter unfalsifiable: it would report the saving whether or not
	 * decode honoured the mask, and a removal proof would pass. That is not a
	 * hypothetical -- this counter was written that way first, and the suite
	 * passed with the skip removed.
	 */
	if (outVecDecoded != NULL)
		*outVecDecoded = decodedCount;

	/* rawBuf and vecRawLen live in cx; the scratch above does not */
	MemoryContextDelete(decodeScratch);
	return rawBuf;
}

/*
 * native_is_qual_column
 *		Does any pushed-down predicate read this column? Decode order depends on
 *		it: qual columns must be decoded before exact selection can run, payload
 *		columns after, or there is nothing left to save.
 */
static bool
native_is_qual_column(PgColumnarReadState *rs, int col)
{
	int			p;

	for (p = 0; p < rs->numPredicates; p++)
		if (rs->predicates[p].attidx == col)
			return true;

	/*
	 * #452 phase 2: with no reader predicate, refine_skipvec can build no mask,
	 * so the columns the executor qual reads are the ones to decode first -- an
	 * unprunable qual (a leading-wildcard LIKE) can then gate the payload decode.
	 * Gated on numPredicates == 0 so 1b-ii's predicate-driven split is byte-for-
	 * byte unchanged whenever a predicate exists.
	 */
	if (rs->numPredicates == 0 && rs->nativeQualCols != NULL &&
		col >= 0 && col < rs->natts && rs->nativeQualCols[col])
		return true;

	return false;
}

/*
 * native_value_satisfies
 *		Does one decoded value satisfy one pushed-down predicate? The mirror of
 *		native_zone_excludes below, which asks the same question of a min/max pair
 *		rather than of a value.
 *
 *		Column first and constant second, like every other comparison here. The
 *		argument order is part of a cross-type proc's signature and getting it
 *		backwards is #477.
 *
 *		An unrecognised strategy returns true: "cannot rule this out" is the only
 *		safe answer, because the caller turns a false into a skipped vector.
 */
static bool
native_value_satisfies(SkipPredicate *pred, Datum val)
{
	int32		c;

	/*
	 * A RANGE predicate is not a value comparison (#1144) and has no cmpFn: its
	 * comparison is between the range's ELEMENT bounds, which this function has
	 * no access to. Calling through the zeroed FmgrInfo segfaulted the backend,
	 * measured on `span && tstzrange(...)` before this line existed.
	 *
	 * "Cannot rule this out" is the safe answer and the one this function's own
	 * contract gives for anything it does not recognise, because the caller
	 * turns a false into a SKIPPED VECTOR. Overlap is decided by the zone map
	 * path, which has the bounds.
	 */
	if (pred->rangePred)
		return true;

	if (pred->searchArray)
	{
		int			i;

		for (i = 0; i < pred->arrayValueCount; i++)
			if (DatumGetInt32(FunctionCall2Coll(&pred->cmpFn, pred->collation,
												val, pred->arrayValues[i])) == 0)
				return true;
		return false;
	}

	c = DatumGetInt32(FunctionCall2Coll(&pred->cmpFn, pred->collation,
										val, pred->compareValue));

	switch (pred->strategy)
	{
		case BTLessStrategyNumber:
			return (c < 0);
		case BTLessEqualStrategyNumber:
			return (c <= 0);
		case BTEqualStrategyNumber:
			return (c == 0);
		case BTGreaterEqualStrategyNumber:
			return (c >= 0);
		case BTGreaterStrategyNumber:
			return (c > 0);
		default:
			return true;
	}
}

/*
 * pgcolumnar_native_refine_skipvec
 *		Extend the skip vector from "the zone maps could not rule this vector out"
 *		to "no row in it actually matches" (#452 phase 1b-ii).
 *
 *		Called between the two decode passes: the qual columns are decoded, the
 *		payload columns are not yet, so a vector ruled out here costs the payload
 *		columns nothing. That ordering IS the optimisation. Run it after both
 *		passes and it saves nothing at all.
 *
 *		Predicates are grouped BY COLUMN and evaluated conjunctively within a
 *		column: a row keeps the vector alive only if it satisfies EVERY predicate
 *		on that column. Evaluating them one at a time instead is sound but
 *		useless, and uselessly in exactly the shape this is for -- `BETWEEN 51 AND
 *		59` is two predicates, and on a column holding multiples of ten some row
 *		satisfies `>= 51` and some other row satisfies `<= 59`, so neither alone
 *		is ever unsatisfied and no vector is ever ruled out. Measured that way
 *		first; it saved nothing.
 *
 *		Across columns it stays conservative: a vector is ruled out when SOME
 *		column's predicates are satisfied by no row in it. It can miss a vector
 *		where every row fails some predicate but no single column rules it out.
 *		Missing a skip costs time; taking a wrong one would cost rows, so the
 *		asymmetry runs the safe way.
 *
 *		A NULL never satisfies a btree comparison, so a NULL row cannot keep a
 *		vector alive. That matches what the executor does with it.
 */
static void
pgcolumnar_native_refine_skipvec(PgColumnarReadState *rs, int vecCount)
{
	MemoryContext scratch;
	MemoryContext old;
	int			p;

	if (rs->nativeSkipVec == NULL || rs->nativeVecStart == NULL ||
		rs->numPredicates == 0 || vecCount <= 0)
		return;

	scratch = AllocSetContextCreate(CurrentMemoryContext,
									"columnar exact selection",
									ALLOCSET_SMALL_SIZES);
	old = MemoryContextSwitchTo(scratch);

	for (p = 0; p < rs->numPredicates; p++)
	{
		int			col = rs->predicates[p].attidx;
		Form_pg_attribute att;
		const uint32 *vrl;
		char	   *cursor;
		int			v;
		int			q;
		bool		seen = false;

		if (col < 0 || col >= rs->natts)
			continue;

		/* one pass per COLUMN, not per predicate: take the first mention */
		for (q = 0; q < p; q++)
			if (rs->predicates[q].attidx == col)
				seen = true;
		if (seen)
			continue;
		/* not projected, or a baseline chunk with no per-vector structure */
		if (rs->nativeValueCursor[col] == NULL || rs->nativeVecRawLen[col] == NULL ||
			rs->nativeValidity[col] == NULL)
			continue;

		att = TupleDescAttr(rs->tupdesc, col);
		vrl = rs->nativeVecRawLen[col];
		cursor = rs->nativeValueCursor[col];

		for (v = 0; v < vecCount; v++)
		{
			char	   *vecCur = cursor;
			uint32		r0 = rs->nativeVecStart[v];
			uint32		r1 = rs->nativeVecStart[v + 1];
			uint32		r;
			bool		any = false;

			/*
			 * Advance to the next vector BEFORE the skip test. A skipped vector
			 * still occupies its full raw length; its bytes are simply a hole
			 * that 1b-i left undecoded, and in an assert build they are poison.
			 * Reading them is exactly the bug that change was careful about.
			 */
			cursor += vrl[v];
			if (rs->nativeSkipVec[v])
				continue;

			CHECK_FOR_INTERRUPTS();

			for (r = r0; r < r1; r++)
			{
				Datum		val;
				bool		ok;

				if (!((rs->nativeValidity[col][r >> 3] >> (r & 7)) & 1))
					continue;	/* NULL: satisfies no btree comparison */

				val = PgColumnarDecodeValue(att, &vecCur,
											rs->nativeValueEnd[col], scratch);

				/* every predicate on THIS column, conjunctively */
				ok = true;
				for (q = 0; q < rs->numPredicates; q++)
				{
					if (rs->predicates[q].attidx != col)
						continue;
					if (!native_value_satisfies(&rs->predicates[q], val))
					{
						ok = false;
						break;
					}
				}
				if (ok)
				{
					any = true;
					break;
				}
			}

			if (!any)
			{
				rs->nativeSkipVec[v] = true;
				rs->vectorsRuledOutByValue++;
			}
		}
	}

	MemoryContextSwitchTo(old);
	MemoryContextDelete(scratch);
}

/*
 * native_zone_excludes
 *		Return true when a zone map's min/max prove that no value in its range can
 *		satisfy the predicate (so the vector or chunk can be skipped). A missing or
 *		non-orderable zone map returns false (cannot prove empty). Shared by
 *		whole-chunk (group) and per-vector skipping (native spec 7.1). Decodes the
 *		stored min/max in cx.
 */
/*
 * native_range_excludes
 *		The overlap and containment half of native_zone_excludes (#1144).
 *
 * Two facts decide it, and neither is the btree maximum:
 *
 *     the unit's LEAST LOWER BOUND   from the stored `minimum`, which is a whole
 *                                    RANGE value and carries its inclusivity
 *     the unit's GREATEST UPPER      the max_upper column, which stores the
 *                                    VALUE only
 *
 * `span && [lo,hi)` cannot match this unit when every value ends at or before
 * lo, or when every value starts at or after hi. `span @> point` cannot match
 * when the point is at or after every upper bound, or strictly before every
 * lower bound.
 *
 * CONSERVATIVE ON THE UPPER SIDE, deliberately. max_upper carries no
 * inclusivity, so a unit whose greatest upper bound EQUALS the probe's lower
 * bound is not pruned unless the probe's own bound settles it: an inclusive
 * upper at x does overlap a probe starting inclusively at x, and the stored
 * value cannot tell the two apart. Strict inequality is always safe, and the
 * case given up is a unit ending exactly where the probe begins.
 *
 * NEVER PRUNES WITHOUT A SUMMARY: no zone map, no min/max, no max_upper, or a
 * max_upper recording an unbounded range all return false. An unbounded value
 * reaches every probe to its right, which is exactly why it is recorded as its
 * own state rather than as an absent bound.
 */
static bool
native_range_excludes(SkipPredicate *pred, Form_pg_attribute att,
					  NativeZoneMapMetadata *z, MemoryContext cx)
{
	char	   *cur;
	Datum		minv;
	RangeBound	unitLower;
	RangeBound	unitUpper;
	bool		unitEmpty;
	Datum		maxUpper = (Datum) 0;
	bool		haveUpper;
	int32		c;

	if (z == NULL || !z->hasMinMax)
		return false;

	haveUpper = (z->hasMaxUpper && !z->upperUnbounded &&
				 z->maxUpper != NULL && z->maxUpperLen > 0);

	cur = (char *) z->minimum;
	minv = PgColumnarDecodeValue(att, &cur, z->minimum + z->minimumLen, cx);
	range_deserialize(pred->rangeTce, DatumGetRangeTypeP(minv),
					  &unitLower, &unitUpper, &unitEmpty);
	if (unitEmpty)
		return false;			/* the smallest value says nothing about the rest */

	if (haveUpper)
	{
		char	   *ucur = (char *) z->maxUpper;

		maxUpper = PgColumnarDecodeValueByLen(pred->elemByVal, pred->elemLen,
											  &ucur,
											  z->maxUpper + z->maxUpperLen, cx);
	}

	if (pred->rangeKind == PGC_RANGE_OVERLAP)
	{
		/* every value ends before the probe starts */
		if (haveUpper && !pred->probeLower.infinite)
		{
			c = DatumGetInt32(FunctionCall2Coll(&pred->elemCmpFn,
												pred->elemCollation,
												maxUpper,
												pred->probeLower.val));
			if (c < 0 || (c == 0 && !pred->probeLower.inclusive))
				return true;
		}

		/* every value starts at or after the probe ends */
		if (!unitLower.infinite && !pred->probeUpper.infinite)
		{
			c = DatumGetInt32(FunctionCall2Coll(&pred->elemCmpFn,
												pred->elemCollation,
												unitLower.val,
												pred->probeUpper.val));
			if (c > 0 ||
				(c == 0 && !(unitLower.inclusive && pred->probeUpper.inclusive)))
				return true;
		}
		return false;
	}

	if (pred->rangeKind == PGC_RANGE_CONTAINS_ELEM)
	{
		if (haveUpper)
		{
			c = DatumGetInt32(FunctionCall2Coll(&pred->elemCmpFn,
												pred->elemCollation,
												maxUpper, pred->probeElem));
			if (c < 0)
				return true;	/* the point is past every upper bound */
		}
		if (!unitLower.infinite)
		{
			c = DatumGetInt32(FunctionCall2Coll(&pred->elemCmpFn,
												pred->elemCollation,
												unitLower.val, pred->probeElem));
			if (c > 0)
				return true;	/* the point is before every lower bound */
		}
		return false;
	}

	return false;
}


static bool
native_zone_excludes(SkipPredicate *pred, Form_pg_attribute att,
					 NativeZoneMapMetadata *z, MemoryContext cx)
{
	char	   *cur;
	Datum		minv;
	Datum		maxv;
	int32		c1;
	int32		c2;

	if (pred->rangePred)
		return native_range_excludes(pred, att, z, cx);

	if (z == NULL || !z->hasMinMax)
		return false;

	cur = (char *) z->minimum;
	minv = PgColumnarDecodeValue(att, &cur, z->minimum + z->minimumLen, cx);
	cur = (char *) z->maximum;
	maxv = PgColumnarDecodeValue(att, &cur, z->maximum + z->maximumLen, cx);

	if (pred->searchArray)
	{
		int			i;

		for (i = 0; i < pred->arrayValueCount; i++)
		{
			c1 = DatumGetInt32(FunctionCall2Coll(&pred->cmpFn, pred->collation,
												minv, pred->arrayValues[i]));
			c2 = DatumGetInt32(FunctionCall2Coll(&pred->cmpFn, pred->collation,
												maxv, pred->arrayValues[i]));
			if (c1 <= 0 && c2 >= 0)
				return false;
		}
		return true;
	}

	switch (pred->strategy)
	{
		case BTLessStrategyNumber:	/* col < const : skip if min >= const */
			c1 = DatumGetInt32(FunctionCall2Coll(&pred->cmpFn, pred->collation,
												 minv, pred->compareValue));
			return (c1 >= 0);
		case BTLessEqualStrategyNumber: /* col <= const : skip if min > const */
			c1 = DatumGetInt32(FunctionCall2Coll(&pred->cmpFn, pred->collation,
												 minv, pred->compareValue));
			return (c1 > 0);
		case BTEqualStrategyNumber: /* col = const : skip if min>const or max<const */

			/*
			 * Column first, constant second, like every other branch here.
			 *
			 * This read cmp(const, min) and cmp(const, max), which is equivalent
			 * for a same-type proc and WRONG for a cross-type one (#477): the
			 * argument order is part of a cross-type proc's signature, so
			 * btint84cmp(int8, int4) handed (int4, int8) reads both operands from
			 * the wrong widths. Same test, stated from the column's side.
			 */
			c1 = DatumGetInt32(FunctionCall2Coll(&pred->cmpFn, pred->collation,
												 minv, pred->compareValue));
			c2 = DatumGetInt32(FunctionCall2Coll(&pred->cmpFn, pred->collation,
												 maxv, pred->compareValue));
			return (c1 > 0 || c2 < 0);
		case BTGreaterEqualStrategyNumber:	/* col >= const : skip if max < const */
			c2 = DatumGetInt32(FunctionCall2Coll(&pred->cmpFn, pred->collation,
												 maxv, pred->compareValue));
			return (c2 < 0);
		case BTGreaterStrategyNumber:	/* col > const : skip if max <= const */
			c2 = DatumGetInt32(FunctionCall2Coll(&pred->cmpFn, pred->collation,
												 maxv, pred->compareValue));
			return (c2 <= 0);
		default:
			return false;
	}
}

/*
 * pgcolumnar_merge_delete_vectors
 *		OR a group's delete_vector bitmaps into one mask of `want` bytes, in the
 *		current memory context. The single source of the fold: the seqscan
 *		(native_load_group) and the index-fetch liveness cache both build the
 *		group's combined delete mask this way, so a change to the encoding or the
 *		bounding stays in one place. *outMask is NULL and *outLen 0 when the group
 *		has no non-empty delete vector (allocated lazily on the first one).
 */
static void
pgcolumnar_merge_delete_vectors(List *maskList, uint32 want,
								char **outMask, uint32 *outLen)
{
	ListCell   *mlc;

	*outMask = NULL;
	*outLen = 0;
	foreach(mlc, maskList)
	{
		DeleteVectorMetadata *rm = (DeleteVectorMetadata *) lfirst(mlc);
		uint32		i;

		if (rm->bitmap == NULL || rm->bitmapLen == 0)
			continue;
		if (*outMask == NULL)
		{
			*outMask = palloc0(want > 0 ? want : 1);
			*outLen = want;
		}
		for (i = 0; i < rm->bitmapLen && i < want; i++)
			(*outMask)[i] |= rm->bitmap[i];
	}
}

/* does mask, of len bytes, mark each of a group's first nrows rows? */
static bool
pgcolumnar_mask_is_full(const char *mask, uint32 len, uint64 nrows)
{
	uint64		whole = nrows / 8;
	uint64		i;

	if (mask == NULL || nrows == 0 || (nrows + 7) / 8 > len)
		return false;
	for (i = 0; i < whole; i++)
		if ((unsigned char) mask[i] != 0xFF)
			return false;
	return nrows % 8 == 0 ||
		((unsigned char) mask[whole] | (0xFF << (nrows % 8) & 0xFF)) == 0xFF;
}

/*
 * pgcolumnar_native_group_can_match
 *		Decide whether a native row group could hold a row satisfying every
 *		pushed-down predicate, using its whole-chunk zone maps (native spec 7.1,
 *		Phase D5b). Returns false when the group can be skipped. Mirrors the 2.2
 *		pgcolumnar_group_can_match, reading min/max from pgcolumnar.zone_map instead
 *		of the 2.2 chunk catalog. A missing or non-orderable zone map is treated
 *		conservatively as "may match". Runs in rs->skipContext (caller-reset).
 */
/*
 * pgcolumnar_predicate_excluded
 *		Record that the predicate at order position oi excluded a group, and move
 *		it one place towards the front if it now excludes more often than the
 *		predicate ahead of it (#403 item 4).
 *
 *		A transpose rather than a sort. It is O(1) per exclusion, it needs no
 *		statistics the reader does not have, and it converges in one step for the
 *		shape that matters: one selective predicate behind an unselective one.
 *		Set predicates have non-uniform cost: N comparisons rather than one.
 *		They are therefore never promoted ahead of a scalar predicate. Among
 *		predicates of the same kind, exclusion count remains the useful signal.
 *
 *		This cannot change an answer. The predicates are a conjunction, and a
 *		conjunction is order-independent; the loop returns "cannot match" on the
 *		first exclusion whichever one that is.
 */
static void
pgcolumnar_predicate_excluded(PgColumnarReadState *rs, int oi)
{
	int			here = rs->predOrder[oi];
	int			ahead;

	rs->predicates[here].excludes++;
	if (rs->predicates[here].runtimeFilter)
		rs->runtimeGroupsRemoved++;

	if (oi == 0)
		return;

	ahead = rs->predOrder[oi - 1];
	/* A set costs N comparisons; never promote it ahead of a scalar predicate. */
	if (rs->predicates[here].searchArray &&
		!rs->predicates[ahead].searchArray)
		return;
	if (rs->predicates[ahead].excludes < rs->predicates[here].excludes)
	{
		rs->predOrder[oi - 1] = here;
		rs->predOrder[oi] = ahead;
	}
}

static bool
pgcolumnar_native_group_can_match(PgColumnarReadState *rs, uint64 groupNumber)
{
	NativeZoneMapMetadata **byColZone = NULL;
	bool	   *zoneLookedUp = NULL;
	NativeBloomMetadata **byColBloom = NULL;
	bool	   *bloomLookedUp = NULL;
	int			oi;

	if (rs->numPredicates == 0)
		return true;

	for (oi = 0; oi < rs->numPredicates; oi++)
	{
		int			p = rs->predOrder[oi];
		SkipPredicate *pred = &rs->predicates[p];
		Form_pg_attribute att = TupleDescAttr(rs->tupdesc, pred->attidx);

		/*
		 * Fetch this column's zone map on first use, not the whole group's. A
		 * predicate probes one column, so a scan needs the zone maps of the
		 * columns carrying predicates and no others; reading every attribute's
		 * min/max is buffer traffic proportional to the table width (#314, the
		 * same saving the per-column bloom fetch below already makes).
		 * zoneLookedUp records the fetch, not the result, so a column with no
		 * zone map is looked up once rather than on every predicate.
		 */
		if (byColZone == NULL)
		{
			byColZone = palloc0(sizeof(NativeZoneMapMetadata *) * rs->natts);
			zoneLookedUp = palloc0(sizeof(bool) * rs->natts);
		}
		if (!zoneLookedUp[pred->attidx])
		{
			byColZone[pred->attidx] =
				PgColumnarReadZoneMapForColumn(rs->storageId, groupNumber,
											   pred->attidx, rs->metaSnapshot,
											   &rs->zmSession);
			zoneLookedUp[pred->attidx] = true;
		}

		if (native_zone_excludes(pred, att, byColZone[pred->attidx], rs->skipContext))
		{
			pgcolumnar_predicate_excluded(rs, oi);
			return false;
		}

		/*
		 * min/max did not rule the group out; for equality consult the per-chunk
		 * bloom filter (native spec 7.2), which prunes equality probes on unsorted
		 * columns that min/max cannot.
		 */
		if (pred->strategy == BTEqualStrategyNumber &&
			pgcolumnar_enable_bloom_filter && pred->hasHash)
		{
			NativeBloomMetadata *b;

			/*
			 * Fetch this column's bloom filter on first use: not up front, and
			 * not the whole group's.
			 *
			 * A bloom filter is only consulted for an equality predicate whose
			 * zone map did not already rule the group out, so a group that the
			 * zone map skips needs none of them (#310). And a predicate probes
			 * one column, so a group that is examined needs the filters of the
			 * columns carrying predicates and no others (#314).
			 *
			 * Neither saving is small. A filter holds one bitmap per column
			 * sized by the group's distinct values, so it is among the larger
			 * things in the catalog. Reading a whole group's worth cost 466
			 * buffers per skipped group out of 504 on 20 groups of 200,000 rows
			 * over 12 columns, and 464 of 715 buffers on a single group scanned
			 * whole with one predicate.
			 *
			 * bloomLookedUp records the fetch, not the result, so a column with
			 * no filter is looked up once rather than on every predicate.
			 */
			if (byColBloom == NULL)
			{
				byColBloom = palloc0(sizeof(NativeBloomMetadata *) * rs->natts);
				bloomLookedUp = palloc0(sizeof(bool) * rs->natts);
			}
			if (!bloomLookedUp[pred->attidx])
			{
				byColBloom[pred->attidx] =
					PgColumnarReadBloomForColumn(rs->storageId, groupNumber,
											   pred->attidx, rs->metaSnapshot);
				bloomLookedUp[pred->attidx] = true;
			}
			b = byColBloom[pred->attidx];

			if (b != NULL && b->filter != NULL)
			{
				bool		mayMatch = false;
				int			i;
				int			nvalues = pred->searchArray ?
					pred->arrayValueCount : 1;

				for (i = 0; i < nvalues; i++)
				{
					Datum		probe = pred->searchArray ?
						pred->arrayValues[i] : pred->compareValue;
					uint32		h = DatumGetUInt32(
						FunctionCall1Coll(&pred->hashFn,
										  pred->hashCollation, probe));

					if (PgColumnarBloomProbe(b->filter, b->filterLen, h))
					{
						mayMatch = true;
						break;
					}
				}
				if (!mayMatch)
				{
					pgcolumnar_predicate_excluded(rs, oi);
					return false;
				}
			}
		}
	}

	return true;
}

/*
 * PgColumnarEstimatePruneSurvival
 *		The fraction of chunk groups a restricted scan would actually read, in
 *		(0, 1], estimated from a bounded SAMPLE of the groups' zone maps. One
 *		means nothing prunes; a missing or unusable predicate returns one.
 *
 *		Why this exists (#461). The cost model priced pruning from
 *		pg_stats.correlation, and pruning does not follow correlation.
 *		Correlation measures agreement between value order and physical order
 *		across the WHOLE relation; a zone map only needs each GROUP's min and max
 *		to be narrow, which is local. A table can be globally unsorted and locally
 *		tight at once, and batch-loaded time-series data -- the shape this engine
 *		is built for -- is exactly that. Measured on TSBS in #391: the `time`
 *		column had correlation 0.0133 and removed 82 percent of chunk groups, so a
 *		model reading rho^2 credited it with nothing. #381 made that mistake in
 *		documentation and #391 corrected it; the planner then reintroduced it.
 *
 *		So this asks the question the reader will ask, using the reader's own
 *		predicates and the reader's own min/max comparison, rather than inferring
 *		prunability from a statistic that cannot see it. The error direction of a
 *		proxy is unknowable; the error of a sample is just sampling error.
 *
 *		SAMPLED rather than exact, and the bound is the point. Evaluating every
 *		group is O(groups) catalog reads on every plan, including plans the
 *		planner discards -- 10,000 groups on a 100M-row table at the default group
 *		size. A fixed sample is constant work whatever the table's size, and
 *		costing does not need three digits: the decision this feeds is which of
 *		two plans is cheaper, and the floor below already guards the case where
 *		being wrong is expensive.
 *
 *		Group numbers are sampled evenly across [0, ngroups) rather than read from
 *		the row-group list, because reading that list is the O(groups) cost being
 *		avoided. A sampled number with no zone map rows (vacuumed away, or a stale
 *		ngroups estimate) is not counted rather than counted as surviving, so a
 *		sparse group space narrows the sample instead of biasing it toward 1.0.
 *
 *		The bloom filter is deliberately NOT consulted. Filters are among the
 *		larger things in the catalog and reading them per sampled group would cost
 *		more than the estimate is worth; min/max is the dominant effect and
 *		ignoring bloom can only UNDER-credit, which prices the columnar scan high
 *		and is the safe direction.
 */
double
PgColumnarEstimatePruneSurvival(uint64 storageId, TupleDesc tupdesc, List *qual,
								Index scanrelid, uint64 ngroups, int sampleTarget)
{
	ScanKey		keys;
	int			nkeys = 0;
	SkipPredicate *preds;
	int			npreds;
	NativeZoneMapMetadata **byCol;
	bool	   *lookedUp;
	Snapshot	snap;
	MemoryContext cx;
	MemoryContext old;
	PgColumnarZoneMapSession sess;
	int			nsample;
	int			i;
	int			examined = 0;
	int			survived = 0;
	double		survival;

	memset(&sess, 0, sizeof(sess));
	sess.what = "estimate";

	if (ngroups == 0 || tupdesc == NULL || qual == NIL)
		return 1.0;
	if (!pgcolumnar_enable_qual_pushdown)
		return 1.0;

	snap = GetActiveSnapshot();
	if (snap == NULL)
		return 1.0;

	cx = AllocSetContextCreate(CurrentMemoryContext,
							   "columnar prune estimate",
							   ALLOCSET_SMALL_SIZES);
	old = MemoryContextSwitchTo(cx);

	keys = PgColumnarBuildScanKeys(qual, scanrelid, tupdesc, &nkeys);
	if (nkeys <= 0)
	{
		MemoryContextSwitchTo(old);
		MemoryContextDelete(cx);
		return 1.0;
	}

	preds = palloc0(sizeof(SkipPredicate) * nkeys);
	npreds = pgcolumnar_make_predicates(preds, nkeys, keys, tupdesc,
										tupdesc->natts, cx);
	if (npreds == 0)
	{
		MemoryContextSwitchTo(old);
		MemoryContextDelete(cx);
		return 1.0;
	}

	nsample = (ngroups < (uint64) sampleTarget) ? (int) ngroups : sampleTarget;
	if (nsample <= 0)
	{
		MemoryContextSwitchTo(old);
		MemoryContextDelete(cx);
		return 1.0;
	}

	byCol = palloc0(sizeof(NativeZoneMapMetadata *) * tupdesc->natts);
	lookedUp = palloc0(sizeof(bool) * tupdesc->natts);

	for (i = 0; i < nsample; i++)
	{
		/*
		 * Row group numbers are ONE-based, so the sample must be too.
		 *
		 * A group number is the stripe id reserved from the metapage when the
		 * stripe began buffering (columnar_write_state.c, "the row group number
		 * is the stripe id"), and the metapage starts reservedStripeId at 1.
		 * There is no group 0 on any table, so the plain stride
		 * i * ngroups / nsample spent its first probe on a number that cannot
		 * exist and never reached group ngroups at all.
		 *
		 * The wasted probe was harmless -- an absent group narrows the sample
		 * rather than biasing it -- but the missing one was not. When ngroups
		 * fits in sampleTarget this loop is a CENSUS, and it was a census that
		 * omitted the newest group every time, so the same predicate was priced
		 * differently depending on WHERE in the table its groups sat. Measured
		 * on ten groups of 2,000 rows, one clause, identical row estimates:
		 * the six newest groups were priced at 166.89 and the six oldest at
		 * 200.27; the two newest at 33.38 and the two oldest at 66.76, exactly
		 * half. The under-priced half is the recency predicate this engine is
		 * aimed at.
		 */
		uint64		g = 1 + (uint64) (((double) i * (double) ngroups) / (double) nsample);
		bool		canMatch = true;
		bool		present = false;
		int			p;

		CHECK_FOR_INTERRUPTS();

		memset(byCol, 0, sizeof(NativeZoneMapMetadata *) * tupdesc->natts);
		memset(lookedUp, 0, sizeof(bool) * tupdesc->natts);

		for (p = 0; p < npreds; p++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, preds[p].attidx);
			int			a = preds[p].attidx;

			/*
			 * One probe per PREDICATE COLUMN, not one per group.
			 *
			 * This asked PgColumnarReadZoneMapList for the whole group and then
			 * dereferenced byCol[preds[p].attidx] alone. That call keys on
			 * (storage_id, group_number) against a four-column index, so it
			 * fetched every column's and every vector's row from the heap and
			 * discarded the vector rows afterwards: 60 tuples per group on a
			 * 30-column table to read one column's min and max.
			 *
			 * pgcolumnar_native_group_can_match already asks the per-column
			 * question with a three-key probe (#314), and the estimator must ask
			 * the same question the same way -- a discount taken by a different
			 * rule than the one that priced it is how a plan gets chosen for a
			 * saving it never realises. lookedUp records the fetch, not the
			 * result, so two predicates on one column probe once and a column
			 * with no zone map is not re-probed.
			 */
			if (!lookedUp[a])
			{
				byCol[a] = PgColumnarReadZoneMapForColumn(storageId, g, a,
														  snap, &sess);
				lookedUp[a] = true;
			}
			if (byCol[a] != NULL)
				present = true;

			if (native_zone_excludes(&preds[p], att, byCol[a], cx))
			{
				canMatch = false;
				break;
			}
		}

		/*
		 * Absent group, decided by the predicate columns rather than by the
		 * whole group's row list. When the group does not exist every probe
		 * returns NULL; when it exists but the predicate columns carry no zone
		 * map, nothing can prune on it and both readings give a survival of
		 * 1.0, so the two cases need not be told apart.
		 */
		if (!present)
			continue;			/* no such group: narrow the sample, do not bias it */

		examined++;
		if (canMatch)
			survived++;
	}

	PgColumnarCloseZoneMapSession(&sess);
	MemoryContextSwitchTo(old);

	/*
	 * No group could be examined -- every sampled number was absent. That is a
	 * failure to measure, not a measurement of "nothing prunes", so say the
	 * conservative thing rather than inventing a discount.
	 */
	survival = (examined > 0) ? ((double) survived / (double) examined) : 1.0;

	MemoryContextDelete(cx);

	return survival;
}

/*
 * pgcolumnar_native_build_skipvec
 *		Build the per-vector skip flags for a loaded row group (native spec 7.1,
 *		Phase D5b): vector v is skipped when any predicate's per-vector zone map
 *		proves no row in it can match. Also fills rs->nativeVecStart with the
 *		cumulative row spans (from the zone maps' value+null counts, so it is
 *		correct for any chunk-group size). Sets rs->nativeSkipVec (or NULL when
 *		nothing is skippable or no per-vector zone maps exist) and
 *		rs->nativeVectorCount. Runs in the group context (caller-switched); decodes
 *		min/max in rs->skipContext.
 */
static void
pgcolumnar_native_build_skipvec(PgColumnarReadState *rs, uint64 groupNumber, int vecCount)
{
	List	   *spanZones;
	NativeZoneMapMetadata ***byColVec;
	uint32	   *span;
	bool	   *skip;
	bool		any = false;
	ListCell   *lc;
	int			v;
	int			p;

	rs->nativeSkipVec = NULL;
	rs->nativeVecStart = NULL;
	rs->nativeVectorCount = vecCount;
	rs->nativeCurVec = 0;

	if (vecCount <= 0)
		return;

	/*
	 * Build the mask and the per-vector spans whenever something will CONSULT
	 * them: reader predicates (1b-ii), or an unprunable executor qual (#452
	 * phase 2), which sets nativeQualFilter. With neither, a mask is pure
	 * overhead and the plain scan path leaves both NULL exactly as before. The
	 * predicate-exclusion loop below is a no-op when numPredicates is 0, so the
	 * phase-2 case falls through it with an all-false mask for its evaluator to
	 * fill.
	 */
	if (rs->numPredicates == 0 && rs->nativeQualFilter == NULL)
		return;

	/* per-predicate-column lookup [column][vector] */
	byColVec = (NativeZoneMapMetadata ***)
		palloc0(sizeof(NativeZoneMapMetadata **) * rs->natts);

	/*
	 * Read only the predicate columns' per-vector zone maps, plus one column's
	 * for the vector spans. Reading every attribute's per-vector rows up front is
	 * buffer traffic proportional to the table width, for a scan that consults
	 * one or two columns (#314, the per-column bloom fetch makes the same saving).
	 */
	spanZones = NIL;
	for (p = 0; p < rs->numPredicates; p++)
	{
		int			col = rs->predicates[p].attidx;
		List	   *cz;

		if (col < 0 || col >= rs->natts || byColVec[col] != NULL)
			continue;
		cz = PgColumnarReadZoneMapVectorsForColumn(rs->storageId, groupNumber,
												   col, rs->metaSnapshot);
		byColVec[col] = (NativeZoneMapMetadata **)
			palloc0(sizeof(NativeZoneMapMetadata *) * vecCount);
		foreach(lc, cz)
		{
			NativeZoneMapMetadata *z = (NativeZoneMapMetadata *) lfirst(lc);

			if (z->vectorIndex >= 0 && z->vectorIndex < vecCount)
				byColVec[col][z->vectorIndex] = z;
		}
		if (spanZones == NIL && cz != NIL)
			spanZones = cz;
	}

	/*
	 * The spans are the same for every column, so a predicate column's rows
	 * supply them. When no predicate column has per-vector rows (a phase-2
	 * qual-only scan, or legacy predicate columns), fall back to the whole-group
	 * read purely to size the spans; correctness never depends on which column
	 * supplied them.
	 */
	if (spanZones == NIL)
		spanZones = PgColumnarReadZoneMapVectors(rs->storageId, groupNumber,
												 rs->metaSnapshot);
	if (spanZones == NIL)
		return;					/* legacy: no per-vector zone maps */

	span = (uint32 *) palloc0(sizeof(uint32) * vecCount);
	foreach(lc, spanZones)
	{
		NativeZoneMapMetadata *z = (NativeZoneMapMetadata *) lfirst(lc);

		if (z->vectorIndex >= 0 && z->vectorIndex < vecCount)
			span[z->vectorIndex] = (uint32) (z->valueCount + z->nullCount);
	}

	MemoryContextReset(rs->skipContext);
	skip = (bool *) palloc0(sizeof(bool) * vecCount);
	for (v = 0; v < vecCount; v++)
	{
		for (p = 0; p < rs->numPredicates; p++)
		{
			SkipPredicate *pred = &rs->predicates[p];
			Form_pg_attribute att = TupleDescAttr(rs->tupdesc, pred->attidx);
			NativeZoneMapMetadata *z = byColVec[pred->attidx]
				? byColVec[pred->attidx][v] : NULL;

			if (native_zone_excludes(pred, att, z, rs->skipContext))
			{
				skip[v] = true;
				any = true;
				break;
			}
		}
	}

	/* cumulative row spans, for mapping a row to its vector */
	rs->nativeVecStart = (uint32 *) palloc0(sizeof(uint32) * (vecCount + 1));
	for (v = 0; v < vecCount; v++)
		rs->nativeVecStart[v + 1] = rs->nativeVecStart[v] + span[v];

	/*
	 * Kept even when the zone maps ruled nothing out, which they usually do not.
	 *
	 * This was `any ? skip : NULL`, and returning NULL there was a fair
	 * optimisation while zone maps were the only thing that could set a bit: an
	 * all-false mask is pure overhead to consult. Exact selection (#452 phase
	 * 1b-ii) writes into this same mask AFTER this function returns, and the
	 * case it exists for is precisely the one where the zone maps found nothing.
	 * Returning NULL there left it nowhere to write, silently, and the suite
	 * measured no saving at all.
	 */
	rs->nativeSkipVec = skip;
	(void) any;
}

/* a half-open span of the row group's bytes, used to build coalesced reads */
typedef struct PgColumnarByteRange
{
	uint64		start;
	uint64		end;
} PgColumnarByteRange;

/*
 * pgcolumnar_byte_range_cmp
 *		Order byte ranges by start offset, so adjacent ones can be coalesced.
 */
static int
pgcolumnar_byte_range_cmp(const void *a, const void *b)
{
	uint64		sa = ((const PgColumnarByteRange *) a)->start;
	uint64		sb = ((const PgColumnarByteRange *) b)->start;

	if (sa < sb)
		return -1;
	if (sa > sb)
		return 1;
	return 0;
}

/*
 * pgcolumnar_native_read_projected
 *		Read only the byte ranges the projected columns occupy (#338), rather
 *		than the whole row group.
 *
 *		Ranges that touch or overlap in the file are coalesced, so a projection
 *		covering neighbouring columns costs one read rather than one per column.
 *		Chunks are written column-major (pgcolumnar_write_state.c), so in practice
 *		a projection is a small number of runs. Everything lands at its natural
 *		offset inside the full-size group buffer, leaving the rest untouched.
 */
static void
pgcolumnar_native_read_projected(PgColumnarReadState *rs,
							   NativeRowGroupMetadata *rg, List *chunks)
{
	PgColumnarByteRange *ranges;
	uint64		groupEnd = rg->fileOffset + rg->byteLength;
	uint64		minStart = groupEnd;
	uint64		maxEnd = rg->fileOffset;
	bool		sawChunk = false;
	int			n = 0;
	int			i;
	ListCell   *lc;

	if (chunks == NIL)
		return;

	ranges = (PgColumnarByteRange *)
		palloc(sizeof(PgColumnarByteRange) * list_length(chunks));

	foreach(lc, chunks)
	{
		NativeColumnChunkMetadata *cc = (NativeColumnChunkMetadata *) lfirst(lc);

		if (cc->columnIndex < 0 || cc->columnIndex >= rs->natts)
			continue;

		/*
		 * Track the extent of every chunk, wanted or not, so the group can be
		 * validated below.
		 */
		if (cc->pageLength > 0)
		{
			if (cc->pageOffset < minStart)
				minStart = cc->pageOffset;
			if (cc->pageOffset + cc->pageLength > maxEnd)
				maxEnd = cc->pageOffset + cc->pageLength;
			sawChunk = true;
		}

		if (!rs->colWanted[cc->columnIndex])
			continue;
		if (cc->pageLength == 0)
			continue;

		/*
		 * The chunk must lie inside the group it belongs to. The whole-group
		 * read never had to check this because it read the group as one span;
		 * reading per chunk turns a bad catalog row into an out-of-bounds write,
		 * so it is checked rather than assumed.
		 *
		 * Written to be free of unsigned overflow: page_offset and page_length
		 * are uint64 read from a signed bigint catalog column, so a corrupt
		 * negative value arrives as a value near UINT64_MAX. The first two tests
		 * make the subtraction in the third safe (no wraparound), so
		 * page_offset = -1 is rejected here rather than wrapping past the sum.
		 */
		if (cc->pageLength > rg->byteLength ||
			cc->pageOffset < rg->fileOffset ||
			cc->pageOffset - rg->fileOffset > rg->byteLength - cc->pageLength)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar chunk for column %d lies outside row group " UINT64_FORMAT,
							cc->columnIndex + 1, rg->groupNumber),
					 errdetail("Chunk spans [" UINT64_FORMAT ", " UINT64_FORMAT ") but the row group is ["
							   UINT64_FORMAT ", " UINT64_FORMAT ").",
							   cc->pageOffset, cc->pageOffset + cc->pageLength,
							   rg->fileOffset, groupEnd)));

		ranges[n].start = cc->pageOffset;
		ranges[n].end = cc->pageOffset + cc->pageLength;
		n++;
	}

	/*
	 * The chunks must exactly tile the row group they belong to: the writer
	 * lays them out column-major, back to back, and sets byte_length to their
	 * total, with no padding between them (verified across plain inserts, ADD
	 * COLUMN, stored generated columns, updates and deletes, compact,
	 * vacuum_sorted, block-compressed columns, and VACUUM FULL).
	 *
	 * Checking it here is what keeps a corrupt row_group.byte_length detectable.
	 * The whole-group read caught that incidentally, by trying to read a length
	 * that ran past the end of the relation; a projected read only touches the
	 * chunk ranges, so an inflated byte_length would otherwise go unnoticed and
	 * be silently tolerated. This is the more direct check anyway -- it names
	 * the inconsistency rather than surfacing as a short read.
	 *
	 * Reads with no projection keep the old path untouched, so
	 * pgcolumnar.enable_column_projection=off remains a way back if a layout
	 * this does not anticipate ever turns up.
	 */
	if (sawChunk && (maxEnd != groupEnd || minStart != rg->fileOffset))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar row group " UINT64_FORMAT " is inconsistent with its column chunks",
						rg->groupNumber),
				 errdetail("The group spans [" UINT64_FORMAT ", " UINT64_FORMAT ") but its chunks span ["
						   UINT64_FORMAT ", " UINT64_FORMAT ").",
						   rg->fileOffset, groupEnd, minStart, maxEnd)));

	/* every projected column postdates this group (ADD COLUMN): nothing to read */
	if (n == 0)
		return;

	qsort(ranges, n, sizeof(PgColumnarByteRange), pgcolumnar_byte_range_cmp);

	for (i = 0; i < n;)
	{
		uint64		start = ranges[i].start;
		uint64		end = ranges[i].end;
		int			j = i + 1;

		while (j < n && ranges[j].start <= end)
		{
			if (ranges[j].end > end)
				end = ranges[j].end;
			j++;
		}

		PgColumnarReadLogicalData(rs->rel, start,
								rs->nativeBuffer + (start - rg->fileOffset),
								end - start);
		i = j;
	}

	pfree(ranges);
}

/*
 * pgcolumnar_native_payload_col_count
 *		#595: how many wanted columns the gating would actually spare from decode
 *		-- the projected columns that are NOT qual columns (the qual columns are
 *		decoded in pass 0 regardless). The per-vector evaluation costs the same
 *		whatever the projection, but its payoff is this count times the per-vector
 *		decode saved on a skipped vector. A narrow projection (a count or a
 *		single-column aggregate) has almost nothing to spare, so gating it is
 *		pure cost; a wide SELECT * has a lot. The benchmark bears this out: gating
 *		wins only q24 (SELECT *, 105 columns) and regresses the narrow queries, so
 *		the gate below only runs when this count meets the width threshold GUC.
 */
static int
pgcolumnar_native_payload_col_count(PgColumnarReadState *rs)
{
	int			c;
	int			n = 0;

	for (c = 0; c < rs->natts; c++)
		if (rs->colWanted[c] && !native_is_qual_column(rs, c))
			n++;
	return n;
}

/*
 * pgcolumnar_native_qual_skipvec
 *		Extend the skip vector from an UNPRUNABLE qual (#452 phase 2).
 *
 *		refine_skipvec turns min/max non-exclusion into "no row matches" for
 *		reader predicates; this does the same for a qual the reader never admitted
 *		as a predicate at all -- a leading-wildcard LIKE, whose numPredicates is 0.
 *		Called between the two decode passes: the qual columns are decoded (they
 *		are pass 0 once native_is_qual_column answers for the executor qualCols),
 *		the payload columns are not, so a vector ruled out here costs the payload
 *		columns no decode. That ordering IS the optimisation.
 *
 *		The evaluation reuses 1a's exact callback -- the same ExprState the row
 *		producer trusts -- so a vector is masked only when NO row in it passes.
 *		A surviving row keeps the whole vector's payload decoded, which is
 *		correct: decode granularity is the vector. Missing a skip costs time;
 *		taking a wrong one would drop rows, so the asymmetry runs the safe way.
 *
 *		The qual columns' value cursors are saved and restored: the producer reads
 *		them from where pass 0 left them, so this non-destructive walk must not
 *		advance them. rowInGroup is set per row here and reset to 0 by load_group
 *		after both passes, so it needs no restore.
 */
static void
pgcolumnar_native_qual_skipvec(PgColumnarReadState *rs, int vecCount)
{
	char	  **saved;
	int			c;
	int			v;

	if (rs->nativeSkipVec == NULL || rs->nativeVecStart == NULL ||
		rs->nativeQualFilter == NULL || rs->nativeQualValues == NULL ||
		vecCount <= 0)
		return;

	/*
	 * This evaluator becomes the group's SOLE counter of "Rows Removed by
	 * Filter": it walks every live row, so every rejection is counted here once,
	 * through the counting filter. The producer must then filter through the
	 * NON-counting variant on this path (nativeQualCounted tells it so), or a
	 * rejection in a surviving vector -- which the producer re-tests to find the
	 * rows to emit -- would be counted a second time.
	 */
	rs->nativeQualCounted = true;

	/* Stable across the per-row rowContext resets below: not in rowContext. */
	saved = (char **) palloc(sizeof(char *) * rs->natts);
	for (c = 0; c < rs->natts; c++)
		saved[c] = rs->nativeValueCursor[c];

	for (v = 0; v < vecCount; v++)
	{
		uint32		r0 = rs->nativeVecStart[v];
		uint32		r1 = rs->nativeVecStart[v + 1];
		uint32		r;
		bool		anyPass = false;
		uint64		liveRows = 0;

		/*
		 * Every live row of the vector is walked, even once one has passed:
		 * the qual columns' cursors are contiguous and the NEXT vector reads from
		 * where this one ends, so breaking early would leave the cursor short --
		 * and this is the one pass that counts each rejection.
		 */
		for (r = r0; r < r1; r++)
		{
			MemoryContext oldContext;
			bool		deleted;

			rs->rowInGroup = r;

			deleted = dv_row_deleted(rs->nativeDeleteMask,
									 rs->nativeDeleteMaskLen, r);

			MemoryContextReset(rs->rowContext);
			oldContext = MemoryContextSwitchTo(rs->rowContext);

			/*
			 * The payload is not decoded yet (pass 1); the qual never reads it,
			 * so a NULL placeholder completes the tuple harmlessly. Written in
			 * bulk when there is a projection, with the qual columns built over
			 * it; see the matching loop in the producer for why wantedCols
			 * reaches every column this needs.
			 */
			if (rs->allColumnsWanted)
			{
				for (c = 0; c < rs->natts; c++)
				{
					if (native_is_qual_column(rs, c))
						pgcolumnar_row_read_column(rs, c, rs->nativeQualValues,
												 rs->nativeQualNulls);
					else
					{
						rs->nativeQualValues[c] = (Datum) 0;
						rs->nativeQualNulls[c] = true;
					}
				}
			}
			else
			{
				int			w;

				pgcolumnar_row_fill_unwanted(rs, rs->nativeQualValues,
											 rs->nativeQualNulls);
				for (w = 0; w < rs->nWanted; w++)
				{
					int			wc = rs->wantedCols[w];

					if (native_is_qual_column(rs, wc))
						pgcolumnar_row_read_column(rs, wc, rs->nativeQualValues,
												 rs->nativeQualNulls);
				}
			}

			MemoryContextSwitchTo(oldContext);

			/*
			 * A deleted row is invisible: it neither counts as filtered nor keeps
			 * the vector alive, though its cursors were advanced above so the walk
			 * stays aligned. Every live row is asked, and the counting filter
			 * records the ones it rejects.
			 */
			if (deleted)
				continue;
			liveRows++;
			if (rs->nativeQualFilter(rs->nativeQualFilterArg))
				anyPass = true;
		}

		/*
		 * A vector no live row passed is skipped: its payload columns are never
		 * decoded and the producer never reaches its rows. Those rows are
		 * filtered before materialization exactly as the producer's own rejects
		 * are, so they join that counter here, where they are ruled out (#542's
		 * principle: count the skip where it happens).
		 */
		if (!anyPass)
		{
			rs->nativeSkipVec[v] = true;
			rs->rowsFilteredEarly += liveRows;
		}
	}

	for (c = 0; c < rs->natts; c++)
		rs->nativeValueCursor[c] = saved[c];
}

/*
 * pgcolumnar_require_group_chunks
 *		Refuse a row group whose bytes are on disk but whose column_chunk rows
 *		are gone (#2263).
 *
 * A flush writes the row_group row and its column_chunk rows in one
 * transaction, and every path that removes a group removes both in one
 * transaction, so under one MVCC snapshot a group with data has at least one
 * chunk. A dirty or SnapshotAny reader, such as the unique check of a
 * concurrent INSERT ... ON CONFLICT, sees another transaction's catalog rows
 * as they are inserted, so the flush inserts the row_group row after all the
 * others (#2266): whoever finds the group finds its chunks too.
 * byte_length is the sum of the chunk lengths, so it is 0 exactly when the
 * group had no column to store (a table with no stored column). A group that
 * breaks this is what a lazy VACUUM left behind before #2263 was fixed: its
 * row_group delete was lost and the rest of its catalog rows were deleted.
 *
 * Reading on would return every row of the group with every column NULL,
 * because a column without a chunk reads as NULL. Skipping the rows is not
 * provable either: the group's delete vector may be gone with its chunks, so
 * the reader cannot tell which rows were deleted. So it is an error.
 */
static void
pgcolumnar_require_group_chunks(const NativeRowGroupMetadata *rg, List *chunks,
								Relation rel)
{
	if (chunks != NIL || rg->byteLength == 0)
		return;
	ereport(ERROR,
			(errcode(ERRCODE_DATA_CORRUPTED),
			 errmsg("columnar row group " UINT64_FORMAT " of relation \"%s\" has no column chunks",
					rg->groupNumber, RelationGetRelationName(rel)),
			 errdetail("The row group holds " UINT64_FORMAT " rows and " UINT64_FORMAT
					   " bytes of data, but its column metadata is missing.",
					   rg->rowCount, rg->byteLength)));
}

/*
 * pgcolumnar_native_load_group
 *		Load the next native row group (PGCN v1, Phase D3): read the bytes of the
 *		projected columns into the group context and set each such column's
 *		validity-bitmap pointer and values cursor. Row groups the zone maps prove
 *		cannot match are skipped (Phase D5b). Returns false when no more row
 *		groups remain.
 *
 *		Without a projection this reads the group whole, as it always has. With
 *		one it reads and decodes only the wanted columns (#338); the others are
 *		left unmaterialised and the row loop emits NULL for them.
 */
static bool
pgcolumnar_native_load_group(PgColumnarReadState *rs)
{
	MemoryContext oldContext;
	NativeRowGroupMetadata *rg;
	List	   *chunks;
	ListCell   *lc;
	int			validityBytes;
	int			chunkValidityBytes;	/* #1130: per chunk, not per row group */
	char	   *allPresentBits = NULL;	/* shared synthesized all-ones bitmap */
	int			maxVecCount;
	int			groupVecDecoded;	/* measured in the decode loop, never derived */
	int			pass;
	bool		allDescriptor;

	/*
	 * Claim the next row group and advance past any the zone maps rule out
	 * (native spec 7.1). Under a parallel custom scan each worker claims distinct
	 * groups from the shared counter (pgcolumnar_next_group_index), so a group is
	 * read by exactly one backend; serially it walks rowGroupIndex. Without the
	 * counter every worker read every group and a parallel scan returned each row
	 * once per participating backend (D6e).
	 */
next_group:
	rg = NULL;
	for (;;)
	{
		int64		gi = pgcolumnar_next_group_index(rs);
		bool		match = true;

		if (gi < 0)
			return false;

		rg = (NativeRowGroupMetadata *) list_nth(rs->rowGroupList, (int) gi);
		if (rs->restrictGroups != NULL &&
			!pgcolumnar_group_is_restricted_in(rs, rg->groupNumber))
			match = false;
		else if (rs->deadHorizon == NULL &&
				 PgColumnarCidGroupHidden(rs->storageId, rg->firstRowNumber,
										  rg->rowCount, rs->snapshot))
			match = false;		/* a later command's group: absent (#2267) */
		else if (rs->numPredicates > 0)
		{
			MemoryContext old = MemoryContextSwitchTo(rs->skipContext);

			MemoryContextReset(rs->skipContext);
			match = pgcolumnar_native_group_can_match(rs, rg->groupNumber);
			MemoryContextSwitchTo(old);
		}
		if (match)
			break;

		rs->groupsSkipped++;
	}

	MemoryContextReset(rs->groupContext);
	oldContext = MemoryContextSwitchTo(rs->groupContext);
	rs->nativeGroup = rg;

	/*
	 * Native delete visibility (D6b): combine this group's row-mask rows (keyed
	 * by group number, one bit per row-in-group) into a single delete mask that
	 * pgcolumnar_native_next_row consults to skip deleted rows.
	 *
	 * Built HERE, right after the group context is reset and re-entered, and NOT
	 * after the decode passes as it once was. #452 phase 2's between-pass
	 * evaluator reads this mask to keep deleted rows from counting toward "does
	 * any row pass" and the reject tally. Built later, the evaluator would read
	 * the PREVIOUS group's mask, which the reset above just freed -- a
	 * use-after-free that only a table with deleted rows under an unprunable qual
	 * could reach, and only on the second group onward. The mask is palloc0'd in
	 * groupContext, so this ordering also gives it the same lifetime it had.
	 */
	rs->nativeDeleteMask = NULL;
	rs->nativeDeleteMaskLen = 0;
	{
		List	   *maskList = PgColumnarReadDeleteVectorList(rs->storageId,
													   rg->groupNumber,
													   rs->metaSnapshot);
		uint32		want = (uint32) ((rg->rowCount + 7) / 8);

		pgcolumnar_merge_delete_vectors(maskList, want,
										&rs->nativeDeleteMask,
										&rs->nativeDeleteMaskLen);

		/*
		 * The catalog read sees every flush of this transaction, including
		 * ones a later command made than the scan's snapshot: a cursor's scan
		 * outlives the DELETE run after its DECLARE. Hide those as the fetch
		 * path does (#2267, #2247).
		 *
		 * Not for an index build (deadHorizon set). It indexes every row not
		 * dead to every transaction, and a row its own command wrote is live
		 * to it, as heap's build treats its own transaction's rows. Hiding
		 * them marked them "recently dead": ALTER COLUMN ... TYPE then built
		 * a unique index that never checked them, and accepted duplicates
		 * (OffgridwithJD, review of #2309).
		 */
		if (rs->deadHorizon == NULL)
			PgColumnarCidAdjustGroupMask(rs->storageId, rg->firstRowNumber,
										 rg->rowCount, rs->snapshot,
										 &rs->nativeDeleteMask,
										 &rs->nativeDeleteMaskLen);
	}

	/*
	 * Every row is deleted for this scan, so it needs none of the group's
	 * metadata or data (#2634). A row updated many times leaves a group like
	 * that for each old version. An index build does need the rows that are
	 * not dead to every transaction.
	 */
	if (rs->deadHorizon == NULL &&
		pgcolumnar_mask_is_full(rs->nativeDeleteMask, rs->nativeDeleteMaskLen,
								rg->rowCount))
	{
		rs->groupsDeleted++;
		rs->nativeGroup = NULL;
		MemoryContextSwitchTo(oldContext);
		CHECK_FOR_INTERRUPTS();
		goto next_group;
	}
	rs->groupsRead++;
	rs->deadMask = NULL;
	rs->deadMaskLen = 0;
	if (rs->deadHorizon != NULL && rs->nativeDeleteMask != NULL)
	{
		List	   *deadList = PgColumnarReadDeleteVectorList(rs->storageId,
													   rg->groupNumber,
													   rs->deadHorizon);

		pgcolumnar_merge_delete_vectors(deadList, (uint32) ((rg->rowCount + 7) / 8),
										&rs->deadMask, &rs->deadMaskLen);
	}

	/*
	 * The chunk metadata is read before the data (#338) because it carries the
	 * per-column byte ranges the projected read needs. It is a catalog read and
	 * touches none of the group's data pages.
	 */
	chunks = PgColumnarReadColumnChunkList(rs->storageId, rg->groupNumber,
										 rs->metaSnapshot);
	pgcolumnar_require_group_chunks(rg, chunks, rs->rel);

	/*
	 * Column projection (#338). The buffer is always sized to the full group so
	 * the base = nativeBuffer + (pageOffset - fileOffset) arithmetic below stays
	 * valid for every chunk; only the wanted ranges are read into it. Neither
	 * palloc nor the kernel touches pages nobody writes, so the regions that are
	 * never read cost no resident memory of their own. With the buffer reused
	 * across groups (#768) that reads as "no ADDITIONAL resident memory": a page
	 * a previous group touched stays resident, and one no group has touched
	 * still costs nothing.
	 */
	{
		Size		want = rg->byteLength > 0 ? (Size) rg->byteLength : 1;

		/*
		 * Grow-only, and allocated in readContext explicitly because we are
		 * currently switched into groupContext, which is reset per group.
		 *
		 * Reusing the buffer means a region that is NOT read now holds the
		 * previous group's bytes where it used to hold fresh (kernel-zeroed)
		 * pages. That is safe only because no unread region is ever decoded:
		 * the chunk loop below skips a column that is not projected, and says
		 * so -- "its bytes were never read, so decoding it would read
		 * uninitialized buffer" (#338). Reading uninitialized buffer was
		 * already wrong before this change; it now reads stale instead of
		 * zero, which is the same bug with a less forgiving symptom.
		 */
		if (want > rs->nativeBufferCap)
		{
			MemoryContext old = MemoryContextSwitchTo(rs->readContext);

			if (rs->nativeBufferMem != NULL)
				pfree(rs->nativeBufferMem);
			rs->nativeBufferMem = palloc(want);
			rs->nativeBufferCap = want;
			MemoryContextSwitchTo(old);
		}

		rs->nativeBuffer = rs->nativeBufferMem;
	}
	if (rg->byteLength > 0)
	{
		if (rs->allColumnsWanted)
			PgColumnarReadLogicalData(rs->rel, rg->fileOffset, rs->nativeBuffer,
									rg->byteLength);
		else
			pgcolumnar_native_read_projected(rs, rg, chunks);
	}

	rs->nativeValidity = palloc0(sizeof(char *) * rs->natts);
	rs->nativeValueCursor = palloc0(sizeof(char *) * rs->natts);
	rs->nativeValueEnd = palloc0(sizeof(char *) * rs->natts);
	rs->nativeVecRawLen = (uint32 **) palloc0(sizeof(uint32 *) * rs->natts);
	validityBytes = (int) ((rg->rowCount + 7) / 8);
	maxVecCount = 0;
	groupVecDecoded = 0;
	allDescriptor = (chunks != NIL);

	/*
	 * #452 phase 1b-i: the skip vector has to exist BEFORE the decode loop, or
	 * decode cannot honour it. It used to be built afterwards, from the vector
	 * count the decode returned, which is why every ruled-out vector was decoded
	 * in full and then merely not turned into Datums.
	 *
	 * Nothing about that ordering was necessary. The vector count lives in the
	 * encoding descriptor header, which is chunk METADATA already in hand, and
	 * build_skipvec's only other inputs are the predicates and the zone map
	 * catalog. So this pre-pass reads the count and decides allDescriptor without
	 * touching a single value byte.
	 */
	{
		ListCell   *pc;

		foreach(pc, chunks)
		{
			NativeColumnChunkMetadata *cc = (NativeColumnChunkMetadata *) lfirst(pc);
			uint32		vc;

			if (cc->columnIndex < 0 || cc->columnIndex >= rs->natts)
				continue;
			if (!rs->colWanted[cc->columnIndex])
				continue;

			if (cc->encodingDescriptorLen == 1 &&
				(uint8) cc->encodingDescriptor[0] == COLUMNAR_NATIVE_ENCDESC_BASELINE)
			{
				/* D2b baseline: no per-vector structure at all */
				allDescriptor = false;
				continue;
			}

			/*
			 * A descriptor too short to hold its own header is corrupt. Say
			 * nothing about it here and decode no fewer vectors for it: the
			 * decode below raises the proper error with the proper message, and
			 * a skip decided from a malformed header would be a silent wrong
			 * answer instead of a loud one.
			 */
			if (cc->encodingDescriptorLen < COLUMNAR_NATIVE_ENCDESC_HEADER_LEN ||
				!PgColumnarEncdescVersionSupported(cc->encodingDescriptor))
			{
				allDescriptor = false;
				continue;
			}

			vc = PgColumnarEncdescReadVectorCount(cc->encodingDescriptor);
			if ((int) vc > maxVecCount)
				maxVecCount = (int) vc;
		}
	}

	if (allDescriptor)
		pgcolumnar_native_build_skipvec(rs, rg->groupNumber, maxVecCount);
	else
	{
		rs->nativeSkipVec = NULL;
		rs->nativeVecStart = NULL;
		rs->nativeVectorCount = maxVecCount;
		rs->nativeCurVec = 0;
	}

	/*
	 * Two passes, and the order is the whole of #452 phase 1b-ii.
	 *
	 * Pass 0 decodes only the columns a pushed-down predicate reads. Exact
	 * selection then evaluates those predicates against the decoded values and
	 * turns "the zone maps could not rule this vector out" into "no row in it
	 * matches". Pass 1 decodes everything else against that sharpened mask, so a
	 * vector holding no matching row costs the payload columns nothing.
	 *
	 * Run as one pass, the refinement still produces a correct mask and saves
	 * exactly nothing, because the payload columns are already decoded by then.
	 */
	rs->nativeQualCounted = false;
	for (pass = 0; pass < 2; pass++)
	{
	if (pass == 1 && allDescriptor)
		pgcolumnar_native_refine_skipvec(rs, maxVecCount);

	/*
	 * #452 phase 2: refine_skipvec did nothing (no predicate to refine), so an
	 * unprunable qual gets its per-vector chance here, between the passes. Same
	 * guard shape as refine's, and mutually exclusive with it on numPredicates.
	 */
	if (pass == 1 && allDescriptor && rs->numPredicates == 0 &&
		pgcolumnar_native_payload_col_count(rs) >=
		pgcolumnar_qual_skipvec_min_payload_cols)
		pgcolumnar_native_qual_skipvec(rs, maxVecCount);

	foreach(lc, chunks)
	{
		NativeColumnChunkMetadata *cc = (NativeColumnChunkMetadata *) lfirst(lc);
		char	   *base;

		/* decoding a column chunk is the expensive part of loading a group */
		CHECK_FOR_INTERRUPTS();

		if (cc->columnIndex < 0 || cc->columnIndex >= rs->natts)
			continue;

		/* pass 0 is the qual columns, pass 1 is the rest */
		if (native_is_qual_column(rs, cc->columnIndex) != (pass == 0))
			continue;

		/*
		 * Not projected (#338): its bytes were never read, so decoding it would
		 * read uninitialized buffer. Leaving nativeValidity NULL is what marks
		 * the column unmaterialised for the row loop, which emits an explicit
		 * NULL for it rather than the ADD COLUMN missing value.
		 */
		if (!rs->colWanted[cc->columnIndex])
			continue;

		/*
		 * The chunk must lie inside its row group before base is derived from
		 * page_offset. The projected read checks this while computing its read
		 * ranges, but the whole-group read (allColumnsWanted) reads the group as
		 * one span and never validated each chunk, so a corrupt page_offset here
		 * would index base outside nativeBuffer and read out of bounds. Check on
		 * the shared decode path so both reads are covered; same shape and
		 * message as the projected read's guard, and overflow-safe for the same
		 * reason (a corrupt page_offset = -1 arrives as ~UINT64_MAX).
		 */
		if (cc->pageLength > rg->byteLength ||
			cc->pageOffset < rg->fileOffset ||
			cc->pageOffset - rg->fileOffset > rg->byteLength - cc->pageLength)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar chunk for column %d lies outside row group " UINT64_FORMAT,
							cc->columnIndex + 1, rg->groupNumber),
					 errdetail("Chunk spans [" UINT64_FORMAT ", " UINT64_FORMAT ") but the row group is ["
							   UINT64_FORMAT ", " UINT64_FORMAT ").",
							   cc->pageOffset, cc->pageOffset + cc->pageLength,
							   rg->fileOffset, rg->fileOffset + rg->byteLength)));

		base = rs->nativeBuffer + (cc->pageOffset - rg->fileOffset);

		/*
		 * #1130: the bitmap's size is a property of THIS CHUNK, not of the row
		 * group. A chunk that held no null did not store one, and its neighbour
		 * in the same group may still have. `validityBytes` above remains the
		 * group-wide ceil(rowCount / 8), which is the length of a bitmap that
		 * WAS stored and of the synthesized one below.
		 */
		chunkValidityBytes = pgcolumnar_chunk_validity_bytes(cc, validityBytes);

		/*
		 * A chunk with no stored bitmap still has to answer "is row r present?",
		 * and all fourteen readers of nativeValidity read it as bits. Point them
		 * at one all-ones buffer rather than teaching each of them a second
		 * shape: the answer is identical for every such chunk in the group, so
		 * it is built once, shared, and the readers stay unchanged.
		 */
		if (chunkValidityBytes > 0)
			rs->nativeValidity[cc->columnIndex] = base;
		else
		{
			/*
			 * A CHUNK THAT STORED NO BITMAP IS ASSERTING THAT EVERY ROW OF THE
			 * GROUP IS PRESENT IN IT, so that assertion is checked against the
			 * descriptor's own per-vector value counts before it is believed.
			 *
			 * Without this the synthesized all-ones bitmap below reports
			 * "present" for rows the chunk does not hold, and the scan reads
			 * past the value stream. Measured with corruption.sh's
			 * `row_count = row_count + 100000`: SIGSEGV. A stored bitmap needs
			 * no equivalent because its own bits say which rows are absent.
			 */
			int64		accounted =
				PgColumnarEncdescTotalValueCount(cc->encodingDescriptor,
												 cc->encodingDescriptorLen);

			if (accounted < 0 || (uint64) accounted != rg->rowCount)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("columnar chunk for column %d claims no nulls but does not account for every row of row group " UINT64_FORMAT,
								cc->columnIndex + 1, rg->groupNumber),
						 errdetail("The descriptor accounts for " INT64_FORMAT " values where the row group declares " UINT64_FORMAT ".",
								   accounted, rg->rowCount)));

			if (allPresentBits == NULL)
			{
				/*
				 * SIZED FROM rowCount IN 64-BIT, because that is what its
				 * readers index it by, and `validityBytes` above is an int that
				 * a corrupt row_count overflows. Sizing from that int gave a
				 * one-byte buffer for a row count of 2^60 and the readers walked
				 * off it: SIGSEGV, caught by corruption.sh's "alive after
				 * row_count" arm.
				 *
				 * A stored bitmap needs no such check because pageLength bounds
				 * it -- pgcolumnar_chunk_value_bytes refuses a validity span
				 * longer than the chunk. An OMITTED one has no such relation to
				 * anything on disk, so the bound has to be asserted here.
				 */
				uint64		need = (rg->rowCount + 7) / 8;

				/*
				 * MaxAllocSize AND NOTHING TIGHTER, which is not for want of
				 * looking. The obvious bound is the row group's own byteLength
				 * -- a stored bitmap cannot be longer than the bytes the group
				 * occupies -- and it is WRONG here, which this change is itself
				 * the proof of: an elided group of two well-encoded bigint
				 * columns measured 360 bytes on disk against a 12,500-byte
				 * bitmap it no longer stores. Bounding by byteLength refused
				 * every table the feature helps most; measured, not reasoned
				 * about, when that bound made a plain SELECT raise
				 * "implausible row count" on a correct table.
				 *
				 * The real guard is the value-count check above, which runs
				 * FIRST and refuses a corrupt row_count before a byte is
				 * allocated. This one is the backstop for a descriptor that
				 * claims billions of values to match.
				 */
				if (need > (uint64) MaxAllocSize)
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("columnar row group " UINT64_FORMAT " declares an implausible row count",
									rg->groupNumber),
							 errdetail("Row count " UINT64_FORMAT " would need " UINT64_FORMAT " bytes of validity bits.",
									   rg->rowCount, need)));

				allPresentBits = (char *) MemoryContextAlloc(rs->groupContext,
															 need > 0 ? (Size) need : 1);
				memset(allPresentBits, 0xFF, need > 0 ? (Size) need : 1);
			}
			rs->nativeValidity[cc->columnIndex] = allPresentBits;
		}

		if (cc->encodingDescriptorLen == 1 &&
			(uint8) cc->encodingDescriptor[0] == COLUMNAR_NATIVE_ENCDESC_BASELINE)
		{
			/* D2b baseline: raw present values follow the validity bitmap; no
			 * per-vector structure, so per-vector skipping is disabled below. The
			 * value region runs from the bitmap end to the chunk end. */
			rs->nativeValueCursor[cc->columnIndex] = base + chunkValidityBytes;
			rs->nativeValueEnd[cc->columnIndex] = base + cc->pageLength;
			allDescriptor = false;
		}
		else
		{
			Form_pg_attribute att = TupleDescAttr(rs->tupdesc, cc->columnIndex);
			uint32	   *vraw = NULL;
			int			vcount = 0;
			int			vdecoded = 0;
			Size		rawTotal = 0;

			/* D4: reconstruct the raw present-value stream from the descriptor */
			rs->nativeValueCursor[cc->columnIndex] =
				pgcolumnar_native_decode_chunk(rs->groupContext, att, base + chunkValidityBytes,
											 pgcolumnar_chunk_value_bytes(cc->pageLength,
																		   chunkValidityBytes,
																		   cc->columnIndex + 1),
											 cc->encodingDescriptor,
											 cc->encodingDescriptorLen,
											 cc->blockCodec, &vraw, &vcount,
											 rs->nativeSkipVec, &vdecoded, &rawTotal);
			rs->nativeValueEnd[cc->columnIndex] =
				rs->nativeValueCursor[cc->columnIndex] + rawTotal;
			rs->nativeVecRawLen[cc->columnIndex] = vraw;
			if (vcount > maxVecCount)
				maxVecCount = vcount;
			/*
			 * Vector POSITIONS, so the max across columns rather than the sum:
			 * a group of 32 vectors over 5 projected columns decodes 32
			 * positions, not 160. That is the unit vectorsSkipped uses, and the
			 * suite's "decoded plus skipped is the group's vectors" is false in
			 * any other unit.
			 */
			if (vdecoded > groupVecDecoded)
				groupVecDecoded = vdecoded;
			/* pairs, so summed across columns rather than maxed */
			rs->vectorDecodes += (uint64) vdecoded;
		}
	}
	}
	rs->vectorsDecoded += (uint64) groupVecDecoded;

	/*
	 * Counted HERE, where the skipping is performed, and not where rows are
	 * produced (#542).
	 *
	 * It used to be incremented in pgcolumnar_native_skip_current_vector, which
	 * only the row path enters. The batch fold takes a group whole through
	 * PgColumnarReadFoldNextGroup and never produces rows one at a time, so it
	 * never reached that counter: a fold that decoded 1 of 59 vectors reported
	 * "Columnar Vectors Skipped: 0". That is worse than printing nothing, because
	 * it answers the question wrongly, and it is the number #522 added precisely
	 * so a plan could say whether per-vector skipping happened on the fold path.
	 *
	 * Decode is shared by both paths, and it is the only place the final mask
	 * exists.
	 *
	 * What this does to the scalar arm's total, stated exactly, because an
	 * earlier version of this comment claimed it was unchanged and that is only
	 * true of a scan that runs to completion:
	 *
	 *     query                                    before   after
	 *     WHERE k BETWEEN 30000 AND 30100              58      58
	 *     ... LIMIT 1                                  29      58
	 *
	 * The old counter incremented as the PRODUCER stepped over vectors, so a
	 * LIMIT that stopped it halfway counted half of them. This one counts what
	 * decode ruled out, which does not depend on how many rows were consumed. The
	 * new number is the one that satisfies the invariant this change exists for:
	 * on a 59-vector group the LIMIT row was 1 + 29 = 30, and is now 1 + 58 = 59.
	 * The old number conflated "ruled out by the mask" with "stepped over before
	 * we stopped", which is the same conflation #542 is about, one layer down.
	 *
	 * Counted from nativeSkipVec and NOT as (maxVecCount - groupVecDecoded).
	 * That subtraction looks equivalent and is not, because #452 phase 1b-ii made
	 * the loop two-pass: pass 0 decodes the qual columns against the mask the
	 * ZONE MAPS built, refine_skipvec then sharpens it to "no row in this vector
	 * matches", and pass 1 decodes the payload columns against the sharpened one.
	 * groupVecDecoded is the max across columns over BOTH passes, so on a
	 * zero-matching range it is the qual column's full 32 while the payload
	 * columns decoded nothing -- the subtraction yields 0 skipped for a group
	 * where every vector was ruled out. Measured: it made
	 * native_exact_selection's "zone maps rule out nothing" premise read -32.
	 *
	 * The mask is the thing that says what was skipped, so ask it.
	 */
	if (rs->nativeSkipVec != NULL && rs->nativeVectorCount > 0)
	{
		int			v;
		int			skipped = 0;

		for (v = 0; v < rs->nativeVectorCount; v++)
			if (rs->nativeSkipVec[v])
				skipped++;
		rs->vectorsSkipped += (uint64) skipped;
	}

	/*
	 * The #512 tripwire's input, and it is measured rather than inferred from
	 * the mask: a mask with nothing set in it skips nothing, and a decode that
	 * ignored the mask skipped nothing either. Both must read as false here, and
	 * only the decoded count can say so.
	 */
	rs->decodeSkippedVectors = (groupVecDecoded < maxVecCount);

	rs->groupRowCount = rg->rowCount;
	rs->rowInGroup = 0;

	/* where each column starts, so the group can be read again without a load */
	rs->nativeGroupStartCursor = (char **) palloc(sizeof(char *) * Max(rs->natts, 1));
	memcpy(rs->nativeGroupStartCursor, rs->nativeValueCursor,
		   sizeof(char *) * rs->natts);
	rs->nativeCheckpoints = NULL;	/* PgColumnarReadSkipTo builds them */
	rs->nativeCheckpointSet = NULL;

	MemoryContextSwitchTo(oldContext);
	return true;
}

/*
 * pgcolumnar_native_skip_current_vector
 *		Per-vector skipping (native spec 7.1, D5b): when rowInGroup sits at the
 *		start of a vector the zone maps rule out, step each column's value cursor
 *		past that vector's decoded bytes and jump rowInGroup to the next vector,
 *		neither decoding nor emitting its rows. Returns true when it advanced (the
 *		caller re-checks bounds), false when the current row must be emitted.
 */
static bool
pgcolumnar_native_skip_current_vector(PgColumnarReadState *rs)
{
	int			v = rs->nativeCurVec;
	int			V = rs->nativeVectorCount;
	int			c;

	while (v < V && rs->rowInGroup >= rs->nativeVecStart[v + 1])
		v++;
	rs->nativeCurVec = v;

	if (v >= V || !rs->nativeSkipVec[v] ||
		rs->rowInGroup != rs->nativeVecStart[v])
		return false;

	for (c = 0; c < rs->natts; c++)
		if (rs->nativeValueCursor[c] != NULL && rs->nativeVecRawLen[c] != NULL)
			rs->nativeValueCursor[c] += rs->nativeVecRawLen[c][v];

	rs->rowInGroup = rs->nativeVecStart[v + 1];
	rs->nativeCurVec = v + 1;
	/*
	 * vectorsSkipped is NOT incremented here any more (#542). This function is
	 * on the row path only, so counting here made the number a row-path counter
	 * wearing a plan-wide name: correct on a sequential scan, silently 0 on the
	 * batch fold. It is now counted in the group decode, which both paths share.
	 */
	return true;
}

/*
 * pgcolumnar_native_next_row
 *		Native-format sequential row production (Phase D3). Decodes one row from
 *		the current row group, reconstructing each column from its validity bit
 *		and, when present, the next value on its cursor. Vectors the zone maps rule
 *		out are stepped over without decoding (Phase D5b).
 *
 * Late materialization (#452 Phase 1a): when qualCols is non-NULL the row is
 * built in two passes. The columns the qual reads are decoded first, `filter` is
 * asked whether the row can survive, and the remaining projected columns are
 * decoded only if it can -- otherwise their cursors are advanced past the row
 * without allocating or copying anything. Each column carries its own cursor, so
 * visiting them in two groups within one row is free; only rowInGroup is shared,
 * and it advances once, after both passes.
 *
 * With qualCols NULL this is exactly the single-pass producer it has always
 * been, which is the path every other caller still takes.
 */
static bool
pgcolumnar_native_next_row(PgColumnarReadState *rs, Datum *values, bool *nulls,
						 uint64 *rowNumber,
						 const bool *qualCols,
						 PgColumnarRowFilter filter,
						 PgColumnarRowFilter filterNoCount, void *filterArg)
{
	MemoryContext oldContext;
	int			c;
	bool		keep = true;

	if (rs->exhausted)
		return false;

	/*
	 * Carry the filter into the group load so phase 2's between-pass evaluator
	 * can reach it (#452). NULL on the unfiltered path, which turns it off. Set
	 * every call: it is cheaper than a branch and always the same pointers.
	 */
	rs->nativeQualCols = qualCols;
	rs->nativeQualFilter = filter;
	rs->nativeQualFilterNoCount = filterNoCount;
	rs->nativeQualFilterArg = filterArg;
	rs->nativeQualValues = values;
	rs->nativeQualNulls = nulls;

	for (;;)
	{
		bool		deleted;

		/*
		 * This loop can run for a long time without producing a row: it skips
		 * whole vectors ruled out by the zone maps, skips deleted rows one at a
		 * time, and loads group after group. The executor only reaches its own
		 * interrupt check when a row is returned, and the vectorized aggregate
		 * path returns exactly one row for the whole scan, so without a check
		 * here a query is uncancellable for the length of a full scan.
		 */
		CHECK_FOR_INTERRUPTS();

		if (rs->nativeGroup == NULL || rs->rowInGroup >= rs->groupRowCount)
		{
			if (!pgcolumnar_native_load_group(rs))
			{
				rs->exhausted = true;
				return false;
			}
		}

		if (rs->nativeSkipVec != NULL &&
			pgcolumnar_native_skip_current_vector(rs))
			continue;			/* stepped past a ruled-out vector; re-check */

		/*
		 * Read the row, advancing each present column's value cursor. This happens
		 * even for a deleted row so the cursors stay aligned for the next row; a
		 * deleted row is simply not emitted (D6b).
		 */
		deleted = dv_row_deleted(rs->nativeDeleteMask, rs->nativeDeleteMaskLen,
								 rs->rowInGroup);

		MemoryContextReset(rs->rowContext);
		oldContext = MemoryContextSwitchTo(rs->rowContext);

		if (qualCols != NULL)
		{
			/*
			 * A deleted row must never reach the filter. Nothing above the scan
			 * can see it, and the qual is arbitrary user expression: evaluating
			 * a cast or a division on an invisible row could raise an error the
			 * query has no business raising. Its cursors are advanced and it is
			 * dropped, which is also cheaper than the full build it used to get.
			 */
			if (deleted)
			{
				if (rs->allColumnsWanted)
				{
					for (c = 0; c < rs->natts; c++)
						pgcolumnar_row_skip_column(rs, c, values, nulls);
				}
				else
				{
					/*
					 * Only a wanted column has a cursor to advance --
					 * pgcolumnar_row_skip_column no-ops on the rest -- and the
					 * NULLs it would write for them are what the fill wrote.
					 */
					int			w;

					pgcolumnar_row_fill_unwanted(rs, values, nulls);
					for (w = 0; w < rs->nWanted; w++)
						pgcolumnar_row_skip_column(rs, rs->wantedCols[w], values, nulls);
				}
			}
			else
			{
				/*
				 * Pass one: only what the qual reads, and the fill supplies the
				 * explicit NULLs this pass used to write column by column.
				 *
				 * Iterating wantedCols reaches every qual column, because
				 * pgcolumnar_projected_columns pulls Vars from the qual as well
				 * as the targetlist, so the projection contains them by
				 * construction. Nothing rests on that invariant, though: an
				 * unwanted qual column would read as NULL through
				 * pgcolumnar_row_read_column's first test anyway, which is the
				 * same NULL the fill leaves. Skipping it is what the old loop
				 * already did, one branch later.
				 */
				if (rs->allColumnsWanted)
				{
					for (c = 0; c < rs->natts; c++)
					{
						if (qualCols[c])
							pgcolumnar_row_read_column(rs, c, values, nulls);
						else
						{
							values[c] = (Datum) 0;
							nulls[c] = true;
						}
					}
				}
				else
				{
					int			w;

					pgcolumnar_row_fill_unwanted(rs, values, nulls);
					for (w = 0; w < rs->nWanted; w++)
					{
						int			wc = rs->wantedCols[w];

						if (qualCols[wc])
							pgcolumnar_row_read_column(rs, wc, values, nulls);
					}
				}

				/*
				 * Ask outside the row context: the filter runs executor code that
				 * allocates in its own context. The pass-one values live in
				 * rowContext and stay valid -- it is reset per row, not here.
				 */
				MemoryContextSwitchTo(oldContext);

				/*
				 * When phase 2's evaluator already counted this group's rejects
				 * (it walks every row), the producer must not count them again as
				 * it re-tests a surviving vector for the rows to emit. It filters
				 * through the non-counting variant then; otherwise (1a with a
				 * predicate, or a group with no per-vector structure) it counts.
				 */
				if (rs->nativeQualCounted && rs->nativeQualFilterNoCount != NULL)
					keep = rs->nativeQualFilterNoCount(filterArg);
				else
					keep = filter(filterArg);
				MemoryContextSwitchTo(rs->rowContext);

				/*
				 * Pass two: the rest, built only if the row survived. An
				 * unwanted column has nothing to build and no cursor to
				 * advance, and pass one's fill already gave it its NULL.
				 */
				if (rs->allColumnsWanted)
				{
					for (c = 0; c < rs->natts; c++)
					{
						if (qualCols[c])
							continue;
						if (keep)
							pgcolumnar_row_read_column(rs, c, values, nulls);
						else
							pgcolumnar_row_skip_column(rs, c, values, nulls);
					}
				}
				else
				{
					int			w;

					for (w = 0; w < rs->nWanted; w++)
					{
						int			wc = rs->wantedCols[w];

						if (qualCols[wc])
							continue;
						if (keep)
							pgcolumnar_row_read_column(rs, wc, values, nulls);
						else
							pgcolumnar_row_skip_column(rs, wc, values, nulls);
					}
				}
			}

			MemoryContextSwitchTo(oldContext);

			*rowNumber = rs->nativeGroup->firstRowNumber + rs->rowInGroup;
			rs->rowInGroup++;

			if (deleted)
				continue;
			if (!keep)
			{
				rs->rowsFilteredEarly++;
				continue;
			}
			return true;
		}

		/*
		 * The single-pass path every other caller takes: build every projected
		 * column, including for a deleted row so the cursors stay aligned.
		 *
		 * Bounded by the projection, not by the relation (#2478). The all-wanted
		 * case keeps the straight loop: it is the common narrow-table path, and
		 * every column is visited either way.
		 */
		if (rs->allColumnsWanted)
		{
			for (c = 0; c < rs->natts; c++)
				pgcolumnar_row_read_column(rs, c, values, nulls);
		}
		else
		{
			int			w;

			pgcolumnar_row_fill_unwanted(rs, values, nulls);
			for (w = 0; w < rs->nWanted; w++)
				pgcolumnar_row_read_column(rs, rs->wantedCols[w], values, nulls);
		}

		MemoryContextSwitchTo(oldContext);

		*rowNumber = rs->nativeGroup->firstRowNumber + rs->rowInGroup;
		rs->rowInGroup++;

		if (deleted && !rs->emitDeleted)
			continue;			/* row deleted: cursors advanced, do not emit */
		if (deleted && rs->deadMask != NULL &&
			dv_row_deleted(rs->deadMask, rs->deadMaskLen, rs->rowInGroup - 1))
			continue;			/* dead to every transaction: no snapshot needs it */

		rs->lastRowDeleted = deleted;
		return true;
	}
}

/*
 * PgColumnarReadSetEmitDeleted
 *		Return rows the snapshot sees as deleted as well, and let the caller ask
 *		PgColumnarReadLastRowDeleted which ones they were (#1341). The index build
 *		needs them: a row deleted after an older snapshot began is still visible to
 *		that snapshot, so a new index must hold it, as heap's build holds a
 *		recently-dead tuple. Only the unfiltered path honours this; a filter never
 *		sees a deleted row.
 */
void
PgColumnarReadSetEmitDeleted(PgColumnarReadState *readState, bool emit)
{
	readState->emitDeleted = emit;
}

/*
 * PgColumnarReadSetDeadHorizon
 *		With PgColumnarReadSetEmitDeleted, leave out the deleted rows that are
 *		deleted under `horizon` too (#1407). The index build passes a snapshot that
 *		sees only transactions older than every running snapshot, so a row deleted
 *		there is dead to all and needs no index entry, as heap's build skips a dead
 *		tuple. Without it every deleted row was indexed, and REINDEX reclaimed none.
 */
void
PgColumnarReadSetDeadHorizon(PgColumnarReadState *readState, Snapshot horizon)
{
	readState->deadHorizon = horizon;
}

bool
PgColumnarReadLastRowDeleted(PgColumnarReadState *readState)
{
	return readState->lastRowDeleted;
}

bool
PgColumnarReadNextRow(PgColumnarReadState *readState, Datum *values, bool *nulls,
					uint64 *rowNumber)
{
	pgcolumnar_read_start(readState);
	return pgcolumnar_native_next_row(readState, values, nulls, rowNumber,
									NULL, NULL, NULL, NULL);
}

/*
 * PgColumnarReadNextRowFiltered
 *		Late materialization (#452 Phase 1a): produce the next row that survives
 *		`filter`, building the columns outside qualCols only for a row that does.
 *
 * qualCols is [natts] and marks the columns the filter reads. The filter is
 * called with only those decoded; it must not look at any other column, and it
 * must not assume anything about a row it rejects. Deleted rows are dropped
 * without consulting it.
 *
 * The caller keeps ownership of the qual and of whatever the filter closes over.
 */
bool
PgColumnarReadNextRowFiltered(PgColumnarReadState *readState,
							Datum *values, bool *nulls, uint64 *rowNumber,
							const bool *qualCols,
							PgColumnarRowFilter filter,
							PgColumnarRowFilter filterNoCount, void *filterArg)
{
	Assert(qualCols != NULL && filter != NULL && filterNoCount != NULL);
	pgcolumnar_read_start(readState);
	return pgcolumnar_native_next_row(readState, values, nulls, rowNumber,
									qualCols, filter, filterNoCount, filterArg);
}

/*
 * PgColumnarRowsFilteredEarly
 *		Rows whose payload columns were never built because the qual rejected
 *		them first. For EXPLAIN.
 */
uint64
PgColumnarRowsFilteredEarly(PgColumnarReadState *readState)
{
	return readState ? readState->rowsFilteredEarly : 0;
}

/* -------------------------------------------------------------------------
 * Batch-fold accessors (#289)
 *
 * These expose the current loaded group's decoded buffer so an ungrouped
 * aggregate can fold it column-at-a-time, without pgcolumnar_native_next_row
 * producing one Datum tuple per row. Correctness is the caller's: it must walk
 * each column's validity bitmap to map a row to its packed value (nulls have no
 * slot), honor the delete mask, and step the per-column present index past a
 * ruled-out vector. Only fixed-width by-value columns can be read this way; the
 * caller checks that from the tuple descriptor before using PgColumnarReadFoldColumn.
 * ------------------------------------------------------------------------- */

/*
 * Advance to the next row group to fold, loading it (and honoring restrict,
 * parallel and zone-map group skipping via pgcolumnar_native_load_group). Returns
 * false at end of scan; on true, the accessors below describe the loaded group.
 */
bool
PgColumnarReadFoldNextGroup(PgColumnarReadState *readState)
{
	pgcolumnar_read_start(readState);
	if (readState->exhausted)
		return false;
	if (!pgcolumnar_native_load_group(readState))
	{
		readState->exhausted = true;
		return false;
	}
	readState->rowInGroup = 0;
	return true;
}

/*
 * Group-level fold info: row count, the delete mask (row-indexed bits, NULL when
 * the group has no deletes) and its byte length, the per-vector skip flags and
 * vector row-start offsets (both NULL when per-vector skipping is inactive), and
 * the vector count.
 */
void
PgColumnarReadFoldGroupInfo(PgColumnarReadState *readState, uint64 *nrows,
						  const char **deleteMask, uint32 *deleteMaskLen,
						  const bool **skipVec, bool *decodeSkipped, const uint32 **vecStart,
						  int *vectorCount)
{
	*nrows = readState->groupRowCount;
	*deleteMask = readState->nativeDeleteMask;
	*deleteMaskLen = readState->nativeDeleteMaskLen;
	*skipVec = readState->nativeSkipVec;
	*decodeSkipped = readState->decodeSkippedVectors;
	*vecStart = readState->nativeVecStart;
	*vectorCount = readState->nativeVectorCount;
}

/*
 * Column attidx in the loaded group: its validity bitmap (row-indexed; LSB-first),
 * the base of its packed present values (contiguous, host-endian), the element
 * width, and its per-vector decoded byte lengths (NULL when per-vector skipping is
 * inactive, used to step the present index past a skipped vector). Returns false
 * when the column is absent from this group (added by a later ALTER TABLE ADD
 * COLUMN); the caller then folds it from the missing value or falls back.
 */
bool
PgColumnarReadFoldColumn(PgColumnarReadState *readState, int attidx,
					   const char **validity, const char **packed,
					   int16 *attlen, const uint32 **vecRawLen)
{
	if (attidx < 0 || attidx >= readState->natts ||
		readState->nativeValidity == NULL ||
		readState->nativeValidity[attidx] == NULL)
		return false;
	*validity = readState->nativeValidity[attidx];
	*packed = readState->nativeValueCursor[attidx];
	*attlen = TupleDescAttr(readState->tupdesc, attidx)->attlen;
	*vecRawLen = (readState->nativeVecRawLen != NULL)
		? readState->nativeVecRawLen[attidx] : NULL;
	return true;
}

/*
 * pgcolumnar_next_group_index
 *		The next native row group to scan, or -1 when none remain. The native
 *		counterpart of pgcolumnar_next_stripe_index: a parallel custom scan claims
 *		it from the shared atomic so each worker reads distinct row groups (gap
 *		23, D6e); a table-AM parallel scan claims from phs_nallocated the same
 *		way; a serial scan walks rowGroupIndex.
 */
static int64
pgcolumnar_next_group_index(PgColumnarReadState *readState)
{
	int			ngroups = list_length(readState->rowGroupList);
	uint64		gi;

	if (readState->parallelCounter != NULL)
		gi = pg_atomic_fetch_add_u32(readState->parallelCounter, 1);
	else if (readState->parallelScan != NULL)
	{
		ParallelBlockTableScanDesc bpscan =
			(ParallelBlockTableScanDesc) readState->parallelScan;

		gi = pg_atomic_fetch_add_u64(&bpscan->phs_nallocated, 1);
	}
	else
	{
		if (readState->groupIndexEnd > 0 &&
			readState->rowGroupIndex >= readState->groupIndexEnd)
			return -1;
		gi = (uint64) readState->rowGroupIndex++;
	}

	return (gi < (uint64) ngroups) ? (int64) gi : -1;
}

/*
 * PgColumnarReadGroupList
 *		The row groups this reader reads, in its own order: the list it loads
 *		from the catalog at its snapshot when it starts (#2104).
 *
 *		The sample scan takes its block numbers from these groups' row ranges,
 *		so they must be the groups the reader will produce rows from, read under
 *		the same snapshot. Asking the reader for its list, rather than reading
 *		the catalog a second time, makes that true by construction. The list and
 *		its elements belong to the reader and live until it is rescanned or
 *		ended.
 */
List *
PgColumnarReadGroupList(PgColumnarReadState *readState)
{
	pgcolumnar_read_start(readState);
	return readState->rowGroupList;
}

/*
 * PgColumnarReadRestartAtGroup
 *		Make the next PgColumnarReadNextRow return the first row of one group of
 *		the reader's list (the listIndex-th of PgColumnarReadGroupList), and end
 *		the scan when that group is done (#2104).
 *
 *		The sample scan reads the rows of each block it picks through this, so
 *		every row it returns has passed the same delete-vector and snapshot
 *		tests a sequential scan applies. Moving a started reader to another group
 *		keeps its group list, which a fresh reader would read from the catalog
 *		again on every move. Serial scans only: a parallel scan claims its groups
 *		from a shared counter instead.
 */
void
PgColumnarReadRestartAtGroup(PgColumnarReadState *readState, int listIndex)
{
	NativeRowGroupMetadata *want;

	pgcolumnar_read_start(readState);
	Assert(readState->parallelCounter == NULL && readState->parallelScan == NULL);
	Assert(listIndex >= 0 && listIndex < list_length(readState->rowGroupList));
	want = (NativeRowGroupMetadata *) list_nth(readState->rowGroupList, listIndex);

	readState->groupIndexEnd = listIndex + 1;
	readState->exhausted = false;

	/*
	 * The group is the one already loaded: rewind it rather than read and
	 * decode it again. Its decoded values stay in groupContext until the next
	 * load, and a row's place in them is rowInGroup plus each column's value
	 * cursor, so putting those back where the load left them reads the group
	 * from its first row. Only without a skip mask: a skipped vector moves the
	 * cursors by a mask this path does not replay.
	 */
	if (readState->nativeGroup == want && readState->nativeSkipVec == NULL &&
		readState->nativeGroupStartCursor != NULL)
	{
		memcpy(readState->nativeValueCursor, readState->nativeGroupStartCursor,
			   sizeof(char *) * readState->natts);
		readState->rowInGroup = 0;
		readState->nativeCurVec = 0;
		readState->rowGroupIndex = listIndex + 1;
		return;
	}

	readState->rowGroupIndex = listIndex;
	readState->nativeGroup = NULL;
	readState->rowInGroup = 0;
	readState->groupRowCount = 0;
}

/* rows between two of PgColumnarReadSkipTo's checkpoints */
#define PGCOLUMNAR_SKIP_STRIDE 1024

/*
 * PgColumnarReadSkipTo
 *		Pass over the rows of the current group below rowNumber without building
 *		them (#2104), loading the next group first when none is loaded or the
 *		current one is done. The rows passed are not returned whatever their
 *		visibility, so this only saves the work of building rows the caller would
 *		have dropped. It does nothing under a skip mask, whose vectors move the
 *		cursors on their own, and the caller filters by row number as before.
 */
void
PgColumnarReadSkipTo(PgColumnarReadState *readState, uint64 rowNumber)
{
	PgColumnarReadState *rs = readState;
	uint64		target;
	int			c;

	pgcolumnar_read_start(rs);
	if (rs->exhausted)
		return;
	if (rs->nativeGroup == NULL || rs->rowInGroup >= rs->groupRowCount)
	{
		if (!pgcolumnar_native_load_group(rs))
		{
			rs->exhausted = true;
			return;
		}
	}
	if (rs->nativeSkipVec != NULL || rowNumber <= rs->nativeGroup->firstRowNumber)
		return;

	target = Min(rowNumber - rs->nativeGroup->firstRowNumber, rs->groupRowCount);
	if (target <= rs->rowInGroup)
		return;

	/*
	 * Checkpoints: the cursors at every SKIP_STRIDE-th row this has passed, so a
	 * caller that rewinds the group (a sample method visiting blocks out of
	 * order) starts from the nearest one rather than the group's first row. A
	 * row's cursors are the same however the row was reached, so any checkpoint
	 * at or below the target will do.
	 */
	if (rs->nativeCheckpoints == NULL)
	{
		MemoryContext old = MemoryContextSwitchTo(rs->groupContext);
		uint64		n = rs->groupRowCount / PGCOLUMNAR_SKIP_STRIDE + 1;

		rs->nativeCheckpoints = (char **) palloc(sizeof(char *) * n * Max(rs->natts, 1));
		rs->nativeCheckpointSet = (bool *) palloc0(sizeof(bool) * n);
		memcpy(rs->nativeCheckpoints, rs->nativeGroupStartCursor,
			   sizeof(char *) * rs->natts);
		rs->nativeCheckpointSet[0] = true;
		MemoryContextSwitchTo(old);
	}
	{
		uint64		k = target / PGCOLUMNAR_SKIP_STRIDE;

		while (k > 0 && !rs->nativeCheckpointSet[k])
			k--;
		if (k * PGCOLUMNAR_SKIP_STRIDE > rs->rowInGroup)
		{
			memcpy(rs->nativeValueCursor, &rs->nativeCheckpoints[k * rs->natts],
				   sizeof(char *) * rs->natts);
			rs->rowInGroup = k * PGCOLUMNAR_SKIP_STRIDE;
		}
	}

	while (rs->rowInGroup < target)
	{
		if (rs->rowInGroup % PGCOLUMNAR_SKIP_STRIDE == 0)
		{
			uint64		k = rs->rowInGroup / PGCOLUMNAR_SKIP_STRIDE;

			CHECK_FOR_INTERRUPTS();
			if (!rs->nativeCheckpointSet[k])
			{
				memcpy(&rs->nativeCheckpoints[k * rs->natts], rs->nativeValueCursor,
					   sizeof(char *) * rs->natts);
				rs->nativeCheckpointSet[k] = true;
			}
		}
		for (c = 0; c < rs->natts; c++)
		{
			char	   *vbits = rs->nativeValidity[c];

			if (!rs->colWanted[c] || vbits == NULL)
				continue;
			if ((vbits[rs->rowInGroup >> 3] >> (rs->rowInGroup & 7)) & 1)
				pgcolumnar_skip_value(TupleDescAttr(rs->tupdesc, c),
									  &rs->nativeValueCursor[c],
									  rs->nativeValueEnd[c]);
		}
		rs->rowInGroup++;
	}
}

void
PgColumnarReadSetParallelCounter(PgColumnarReadState *readState,
							   pg_atomic_uint32 *counter)
{
	readState->parallelCounter = counter;
}

/*
 * PgColumnarReadSetProjection
 *		Narrow an already-opened reader to a set of columns (issue #413).
 *
 *		The table-AM scan interface has nowhere to put a projection, so a reader
 *		opened through pgcolumnar_scan_begin reads every column. A caller that
 *		does know which columns it needs -- an index build knows, from IndexInfo
 *		-- can say so here instead.
 *
 *		Only legal before the first read. colWanted drives what the group loader
 *		decodes, and a group already loaded under a wider projection would be
 *		reused under a narrower one, so changing it mid-scan would silently
 *		return unset values rather than fail. The caller is expected to do this
 *		immediately after obtaining the reader; the assertion states the rule and
 *		the early return keeps a release build honest.
 *
 *		A NULL set means "all columns", matching PgColumnarBeginRead.
 */
void
PgColumnarReadSetProjection(PgColumnarReadState *readState,
							Bitmapset *projectedColumns)
{
	int			pc;
	MemoryContext old;

	Assert(!readState->started);
	if (readState->started)
		return;

	/*
	 * Copy into the read state's own context, not the caller's. Nothing reads
	 * this field after the setter today, so this is consistency rather than a
	 * fixed bug -- PgColumnarBeginRead builds the same field in readContext and
	 * PgColumnarReadRestrictToGroups says so in its own comment. A field owned by
	 * two different contexts depending on which function set it is a trap for
	 * whoever reads it next.
	 */
	old = MemoryContextSwitchTo(readState->readContext);
	bms_free(readState->projectedColumns);
	readState->projectedColumns = bms_copy(projectedColumns);
	MemoryContextSwitchTo(old);
	readState->allColumnsWanted = (projectedColumns == NULL ||
								   !pgcolumnar_enable_column_projection);
	for (pc = 0; pc < readState->natts; pc++)
		readState->colWanted[pc] = readState->allColumnsWanted ||
			bms_is_member(pc, projectedColumns);

	/*
	 * Its own switch, for the same reason the bms_copy above has one: this
	 * allocates, and the list must be owned by the read state's context beside
	 * colWanted rather than by whatever context the setter was called from. The
	 * colWanted loop between them needs no switch because it only writes into an
	 * array that already exists.
	 */
	old = MemoryContextSwitchTo(readState->readContext);
	pgcolumnar_set_wanted_cols(readState);
	MemoryContextSwitchTo(old);
}

/*
 * PgColumnarReadProjectedCount
 *		How many columns this reader will actually decode.
 *
 *		Read from colWanted, the field the group loader consults, so a caller
 *		reporting a projection reports what the reader WILL DO rather than what
 *		the caller computed and may have failed to apply. That distinction is
 *		the whole point: a projection computed and then dropped on the floor is
 *		exactly the bug this accessor exists to make visible (#413).
 */
int
PgColumnarReadProjectedCount(PgColumnarReadState *readState)
{
	int			pc;
	int			n = 0;

	for (pc = 0; pc < readState->natts; pc++)
	{
		if (readState->colWanted[pc])
			n++;
	}
	return n;
}

/*
 * PgColumnarReadRestrictToGroups
 *		Restrict this scan to the given row group numbers (issue #149). Groups
 *		outside the set are skipped in the claim loop, so their bytes are never
 *		read and their column chunks never decoded. The array is copied into the
 *		read state's own context and sorted there, so the caller may free its own.
 *
 *		Must be called before the first PgColumnarReadNextRow. Passing ngroups == 0
 *		makes the scan return no rows, which is the honest reading of "restrict to
 *		nothing" and is what the aggregate path relies on when every group is
 *		clean.
 */
void
PgColumnarReadRestrictToGroups(PgColumnarReadState *readState,
							 const uint64 *groupNumbers, int ngroups)
{
	MemoryContext oldContext;

	Assert(!readState->started);

	oldContext = MemoryContextSwitchTo(readState->readContext);
	readState->restrictGroups = (uint64 *) palloc(sizeof(uint64) *
												  (ngroups > 0 ? ngroups : 1));
	readState->numRestrictGroups = ngroups;
	if (ngroups > 0)
	{
		memcpy(readState->restrictGroups, groupNumbers,
			   sizeof(uint64) * ngroups);
		qsort(readState->restrictGroups, ngroups, sizeof(uint64),
			  pgcolumnar_uint64_cmp);
	}
	MemoryContextSwitchTo(oldContext);
}

/* -------------------------------------------------------------------------
 * Liveness cache (gap 26, phase 4): a projection scan must test each row's base
 * row number for deletion/visibility. The cache reads the base row-group list
 * and delete vectors once (at the scan's snapshot) into memory, then answers each
 * test with a binary search over row groups plus a bitmap probe. Consistent
 * with the scan's fixed snapshot, the same way PgColumnarBeginRead reads those
 * lists once at begin.
 * ------------------------------------------------------------------------- */
typedef struct LiveStripeEntry
{
	uint64		firstRowNumber;
	uint64		rowCount;
	int			chunkRowCount;
	int			chunkGroupCount;
	char	  **masks;			/* [chunkGroupCount], deleted bitmap or NULL */
	uint32	   *maskLens;		/* [chunkGroupCount] */
} LiveStripeEntry;

struct PgColumnarLivenessCache
{
	LiveStripeEntry *stripes;	/* sorted ascending by firstRowNumber */
	int			nstripes;
	MemoryContext ctx;
};

static int
livestripe_cmp(const void *a, const void *b)
{
	const LiveStripeEntry *ea = (const LiveStripeEntry *) a;
	const LiveStripeEntry *eb = (const LiveStripeEntry *) b;

	if (ea->firstRowNumber < eb->firstRowNumber)
		return -1;
	if (ea->firstRowNumber > eb->firstRowNumber)
		return 1;
	return 0;
}

PgColumnarLivenessCache *
PgColumnarBuildLivenessCache(Relation rel, Snapshot snapshot)
{
	uint64		storageId = PgColumnarStorageId(rel);
	Snapshot	metaSnapshot = PgColumnarCatalogSnapshot(snapshot);
	MemoryContext ctx = AllocSetContextCreate(CurrentMemoryContext,
											  "columnar liveness cache",
											  ALLOCSET_DEFAULT_SIZES);
	MemoryContext oldContext = MemoryContextSwitchTo(ctx);
	List	   *rgList = PgColumnarReadRowGroupList(storageId, metaSnapshot);
	PgColumnarLivenessCache *cache = palloc0(sizeof(PgColumnarLivenessCache));
	ListCell   *lc;
	int			i = 0;

	/*
	 * Each native row group is one liveness entry with a single whole-group
	 * delete mask (the delete vector is keyed by group number, chunk id 0). Modeling
	 * it as chunkGroupCount 1 with chunkRowCount == rowCount makes the shared
	 * PgColumnarLivenessCacheIsLive map every row to chunk 0.
	 */
	cache->ctx = ctx;
	cache->nstripes = list_length(rgList);
	cache->stripes = palloc0(sizeof(LiveStripeEntry) * Max(cache->nstripes, 1));

	foreach(lc, rgList)
	{
		NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);
		LiveStripeEntry *e = &cache->stripes[i++];
		List	   *rml;
		uint32		want = (uint32) ((rg->rowCount + 7) / 8);

		e->firstRowNumber = rg->firstRowNumber;
		e->rowCount = rg->rowCount;
		e->chunkRowCount = (int) rg->rowCount;
		e->chunkGroupCount = 1;
		e->masks = palloc0(sizeof(char *) * 1);
		e->maskLens = palloc0(sizeof(uint32) * 1);

		/*
		 * A group a later command of this transaction wrote is absent to
		 * `snapshot` whole: every row reads as deleted, with no catalog read
		 * of its marks. A statement whose function scans a projection builds
		 * this cache once per call, over every small group the statement has
		 * flushed so far (#2267; OffgridwithJD, review of #2309).
		 */
		if (PgColumnarCidGroupHidden(storageId, rg->firstRowNumber, rg->rowCount,
									 snapshot))
		{
			e->masks[0] = palloc(want);
			memset(e->masks[0], 0xFF, want);
			e->maskLens[0] = want;
			continue;
		}
		rml = PgColumnarReadDeleteVectorList(storageId, rg->groupNumber, metaSnapshot);
		pgcolumnar_merge_delete_vectors(rml, want, &e->masks[0], &e->maskLens[0]);

		/*
		 * A projection scan started inside a writing statement, by a function
		 * the statement calls, finds the base groups and marks the statement
		 * flushed so far. Hide those from `snapshot` as the reader does for the
		 * base table (#2267; OffgridwithJD, review of #2309).
		 */
		PgColumnarCidAdjustGroupMask(storageId, rg->firstRowNumber, rg->rowCount,
									 snapshot, &e->masks[0], &e->maskLens[0]);
	}

	if (cache->nstripes > 1)
		qsort(cache->stripes, cache->nstripes, sizeof(LiveStripeEntry),
			  livestripe_cmp);

	MemoryContextSwitchTo(oldContext);
	return cache;
}

bool
PgColumnarLivenessCacheIsLive(PgColumnarLivenessCache *cache, uint64 rowNumber)
{
	int			lo = 0;
	int			hi = cache->nstripes - 1;

	while (lo <= hi)
	{
		int			mid = (lo + hi) / 2;
		LiveStripeEntry *e = &cache->stripes[mid];

		if (rowNumber < e->firstRowNumber)
			hi = mid - 1;
		else if (rowNumber >= e->firstRowNumber + e->rowCount)
			lo = mid + 1;
		else
		{
			uint64		off = rowNumber - e->firstRowNumber;
			int			chunkId = (e->chunkRowCount > 0)
				? (int) (off / (uint64) e->chunkRowCount) : 0;
			uint64		inGroup = off - (uint64) chunkId * (uint64) e->chunkRowCount;

			if (chunkId >= 0 && chunkId < e->chunkGroupCount &&
				dv_row_deleted(e->masks[chunkId], e->maskLens[chunkId], inGroup))
				return false;	/* deleted */
			return true;		/* covered and not deleted */
		}
	}
	return false;				/* no covering stripe: not visible */
}

void
PgColumnarFreeLivenessCache(PgColumnarLivenessCache *cache)
{
	if (cache != NULL)
		MemoryContextDelete(cache->ctx);
}

/*
 * PgColumnarReadRowByNumber
 *		Fetch a single row addressed by its row number (spec 6). Used by the
 *		table AM's fetch-by-tid callback (UPDATE re-fetches the old row). Reads
 *		only the one chunk group that holds the row and decodes each column up
 *		to the row's position. Returns false when no stripe covers the row or
 *		the row is marked deleted in the delete vector (spec 7.5).
 */

/* -------------------------------------------------------------------------
 * Decoded row-group cache (issue #143), kept past the statement up to
 * pgcolumnar.fetch_cache_keep (#2595).
 *
 * PgColumnarReadRowByNumber() read and decoded a whole row group to return one
 * row, so fetching N rows out of one group cost N times the group: measured at
 * 878 ms for 5,000 rows, 4,452 ms for 10,000 and 19,211 ms for 20,000, all in a
 * single group. Every index scan, bitmap scan, and index-driven UPDATE or DELETE
 * goes through this path.
 *
 * Correctness comes from the key rather than from an invalidation protocol. A
 * row group's bytes are immutable once written, and these keep a stale entry
 * from being used:
 *
 *   - the storage id is part of the key, so anything that allocates new storage
 *     (pgcolumnar.vacuum, and any rewrite that goes through a new relfilenode)
 *     misses rather than matching;
 *   - a rewrite retires group numbers rather than reusing them, so a compacted
 *     group never reappears under its old number with different content;
 *   - the geometry an entry was filled with is re-checked against the catalog on
 *     every hit, so a group number that did come back with a different shape is
 *     treated as a miss;
 *   - an entry is not used across a wipe of a storage's metadata (the
 *     generation below);
 *   - the table's file is in the key, because storage ids start again when the
 *     extension is dropped and created again, by any session (#2595);
 *   - and every column count is checked on a hit (#2369), because ADD COLUMN
 *     keeps the storage and the file.
 *
 * Until #2595 an entry was also used only within the top-level statement that
 * filled it, and the guards above were all that stood behind that. Now the end
 * of a top-level statement keeps the most recently used entries that fit under
 * pgcolumnar.fetch_cache_keep, and a commit does the same; an abort keeps none
 * (PgColumnarKeepFetchCache, PgColumnarReleaseFetchCache).
 *
 * The scope is the top-level statement, NOT the command (#2369). It used to be
 * the command, and a statement nested in the outer one advances the command id
 * whenever it writes. A row trigger whose body writes fires once per row, each
 * firing re-fetches its row by number, and each fetch then missed and decoded
 * the whole group again: an AFTER INSERT trigger logging every row to a heap
 * table took 1,075 ms for 16,000 rows against 133 ms for 4,000, and an AFTER
 * UPDATE or DELETE trigger did the same over rows already on disk. The command
 * id kept nothing out that the other guards do not: a group's bytes do not
 * change when a later command of the same statement runs.
 *
 * One event inside a statement can give an existing key different bytes: a
 * non-transactional TRUNCATE (pgcolumnar_relation_nontransactional_truncate)
 * wipes the storage's metadata and resets its metapage, so the same storage id
 * hands out the same offsets again, and past half of the row numbers the same
 * group and row numbers too (#2714). A function
 * called per row may TRUNCATE a table created in the same transaction and
 * insert into it. PgColumnarDeleteMetadata therefore advances the generation,
 * and an entry from an earlier generation is reset on its next lookup, as an
 * entry from an earlier command was.
 *
 * Note it is NOT a lock argument. pgcolumnar.compact_rewrite runs under
 * ShareUpdateExclusiveLock and does not conflict with a reader, so a concurrent
 * compaction is possible while this cache is live; the reasons above are what
 * make that safe, and test/native_rewrite.sh pins the two of them that are
 * properties of the allocator rather than of this file.
 *
 * Visibility is unaffected because it is not cached. The delete vector, the
 * buffered delete marks and the validity bitmap are consulted per fetch; only
 * decoded column values are held here.
 *
 * Entries live in contexts under TopMemoryContext, because they may outlive
 * the transaction. Each one is deleted by PgColumnarKeepFetchCache when it does
 * not fit, or by PgColumnarReleaseFetchCache at an abort or a PREPARE. A
 * subtransaction abort keeps them (see PgColumnarKeepFetchCache). Before
 * #2595 they lived under TopTransactionContext and the end of each top-level
 * statement deleted them: clearing only their descriptors there had stranded
 * them until the transaction ended, a whole decoded column per statement once
 * #2179 held columns past the cap.
 * ------------------------------------------------------------------------- */

/*
 * Four entries rather than one. A sequential UPDATE walks rows in row-number
 * order and stays inside one group, which one entry would serve, but an index
 * delivers TIDs in index order, and on a column uncorrelated with row order
 * consecutive fetches land in different groups.
 *
 * It was four, whatever the groups' size, until #2611. In random order over seven
 * groups a fetch then nearly always found its group just thrown out, and decoded
 * it again: ORDER BY id LIMIT 1000 over a million rows took 4.4 s, and 0.1 s with
 * all seven held. What bounds the cache now is the memory of all entries together
 * (COLUMNAR_FETCH_CACHE_TOTAL_BYTES); the count only keeps the lookup short.
 */
#define COLUMNAR_FETCH_CACHE_ENTRIES	64

/*
 * The limit on all entries together (#2611), without the columns held past the
 * per-entry cap, which only one entry has. It is what four full entries could
 * always take. The least recently used entries go first, but never the last
 * COLUMNAR_FETCH_CACHE_MIN_ENTRIES, so no table holds fewer groups than before.
 */
#define COLUMNAR_FETCH_CACHE_MIN_ENTRIES	4
#define COLUMNAR_FETCH_CACHE_TOTAL_BYTES \
	((int64) COLUMNAR_FETCH_CACHE_MIN_ENTRIES * COLUMNAR_FETCH_CACHE_MAX_BYTES)

/*
 * Cap on the decoded size held at once, measured with MemoryContextMemAllocated
 * rather than derived from the stored byte length: the stored form is encoded and
 * compressed, so a group of wide text decodes to many times its size on disk, and
 * sizing from disk would overshoot worst on exactly the tables this helps most.
 * COLUMNAR_FETCH_CACHE_MAX_BYTES is defined in columnar.h so the index-fetch cost
 * model (#355) can name the same cap.
 *
 * The cap is enforced per column, not per entry (issue #359). It used to drop the
 * whole entry, which made it a cliff: an entry one byte over was not retained at
 * all, so every fetch re-read the group and re-decoded every column it touched.
 * On the 100M fixture that was 2,833 ms at four aggregate columns and 134,147 at
 * five, flat either side -- a 47x step inside the space of ordinary queries.
 * Shrinking entries (#357 moved decode scratch out, ~3x) only moved the step.
 * Now the columns that fit stay resident and only the remainder is re-decoded, so
 * crossing the cap costs the overflow fraction rather than everything.
 */

typedef struct PgColumnarFetchGroup
{
	MemoryContext cx;			/* holds every pointer below; NULL when free */
	RelFileLocator locator;		/* the table's file (#2595) */
	uint64		storageId;
	uint64		groupNumber;
	uint64		generation;		/* columnarFetchGeneration when filled */
	uint64		firstRowNumber;
	uint64		rowCount;
	uint64		fileOffset;
	int			natts;

	/*
	 * The validity bitmap of each touched column, read once and kept for as long
	 * as the entry lives (#433). It is (rowCount + 7) / 8 bytes, ~1.2 KB at the
	 * default stripe, and it is consulted on every fetch to decide whether the
	 * row is null. Keeping it is what lets an overflowed column stay cheap: the
	 * null test costs nothing, and only a non-null value pays for a re-read.
	 *
	 * There is deliberately no whole-group buffer here. Holding one was what
	 * made the cap a cliff -- see the comment on the cap below.
	 */
	char	  **vbits;			/* [natts]; NULL until that column is touched */

	NativeColumnChunkMetadata **ccForCol;	/* [natts] */
	char	  **rawBuf;			/* [natts]; NULL until that column is decoded */
	uint32	   *rawBufLen;		/* [natts]; byte length of rawBuf[c], for bounds */

	/*
	 * Position indexes, built with rawBuf and holding for as long as it does
	 * (issue #143). Reaching row r's value in a column used to mean counting the
	 * validity bits below r and then decoding and discarding that many values, so
	 * a hit was O(rows before r) and fetching a whole group stayed quadratic even
	 * though the group was decoded once.
	 *
	 * rankPrefix[c][b] is the number of present values before 64-row block b, so
	 * the rank of any row costs the prefix plus at most eight byte lookups.
	 * valOffset[c][k] is the byte offset of the k-th present value within
	 * rawBuf[c]; it is only built for varying-length columns, since a fixed-length
	 * column's k-th value is at k * attlen.
	 */
	uint32	  **rankPrefix;		/* [natts]; NULL until that column is decoded */
	uint32	  **valOffset;		/* [natts]; NULL for fixed-length columns */

	/*
	 * Per-column residency, so exceeding the cap costs proportionally rather
	 * than totally (issue #359).
	 *
	 * colCx[c] holds column c's decoded stream, one child context per column so
	 * a single column can be released without disturbing the rest of the entry.
	 * It is NULL only when the column is undecoded. Every resident column has
	 * one, baseline included: since #433 a baseline column's stream is its own
	 * allocation rather than an interior pointer into a shared group buffer.
	 *
	 * Columns are admitted in attribute order until the cap, and the ones that
	 * did not fit are the ones held past it (beyondCap below). The resident
	 * set has to be *stable*, because the access pattern here is cyclic --
	 * every fetch touches the same projected columns in attribute order -- and
	 * evicting the least recently used column against a cyclic pattern evicts
	 * precisely the column about to be needed, which is a 100% miss rate, i.e.
	 * the very behaviour this removes. So nothing is evicted inside an entry.
	 */
	MemoryContext *colCx;		/* [natts] */

	/*
	 * A column that does not fit is still kept while fetches stay in this
	 * group (#2179). It used to be released after the fetch that decoded it,
	 * so every later fetch decoded it again: an UPDATE re-fetches each old row
	 * by number, in row order, so an UPDATE of every row in a group whose wide
	 * column decodes past the cap decoded that whole column once per row, and
	 * the statement went quadratic.
	 *
	 * beyondCap[c] marks such a column. Only one entry holds any, the one
	 * columnarFetchHolder points at, and pgcolumnar_fetch_group_slot drops
	 * them as soon as a fetch is for another group; the next visit decodes
	 * them again. A fetch that decodes such a column holds all of it in memory
	 * while it decodes, so keeping it costs no more than one fetch already
	 * allocates, and no more than a scan of the same group holds.
	 */
	bool	   *beyondCap;		/* [natts] */
	uint64		lastUsed;
}			PgColumnarFetchGroup;

static PgColumnarFetchGroup columnarFetchCache[COLUMNAR_FETCH_CACHE_ENTRIES];
static uint64 columnarFetchClock = 0;

/*
 * pgcolumnar.fetch_cache_keep, in kB: how much of the cache the end of a
 * top-level statement keeps for the statements after it (#2595). 0 keeps
 * nothing, as before.
 */
int			pgcolumnar_fetch_cache_keep = 4096;

/*
 * Advanced by PgColumnarFetchCacheInvalidate, whenever a storage's row groups
 * are wiped and its group numbers may be handed out again (#2369). Never
 * reset: an entry only has to differ from the current value to be dropped.
 */
static uint64 columnarFetchGeneration = 1;

/*
 * The slot whose entry holds columns past the cap, or NULL (#2179). It points
 * at a slot of the array above, never at a context, so it cannot dangle: a slot
 * that is reset is zeroed, natts and all, and then holds nothing to release.
 */
static PgColumnarFetchGroup *columnarFetchHolder = NULL;

/*
 * The slot the last fetch used, or NULL (#2611). It is tried first, so fetches
 * that stay in one group do not walk the array. It is only a hint: its key is
 * checked as any other slot's is.
 */
static PgColumnarFetchGroup *columnarFetchLast = NULL;

/*
 * Memoized native-format-version validation for the by-row-number fetch path
 * (#240). pgcolumnar_fetch_row runs once per row, so checking the storage's
 * format_version against a catalog row on every call would be a per-row systable
 * scan on a hot path. The value only ever RISES, and only from one version this
 * build reads to another (#1137: the first write by a newer build raises 1 to
 * 2), so a check that passed stays true for the statement and one per
 * (statement, storageId) is enough; this single slot is cleared where the
 * fetch cache is: at the end of a top-level statement, at transaction end, and
 * when a storage's metadata is wiped.
 */
static uint64 columnarFetchFmtOkStorageId = 0;
static bool columnarFetchFmtOk = false;

/* rows covered by one rankPrefix entry */
#define COLUMNAR_RANK_BLOCK_ROWS 64
#define COLUMNAR_RANK_BLOCK_BYTES (COLUMNAR_RANK_BLOCK_ROWS / 8)

/*
 * pgcolumnar_build_rank_prefix
 *		Cumulative count of set validity bits at each 64-row boundary, so the
 *		number of present values before an arbitrary row can be had without
 *		walking to it. Entry b counts the bits below row b * 64; the array has one
 *		more entry than there are blocks, so the last holds the column's total
 *		present count. Bits at or past rowCount are ignored: the writer leaves the
 *		tail of the final byte undefined, and counting it would claim values the
 *		chunk does not hold.
 */
static uint32 *
pgcolumnar_build_rank_prefix(const char *vbits, uint64 rowCount)
{
	uint64		nblocks = (rowCount + COLUMNAR_RANK_BLOCK_ROWS - 1) /
		COLUMNAR_RANK_BLOCK_ROWS;
	uint32	   *prefix = (uint32 *) palloc(sizeof(uint32) * (nblocks + 1));
	uint32		running = 0;
	uint64		b;

	for (b = 0; b < nblocks; b++)
	{
		uint64		firstRow = b * COLUMNAR_RANK_BLOCK_ROWS;
		uint64		lastRow = firstRow + COLUMNAR_RANK_BLOCK_ROWS;
		uint64		byte;

		prefix[b] = running;
		if (lastRow > rowCount)
			lastRow = rowCount;

		for (byte = firstRow / 8; byte < (lastRow + 7) / 8; byte++)
		{
			unsigned char v = (unsigned char) vbits[byte];
			uint64		bitsHere = lastRow - byte * 8;

			/* the final byte of the final block can extend past rowCount */
			if (bitsHere < 8)
				v &= (unsigned char) ((1 << bitsHere) - 1);
			running += pg_number_of_ones[v];
		}
	}
	prefix[nblocks] = running;
	return prefix;
}

/*
 * pgcolumnar_rank_before
 *		How many values are present in this column before row `row` of the group.
 *		The block prefix plus at most eight byte lookups, in place of a loop over
 *		every earlier row.
 */
static inline uint64
pgcolumnar_rank_before(const char *vbits, const uint32 *prefix, uint64 row)
{
	uint64		blk = row / COLUMNAR_RANK_BLOCK_ROWS;
	uint64		rank = prefix[blk];
	uint64		byte = blk * COLUMNAR_RANK_BLOCK_BYTES;
	uint64		endByte = row / 8;

	for (; byte < endByte; byte++)
		rank += pg_number_of_ones[(unsigned char) vbits[byte]];

	if ((row & 7) != 0)
		rank += pg_number_of_ones[(unsigned char) vbits[endByte] &
								  (unsigned char) ((1 << (row & 7)) - 1)];
	return rank;
}

/*
 * pgcolumnar_build_val_offsets
 *		Byte offset of every present value in a decoded varying-length stream.
 *		One pass over the values, paid once per column per cached group, in place
 *		of a partial pass on every fetch. Fixed-length columns never call this:
 *		their k-th value is at k * attlen and needs no table.
 */
static uint32 *
pgcolumnar_build_val_offsets(Form_pg_attribute att, char *rawBuf,
							 const char *rawEnd, uint32 nvalues)
{
	uint32	   *offsets = (uint32 *) palloc(sizeof(uint32) * (nvalues + 1));
	char	   *cursor = rawBuf;
	uint32		k;

	for (k = 0; k < nvalues; k++)
	{
		offsets[k] = (uint32) (cursor - rawBuf);
		cursor += PgColumnarVarSizeAnyUnalignedBounded(cursor, rawEnd);

		/*
		 * A chunk holds as many values as chunk_group_row_limit allows, which is
		 * a user-settable GUC, so this pass is bounded only by that. Check on the
		 * same stride the decoders use, for the reason #128 and #146 record: a
		 * long loop with no check is a query that cannot be cancelled.
		 */
		if ((k & 0xFFFF) == 0)
			CHECK_FOR_INTERRUPTS();
	}
	offsets[nvalues] = (uint32) (cursor - rawBuf);
	return offsets;
}

/* drop one entry and everything it holds */
static void
pgcolumnar_fetch_entry_reset(PgColumnarFetchGroup *e)
{
	if (e->cx != NULL)
		MemoryContextDelete(e->cx);
	memset(e, 0, sizeof(*e));
}

/*
 * pgcolumnar_fetch_release_beyond_cap
 *		Drop the columns held past the cap, unless they are keep's (#2179).
 *		The next fetch into their group decodes them again, and holds them
 *		again for as long as fetches stay there. That is the
 *		cost the cache used to pay on every fetch, now paid once per visit to
 *		the group.
 */
static void
pgcolumnar_fetch_release_beyond_cap(PgColumnarFetchGroup *keep)
{
	PgColumnarFetchGroup *e = columnarFetchHolder;
	int			c;

	if (e == NULL || e == keep)
		return;
	for (c = 0; c < e->natts; c++)
	{
		if (!e->beyondCap[c])
			continue;
		MemoryContextDelete(e->colCx[c]);
		e->colCx[c] = NULL;
		e->rawBuf[c] = NULL;
		e->beyondCap[c] = false;
	}
}

/*
 * pgcolumnar_fetch_trim_total
 *		Drop the least recently used entries until all of them together fit
 *		under COLUMNAR_FETCH_CACHE_TOTAL_BYTES (#2611). keep is the entry in use,
 *		and is never dropped. Called when a column was decoded, which is the only
 *		time an entry grows by more than its bitmaps.
 */
static void
pgcolumnar_fetch_trim_total(PgColumnarFetchGroup *keep)
{
	int64		size[COLUMNAR_FETCH_CACHE_ENTRIES];
	int64		total = 0;
	int			live = 0;
	int			i;
	int			c;

	for (i = 0; i < COLUMNAR_FETCH_CACHE_ENTRIES; i++)
	{
		PgColumnarFetchGroup *e = &columnarFetchCache[i];

		size[i] = 0;
		if (e->cx == NULL)
			continue;
		live++;
		size[i] = (int64) MemoryContextMemAllocated(e->cx, true);
		if (e == columnarFetchHolder)
			for (c = 0; c < e->natts; c++)
				if (e->beyondCap[c])
					size[i] -= (int64) MemoryContextMemAllocated(e->colCx[c], true);
		total += size[i];
	}

	while (total > COLUMNAR_FETCH_CACHE_TOTAL_BYTES &&
		   live > COLUMNAR_FETCH_CACHE_MIN_ENTRIES)
	{
		int			oldest = -1;

		for (i = 0; i < COLUMNAR_FETCH_CACHE_ENTRIES; i++)
		{
			PgColumnarFetchGroup *e = &columnarFetchCache[i];

			if (e->cx == NULL || e == keep)
				continue;
			if (oldest < 0 || e->lastUsed < columnarFetchCache[oldest].lastUsed)
				oldest = i;
		}
		pgcolumnar_fetch_entry_reset(&columnarFetchCache[oldest]);
		total -= size[oldest];
		live--;
	}
}

/*
 * PgColumnarReleaseFetchCache
 *		Delete every cached group's memory and forget it: at an abort or a
 *		PREPARE. The end of a top-level statement
 *		and a commit keep what fits instead (PgColumnarKeepFetchCache).
 *
 *		Neither runs at the end of a nested statement. A function called per row runs its
 *		queries through SPI, each ending inside the outer statement. Deleting
 *		there would cost the outer statement its cache once per row, and
 *		nothing needs it: every value a fetch hands back is copied into the
 *		caller's context (PgColumnarDecodeValue), and a deferred slot holds a
 *		row number, not a pointer into a column. A nested statement leaves the
 *		cache to the outer one. Its entries stay valid across the nested
 *		statement's command ids (#2369); only PgColumnarFetchCacheInvalidate
 *		retires them before the top-level statement ends.
 */
void
PgColumnarReleaseFetchCache(void)
{
	int			i;

	for (i = 0; i < COLUMNAR_FETCH_CACHE_ENTRIES; i++)
		pgcolumnar_fetch_entry_reset(&columnarFetchCache[i]);
	columnarFetchHolder = NULL;
	columnarFetchLast = NULL;
	columnarFetchClock = 0;
	columnarFetchFmtOk = false;
}

/*
 * PgColumnarKeepFetchCache
 *		The end of a top-level statement, or a commit: keep what fits under
 *		pgcolumnar.fetch_cache_keep for the statements after it, and delete
 *		the rest (#2595).
 *
 *		A lookup by key decodes a whole column chunk for each column it needs.
 *		Before #2595 every statement ended by deleting them, so the next lookup
 *		of the same group decoded all of it again: 9.6 ms a statement for one
 *		row of a 400,000-row table, 0.4 ms with the chunks kept (jdatcmd).
 *
 *		Keeping an entry longer adds no new way for it to be wrong. A group's
 *		bytes never change once written, and the key is what tells groups
 *		apart. Across statements and transactions a key can come back with
 *		other bytes in two ways, and both are in it:
 *		  - storage ids start again when the extension is dropped and created
 *		    again, by any session. The table's file is in the key;
 *		  - a non-transactional TRUNCATE hands out the same group numbers in the
 *		    same storage and file. It advances the generation. Core takes that
 *		    path only for a table made, or given a new file, in the current
 *		    subtransaction, so no other backend can hold an entry for it.
 *		A column added with a default keeps the storage and the file; the
 *		column count checked on every hit (#2369) tells the entry apart.
 *		Rolled-back transactions and savepoints do not hand their storage ids
 *		or group numbers out again, so an entry for a rolled-back write is
 *		never matched again. An abort deletes every entry anyway
 *		(PgColumnarReleaseFetchCache). A subtransaction abort does not (#2595
 *		review): an outer scan that calls a function catching one error per
 *		row would lose its group once per row.
 *
 *		What it keeps: the columns held past the in-statement cap go first,
 *		as they did. Then the entries are taken most recently used first. Each
 *		keeps its own structure (validity bits, position indexes) if that fits,
 *		and then its decoded columns smallest first while they fit; a column
 *		that does not fit is released, as the cap releases one, and is decoded
 *		again on the next fetch that needs it. A group of 150,000 rows decodes
 *		an md5 text column to about 5 MB, so keeping by entry, as a first
 *		version did, kept nothing under the default and saved nothing; by
 *		column, the narrow columns a key lookup reads stay.
 */
void
PgColumnarKeepFetchCache(void)
{
	int64		budget = (int64) pgcolumnar_fetch_cache_keep * 1024;
	bool		done[COLUMNAR_FETCH_CACHE_ENTRIES] = {false};
	bool		kept[MaxHeapAttributeNumber];
	int			i;

	pgcolumnar_fetch_release_beyond_cap(NULL);
	columnarFetchHolder = NULL;
	columnarFetchFmtOk = false;

	for (;;)
	{
		PgColumnarFetchGroup *e = NULL;
		int			ei = -1;
		int64		base;

		/* the most recently used live entry not yet judged */
		for (i = 0; i < COLUMNAR_FETCH_CACHE_ENTRIES; i++)
		{
			PgColumnarFetchGroup *x = &columnarFetchCache[i];

			if (done[i] || x->cx == NULL)
				continue;
			if (e == NULL || x->lastUsed > e->lastUsed)
			{
				e = x;
				ei = i;
			}
		}
		if (e == NULL)
			break;
		done[ei] = true;

		/* the entry's own memory, without its columns' contexts */
		base = (int64) MemoryContextMemAllocated(e->cx, false);
		if (e->generation != columnarFetchGeneration || base > budget)
		{
			pgcolumnar_fetch_entry_reset(e);
			continue;
		}
		budget -= base;

		/* its decoded columns, smallest first, while they fit */
		memset(kept, 0, sizeof(bool) * e->natts);
		for (;;)
		{
			int			c;
			int			best = -1;
			int64		bestSize = 0;

			for (c = 0; c < e->natts; c++)
			{
				int64		size;

				if (e->colCx[c] == NULL || kept[c])
					continue;
				size = (int64) MemoryContextMemAllocated(e->colCx[c], true);
				if (best < 0 || size < bestSize)
				{
					best = c;
					bestSize = size;
				}
			}
			if (best < 0)
				break;
			if (bestSize <= budget)
			{
				budget -= bestSize;
				kept[best] = true;
				continue;
			}
			/* the smallest left does not fit, so none of the rest does */
			for (c = 0; c < e->natts; c++)
			{
				if (e->colCx[c] == NULL || kept[c])
					continue;
				MemoryContextDelete(e->colCx[c]);
				e->colCx[c] = NULL;
				e->rawBuf[c] = NULL;
			}
			break;
		}
	}
}

/*
 * PgColumnarFetchCacheInvalidate
 *		Retire every cached group, because a storage's row groups were wiped and
 *		its group numbers may be handed out again with different bytes (#2369).
 *		Lazy, as the command-id reset this replaced was: each entry is reset on
 *		the next lookup that passes it, so no live slot loses memory mid-fetch.
 */
void
PgColumnarFetchCacheInvalidate(void)
{
	columnarFetchGeneration++;
	columnarFetchFmtOk = false;
}

/* -------------------------------------------------------------------------
 * Row-group-list memo (#709).
 *
 * pgcolumnar_fetch_row used to read the ENTIRE row-group list out of the
 * catalog on every call -- twice per index-fetched row (a liveness settle and
 * the deferred decode, #157), so K fetched rows cost ~2K catalog index scans.
 * The memo keeps one list per (storage, command, snapshot CONTENT) and walks
 * it with a last-hit fast path, the shape delete_vector_find_row_group
 * already proved. No sorted array and no binary search: the catalog read is
 * the cost the memo removes, the residual walk over tens of groups is noise,
 * and a comparator would be code no test could turn red.
 *
 * What makes a HIT sound: within one (cid, snapshot content), the visible
 * row_group set can GAIN rows (a flush in this very command becomes visible
 * because PgColumnarCatalogSnapshot advances curcid) but can lose them only
 * through events this memo is explicitly reset on. Gains are covered by
 * refresh-on-miss: a rowNumber no memoized group covers triggers one fresh
 * catalog read under the fetch's own snapshot -- the exact read the old code
 * did every time -- so the post-refresh answer is the old answer. Losses:
 *
 *  - a SUBTRANSACTION ABORT flips the xmin verdict of a group flushed under
 *    the savepoint with NO change in snapshot content or cid, so the subxact
 *    callback resets the memo (the decoded-group cache survives the same
 *    event only because the per-fetch list read answered first -- the memo
 *    takes over that role and must reset);
 *  - a same-command RETIREMENT (compaction is callable mid-statement and
 *    does not CommandCounterIncrement unconditionally) deletes row_group
 *    rows a HIT would resurrect, so PgColumnarRetireGroup resets the memo;
 *  - a METADATA WIPE for the same storage id (the TRUNCATE table-AM path)
 *    deletes every group at once, so PgColumnarDeleteMetadata resets the
 *    memo too. Today that path also advances the command id before the
 *    next fetch, but the retirement reset's history says not to lean on a
 *    cid accident.
 *
 * Cross-transaction deletions cannot invalidate a HIT: they are invisible to
 * the same MVCC snapshot content by definition. The unique check's
 * SnapshotDirty never uses the memo: dirty visibility changes as other
 * transactions commit, and the unique path relies on seeing current state per
 * probe, and on the catalog read recording an in-progress writer in the
 * snapshot for it to wait on. SnapshotSelf, RI's snapshot, has a memo of its
 * own below (#2168).
 *
 * SnapshotAny has a slot here too, keyed by storage and command alone, with
 * no snapshot content (#2374). Core re-fetches by SnapshotAny a row it
 * already knows the fate of: an UPDATE fetches every old row that way
 * (ExecModifyTable), and so do DELETE ... RETURNING and a row trigger's OLD
 * and NEW.
 * Unmemoized, each of those fetches read the storage's whole row-group list,
 * so an UPDATE cost O(rows x row groups): 80,000 rows in 80 groups took 2.2 s
 * against 0.2 s for 20,000 rows in 20, while the DELETE of the same rows,
 * which re-fetches nothing, stayed linear. A HIT is sound for SnapshotAny
 * because what SnapshotAny sees changes less than what an MVCC snapshot sees,
 * not more:
 *
 *  - visibility plays no part, so a subtransaction abort, a commit elsewhere
 *    or a deletion of a row_group row changes nothing it reads;
 *  - a row_group row is never updated in place, only inserted and deleted, so
 *    a memoized copy is the row as long as the row exists;
 *  - row numbers are never handed out twice for one storage, short of a
 *    metadata wipe, which resets the memo, so a group inserted after the
 *    memo was built covers only row numbers no memoized group covers, and
 *    refresh-on-miss finds it exactly as the MVCC slot finds a gain;
 *  - a row_group row disappears only when pruned, which needs it dead to
 *    every snapshot, and a SnapshotAny re-fetch asks about a row the
 *    caller's own statement snapshot just returned, which holds it.
 *
 * The resets listed above apply to it as they do to the MVCC slots, which
 * keeps it no more permissive than they are. The command id stays in its key
 * for the same reason. Inside one statement it changes nothing, because the
 * executor-end reset already drops the slot before a later command could
 * meet it; it bounds a slot filled outside any executor to its command.
 *
 * The storage id in the key is what test/update_group_scaling.sh's partition
 * arm defends: every storage numbers its rows from 1, so a slot of another
 * partition covers the same row numbers with other groups.
 *
 * The snapshot key is compared by CONTENT (xmin, xmax, curcid, xip, subxip,
 * suboverflowed, takenDuringRecovery), never by pointer: equal content means
 * every catalog tuple gets the same MVCC verdict, and pointer reuse cannot
 * alias. Contexts hang off TopTransactionContext like the group cache's; the
 * xact-end reset only clears descriptors and leaves the contexts to die with
 * their parent (the callback runs before the transaction's memory teardown,
 * so they are still live there -- just already spoken for); mid-transaction
 * resets free the contexts themselves.
 * ------------------------------------------------------------------------- */

#define COLUMNAR_GROUP_MEMO_ENTRIES	4

typedef struct PgColumnarGroupMemo
{
	MemoryContext cx;			/* NULL = slot empty; child of TopTransactionContext */
	uint64		storageId;
	CommandId	cid;
	bool		anyRead;		/* read under SnapshotAny; snap is then NULL */
	Snapshot	snap;			/* content copy incl. xip/subxip, in cx */
	List	   *groups;			/* NativeRowGroupMetadata nodes, in cx */
	bool		complete;		/* groups is the whole list, not a few found by hint */
	uint64		listGeneration; /* columnarSelfMemoGeneration at the list's read (#2745) */
	NativeRowGroupMetadata *lastGroup;	/* last hit, into groups */
	MemoryContext dvcx;			/* child of cx: the cached delete_vector rows */
	bool		dvValid;
	uint64		dvGroup;		/* the group dvList belongs to */
	uint64		dvGeneration;	/* columnarSelfMemoGeneration when read */
	List	   *dvList;			/* DeleteVectorMetadata nodes, in dvcx */
	bool		dvNewestValid;	/* at SERIALIZABLE: dvNewest was found ... */
	PgColumnarMarksVersion dvNewest;	/* ... before dvUnseen was read (#2724) */
	PgColumnarUnseenMarks dvUnseen; /* in dvUnseenCx: whom to report for which row */
	MemoryContext dvUnseenCx;	/* child of dvcx, or NULL */
	uint64		lastUsed;
} PgColumnarGroupMemo;

static PgColumnarGroupMemo columnarGroupMemo[COLUMNAR_GROUP_MEMO_ENTRIES];
static uint64 columnarGroupMemoClock = 0;

/* moves when this backend changes row_group or delete_vector: see the SnapshotSelf memo */
static uint64 columnarSelfMemoGeneration = 0;

/*
 * PgColumnarGroupMemoReset
 *		Forget every memoized list. contextsLive=true (subxact abort, group
 *		retirement, executor end) deletes the memo contexts; false (the
 *		transaction-end and prepare callbacks) only clears the descriptors,
 *		leaving the still-live contexts to fall with TopTransactionContext
 *		moments later.
 */
void
PgColumnarGroupMemoReset(bool contextsLive)
{
	int			i;

	for (i = 0; i < COLUMNAR_GROUP_MEMO_ENTRIES; i++)
	{
		if (contextsLive && columnarGroupMemo[i].cx != NULL)
			MemoryContextDelete(columnarGroupMemo[i].cx);
		memset(&columnarGroupMemo[i], 0, sizeof(columnarGroupMemo[i]));
	}
	columnarGroupMemoClock = 0;
}

/* equal MVCC read verdict on every catalog tuple, by content */
static bool
pgcolumnar_snapshot_same_read(Snapshot a, Snapshot b)
{
	if (a->xmin != b->xmin || a->xmax != b->xmax || a->curcid != b->curcid)
		return false;
	if (a->takenDuringRecovery != b->takenDuringRecovery ||
		a->suboverflowed != b->suboverflowed)
		return false;
	if (a->xcnt != b->xcnt ||
		PgColumnarSnapshotSubxids(a) != PgColumnarSnapshotSubxids(b))
		return false;
	if (a->xcnt > 0 &&
		memcmp(a->xip, b->xip, a->xcnt * sizeof(TransactionId)) != 0)
		return false;
	if (PgColumnarSnapshotSubxids(a) > 0 &&
		memcmp(a->subxip, b->subxip,
			   PgColumnarSnapshotSubxids(a) * sizeof(TransactionId)) != 0)
		return false;
	return true;
}

/* copy the fields pgcolumnar_snapshot_same_read reads, into cx */
static Snapshot
pgcolumnar_snapshot_content_copy(Snapshot src, MemoryContext cx)
{
	Snapshot	copy = (Snapshot) MemoryContextAlloc(cx, sizeof(SnapshotData));

	*copy = *src;
	copy->xip = NULL;
	copy->subxip = NULL;
	copy->subxcnt = PgColumnarSnapshotSubxids(src);
	copy->regd_count = 0;
	copy->active_count = 0;
	copy->copied = true;
	if (src->xcnt > 0)
	{
		copy->xip = (TransactionId *)
			MemoryContextAlloc(cx, src->xcnt * sizeof(TransactionId));
		memcpy(copy->xip, src->xip, src->xcnt * sizeof(TransactionId));
	}
	if (copy->subxcnt > 0)
	{
		copy->subxip = (TransactionId *)
			MemoryContextAlloc(cx, copy->subxcnt * sizeof(TransactionId));
		memcpy(copy->subxip, src->subxip, copy->subxcnt * sizeof(TransactionId));
	}
	return copy;
}

/*
 * Add the one group holding rowNumber to a memo that has only a few, through the
 * row group hint. NULL: the caller must read the list (#2599).
 */
static NativeRowGroupMetadata *
pgcolumnar_group_memo_find(PgColumnarGroupMemo *m, uint64 rowNumber,
						   Snapshot metaSnapshot)
{
	MemoryContext oldcx;
	NativeRowGroupMetadata *rg;

	if (m->complete || !PgColumnarFindOneMoreGroup(list_length(m->groups)))
		return NULL;
	oldcx = MemoryContextSwitchTo(m->cx);
	rg = PgColumnarFindRowGroup(m->storageId, rowNumber, metaSnapshot);
	if (rg != NULL)
	{
		m->groups = PgColumnarRowGroupAdd(m->groups, rg);
		m->lastGroup = rg;
	}
	MemoryContextSwitchTo(oldcx);
	return rg;
}

/* set the slot's key and, with readList, read the list, into its (empty) context */
static void
pgcolumnar_group_memo_fill(PgColumnarGroupMemo *m, uint64 storageId,
						   CommandId cid, Snapshot metaSnapshot, bool readList)
{
	MemoryContext oldcx = MemoryContextSwitchTo(m->cx);

	m->storageId = storageId;
	m->cid = cid;
	m->anyRead = metaSnapshot->snapshot_type == SNAPSHOT_ANY;
	m->snap = m->anyRead ? NULL :
		pgcolumnar_snapshot_content_copy(metaSnapshot, m->cx);
	m->listGeneration = columnarSelfMemoGeneration;
	m->groups = readList ? PgColumnarReadRowGroupList(storageId, metaSnapshot) : NIL;
	m->complete = readList;
	m->lastGroup = NULL;
	m->dvcx = NULL;				/* went with the reset of cx */
	m->dvUnseenCx = NULL;
	memset(&m->dvUnseen, 0, sizeof(m->dvUnseen));
	m->dvValid = false;
	m->dvNewestValid = false;
	m->dvList = NIL;
	MemoryContextSwitchTo(oldcx);
}

/*
 * Does memo slot e answer for (storageId, cid, metaSnapshot)? metaSnapshot is
 * MVCC or SnapshotAny. A SnapshotAny slot answers only a SnapshotAny lookup,
 * whatever the slot's content, and an MVCC slot only an MVCC lookup with the
 * same read verdicts (#2374).
 */
static bool
pgcolumnar_group_memo_matches(PgColumnarGroupMemo *e, uint64 storageId,
							  CommandId cid, Snapshot metaSnapshot)
{
	if (e->cx == NULL || e->storageId != storageId || e->cid != cid)
		return false;
	if (metaSnapshot->snapshot_type == SNAPSHOT_ANY)
		return e->anyRead;
	return !e->anyRead && pgcolumnar_snapshot_same_read(e->snap, metaSnapshot);
}

/* the group in `groups` covering rowNumber, or NULL; *last is the fast path */
static NativeRowGroupMetadata *
pgcolumnar_groups_walk(List *groups, NativeRowGroupMetadata **last,
					   uint64 rowNumber)
{
	NativeRowGroupMetadata *g;

	if (*last != NULL &&
		rowNumber >= (*last)->firstRowNumber &&
		rowNumber < (*last)->firstRowNumber + (*last)->rowCount)
		return *last;

	g = PgColumnarRowGroupAmong(groups, rowNumber);
	if (g != NULL)
		*last = g;
	return g;
}

/* the covering group in this memo, or NULL */
static NativeRowGroupMetadata *
pgcolumnar_group_memo_walk(PgColumnarGroupMemo *m, uint64 rowNumber)
{
	return pgcolumnar_groups_walk(m->groups, &m->lastGroup, rowNumber);
}

/* -------------------------------------------------------------------------
 * SnapshotSelf liveness memo (#2168).
 *
 * RI_FKey_check asks pgcolumnar_tuple_satisfies_snapshot about every row it
 * checks, under SnapshotSelf, and since #2131 that is a real liveness lookup.
 * SnapshotSelf is not MVCC, so the memo above never served it: each check read
 * the storage's whole row-group list (O(row groups) catalog tuples) and the
 * row's delete_vector rows. 20000 FK-checked rows into a table of 2002 groups
 * read 40 million row_group tuples.
 *
 * This memo keeps, per storage, the row-group list read under SnapshotSelf and
 * the delete_vector rows of the last group asked about. Its key is the storage
 * and a GENERATION, not the command id or a snapshot:
 *
 *  - SnapshotSelf sees every write this transaction made, in every command,
 *    the current one included. Its answer does not depend on curcid, so the
 *    command id is no part of the question. It would also be useless as a key:
 *    RI's own SELECT ... FOR KEY SHARE uses its command, so the next check runs
 *    under a new command id, and a cid-keyed memo was rebuilt for every row.
 *    For the same reason the memo is not dropped at executor end, as the MVCC
 *    memo is: RI's query ends an executor between two checks.
 *
 *  - The generation moves on every change THIS BACKEND makes that SnapshotSelf
 *    would see in these two catalogs: open_columnar_table bumps it whenever it
 *    opens row_group or delete_vector for writing. That covers a flushed row
 *    group, a flushed delete mark, a retired group, and a storage's metadata
 *    wipe, in this command or any later one. A subtransaction abort bumps it
 *    too, because the rows the subtransaction wrote stop being visible to
 *    SnapshotSelf with no write at all. A mark still buffered is not in the
 *    catalog, and fetch_row asks the delete buffer for it on every call.
 *
 * What the generation does not see is another transaction committing while
 * this one runs, which SnapshotSelf would see. That cannot change the answer
 * for a row this transaction wrote and still holds: no other transaction can
 * flush a group over row numbers this one reserved, nor mark or retire rows it
 * cannot see. RI_FKey_check, the one SnapshotSelf caller in core, asks only
 * about the row version its own transaction just wrote. For another
 * transaction's row the memo can answer from the list it read earlier in this
 * transaction; before #2131 that answer was "yes" without looking.
 *
 * Contexts hang off TopTransactionContext, like the MVCC memo's. The
 * transaction-end callbacks clear the descriptors only.
 * ------------------------------------------------------------------------- */

#define COLUMNAR_SELF_MEMO_ENTRIES	4

typedef struct PgColumnarSelfMemo
{
	MemoryContext cx;			/* NULL = slot empty; child of TopTransactionContext */
	uint64		storageId;
	uint64		generation;		/* columnarSelfMemoGeneration when filled */
	List	   *groups;			/* NativeRowGroupMetadata nodes, in cx */
	NativeRowGroupMetadata *lastGroup;	/* last hit, into groups */
	MemoryContext dvcx;			/* child of cx: the cached delete_vector rows */
	bool		dvValid;
	uint64		dvGroup;		/* the group dvList belongs to */
	List	   *dvList;			/* DeleteVectorMetadata nodes, in dvcx */
	uint64		lastUsed;
} PgColumnarSelfMemo;

static PgColumnarSelfMemo columnarSelfMemo[COLUMNAR_SELF_MEMO_ENTRIES];
static uint64 columnarSelfMemoClock = 0;

/*
 * PgColumnarSelfMemoInvalidate
 *		Something SnapshotSelf sees in row_group or delete_vector changed in
 *		this backend. Every memoized answer is stale.
 */
void
PgColumnarSelfMemoInvalidate(void)
{
	columnarSelfMemoGeneration++;
}

/*
 * The planner gives up a lookup after 100 changes of heap page
 * (VISITED_PAGES_LIMIT), so one lookup meets fewer groups than this.
 */
#define COLUMNAR_ENDPOINT_MARKS 128

/*
 * One storage's row groups, and the marks of those met, under a non-vacuumable
 * snapshot (#2622). The planner takes such a snapshot to look up an indexed
 * column's real minimum or maximum (get_actual_variable_range), and steps over
 * the dead rows at that end one at a time. Each asked the catalog for the group
 * list and the marks again, and got every version of the marks that this
 * transaction had made. The marks are kept as one bitmap, with every version's
 * bits.
 *
 * Kept for one statement, and for as long as this backend changes no group and no
 * mark. Another transaction's commit in between is not seen. Only an
 * estimate depends on the answer.
 */
static struct
{
	MemoryContext cx;			/* NULL = empty; child of TopTransactionContext */
	uint64		storageId;
	uint64		generation;		/* columnarSelfMemoGeneration when filled */
	TimestampTz statement;		/* the statement it was filled in */
	struct GlobalVisState *vistest; /* the snapshot's horizon */
	List	   *groups;			/* NativeRowGroupMetadata nodes, in cx */
	NativeRowGroupMetadata *lastGroup;	/* last hit, into groups */
	struct
	{
		MemoryContext cx;		/* child of the memo's cx: list */
		bool		valid;
		uint64		group;		/* the group list belongs to */
		List	   *list;		/* at most one DeleteVectorMetadata */
	}			marks[COLUMNAR_ENDPOINT_MARKS];
	int			nextMarks;		/* the slot to replace next */
}			columnarEndpointMemo;

/*
 * PgColumnarSelfMemoReset
 *		Forget every slot. contextsLive as for PgColumnarGroupMemoReset.
 */
void
PgColumnarSelfMemoReset(bool contextsLive)
{
	int			i;

	for (i = 0; i < COLUMNAR_SELF_MEMO_ENTRIES; i++)
	{
		if (contextsLive && columnarSelfMemo[i].cx != NULL)
			MemoryContextDelete(columnarSelfMemo[i].cx);
		memset(&columnarSelfMemo[i], 0, sizeof(columnarSelfMemo[i]));
	}
	columnarSelfMemoClock = 0;
	if (contextsLive && columnarEndpointMemo.cx != NULL)
		MemoryContextDelete(columnarEndpointMemo.cx);
	memset(&columnarEndpointMemo, 0, sizeof(columnarEndpointMemo));
}

/* the storage's slot, filled at the current generation */
static PgColumnarSelfMemo *
pgcolumnar_self_memo(uint64 storageId)
{
	PgColumnarSelfMemo *m = NULL;
	MemoryContext oldcx;
	uint64		generation = columnarSelfMemoGeneration;
	int			i;

	for (i = 0; i < COLUMNAR_SELF_MEMO_ENTRIES; i++)
		if (columnarSelfMemo[i].cx != NULL &&
			columnarSelfMemo[i].storageId == storageId)
		{
			m = &columnarSelfMemo[i];
			break;
		}

	if (m != NULL && m->generation == generation)
	{
		m->lastUsed = ++columnarSelfMemoClock;
		return m;
	}

	/* stale or absent: refill this storage's slot, an empty one, or the LRU */
	if (m == NULL)
	{
		uint64		oldest = UINT64_MAX;

		for (i = 0; i < COLUMNAR_SELF_MEMO_ENTRIES; i++)
		{
			if (columnarSelfMemo[i].cx == NULL)
			{
				m = &columnarSelfMemo[i];
				break;
			}
			if (columnarSelfMemo[i].lastUsed < oldest)
			{
				oldest = columnarSelfMemo[i].lastUsed;
				m = &columnarSelfMemo[i];
			}
		}
	}
	if (m->cx != NULL)
		MemoryContextDelete(m->cx);
	memset(m, 0, sizeof(*m));
	m->cx = AllocSetContextCreate(TopTransactionContext,
								  "columnar self-liveness memo",
								  ALLOCSET_DEFAULT_SIZES);
	m->dvcx = AllocSetContextCreate(m->cx, "columnar self-liveness marks",
									ALLOCSET_SMALL_SIZES);
	m->storageId = storageId;
	m->generation = generation;
	m->lastUsed = ++columnarSelfMemoClock;

	/*
	 * A read that fails here leaves the slot half filled, but the error aborts
	 * the transaction or the subtransaction, and both forget the slot.
	 */
	oldcx = MemoryContextSwitchTo(m->cx);
	m->groups = PgColumnarReadRowGroupList(storageId, SnapshotSelf);
	MemoryContextSwitchTo(oldcx);
	return m;
}

/*
 * pgcolumnar_self_memo_marks
 *		The delete_vector rows of one group under SnapshotSelf, from the memo.
 *		Called by fetch_row just after pgcolumnar_lookup_row_group found the
 *		group in the same slot; nothing between the two writes a catalog, so
 *		the slot is not refilled and the group pointer stays valid.
 */
static List *
pgcolumnar_self_memo_marks(uint64 storageId, uint64 groupNumber)
{
	PgColumnarSelfMemo *m = pgcolumnar_self_memo(storageId);

	if (!m->dvValid || m->dvGroup != groupNumber)
	{
		MemoryContext oldcx;

		MemoryContextReset(m->dvcx);
		m->dvValid = false;
		m->dvList = NIL;
		oldcx = MemoryContextSwitchTo(m->dvcx);
		m->dvList = PgColumnarReadDeleteVectorList(storageId, groupNumber,
												   SnapshotSelf);
		MemoryContextSwitchTo(oldcx);
		m->dvGroup = groupNumber;
		m->dvValid = true;
	}
	return m->dvList;
}

/*
 * pgcolumnar_endpoint_memo_fill
 *		Make columnarEndpointMemo answer for storageId under snapshot, a
 *		non-vacuumable one. Keeps it when nothing it depends on has changed.
 */
static void
pgcolumnar_endpoint_memo_fill(uint64 storageId, Snapshot snapshot)
{
	TimestampTz statement = GetCurrentStatementStartTimestamp();
	MemoryContext oldcx;

	if (columnarEndpointMemo.cx != NULL &&
		columnarEndpointMemo.storageId == storageId &&
		columnarEndpointMemo.generation == columnarSelfMemoGeneration &&
		columnarEndpointMemo.statement == statement &&
		columnarEndpointMemo.vistest == snapshot->vistest)
		return;

	if (columnarEndpointMemo.cx != NULL)
		MemoryContextDelete(columnarEndpointMemo.cx);
	memset(&columnarEndpointMemo, 0, sizeof(columnarEndpointMemo));
	columnarEndpointMemo.cx = AllocSetContextCreate(TopTransactionContext,
													"columnar endpoint memo",
													ALLOCSET_DEFAULT_SIZES);
	oldcx = MemoryContextSwitchTo(columnarEndpointMemo.cx);
	columnarEndpointMemo.groups = PgColumnarReadRowGroupList(storageId, snapshot);
	MemoryContextSwitchTo(oldcx);
	/* the key last: a read that fails must not leave a memo that looks filled */
	columnarEndpointMemo.storageId = storageId;
	columnarEndpointMemo.generation = columnarSelfMemoGeneration;
	columnarEndpointMemo.vistest = snapshot->vistest;
	columnarEndpointMemo.statement = statement;
}

/*
 * pgcolumnar_endpoint_memo_marks
 *		One group's marks under snapshot, a non-vacuumable one: every version's
 *		bits in one bitmap, which is what pgcolumnar_row_visible makes of the
 *		versions one by one.
 */
static List *
pgcolumnar_endpoint_memo_marks(uint64 storageId, uint64 groupNumber,
							   Snapshot snapshot)
{
	List	   *versions;
	ListCell   *lc;
	uint32		len = 0;
	int			slot;

	pgcolumnar_endpoint_memo_fill(storageId, snapshot);
	for (slot = 0; slot < COLUMNAR_ENDPOINT_MARKS; slot++)
		if (columnarEndpointMemo.marks[slot].valid &&
			columnarEndpointMemo.marks[slot].group == groupNumber)
			return columnarEndpointMemo.marks[slot].list;

	slot = columnarEndpointMemo.nextMarks;
	columnarEndpointMemo.nextMarks = (slot + 1) % COLUMNAR_ENDPOINT_MARKS;
	columnarEndpointMemo.marks[slot].valid = false;
	columnarEndpointMemo.marks[slot].list = NIL;
	if (columnarEndpointMemo.marks[slot].cx == NULL)
		columnarEndpointMemo.marks[slot].cx =
			AllocSetContextCreate(columnarEndpointMemo.cx,
								  "columnar endpoint marks",
								  ALLOCSET_SMALL_SIZES);
	else
		MemoryContextReset(columnarEndpointMemo.marks[slot].cx);

	/* in the caller's scratch context: there can be many versions */
	versions = PgColumnarReadDeleteVectorList(storageId, groupNumber, snapshot);
	foreach(lc, versions)
		len = Max(len, (uint32) ((DeleteVectorMetadata *) lfirst(lc))->bitmapLen);
	if (len > 0)
	{
		MemoryContext oldcx = MemoryContextSwitchTo(columnarEndpointMemo.marks[slot].cx);
		DeleteVectorMetadata *all = palloc0(sizeof(DeleteVectorMetadata));

		all->groupNumber = groupNumber;
		all->bitmap = palloc0(len);
		all->bitmapLen = len;
		foreach(lc, versions)
		{
			DeleteVectorMetadata *v = (DeleteVectorMetadata *) lfirst(lc);
			uint32		i;

			for (i = 0; i < (uint32) v->bitmapLen; i++)
				all->bitmap[i] |= v->bitmap[i];
		}
		columnarEndpointMemo.marks[slot].list = list_make1(all);
		MemoryContextSwitchTo(oldcx);
	}
	columnarEndpointMemo.marks[slot].group = groupNumber;
	columnarEndpointMemo.marks[slot].valid = true;
	return columnarEndpointMemo.marks[slot].list;
}

/*
 * pgcolumnar_lookup_row_group
 *		The row group covering rowNumber under metaSnapshot, memoized for MVCC
 *		snapshots and SnapshotAny (#2374), or NULL. The uncached read
 *		allocates in the CALLER's current context (the fetch's scratch),
 *		exactly as the old inline read did.
 */
static NativeRowGroupMetadata *
pgcolumnar_lookup_row_group(uint64 storageId, Snapshot metaSnapshot,
							uint64 rowNumber)
{
	CommandId	cid;
	PgColumnarGroupMemo *m = NULL;
	NativeRowGroupMetadata *rg;
	int			i;

	/*
	 * SNAPSHOT_MVCC exactly, not IsMVCCSnapshot: that macro also admits
	 * SNAPSHOT_HISTORIC_MVCC, whose xip array carries the INVERTED meaning
	 * (committed xids), so a content-equal compare would equate snapshots
	 * with opposite verdicts. No current caller reaches this with a historic
	 * snapshot; excluding it costs that caller the memo, never correctness.
	 */
	/* SnapshotSelf: the generation-keyed memo above (#2168) */
	if (metaSnapshot != NULL && metaSnapshot->snapshot_type == SNAPSHOT_SELF)
	{
		PgColumnarSelfMemo *s = pgcolumnar_self_memo(storageId);

		return pgcolumnar_groups_walk(s->groups, &s->lastGroup, rowNumber);
	}

	/* the planner's lookup of an index's end (#2622) */
	if (metaSnapshot != NULL &&
		metaSnapshot->snapshot_type == SNAPSHOT_NON_VACUUMABLE)
	{
		pgcolumnar_endpoint_memo_fill(storageId, metaSnapshot);
		return pgcolumnar_groups_walk(columnarEndpointMemo.groups,
									  &columnarEndpointMemo.lastGroup, rowNumber);
	}

	/* MVCC and SnapshotAny are memoized; SnapshotAny since #2374 */
	if (metaSnapshot == NULL ||
		(metaSnapshot->snapshot_type != SNAPSHOT_MVCC &&
		 metaSnapshot->snapshot_type != SNAPSHOT_ANY))
	{
		List	   *rgList;
		ListCell   *lc;
		NativeRowGroupMetadata *found = NULL;
		bool		dirty = metaSnapshot != NULL &&
			metaSnapshot->snapshot_type == SNAPSHOT_DIRTY;

		/*
		 * The unique check asks this once for every old version of a key that its
		 * index still holds, so it uses the hint rather than the whole list.
		 */
		if (dirty)
		{
			found = PgColumnarFindRowGroup(storageId, rowNumber, metaSnapshot);
			if (found != NULL)
				return found;
		}

		rgList = PgColumnarReadRowGroupList(storageId, metaSnapshot);
		foreach(lc, rgList)
		{
			NativeRowGroupMetadata *g = (NativeRowGroupMetadata *) lfirst(lc);

			if (rowNumber < g->firstRowNumber ||
				rowNumber >= g->firstRowNumber + g->rowCount)
				continue;
			if (!dirty)
				return g;

			/*
			 * Under a dirty snapshot the covering group carries the row's own
			 * inserter and deleter (#2390), so it must be the only one. A dirty
			 * read returns two versions of a tuple only along a HOT chain, and
			 * row_group tuples are only ever inserted and deleted, never updated:
			 * a rewrite writes its copies as new groups with new row numbers. A
			 * future writer that updates one in place, or that gives two groups
			 * overlapping row numbers, would report one version's writers and
			 * drop the other's, so it stops here instead (#2391 review).
			 */
			if (found != NULL)
				elog(ERROR, "row " UINT64_FORMAT " of storage " UINT64_FORMAT
					 " is covered by row groups " UINT64_FORMAT " and " UINT64_FORMAT
					 " under a dirty snapshot",
					 rowNumber, storageId, found->groupNumber, g->groupNumber);
			found = g;
		}
		return found;
	}

	cid = GetCurrentCommandId(false);
	for (i = 0; i < COLUMNAR_GROUP_MEMO_ENTRIES; i++)
	{
		PgColumnarGroupMemo *e = &columnarGroupMemo[i];

		if (pgcolumnar_group_memo_matches(e, storageId, cid, metaSnapshot))
		{
			m = e;
			break;
		}
	}

	if (m != NULL)
	{
		m->lastUsed = ++columnarGroupMemoClock;
		rg = pgcolumnar_group_memo_walk(m, rowNumber);
		if (rg == NULL)
			rg = pgcolumnar_group_memo_find(m, rowNumber, metaSnapshot);
		if (rg != NULL)
			return rg;

		/*
		 * A row that is still in this transaction's write buffer has no row group.
		 * An AFTER ROW trigger fetches each new row while it is there, and the
		 * caller then asks the buffer (#2675).
		 */
		if (PgColumnarStorageRowIsBuffered(storageId, rowNumber))
			return NULL;

		/*
		 * Refresh once: the row may be in a group flushed after this memo was
		 * built, in this very command. The re-read is the exact read the
		 * unmemoized path performs, under the same snapshot the key was
		 * computed from.
		 *
		 * Not when the memo holds the whole list and this backend wrote no row
		 * group and no mark since: the same read would find the same groups. An
		 * index has an entry in a group that the snapshot does not see for every
		 * row that an online rewrite moved since, and each read the list (#2745).
		 * SnapshotAny sees a group that another transaction adds, so it reads.
		 */
		if (m->complete && !m->anyRead &&
			m->listGeneration == columnarSelfMemoGeneration)
			return NULL;
		MemoryContextReset(m->cx);
		pgcolumnar_group_memo_fill(m, storageId, cid, metaSnapshot, true);
		return pgcolumnar_group_memo_walk(m, rowNumber);
	}

	/* no slot: reuse an empty one or evict the least recently used */
	for (i = 0; i < COLUMNAR_GROUP_MEMO_ENTRIES; i++)
		if (columnarGroupMemo[i].cx == NULL)
		{
			m = &columnarGroupMemo[i];
			break;
		}
	if (m == NULL)
	{
		uint64		oldest = UINT64_MAX;

		for (i = 0; i < COLUMNAR_GROUP_MEMO_ENTRIES; i++)
			if (columnarGroupMemo[i].lastUsed < oldest)
			{
				oldest = columnarGroupMemo[i].lastUsed;
				m = &columnarGroupMemo[i];
			}
		MemoryContextDelete(m->cx);
		memset(m, 0, sizeof(*m));
	}
	m->cx = AllocSetContextCreate(TopTransactionContext,
								  "columnar group memo",
								  ALLOCSET_DEFAULT_SIZES);
	m->lastUsed = ++columnarGroupMemoClock;
	pgcolumnar_group_memo_fill(m, storageId, cid, metaSnapshot, false);
	rg = pgcolumnar_group_memo_find(m, rowNumber, metaSnapshot);
	if (rg != NULL)
		return rg;
	if (PgColumnarStorageRowIsBuffered(storageId, rowNumber))
		return NULL;			/* as above */
	MemoryContextReset(m->cx);
	pgcolumnar_group_memo_fill(m, storageId, cid, metaSnapshot, true);
	/* a fresh build IS the unmemoized read; no second attempt needed */
	return pgcolumnar_group_memo_walk(m, rowNumber);
}

/* read again who marked which row of the slot's group after metaSnapshot */
static void
pgcolumnar_group_memo_unseen(PgColumnarGroupMemo *m, Snapshot metaSnapshot)
{
	MemoryContext oldcx;

	memset(&m->dvUnseen, 0, sizeof(m->dvUnseen));
	if (m->dvUnseenCx == NULL)
		m->dvUnseenCx = AllocSetContextCreate(m->dvcx, "columnar group memo writers",
											  ALLOCSET_SMALL_SIZES);
	else
		MemoryContextReset(m->dvUnseenCx);
	oldcx = MemoryContextSwitchTo(m->dvUnseenCx);
	PgColumnarMarksUnseen(m->storageId, m->dvGroup, metaSnapshot, &m->dvUnseen);
	MemoryContextSwitchTo(oldcx);
}

/*
 * pgcolumnar_group_memo_marks
 *		The delete_vector rows of group groupNumber under an MVCC metaSnapshot,
 *		from the memo slot its row group came from. An index scan asks for them
 *		twice a row, once for the row's liveness and once for its values, and
 *		each time was a catalog read: 80 percent of a fetch's time.
 *
 *		The slot's key is the snapshot's content, so another transaction's marks
 *		cannot change the answer. This transaction's own can, inside one command,
 *		because metaSnapshot sees them: every write to delete_vector, and every
 *		subtransaction abort, moves columnarSelfMemoGeneration, and the marks are
 *		read again. Without that, a function called per row of a DELETE finds a
 *		row that DELETE already removed: the function's first lookup keeps the
 *		marks, and its next one has the same key (OffgridwithJD, review of
 *		#2606). A mark still in its buffer is not here;
 *		pgcolumnar_row_visible asks the buffer for it on every call.
 *
 *		Only the last group's marks are kept, as the SnapshotSelf memo does.
 *
 *		At SERIALIZABLE it reports to SSI who marked row rowInGrp after the
 *		snapshot, and nobody who marked other rows alone (#2724). With
 *		PGCOLUMNAR_EVERY_ROW it reports who marked any row.
 */
static List *
pgcolumnar_group_memo_marks(uint64 storageId, uint64 groupNumber,
							Snapshot metaSnapshot, Relation rel, uint64 rowInGrp)
{
	CommandId	cid = GetCurrentCommandId(false);
	PgColumnarGroupMemo *m = NULL;
	MemoryContext oldcx;
	int			i;

	if (metaSnapshot != NULL && metaSnapshot->snapshot_type == SNAPSHOT_MVCC)
		for (i = 0; i < COLUMNAR_GROUP_MEMO_ENTRIES && m == NULL; i++)
			if (pgcolumnar_group_memo_matches(&columnarGroupMemo[i], storageId,
											  cid, metaSnapshot))
				m = &columnarGroupMemo[i];
	if (m == NULL)
		return PgColumnarReadDeleteVectorList(storageId, groupNumber, metaSnapshot);

	if (m->dvValid && m->dvGroup == groupNumber &&
		m->dvGeneration == columnarSelfMemoGeneration)
	{
		/*
		 * At SERIALIZABLE the kept marks are still the answer, but they are older
		 * than the lock on this row. A transaction that marked the row in between
		 * found no lock. So look again who marked which row, unless nobody has
		 * written marks since (#2724). Look for the newest version first: a writer
		 * after that is seen by the next fetch.
		 */
		if (IsolationIsSerializable())
		{
			if (!(m->dvNewestValid && PgColumnarMarksUnchanged(&m->dvNewest)))
			{
				bool		any;

				m->dvNewestValid = PgColumnarMarksNewest(storageId, groupNumber,
														 &m->dvNewest, &any);
				if (any)
					pgcolumnar_group_memo_unseen(m, metaSnapshot);
			}
			PgColumnarReportUnseenMark(rel, &m->dvUnseen, rowInGrp, metaSnapshot);
		}
		return m->dvList;
	}

	m->dvValid = false;
	m->dvNewestValid = false;
	m->dvList = NIL;
	if (m->dvcx == NULL)
		m->dvcx = AllocSetContextCreate(m->cx, "columnar group memo marks",
										ALLOCSET_SMALL_SIZES);
	else
		MemoryContextReset(m->dvcx);
	m->dvUnseenCx = NULL;		/* went with the reset of dvcx */
	memset(&m->dvUnseen, 0, sizeof(m->dvUnseen));
	m->dvGeneration = columnarSelfMemoGeneration;
	oldcx = MemoryContextSwitchTo(m->dvcx);
	m->dvList = IsolationIsSerializable() ?
		PgColumnarReadDeleteVectorListQuiet(storageId, groupNumber, metaSnapshot) :
		PgColumnarReadDeleteVectorList(storageId, groupNumber, metaSnapshot);
	MemoryContextSwitchTo(oldcx);
	m->dvGroup = groupNumber;
	if (IsolationIsSerializable())
	{
		pgcolumnar_group_memo_unseen(m, metaSnapshot);
		PgColumnarReportUnseenMark(rel, &m->dvUnseen, rowInGrp, metaSnapshot);
	}
	m->dvValid = true;
	return m->dvList;
}

/*
 * pgcolumnar_next_group_start
 *		After pgcolumnar_lookup_row_group found no group for rowNumber: the first
 *		row number above it that a group in the same memo starts at, or
 *		UINT64_MAX when none does (#2108). The lookup refreshed the memo on its
 *		miss, so this reads the list it just read. A bitmap scan's lossy block
 *		past the last row, or over the row numbers an aborted transaction left
 *		unused, then costs one refresh rather than one per row. Without an MVCC
 *		memo for the key, rowNumber + 1: no row is skipped.
 */
static uint64
pgcolumnar_next_group_start(uint64 storageId, Snapshot metaSnapshot,
							uint64 rowNumber)
{
	CommandId	cid;
	int			i;

	if (metaSnapshot == NULL || metaSnapshot->snapshot_type != SNAPSHOT_MVCC)
		return rowNumber + 1;

	cid = GetCurrentCommandId(false);
	for (i = 0; i < COLUMNAR_GROUP_MEMO_ENTRIES; i++)
	{
		PgColumnarGroupMemo *e = &columnarGroupMemo[i];

		if (e->complete &&
			pgcolumnar_group_memo_matches(e, storageId, cid, metaSnapshot))
		{
			uint64		next = UINT64_MAX;
			ListCell   *lc;

			foreach(lc, e->groups)
			{
				NativeRowGroupMetadata *g = (NativeRowGroupMetadata *) lfirst(lc);

				if (g->firstRowNumber > rowNumber && g->firstRowNumber < next)
					next = g->firstRowNumber;
			}
			return next;
		}
	}
	return rowNumber + 1;
}

/*
 * PgColumnarLookupRowGroup
 *		The row group covering rowNumber under metaSnapshot, or NULL, through the
 *		same memo the fetch path uses. For the update path's single-row conflict
 *		check (#1421), which needs one group, not the whole list.
 */
NativeRowGroupMetadata *
PgColumnarLookupRowGroup(uint64 storageId, Snapshot metaSnapshot, uint64 rowNumber)
{
	return pgcolumnar_lookup_row_group(storageId, metaSnapshot, rowNumber);
}

/*
 * Find the entry for this group in this top-level statement, or prepare an
 * empty one.
 *
 * Always returns a usable slot, never NULL. A hit returns the live entry and
 * sets *hit; a miss returns a reset entry with a fresh context for the caller
 * to fill. Every caller dereferences the result unconditionally, so returning
 * NULL here to mean "do not cache this one" would fault rather than fall back:
 * expressing such a policy needs a scratch-context path in the callers first.
 * The Asserts at the call sites hold this to be true.
 */
static PgColumnarFetchGroup *
pgcolumnar_fetch_group_slot(Relation rel, uint64 storageId, uint64 groupNumber,
							bool *hit)
{
	PgColumnarFetchGroup *victim = NULL;
	int			i;

	*hit = false;

	/* most fetches stay in the group of the one before (#2611) */
	if (columnarFetchLast != NULL && columnarFetchLast->cx != NULL &&
		columnarFetchLast->generation == columnarFetchGeneration &&
		columnarFetchLast->storageId == storageId &&
		columnarFetchLast->groupNumber == groupNumber &&
		COLUMNAR_LOCATOR_EQUALS(columnarFetchLast->locator,
								COLUMNAR_REL_LOCATOR(rel)))
	{
		columnarFetchLast->lastUsed = ++columnarFetchClock;
		*hit = true;
		pgcolumnar_fetch_release_beyond_cap(columnarFetchLast);
		return columnarFetchLast;
	}

	for (i = 0; i < COLUMNAR_FETCH_CACHE_ENTRIES; i++)
	{
		PgColumnarFetchGroup *e = &columnarFetchCache[i];

		if (e->cx == NULL)
		{
			if (victim == NULL)
				victim = e;
			continue;
		}
		/* an entry from before a metadata wipe can never be used again */
		if (e->generation != columnarFetchGeneration)
		{
			pgcolumnar_fetch_entry_reset(e);
			if (victim == NULL)
				victim = e;
			continue;
		}
		/*
		 * The file is in the key because storage ids start again when the
		 * extension is dropped and created again (#2595): the first table
		 * after it gets the first storage id, group numbers and shape of the
		 * dropped one. It has a new file.
		 */
		if (e->storageId == storageId && e->groupNumber == groupNumber &&
			COLUMNAR_LOCATOR_EQUALS(e->locator, COLUMNAR_REL_LOCATOR(rel)))
		{
			e->lastUsed = ++columnarFetchClock;
			*hit = true;
			victim = e;
			break;
		}
	}

	/*
	 * Whatever this fetch is for, another group's columns past the cap go now
	 * (#2179). Every fetch passes here before it decodes anything, so the two
	 * are never in memory at once.
	 */
	if (*hit)
	{
		columnarFetchLast = victim;
		pgcolumnar_fetch_release_beyond_cap(victim);
		return victim;
	}

	if (victim == NULL)
	{
		/* every slot is live: take the least recently used */
		uint64		oldest = UINT64_MAX;

		for (i = 0; i < COLUMNAR_FETCH_CACHE_ENTRIES; i++)
			if (columnarFetchCache[i].lastUsed < oldest)
			{
				oldest = columnarFetchCache[i].lastUsed;
				victim = &columnarFetchCache[i];
			}
		pgcolumnar_fetch_entry_reset(victim);
	}

	/*
	 * Not under TopTransactionContext: an entry may outlive the transaction
	 * (#2595). Every end that does not keep it deletes it here or in
	 * PgColumnarReleaseFetchCache.
	 */
	victim->cx = AllocSetContextCreate(TopMemoryContext,
									   "columnar fetch group",
									   ALLOCSET_DEFAULT_SIZES);
	victim->locator = COLUMNAR_REL_LOCATOR(rel);
	victim->storageId = storageId;
	victim->groupNumber = groupNumber;
	victim->generation = columnarFetchGeneration;
	victim->lastUsed = ++columnarFetchClock;
	columnarFetchLast = victim;
	pgcolumnar_fetch_release_beyond_cap(victim);
	return victim;
}


/*
 * pgcolumnar_fetch_coalesce_read
 *		Read unread projected chunks the way the scan path does: sort ranges
 *		and merge those that touch, so adjacent columns cost one
 *		PgColumnarReadLogicalData rather than one per column.
 *
 *		Validity bitmaps land on the fetch-cache entry. Value streams stay in
 *		CurrentMemoryContext (the per-fetch tmp context) for the decode loop
 *		to copy from. A column nobody projected is never read.
 *
 *		validityBytes arrives non-negative: the caller refuses a row count whose
 *		bitmap would exceed MaxAllocSize, which is also what stops the int it is
 *		cast to from overflowing.
 */
static void
pgcolumnar_fetch_coalesce_read(Relation rel, PgColumnarFetchGroup *entry,
							   int natts, int validityBytes,
							   bool allColumns, Bitmapset *needed,
							   char **valueStream, uint32 *valueLen)
{
	PgColumnarByteRange *ranges;
	int			n = 0;
	int			c;
	int			i;

	ranges = (PgColumnarByteRange *) palloc(sizeof(PgColumnarByteRange) * natts);

	for (c = 0; c < natts; c++)
	{
		NativeColumnChunkMetadata *cc = entry->ccForCol[c];
		int			cvb;			/* #1130: this chunk's validity bytes */

		if (!allColumns && !bms_is_member(c, needed))
			continue;
		if (cc == NULL || cc->pageLength == 0)
			continue;
		if (entry->vbits[c] != NULL && entry->rawBuf[c] != NULL)
			continue;

		/*
		 * #1130: the skip below is THIS CHUNK'S bitmap against THIS CHUNK'S
		 * page, and eliding the bitmap is exactly what takes a well-encoded
		 * chunk under the group-wide size -- a sorted bigint measured 135 bytes
		 * of values against a 25,000-byte bitmap. Comparing against the
		 * group-wide size would therefore send every chunk this change helps
		 * most to the per-column path, which reads it a column at a time.
		 */
		cvb = pgcolumnar_chunk_validity_bytes(cc, validityBytes);

		/*
		 * A CHUNK THE CHECKED DECODE PATH WOULD REFUSE IS LEFT FOR IT, so
		 * the refusal keeps its SQLSTATE. Coalescing first would span
		 * page_length bytes, and palloc raises XX000 ("invalid memory alloc
		 * request size") above 1GB -- before pgcolumnar_chunk_value_bytes
		 * could raise the typed XX001 that names the column and the reason.
		 *
		 * Measured on the composed tree without this: a poisoned
		 * page_length of 2^32 + 4458 gives
		 *     ERROR: invalid memory alloc request size 4294971754
		 * and native_chunk_length_bound's XX001 arm fails. The refusal is
		 * not lost, only shadowed: this range never reaches the coalesced
		 * read, and the per-column loop refuses it as it always did.
		 *
		 * Reported by @jdatcmd against #1092 + #1093 composed.
		 */
		if (cc->pageLength < (uint64) cvb ||
			cc->pageLength - (uint64) cvb > (uint64) PG_UINT32_MAX)
			continue;

		ranges[n].start = cc->pageOffset;
		ranges[n].end = cc->pageOffset + cc->pageLength;
		n++;
	}

	if (n == 0)
	{
		pfree(ranges);
		return;
	}

	qsort(ranges, n, sizeof(PgColumnarByteRange), pgcolumnar_byte_range_cmp);

	for (i = 0; i < n;)
	{
		uint64		start = ranges[i].start;
		uint64		end = ranges[i].end;
		int			j = i + 1;
		char	   *buf;
		uint64		span;

		while (j < n && ranges[j].start <= end)
		{
			if (ranges[j].end > end)
				end = ranges[j].end;
			j++;
		}

		span = end - start;
		buf = (char *) palloc(span > 0 ? span : 1);
		if (span > 0)
			PgColumnarReadLogicalData(rel, start, buf, span);

		for (c = 0; c < natts; c++)
		{
			NativeColumnChunkMetadata *cc = entry->ccForCol[c];
			uint64		off;
			int			cvb;	/* #1130: this chunk's validity bytes */

			if (cc == NULL || cc->pageLength == 0)
				continue;
			if (cc->pageOffset < start || cc->pageOffset + cc->pageLength > end)
				continue;

			/*
			 * THE BOUND FOR THE vbits COPY BELOW, and it belongs here rather
			 * than beside the value stream. The containment check above
			 * guarantees [off, off+pageLength) lies inside buf; the copy reads
			 * validityBytes. Those coincide only under this condition, which
			 * used to be tested three lines later -- so a chunk whose catalog
			 * page_length was smaller than its validity bitmap read past the
			 * span allocation. Measured under ASAN before this guard:
			 * heap-buffer-overflow, READ of size 625 starting 0 bytes after a
			 * 2640-byte region, backend killed, on a plain index-scan SELECT.
			 *
			 * An inconsistent chunk is left for the non-coalesced path, which
			 * reads it straight from storage into an exactly-sized buffer and
			 * refuses it there.
			 */
			/*
			 * #1130: per chunk, because a chunk that held no null stored no
			 * bitmap while its neighbour in the same group may have stored one.
			 */
			cvb = pgcolumnar_chunk_validity_bytes(cc, validityBytes);

			if (cc->pageLength < (uint64) cvb)
				continue;

			off = cc->pageOffset - start;
			if (entry->vbits[c] == NULL)
			{
				MemoryContext vOld = MemoryContextSwitchTo(entry->cx);
				int			vbytes = validityBytes > 0 ? validityBytes : 1;

				entry->vbits[c] = palloc(vbytes);
				MemoryContextSwitchTo(vOld);

				/*
				 * A chunk with no stored bitmap answers "present" for every
				 * row, and every reader of vbits reads it as bits, so it is
				 * synthesized rather than special-cased at each of them.
				 */
				if (cvb > 0)
					memcpy(entry->vbits[c], buf + off, cvb);
				else
					memset(entry->vbits[c], 0xFF, vbytes);
			}
			if (entry->rawBuf[c] == NULL &&
				cc->pageLength >= (uint64) cvb)
			{
				valueStream[c] = buf + off + cvb;
				valueLen[c] = (uint32) (cc->pageLength - cvb);
			}
		}

		i = j;
	}

	pfree(ranges);
}

static void pgcolumnar_group_marks_keep(PgColumnarGroupMarks *memo,
										NativeRowGroupMetadata *rg, List *marks);
/* what a dirty fetch reports for one row: its own in-progress writers (#2390) */
typedef struct PgColumnarDirtyRow
{
	TransactionId xmin;
	TransactionId xmax;
	bool		noGroup;		/* no row group holds the row (#2723) */
} PgColumnarDirtyRow;

static bool pgcolumnar_fetch_row_reporting(Relation rel, Snapshot snapshot,
										   uint64 storageIdIn,
										   bool checkVisibility,
										   uint64 rowNumber, Datum *values,
										   bool *nulls, bool allColumns,
										   Bitmapset *needed, bool wantValues);

/*
 * pgcolumnar_row_visible
 *		Does snapshot see row rowNumber of group rg? The one definition of a
 *		row's visibility on the by-row-number paths: pgcolumnar_fetch_row asks
 *		it for one row, PgColumnarRowsLive for a run of rows of the same
 *		group (#2108). *maskList holds the group's delete_vector rows once
 *		*masksRead is set, so a caller looping over one group reads them once.
 *		A caller with a dirty snapshot can pass sawEntry, which a read of the
 *		marks sets as PgColumnarReadDeleteVectorListEx says.
 *
 *		oneRow says that the caller asks for this row alone. At SERIALIZABLE only
 *		its writer is reported to SSI then. A caller that keeps *maskList for more
 *		rows passes false, and the writer of any row of the group is (#2724).
 */
static bool
pgcolumnar_row_visible(Relation rel, uint64 storageId, Snapshot snapshot,
					   Snapshot metaSnapshot, NativeRowGroupMetadata *rg,
					   List **maskList, bool *masksRead, bool *sawEntry,
					   uint64 rowNumber, bool oneRow)
{
	uint64		rowInGrp = rowNumber - rg->firstRowNumber;
	ListCell   *mlc;
	bool		deleted;
	bool		flushed = false;

	/*
	 * metaSnapshot sees every group this transaction flushed, including the
	 * ones its own command flushed a moment ago. The registry knows which
	 * command wrote the row, and hides it from a snapshot of that command or
	 * an earlier one, as heap's cmin does (#2247).
	 */
	if (PgColumnarCidRowHidden(storageId, rowNumber, snapshot))
		return false;

	/*
	 * SnapshotAny asks for the row whatever its visibility, so the delete vector
	 * is not consulted for it. That is not a loophole, it is the contract: core
	 * uses SnapshotAny to re-fetch a row it already knows the fate of.
	 *
	 * An AFTER UPDATE ... FOR EACH ROW trigger is the case that needs it (#179).
	 * The update marks the old row deleted and the trigger then asks for that
	 * same row to hand the user OLD -- so honouring the delete mark here answered
	 * "no such row" to a question about a row the caller had just deleted itself,
	 * and the statement died with "failed to fetch tuple for trigger".
	 */
	if (snapshot != NULL && snapshot->snapshot_type == SNAPSHOT_ANY)
		return true;

	deleted = PgColumnarDeleteVectorBufferedDeleted(rel, rowNumber, snapshot);

	if (!*masksRead)
	{
		/* under SnapshotSelf, from the memo the group came from (#2168) */
		if (metaSnapshot != NULL && metaSnapshot->snapshot_type == SNAPSHOT_SELF)
			*maskList = pgcolumnar_self_memo_marks(storageId, rg->groupNumber);
		else if (metaSnapshot != NULL &&
				 metaSnapshot->snapshot_type == SNAPSHOT_NON_VACUUMABLE)
			*maskList = pgcolumnar_endpoint_memo_marks(storageId, rg->groupNumber,
													   metaSnapshot);
		else if (sawEntry != NULL && metaSnapshot != NULL &&
				 metaSnapshot->snapshot_type == SNAPSHOT_DIRTY)
			*maskList = PgColumnarReadDeleteVectorListEx(storageId, rg->groupNumber,
														 metaSnapshot, sawEntry);
		else
			*maskList = pgcolumnar_group_memo_marks(storageId, rg->groupNumber,
													metaSnapshot, rel,
													oneRow ? rowInGrp : PGCOLUMNAR_EVERY_ROW);
		*masksRead = true;
	}

	foreach(mlc, *maskList)
	{
		DeleteVectorMetadata *rm = (DeleteVectorMetadata *) lfirst(mlc);

		if (dv_row_deleted(rm->bitmap, rm->bitmapLen, rowInGrp))
			flushed = true;
	}

	/*
	 * A flushed mark that this snapshot's own command, or a later one, made
	 * does not delete the row for it (#2247).
	 */
	if (flushed && !PgColumnarCidMarkHidden(storageId, rowNumber, snapshot))
		deleted = true;

	return !deleted;
}

/*
 * row_dead_to_all
 *		Is the row's delete committed and older than every snapshot that can
 *		read the table (#2645)? The caller lets nbtree remove the row's index
 *		entry for good, so it takes proof: a stored delete mark that a snapshot at
 *		the table's horizon sees, or no row group and a writer that ended before
 *		that horizon (#2658). A row whose group has no catalog row may still sit
 *		in a running transaction's write buffer: it is not called dead.
 *
 *		An index scan asks this for one deleted row after another, so the marks
 *		of the last few groups are kept. They answer for the horizon they were
 *		read at, and a mark that this horizon sees stays. A new horizon is
 *		computed only when RecentXmin has moved, as GlobalVisTestFor's callers
 *		do. A group that is newer than the horizon is kept with no marks.
 *
 *		"Not dead" is always a safe answer. So marks that have found no dead row
 *		are not replaced before RecentXmin moves, and a row of one more group is
 *		called not dead without a read. Otherwise a scan that goes through many
 *		groups in turn, whose rows an old snapshot still sees, would read the
 *		catalog again for every row.
 */
static bool
row_dead_to_all(Relation rel, uint64 rowNumber)
{
	static struct PgColumnarDeadMarks
	{
		uint64		storageId;
		RelFileLocator locator;	/* DROP EXTENSION starts the ids again (#2668) */
		uint64		firstRowNumber;
		uint64		rowCount;	/* 0: nothing kept */
		TransactionId recentXmin;
		bool		useful;		/* these marks have found a dead row */
		char	   *mask;
		uint32		maskLen;
	}			slots[16];
	static int	nextSlot = 0;
	struct PgColumnarDeadMarks *kept = NULL;
	uint64		storageId = PgColumnarStorageId(rel);
	SnapshotData horizonData;
	Snapshot	horizon;
	NativeRowGroupMetadata *rg;
	MemoryContext tmp;
	MemoryContext old;
	bool		judged;
	bool		gone = false;
	int			i;

	for (i = 0; i < lengthof(slots); i++)
	{
		if (slots[i].rowCount == 0 || slots[i].storageId != storageId ||
			!COLUMNAR_LOCATOR_EQUALS(slots[i].locator, COLUMNAR_REL_LOCATOR(rel)) ||
			rowNumber < slots[i].firstRowNumber ||
			rowNumber - slots[i].firstRowNumber >= slots[i].rowCount)
			continue;
		if (dv_row_deleted(slots[i].mask, slots[i].maskLen,
						   rowNumber - slots[i].firstRowNumber))
		{
			slots[i].useful = true;
			return true;
		}
		if (TransactionIdEquals(slots[i].recentXmin, RecentXmin))
			return false;
		kept = &slots[i];		/* read it again, at a new horizon */
		break;
	}
	for (i = 0; i < lengthof(slots) && kept == NULL; i++)
	{
		if (slots[nextSlot].rowCount == 0 || slots[nextSlot].useful ||
			!TransactionIdEquals(slots[nextSlot].recentXmin, RecentXmin))
			kept = &slots[nextSlot];
		nextSlot = (nextSlot + 1) % lengthof(slots);
	}
	if (kept == NULL)
		return false;

	kept->rowCount = 0;
	if (kept->mask != NULL)
		pfree(kept->mask);
	kept->mask = NULL;
	kept->maskLen = 0;

	tmp = AllocSetContextCreate(CurrentMemoryContext, "columnar row dead to all",
								ALLOCSET_SMALL_SIZES);
	old = MemoryContextSwitchTo(tmp);
	memset(&horizonData, 0, sizeof(horizonData));
	horizonData.snapshot_type = SNAPSHOT_MVCC;

	/*
	 * No later than RecentXmin. The horizon of a temporary table passes the
	 * running transactions of other sessions. A catalog row that one of them
	 * wrote would look aborted, and the visibility check would store that.
	 */
	horizonData.xmin = GetOldestNonRemovableTransactionId(rel);
	if (TransactionIdPrecedes(RecentXmin, horizonData.xmin))
		horizonData.xmin = RecentXmin;
	horizonData.xmax = horizonData.xmin;
	horizonData.curcid = FirstCommandId;
	/* before any mark can follow; a temporary index logs no removal */
	if (!RelationUsesLocalBuffers(rel))
		PgColumnarNoteDeadHorizon(horizonData.xmin);
	/* registered: a visibility check asserts it (PG 18+) */
	horizon = RegisterSnapshot(&horizonData);
	rg = PgColumnarFindRowGroup(storageId, rowNumber, horizon);
	judged = rg != NULL;
	if (!judged)
		rg = PgColumnarFindRowGroup(storageId, rowNumber, SnapshotSelf);
	if (rg == NULL)
		gone = PgColumnarRowGone(rel, rowNumber, horizon);
	else
	{
		char	   *mask = NULL;
		uint32		maskLen = 0;

		if (judged)
			pgcolumnar_merge_delete_vectors(PgColumnarReadDeleteVectorList(storageId,
																		   rg->groupNumber,
																		   horizon),
											(uint32) ((rg->rowCount + 7) / 8),
											&mask, &maskLen);
		if (mask != NULL)
		{
			kept->mask = MemoryContextAlloc(TopMemoryContext, maskLen);
			memcpy(kept->mask, mask, maskLen);
			kept->maskLen = maskLen;
		}
		kept->storageId = storageId;
		kept->locator = COLUMNAR_REL_LOCATOR(rel);
		kept->firstRowNumber = rg->firstRowNumber;
		kept->recentXmin = RecentXmin;
		kept->useful = false;
		kept->rowCount = rg->rowCount;
	}
	UnregisterSnapshot(horizon);
	MemoryContextSwitchTo(old);
	MemoryContextDelete(tmp);

	if (gone)
		return true;
	if (kept->rowCount > 0 &&
		dv_row_deleted(kept->mask, kept->maskLen, rowNumber - kept->firstRowNumber))
		kept->useful = true;
	return kept->rowCount > 0 && kept->useful;
}

/*
 * PgColumnarRowDeadToAll
 *		row_dead_to_all, with nothing reported to SSI. Core's SERIALIZABLE checks
 *		take an MVCC snapshot to be the transaction's own, and the one at the horizon
 *		is older. Nothing is lost: who deleted such a row committed before every
 *		snapshot, so nobody can conflict over it. Without this answer a SERIALIZABLE
 *		read locked every old version of its row, and more than 32 locks became one
 *		on the table (#2724).
 */
bool
PgColumnarRowDeadToAll(Relation rel, uint64 rowNumber)
{
	bool		before = PgColumnarCatalogQuiet(true);
	bool		dead;

	PG_TRY();
	{
		dead = row_dead_to_all(rel, rowNumber);
	}
	PG_FINALLY();
	{
		PgColumnarCatalogQuiet(before);
	}
	PG_END_TRY();
	return dead;
}

/*
 * PgColumnarRowsInGap
 *		Is no row of [firstRow, lastRow] in a row group or in this transaction's
 *		write buffer (#2717)? Answered from the memo, without a catalog read:
 *		false when the memo does not know.
 *
 *		A scan flushes this transaction's writes when it begins, so every row
 *		its snapshot sees then has a group. One kind comes later: a cursor that a
 *		function opened inside an INSERT sees the rows which that INSERT writes
 *		after it. So a gap lasts only until this transaction flushes again, and
 *		rows that are still buffered are looked for each time.
 */
bool
PgColumnarRowsInGap(Relation rel, uint64 storageId, uint64 firstRow, uint64 lastRow,
					const PgColumnarGroupMarks *memo)
{
	return memo->gapStorageId == storageId && storageId != 0 &&
		firstRow >= memo->gapFrom && lastRow < memo->gapBelow &&
		memo->gapVersion == PgColumnarCidRegistryVersion() &&
		!PgColumnarAnyRowBuffered(rel, firstRow, lastRow);
}

/*
 * PgColumnarRowsLive
 *		live[i] = does snapshot see row rows[i], for rows given in ascending
 *		order (#2108). The decision is pgcolumnar_row_visible's, row by row,
 *		but the row group and its delete_vector rows are looked up once per
 *		group rather than once per row, so a bitmap block of 291 rows costs one
 *		catalog read of its group's marks, not 291. storageId is the caller's,
 *		from PgColumnarStorageIdForSnapshot once per scan.
 */
void
PgColumnarRowsLive(Relation rel, Snapshot snapshot, uint64 storageId,
				   const uint64 *rows, int nrows, bool *live,
				   PgColumnarGroupMarks *memo)
{
	MemoryContext tmp = AllocSetContextCreate(CurrentMemoryContext,
											  "columnar rows live",
											  ALLOCSET_SMALL_SIZES);
	MemoryContext oldContext = MemoryContextSwitchTo(tmp);
	Snapshot	metaSnapshot = PgColumnarCatalogSnapshot(snapshot);
	NativeRowGroupMetadata *rg = NULL;
	List	   *maskList = NIL;
	bool		masksRead = false;
	uint64		noGroupBelow = 0;	/* rows below this have no group */
	int			i;

	for (i = 0; i < nrows; i++)
	{
		uint64		r = rows[i];

		CHECK_FOR_INTERRUPTS();
		if (r < noGroupBelow)
		{
			live[i] = false;
			continue;
		}
		if (rg == NULL || r < rg->firstRowNumber ||
			r >= rg->firstRowNumber + rg->rowCount)
		{
			/* leaving a group whose marks were read: keep them for the next block */
			if (rg != NULL && masksRead && memo != NULL &&
				!(memo->valid && memo->groupNumber == rg->groupNumber))
				pgcolumnar_group_marks_keep(memo, rg, maskList);
			rg = pgcolumnar_lookup_row_group(storageId, metaSnapshot, r);
			maskList = NIL;
			masksRead = false;
			if (rg != NULL && memo != NULL && memo->valid &&
				memo->storageId == storageId &&
				memo->groupNumber == rg->groupNumber &&
				memo->firstRowNumber == rg->firstRowNumber &&
				memo->rowCount == rg->rowCount)
			{
				maskList = memo->marks;
				masksRead = true;
			}
			if (rg == NULL)
			{
				noGroupBelow = pgcolumnar_next_group_start(storageId, metaSnapshot, r);
				if (memo != NULL)
				{
					memo->gapStorageId = storageId;
					memo->gapFrom = r;
					memo->gapBelow = noGroupBelow;
					memo->gapVersion = PgColumnarCidRegistryVersion();
				}
			}
		}
		live[i] = rg != NULL &&
			pgcolumnar_row_visible(rel, storageId, snapshot, metaSnapshot, rg,
								   &maskList, &masksRead, NULL, r, false);
	}
	if (rg != NULL && masksRead && memo != NULL &&
		!(memo->valid && memo->groupNumber == rg->groupNumber))
		pgcolumnar_group_marks_keep(memo, rg, maskList);

	MemoryContextSwitchTo(oldContext);
	MemoryContextDelete(tmp);
}

/*
 * pgcolumnar_group_marks_keep
 *		Copy a group's delete_vector rows into the caller's memo (#2108), so the
 *		next block of the same group reads them from there.
 *
 *		Holding them across the blocks of one scan gives the answer a fresh read
 *		would. The scan's snapshot is fixed, so a read under it cannot see
 *		marks committed since; the scan began by flushing this backend's marks
 *		for the table (scan_begin), so a mark buffered then by an earlier
 *		command cannot move from the buffer into the catalog behind the memo;
 *		and a mark flushed since was made by this command or a later one, which
 *		PgColumnarCidMarkHidden hides from this snapshot whether or not it is
 *		read.
 */
static void
pgcolumnar_group_marks_keep(PgColumnarGroupMarks *memo,
							NativeRowGroupMetadata *rg, List *marks)
{
	MemoryContext cx = AllocSetContextCreate(memo->parent,
											 "columnar bitmap group marks",
											 ALLOCSET_SMALL_SIZES);
	MemoryContext old = MemoryContextSwitchTo(cx);
	List	   *copy = NIL;
	ListCell   *lc;

	foreach(lc, marks)
	{
		DeleteVectorMetadata *rm = (DeleteVectorMetadata *) lfirst(lc);
		DeleteVectorMetadata *c = palloc(sizeof(DeleteVectorMetadata));

		memcpy(c, rm, sizeof(DeleteVectorMetadata));
		if (rm->bitmap != NULL && rm->bitmapLen > 0)
		{
			c->bitmap = palloc(rm->bitmapLen);
			memcpy(c->bitmap, rm->bitmap, rm->bitmapLen);
		}
		copy = lappend(copy, c);
	}
	MemoryContextSwitchTo(old);

	if (memo->cx != NULL)
		MemoryContextDelete(memo->cx);
	memo->cx = cx;
	memo->marks = copy;
	memo->valid = true;
	memo->storageId = rg->storageId;
	memo->groupNumber = rg->groupNumber;
	memo->firstRowNumber = rg->firstRowNumber;
	memo->rowCount = rg->rowCount;
}

/*
 * pgcolumnar_fetch_row
 *		Shared worker behind the three fetch entry points below.
 *
 *		Which columns to decode is said two ways, and deliberately not one.
 *		allColumns is an explicit flag; needed is a set of 0-based attribute
 *		numbers consulted only when it is false.
 *
 *		The obvious single-argument form -- a set where NULL means "all" -- cannot
 *		be made safe, because a Bitmapset does not distinguish empty from NULL: an
 *		empty one *is* NULL. A caller that computes its set and finds nothing in it
 *		would then silently ask for every column, which is the exact opposite, and
 *		no assertion can catch it because the two cases are the same value.
 *		A column outside it is not read, not decoded and not indexed, and comes
 *		back null. wantValues == false stops as soon as liveness is settled,
 *		without touching the group's bytes at all.
 *
 *		storageIdIn is the caller's storage id, or 0 to look it up here.
 *		checkVisibility false is for a caller that has already settled the
 *		row's visibility: a bitmap scan's deferred decode (#2108), whose block
 *		was checked whole by PgColumnarRowsLive. dirty is NULL unless snapshot
 *		is a dirty snapshot; then it receives the row's own writers (#2390),
 *		which pgcolumnar_fetch_row_reporting hands to the snapshot.
 */
static bool pgcolumnar_fetch_row(Relation rel, Snapshot snapshot,
								 uint64 storageIdIn, bool checkVisibility,
								 uint64 rowNumber, Datum *values, bool *nulls,
								 bool allColumns, Bitmapset *needed,
								 bool wantValues, PgColumnarDirtyRow *dirty,
								 TransactionId openWriter);

/*
 * pgcolumnar_writer_aborted
 *		Did this transaction or subtransaction roll back, or die? The order of
 *		the two tests matters: a transaction is marked committed before it stops
 *		being in progress.
 */
static bool
pgcolumnar_writer_aborted(TransactionId xid)
{
	return TransactionIdIsValid(xid) && !TransactionIdIsInProgress(xid) &&
		!TransactionIdDidCommit(xid);
}

/*
 * pgcolumnar_dirty_row_state
 *		The transactions still writing row rowInGrp of group rg, from the catalog
 *		tuples a dirty read of the group and its delete_vector returned (#2390).
 *
 *		xmin is the transaction still inserting the row's row_group tuple. xmax
 *		is the one still deleting that tuple, or else the one still writing a
 *		delete_vector version that marks the row, when no settled version
 *		(committed, or this transaction's own) marks it already. The bits of a
 *		group's delete_vector row only ever grow, so a mark that only an
 *		in-progress version carries is that transaction's delete. A group or a
 *		delete-vector version that says nothing about this row contributes
 *		nothing, which is the whole point: before this, the dirty snapshot
 *		carried whichever catalog tuple had been judged last, and an unrelated
 *		writer of the table made the unique check wait on it.
 */
static void
pgcolumnar_dirty_row_state(PgColumnarDirtyRow *dirty, NativeRowGroupMetadata *rg,
						   List *maskList, uint64 rowInGrp)
{
	ListCell   *lc;
	TransactionId deleter = InvalidTransactionId;
	bool		settled = false;

	dirty->xmin = rg->dirtyXmin;
	dirty->xmax = rg->dirtyXmax;
	foreach(lc, maskList)
	{
		DeleteVectorMetadata *rm = (DeleteVectorMetadata *) lfirst(lc);

		if (!dv_row_deleted(rm->bitmap, rm->bitmapLen, rowInGrp))
			continue;
		if (!TransactionIdIsValid(rm->dirtyXmin))
			settled = true;
		else if (!TransactionIdIsValid(deleter))
			deleter = rm->dirtyXmin;
	}
	if (!TransactionIdIsValid(dirty->xmax) && !settled)
		dirty->xmax = deleter;
}

/*
 * pgcolumnar_fetch_row_reporting
 *		pgcolumnar_fetch_row, and then, for a dirty snapshot, the dirty
 *		snapshot contract: xmin and xmax name the transactions still inserting
 *		and deleting THIS row, or are Invalid (#2390). _bt_check_unique and
 *		check_exclusion_or_unique_constraint wait on them. Every catalog read in
 *		the fetch runs under the same snapshot and overwrites both fields, so
 *		they are set here, after the last of those reads, on every path.
 */
static bool
pgcolumnar_fetch_row_reporting(Relation rel, Snapshot snapshot,
							   uint64 storageIdIn, bool checkVisibility,
							   uint64 rowNumber, Datum *values, bool *nulls,
							   bool allColumns, Bitmapset *needed,
							   bool wantValues)
{
	PgColumnarDirtyRow dirty = {InvalidTransactionId, InvalidTransactionId, false};
	bool		isDirty = snapshot != NULL &&
		snapshot->snapshot_type == SNAPSHOT_DIRTY;
	bool		result;

	result = pgcolumnar_fetch_row(rel, snapshot, storageIdIn, checkVisibility,
								  rowNumber, values, nulls, allColumns, needed,
								  wantValues, isDirty ? &dirty : NULL,
								  InvalidTransactionId);
	if (isDirty)
	{
		snapshot->xmin = dirty.xmin;
		snapshot->xmax = dirty.xmax;
	}
	return result;
}

static bool
pgcolumnar_fetch_row(Relation rel, Snapshot snapshot, uint64 storageIdIn,
					 bool checkVisibility, uint64 rowNumber,
					 Datum *values, bool *nulls, bool allColumns,
					 Bitmapset *needed, bool wantValues,
					 PgColumnarDirtyRow *dirty, TransactionId openWriter)
{
	/* refuses a snapshot older than a whole-table rewrite (#2298) */
	uint64		storageId = storageIdIn != 0 ? storageIdIn :
		PgColumnarStorageIdForSnapshot(rel, snapshot);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	int			natts = tupdesc->natts;
	MemoryContext target = CurrentMemoryContext;
	MemoryContext tmp;
	MemoryContext oldContext;
	Snapshot	metaSnapshot;
	NativeRowGroupMetadata *rg;
	PgColumnarFetchGroup *entry;
	bool		hit;
	int			validityBytes;
	uint64		rowInGrp;
	ListCell   *nlc;
	int			c;

	/*
	 * pgcolumnar_fetch_row is called once per item pointer by the executor -- per
	 * row on an index or bitmap scan, and per duplicate by _bt_check_unique()
	 * while it holds the index page (see pgcolumnar_metadata.c). None of those
	 * callers checks for interrupts between fetches, and each fetch reads the
	 * row-group list out of the catalog, so a statement that fetches many rows
	 * spends its whole time in here. Without a check the loop is uncancellable
	 * and never notices postmaster death -- a backend spun here at 100% CPU for
	 * three days, outliving its cluster (#212). One check per fetch makes the
	 * statement cancellable; the per-fetch cost itself is a separate fix.
	 */
	CHECK_FOR_INTERRUPTS();

	/*
	 * Reject a native format_version this build does not understand before
	 * decoding any bytes (#240). The scan-open paths check this in
	 * PgColumnarBeginReadWithStorage / PgColumnarBeginAggScan, but the by-row-number
	 * fetch path -- an index scan returning a decoded column, UPDATE re-fetching
	 * the old row, and the vacuum row reader -- reaches neither. Only an actual
	 * decode is guarded (wantValues); a visibility-only probe decodes nothing and
	 * cannot misread. Memoized per command (see the slot above) so a large index
	 * scan pays one catalog check rather than one per row.
	 */
	tmp = AllocSetContextCreate(CurrentMemoryContext, "columnar fetch",
								ALLOCSET_SMALL_SIZES);
	oldContext = MemoryContextSwitchTo(tmp);

	/*
	 * The format-version check opens a catalog table and scans it, and that
	 * scan frees a btree search stack with pfree. It must run inside this
	 * AllocSet context, not the caller's: this path is reached from a slot
	 * materialization during tuplesort_puttupleslot, whose current context on
	 * PG17 is a bump context that does not support pfree (#720). Running it here
	 * keeps the transient catalog allocations in a pfree-supporting context.
	 */
	if (wantValues &&
		!(columnarFetchFmtOk && columnarFetchFmtOkStorageId == storageId))
	{
		PgColumnarCheckNativeFormatVersion(storageId, RelationGetRelationName(rel));
		columnarFetchFmtOkStorageId = storageId;
		columnarFetchFmtOk = true;
	}

	metaSnapshot = PgColumnarCatalogSnapshot(snapshot);

	/*
	 * Native (PGCN v1) fetch-by-row-number: find the row group covering the row
	 * and reconstruct each column's value at its position. Index and bitmap scans
	 * and unique enforcement call this. A deleted row (in the group's delete vector or
	 * a not-yet-flushed buffered delete) is not visible.
	 *
	 * The lookup is memoized per (storage, command, snapshot content) with a
	 * refresh on miss (#709), which preserves what the old per-fetch catalog
	 * read guaranteed: a group flushed earlier in this same statement is
	 * visible here. See the memo block above pgcolumnar_lookup_row_group for
	 * the reset events that keep a memo HIT sound.
	 */
	rg = pgcolumnar_lookup_row_group(storageId, metaSnapshot, rowNumber);
	if (rg == NULL)
	{
		if (dirty != NULL)
			dirty->noGroup = true;
		MemoryContextSwitchTo(oldContext);
		MemoryContextDelete(tmp);
		return false;
	}
	rowInGrp = rowNumber - rg->firstRowNumber;
	if (dirty != NULL)
		PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_MARKS);	/* a test pauses here */

	if (checkVisibility)
	{
		List	   *maskList = NIL;
		bool		masksRead = false;
		bool		sawEntry = true;
		bool		visible;

		visible = pgcolumnar_row_visible(rel, storageId, snapshot, metaSnapshot,
										 rg, &maskList, &masksRead, &sawEntry, rowNumber, true);

		/*
		 * #2721: under a dirty snapshot the group and its marks are two reads,
		 * and VACUUM or compact can retire the group between them. It deletes
		 * the marks with the group, so every row of the group then looks live.
		 * Marks that were found were current when they were read. If there were
		 * none, and the group is gone now, they prove nothing: the row was
		 * deleted, unless a rewrite's map says that it moved the row. A moved
		 * row stays live, as it was when the group was read. An index scan may
		 * have passed the place of its new entry already. If the group had no
		 * marks at all when they were read, the row was live, and there is
		 * nothing more to ask. An older installed SQL has no map to ask: the
		 * row stays live then, because a false conflict is the lesser harm.
		 */
		if (visible && dirty != NULL && maskList == NIL && sawEntry && !rg->own &&
			PgColumnarRowForwardPresent() && !PgColumnarRowGroupStillThere(rg))
		{
			SnapshotData now;
			PgColumnarRowForwardFate fate;

			InitDirtySnapshot(now);
			visible = PgColumnarRowForwardFind(storageId, rowNumber, &now, &fate) &&
				fate.rewriteNext != 0;
		}
		if (dirty != NULL)
			pgcolumnar_dirty_row_state(dirty, rg, maskList, rowInGrp);
		if (!visible)
		{
			MemoryContextSwitchTo(oldContext);
			MemoryContextDelete(tmp);
			return false;
		}
	}
	else if (dirty != NULL)
		pgcolumnar_dirty_row_state(dirty, rg, NIL, rowInGrp);

	/*
	 * Liveness is fully settled here: it depends only on the row group covering
	 * the row and on the delete vector. A caller that asks nothing else is done,
	 * without the group's bytes being read or a single column decoded (#157).
	 */
	if (!wantValues)
	{
		MemoryContextSwitchTo(oldContext);
		MemoryContextDelete(tmp);
		return true;
	}

	/*
	 * THE STAMP GATE'S ONE EXEMPTION, HELD BY CODE RATHER THAN A COMMENT
	 * (#1137). The format-version check above runs only when wantValues is
	 * set, on the reasoning that a liveness-only probe decodes nothing. That
	 * is true exactly while every byte read below sits after the return just
	 * above. Since the stamp moved to 2, this is the only thing between an
	 * older or newer layout and a silent misread on this path, so a refactor
	 * that reaches the decode without passing the check must fail here, on
	 * every assert-enabled build the suites run, not in a user's query.
	 */
	Assert(columnarFetchFmtOk && columnarFetchFmtOkStorageId == storageId);

	/*
	 * The group's bytes and its decoded columns are the expensive part and the
	 * part that repeats across fetches of the same group, so they come from the
	 * cache above, which can outlive the statement (#2595). A miss fills the
	 * entry; a hit skips the read and the decode entirely.
	 */
	entry = pgcolumnar_fetch_group_slot(rel, storageId, rg->groupNumber, &hit);
	Assert(entry != NULL);

	/*
	 * The geometry the entry was filled with has to match the group just read
	 * out of the catalog. The invariant that it always does is argued above and
	 * is almost certainly true, but it is load-bearing rather than decorative:
	 * validityBytes comes from the cached rowCount and base from the cached
	 * fileOffset, so a group number that ever came back with different geometry
	 * inside one statement would be read at wrong offsets and return wrong values
	 * rather than fail. Checking costs four comparisons and turns that into a
	 * re-decode.
	 *
	 * natts is the one guard left for an ALTER TABLE ... ADD COLUMN between two
	 * fetches of one statement (#2369): the storage and the group stay the
	 * same, so only the column count tells the entry from the fetch, whose
	 * arrays are sized by it. Without it the fetch reads past the entry's arrays
	 * and the backend dies (test/nested_write_fetch_cache.sh).
	 */
	if (hit &&
		(entry->firstRowNumber != rg->firstRowNumber ||
		 entry->rowCount != rg->rowCount ||
		 entry->fileOffset != rg->fileOffset ||
		 entry->natts != natts))
	{
		pgcolumnar_fetch_entry_reset(entry);
		entry = pgcolumnar_fetch_group_slot(rel, storageId, rg->groupNumber, &hit);
		Assert(entry != NULL);
		Assert(!hit);
	}

	if (!hit)
	{
		MemoryContext entryOld;
		List	   *nchunks;

		/*
		 * The chunk list is read, in tmp, and checked before the entry is
		 * touched, so a refused group leaves no half-filled entry behind for a
		 * later fetch in this statement to hit.
		 */
		nchunks = PgColumnarReadColumnChunkList(storageId, rg->groupNumber,
											  metaSnapshot);
		if (nchunks == NIL && pgcolumnar_writer_aborted(openWriter))
		{
			/* the group's writer rolled back, and a vacuum was here (#2727) */
			pgcolumnar_fetch_entry_reset(entry);
			MemoryContextSwitchTo(oldContext);
			MemoryContextDelete(tmp);
			return false;
		}
		pgcolumnar_require_group_chunks(rg, nchunks, rel);

		entryOld = MemoryContextSwitchTo(entry->cx);

		entry->firstRowNumber = rg->firstRowNumber;
		entry->rowCount = rg->rowCount;
		entry->fileOffset = rg->fileOffset;
		entry->natts = natts;
		entry->vbits = palloc0(sizeof(char *) * natts);
		entry->ccForCol = palloc0(sizeof(NativeColumnChunkMetadata *) * natts);
		entry->rawBuf = palloc0(sizeof(char *) * natts);
		entry->rawBufLen = palloc0(sizeof(uint32) * natts);
		entry->rankPrefix = palloc0(sizeof(uint32 *) * natts);
		entry->valOffset = palloc0(sizeof(uint32 *) * natts);
		entry->colCx = palloc0(sizeof(MemoryContext) * natts);
		entry->beyondCap = palloc0(sizeof(bool) * natts);
		MemoryContextSwitchTo(tmp);

		/*
		 * The group's bytes are NOT read here (#433). Each column chunk is an
		 * independently addressable range -- NativeColumnChunkMetadata carries
		 * pageOffset and pageLength -- so a column is read when it is first
		 * touched and a column nobody projects is never read at all.
		 */
		foreach(nlc, nchunks)
		{
			NativeColumnChunkMetadata *cc = (NativeColumnChunkMetadata *) lfirst(nlc);

			if (cc->columnIndex >= 0 && cc->columnIndex < natts)
			{
				NativeColumnChunkMetadata *copy;

				MemoryContextSwitchTo(entry->cx);
				copy = (NativeColumnChunkMetadata *) palloc(sizeof(*cc));
				memcpy(copy, cc, sizeof(*cc));

				/*
				 * encodingDescriptor is a pointer into the bytea the catalog
				 * scan produced, which lives in tmp and dies with it at the end
				 * of this call. Copying the struct alone leaves every later hit
				 * reading freed memory, which usually still holds the old bytes
				 * and so usually works: the projections suite caught it as
				 * "unrecognized native encoding descriptor", but freed memory
				 * that happens to decode is the same bug returning wrong values
				 * in silence. The descriptor comes with the entry.
				 */
				if (cc->encodingDescriptor != NULL &&
					cc->encodingDescriptorLen > 0)
				{
					char	   *desc = (char *) palloc(cc->encodingDescriptorLen);

					memcpy(desc, cc->encodingDescriptor,
						   cc->encodingDescriptorLen);
					copy->encodingDescriptor = desc;
				}

				entry->ccForCol[cc->columnIndex] = copy;
				MemoryContextSwitchTo(tmp);
			}
		}
		MemoryContextSwitchTo(entryOld);
	}

	/*
	 * SIZED IN 64-BIT AND REFUSED BEFORE THE CAST. A corrupt row_count large
	 * enough to overflow this int produced a NEGATIVE validityBytes, and every
	 * consumer below then either skipped its read and left the bits
	 * uninitialised or indexed past a one-byte buffer -- a hazard that predates
	 * #1130 and that #1130's own comments could not honestly describe, because
	 * they claimed a refusal further down that does not exist. Refused here
	 * instead, once, in the same shape as the scan path's guard, which is what
	 * lets every consumer below treat validityBytes as non-negative.
	 */
	{
		uint64		need = (entry->rowCount + 7) / 8;

		if (need > (uint64) MaxAllocSize)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar row group " UINT64_FORMAT " declares an implausible row count",
							entry->groupNumber),
					 errdetail("Row count " UINT64_FORMAT " would need " UINT64_FORMAT " bytes of validity bits.",
							   entry->rowCount, need)));
		validityBytes = (int) need;
	}

	{
		char	  **valueStream = (char **) palloc0(sizeof(char *) * natts);
		uint32	   *valueLen = (uint32 *) palloc0(sizeof(uint32) * natts);

		pgcolumnar_fetch_coalesce_read(rel, entry, natts, validityBytes,
									   allColumns, needed, valueStream,
									   valueLen);

	for (c = 0; c < natts; c++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, c);
		NativeColumnChunkMetadata *cc = entry->ccForCol[c];
		char	   *vbits;
		int			cvb;			/* #1130: this chunk's validity bytes */
		char	   *rawBuf;
		uint32		rawBufLen = 0;	/* byte length of rawBuf, for bounds checks */
		char	   *cursor;
		uint64		present;
		bool		justDecoded;	/* this fetch decoded it; may not fit */

		/*
		 * A column the caller did not ask for is neither decoded nor indexed,
		 * and reads as null rather than being left untouched: a caller that
		 * projects and then reads outside its projection gets a null instead of
		 * whatever the array happened to hold.
		 */
		if (!allColumns && !bms_is_member(c, needed))
		{
			values[c] = (Datum) 0;
			nulls[c] = true;
			continue;
		}

		if (cc == NULL)
		{
			values[c] = getmissingattr(tupdesc, c + 1, &nulls[c]);
			continue;
		}

		/*
		 * #1130: PER CHUNK. This path is where an elided bitmap lands most
		 * often, because the coalesced read above skips a chunk smaller than
		 * the group's bitmap and eliding it is what makes a well-encoded chunk
		 * that small. Reading the group-wide size here took the chunk's first
		 * encoded bytes for a bitmap: measured on this tree before the fix,
		 * native_index's point lookup returned NO ROW for a row that is there.
		 */
		cvb = pgcolumnar_chunk_validity_bytes(cc, validityBytes);

		/*
		 * The validity bitmap, read once for this column and then kept (#433).
		 * It is small and it is consulted on every fetch, so an overflowed
		 * column still answers "is this row null" without touching the group.
		 *
		 * A chunk that stored none answers "present" for every row, and the
		 * bits are read by the rank prefix and by the null test below, so it is
		 * synthesized once into the same shape rather than special-cased at
		 * each reader.
		 */
		if (entry->vbits[c] == NULL)
		{
			MemoryContext vOld = MemoryContextSwitchTo(entry->cx);
			int			vbytes = validityBytes > 0 ? validityBytes : 1;

			entry->vbits[c] = palloc(vbytes);
			MemoryContextSwitchTo(vOld);
			if (cvb > 0)
				PgColumnarReadLogicalData(rel, cc->pageOffset, entry->vbits[c],
										cvb);
			else
				memset(entry->vbits[c], 0xFF, vbytes);
		}
		vbits = entry->vbits[c];
		if (((vbits[rowInGrp >> 3] >> (rowInGrp & 7)) & 1) == 0)
		{
			values[c] = (Datum) 0;
			nulls[c] = true;
			continue;
		}

		if (entry->rawBuf[c] != NULL)
		{
			rawBuf = entry->rawBuf[c];
			rawBufLen = entry->rawBufLen[c];
			justDecoded = false;
		}
		else
		{
			/*
			 * A baseline chunk is not encoded, so its stored bytes ARE its
			 * value stream and rawBuf points straight at them. It therefore
			 * needs its own releasable context like any other column: before
			 * #433 it pointed into the shared group buffer, which is what made
			 * it unreleasable and, in turn, what forced the whole-entry drop.
			 *
			 * For an encoded chunk the stored bytes are scratch. They are read
			 * into the per-fetch context and decoded out of it, so the entry
			 * never retains a raw stream it has already decoded.
			 */
			bool		baseline = (cc->encodingDescriptorLen == 1 &&
									(uint8) cc->encodingDescriptor[0] ==
									COLUMNAR_NATIVE_ENCDESC_BASELINE);
			MemoryContext decCx;
			MemoryContext decOld;
			uint32		vlen = pgcolumnar_chunk_value_bytes(cc->pageLength,
												   cvb,
												   c + 1);
			char	   *vstream;

			/*
			 * Even a column known not to fit gets a context of its own on the
			 * entry (#2179): it is held while fetches stay in this group, and
			 * released by pgcolumnar_fetch_release_beyond_cap when one leaves.
			 * It used to decode into tmp and die with the fetch, so every row
			 * of the group paid for the whole column again.
			 */
			decCx = AllocSetContextCreate(entry->cx,
										  "columnar fetch column",
										  ALLOCSET_DEFAULT_SIZES);

			/*
			 * The value stream lives with the column when it IS the column's
			 * data, and in scratch when it is only the input to a decode.
			 */
			decOld = MemoryContextSwitchTo(baseline ? decCx : tmp);
			vstream = palloc(vlen > 0 ? vlen : 1);
			MemoryContextSwitchTo(decOld);
			if (vlen > 0)
			{
				if (valueStream[c] != NULL)
					memcpy(vstream, valueStream[c], vlen);
				else
					PgColumnarReadLogicalData(rel,
											cc->pageOffset + cvb,
											vstream, vlen);
			}

			decOld = MemoryContextSwitchTo(decCx);
			if (baseline)
			{
				rawBuf = vstream;
				rawBufLen = vlen;
			}
			else
			{
				Size		rawTotal = 0;

				rawBuf =
					pgcolumnar_native_decode_chunk(decCx, att,
												 vstream, vlen,
												 cc->encodingDescriptor,
												 cc->encodingDescriptorLen,
												 cc->blockCodec, NULL, NULL,
												 NULL, NULL, &rawTotal);
				rawBufLen = (uint32) rawTotal;
			}
			MemoryContextSwitchTo(decOld);

			/*
			 * Index the column while it is being decoded, so every fetch into
			 * this group afterwards reaches its row directly (issue #143).
			 *
			 * The indexes live in the entry context, not in the column's, so
			 * they outlive a released column. That is deliberate: decoding the
			 * same chunk bytes is deterministic and yields the same layout, so
			 * the offsets stay valid across a re-decode. An overflowed column
			 * therefore pays its decode again but still reaches its row in
			 * constant time, which is what stops #143's quadratic returning
			 * through this path. They are small next to the stream: rankPrefix
			 * is four bytes per 64 rows, valOffset four per value.
			 */
			if (entry->rankPrefix[c] == NULL)
			{
				MemoryContext idxOld = MemoryContextSwitchTo(entry->cx);

				entry->rankPrefix[c] = pgcolumnar_build_rank_prefix(vbits,
																 entry->rowCount);
				if (att->attlen < 0)
				{
					uint64		nblocks = (entry->rowCount +
										   COLUMNAR_RANK_BLOCK_ROWS - 1) /
						COLUMNAR_RANK_BLOCK_ROWS;

					entry->valOffset[c] =
						pgcolumnar_build_val_offsets(att, rawBuf, rawBuf + rawBufLen,
												   entry->rankPrefix[c][nblocks]);
				}
				MemoryContextSwitchTo(idxOld);
			}

			entry->rawBuf[c] = rawBuf;
			entry->rawBufLen[c] = rawBufLen;
			/*
			 * Baseline columns get a context too, now that their stream is
			 * their own allocation rather than an interior pointer into a
			 * shared group buffer. That makes every resident column
			 * releasable, which is what lets the cap be enforced per column
			 * with no whole-entry fallback (#433).
			 */
			entry->colCx[c] = decCx;
			justDecoded = true;
		}

		/*
		 * The row's value sits at the rank-th position in the present-value
		 * stream. A fixed-length column strides straight to it; a varying-length
		 * one reads its offset out of the table built above. Neither depends on
		 * how far into the group the row is, which is what made a cache hit
		 * proportional to the row's position before.
		 */
		present = pgcolumnar_rank_before(vbits, entry->rankPrefix[c], rowInGrp);

		if (att->attlen > 0)
			cursor = rawBuf + present * (uint64) att->attlen;
		else
			cursor = rawBuf + entry->valOffset[c][present];

		values[c] = PgColumnarDecodeValue(att, &cursor, rawBuf + rawBufLen, target);
		nulls[c] = false;

		/*
		 * Mark this column if it is the one that took the entry over the cap
		 * (issue #359), so it is released when fetches leave the group (#2179)
		 * rather than at once. Measuring the context is what makes the cap mean decoded
		 * bytes rather than stored bytes; a column of wide text decodes to many
		 * times its size on disk, and sizing from disk would overshoot worst on
		 * exactly the tables this helps most.
		 *
		 * Releasing a column rather than dropping the whole entry is what makes
		 * going over the cap cost proportionally: the columns admitted before
		 * this one stay resident and are decoded once, and only the remainder is
		 * decoded again, once per visit to the group rather than once per fetch
		 * (#2179).
		 *
		 * Releasing is safe because nothing handed back points into the column: the
		 * value returned was copied into the caller's context by the
		 * PgColumnarDecodeValue call immediately above, and the position indexes
		 * live in entry->cx rather than in the column's own context.
		 */
		if (justDecoded &&
			MemoryContextMemAllocated(entry->cx, true) >
			COLUMNAR_FETCH_CACHE_MAX_BYTES)
		{
			/*
			 * Over the cap, the column is marked, and held rather than deleted
			 * (#2179). pgcolumnar_fetch_group_slot releases
			 * it when a fetch is for another group, so no other entry holds one
			 * alongside it.
			 */
			entry->beyondCap[c] = true;
			columnarFetchHolder = entry;
		}
		/* and all the entries together stay under theirs (#2611) */
		if (justDecoded)
			pgcolumnar_fetch_trim_total(entry);
	}
	}

	/*
	 * There is no whole-entry drop here any more (#433).
	 *
	 * There used to be: when the group's *raw* bytes alone exceeded the cap, the
	 * entry was reset at the end of every fetch, because every column would
	 * overflow and the entry would still pin the whole-group buffer, so four such
	 * entries could hold arbitrarily much. The effect was a hit rate of zero by
	 * construction above the cap -- populate, use once, discard -- so each fetched
	 * row re-read and re-decoded the entire group. Measured at 9.65x the buffers
	 * for ten rows against one, on a 42 MB group in perfect key order.
	 *
	 * It also tested the group's raw stored size, so a narrow projection over a
	 * wide group was dropped just the same. Selecting one int column cost the
	 * same buffers as selecting the 8 KB text beside it.
	 *
	 * Nothing needs defending against now. No allocation spans the group: each
	 * column reads its own chunk, and every resident column has a releasable
	 * context, so the per-column cap above bounds an entry on its own, and
	 * pgcolumnar_fetch_trim_total bounds them together (#2611). Where only
	 * COLUMNAR_FETCH_CACHE_MIN_ENTRIES are left, they can retain
	 *
	 *     4 x (cap + retained position indexes + retained validity bitmaps)
	 *
	 * where the validity bitmaps are (rowCount + 7) / 8 per touched column,
	 * ~1.2 KB at the default stripe. The '+ groupBuffer' term that #359's
	 * corrected comment had to carry is gone.
	 *
	 * rankPrefix and valOffset still stay in the entry context by design, so a
	 * released column keeps its position indexes. Releasing valOffset with the
	 * stream was tried under #359 and is worse: it holds the bound (62 MB ->
	 * 28 MB) but costs 47% in time (127.7 s -> 187.5 s), because rebuilding
	 * offsets is a second walk of the value stream on every fetch rather than a
	 * constant factor on the decode. The retained indexes are what makes an
	 * overflowed column cheap on its next fetch.
	 */

	MemoryContextSwitchTo(oldContext);
	MemoryContextDelete(tmp);
	return true;
}

/*
 * PgColumnarReadRowByNumber
 *		Reconstruct every column of the row addressed by a row number. False when
 *		the row is not visible.
 */
bool
PgColumnarReadRowByNumber(Relation rel, Snapshot snapshot, uint64 rowNumber,
						Datum *values, bool *nulls)
{
	return pgcolumnar_fetch_row_reporting(rel, snapshot, 0, true, rowNumber,
										  values, nulls, true, NULL, true);
}

/*
 * PgColumnarReadRowByNumberCols
 *		Decode exactly the columns in `needed`; every other column reads as null.
 *		An empty or NULL set therefore decodes nothing, which is what it says
 *		rather than a silent "everything" -- for every column, call
 *		PgColumnarReadRowByNumber, which takes no set and cannot be misread.
 *
 *		Decoding every column whatever the caller wanted is not merely wasted
 *		work on a wide table. The decoded bytes are measured against the fetch
 *		cache's size cap, so the entry is dropped after every fetch and the group
 *		is decoded again for the next row -- the behaviour the cache exists to
 *		remove (issue #157).
 */
bool
PgColumnarReadRowByNumberCols(Relation rel, Snapshot snapshot, uint64 rowNumber,
							Datum *values, bool *nulls, Bitmapset *needed)
{
	return pgcolumnar_fetch_row_reporting(rel, snapshot, 0, true, rowNumber,
										  values, nulls, false, needed, true);
}

/*
 * PgColumnarReadOpenRowCols
 *		PgColumnarReadRowByNumberCols for a row that a dirty read found while its
 *		writer was still open (#2727). False when that writer has rolled back and
 *		the row is gone.
 *
 *		The catalog rows of a rolled back flush are dead to everyone at once, so
 *		no snapshot keeps them, and a vacuum can remove some or all of them
 *		before the decode reads them. If only a column's chunk is gone, the
 *		column reads as NULL, as every column of a row that is gone does.
 */
bool
PgColumnarReadOpenRowCols(Relation rel, TransactionId openWriter,
						  uint64 rowNumber, Datum *values, bool *nulls,
						  Bitmapset *needed)
{
	if (pgcolumnar_fetch_row(rel, SnapshotAny, 0, true, rowNumber, values,
							 nulls, false, needed, true, NULL, openWriter))
		return true;
	if (!pgcolumnar_writer_aborted(openWriter))
		elog(ERROR, "row " UINT64_FORMAT " of relation \"%s\" is gone although its writer did not roll back",
			 rowNumber, RelationGetRelationName(rel));
	return false;
}

/*
 * PgColumnarDecodeLiveRowCols
 *		PgColumnarReadRowByNumberCols for a row the caller has already found
 *		live under snapshot with PgColumnarRowsLive, in storage storageId
 *		(#2108). The visibility is not decided again, so the decode costs no
 *		catalog read of the group's marks. False only when no group covers the
 *		row, which a live row always has.
 */
bool
PgColumnarDecodeLiveRowCols(Relation rel, Snapshot snapshot, uint64 storageId,
							uint64 rowNumber, Datum *values, bool *nulls,
							Bitmapset *needed)
{
	return pgcolumnar_fetch_row_reporting(rel, snapshot, storageId, false,
										  rowNumber, values, nulls, false,
										  needed, true);
}

/*
 * PgColumnarRowIsLive
 *		Is the row visible? Decodes nothing.
 *
 *		pgcolumnar_index_delete_tuples asks exactly this, once per candidate index
 *		tuple on a path nbtree drives during deletion, and answered it by
 *		reconstructing every column and freeing the result unread.
 */
bool
PgColumnarRowIsLive(Relation rel, Snapshot snapshot, uint64 rowNumber)
{
	return pgcolumnar_fetch_row_reporting(rel, snapshot, 0, true, rowNumber,
										  NULL, NULL, false, NULL, false);
}

/*
 * PgColumnarRowIsLiveDirty
 *		PgColumnarRowIsLive under a dirty snapshot, which also tells a row that
 *		is deleted in its row group from one whose group is gone. Only the second
 *		can have been moved by an online rewrite (#2723).
 */
bool
PgColumnarRowIsLiveDirty(Relation rel, Snapshot snapshot, uint64 rowNumber,
						 bool *noGroup)
{
	PgColumnarDirtyRow dirty = {InvalidTransactionId, InvalidTransactionId, false};
	bool		live;

	Assert(snapshot->snapshot_type == SNAPSHOT_DIRTY);
	live = pgcolumnar_fetch_row(rel, snapshot, 0, true, rowNumber, NULL, NULL,
								false, NULL, false, &dirty, InvalidTransactionId);
	snapshot->xmin = dirty.xmin;
	snapshot->xmax = dirty.xmax;
	*noGroup = dirty.noGroup;
	return live;
}

void
PgColumnarRescanRead(PgColumnarReadState *readState)
{
	MemoryContextReset(readState->stripeContext);
	readState->started = false;
	readState->exhausted = false;
	readState->runtimeGroupsRemoved = 0;

	/*
	 * Reclaim the previous start's row-group list (#734). Clearing the pointer
	 * below is not enough on its own: the list is rebuilt on the next start, and
	 * without this the old one stayed in the read state's memory for the life of
	 * the scan. Safe here because every pointer into it -- rowGroupList itself
	 * and nativeGroup -- is cleared immediately below.
	 */
	MemoryContextReset(readState->groupListContext);

	/* native format cursors */
	readState->rowGroupList = NIL;
	readState->rowGroupIndex = 0;
	readState->groupIndexEnd = 0;
	readState->nativeGroup = NULL;
	readState->nativeBuffer = NULL;
	readState->nativeValidity = NULL;
	readState->nativeValueCursor = NULL;
	readState->nativeSkipVec = NULL;
	readState->nativeVecStart = NULL;
	readState->nativeVecRawLen = NULL;
	readState->nativeVectorCount = 0;
	readState->nativeCurVec = 0;
	readState->nativeDeleteMask = NULL;
	readState->nativeDeleteMaskLen = 0;
}

void
PgColumnarEndRead(PgColumnarReadState *readState)
{
	/* Before the context goes: readState itself is allocated inside it. */
	PgColumnarCloseZoneMapSession(&readState->zmSession);
	MemoryContextDelete(readState->readContext);
}

/*
 * PgColumnarReadStats
 *		Report how many chunk groups the scan has read versus skipped by the
 *		min/max skip lists (spec 9). Used by the custom scan's EXPLAIN output.
 */
void
PgColumnarReadStats(PgColumnarReadState *readState, uint64 *groupsRead,
				  uint64 *groupsSkipped, uint64 *groupsTotal)
{
	*groupsRead = readState->groupsRead;
	*groupsSkipped = readState->groupsSkipped;
	*groupsTotal = readState->groupsRead + readState->groupsSkipped +
		readState->groupsDeleted;
}

/*
 * PgColumnarReadUsablePredicates
 *		How many skip predicates this read state built, which is how many of its
 *		scan keys can exclude a chunk group. Used by EXPLAIN (#479).
 *
 *		pgcolumnar_make_predicates drops a key it cannot evaluate against the
 *		stored min/max, and a dropped key excludes nothing -- but it is still
 *		counted by "Columnar Pushed-Down Filters", which reports the keys the
 *		scan was given. Reporting only that number is how #477 stayed invisible:
 *		a bigint column against a bare integer literal read as a pushed-down
 *		filter that simply was not selective, when in fact no group could ever
 *		be skipped.
 */
int
PgColumnarReadUsablePredicates(PgColumnarReadState *readState)
{
	return readState->numPredicates;
}

/*
 * PgColumnarVectorsSkipped
 *		How many 1024-value vectors the native scan skipped within read row groups
 *		via per-vector zone maps (native spec 7.1, D5b). Used by EXPLAIN.
 */
uint64
PgColumnarVectorsSkipped(PgColumnarReadState *readState)
{
	return readState->vectorsSkipped;
}

/*
 * PgColumnarVectorsDecoded
 *		How many 1024-value vectors the native scan actually decoded within read
 *		row groups (#452 phase 1b-i). Counted in vector positions, the same unit
 *		as PgColumnarVectorsSkipped, so that the two are comparable: on a group
 *		where decode honours the skip vector, decoded plus skipped is the group's
 *		vector count. Used by EXPLAIN.
 */
uint64
PgColumnarVectorsDecoded(PgColumnarReadState *readState)
{
	return readState->vectorsDecoded;
}

/*
 * PgColumnarVectorDecodes
 *		How many individual (vector, column) decodes the native scan performed.
 *		This is the quantity that measures decode WORK; PgColumnarVectorsDecoded
 *		measures how many row positions were covered. Used by EXPLAIN.
 */
uint64
PgColumnarVectorDecodes(PgColumnarReadState *readState)
{
	return readState->vectorDecodes;
}

/*
 * PgColumnarVectorsRuledOutByValue
 *		How many vectors exact selection ruled out by evaluating the pushed-down
 *		predicates against decoded values, rather than against min/max (#452
 *		phase 1b-ii). A subset of PgColumnarVectorsSkipped. Used by EXPLAIN.
 */
uint64
PgColumnarVectorsRuledOutByValue(PgColumnarReadState *readState)
{
	return readState->vectorsRuledOutByValue;
}

/*
 * PgColumnarZoneMapProbes
 *		Zone-map catalog probes this scan made (#403 item 4). Counted in the
 *		session the probes go through, so it counts lookups performed rather
 *		than lookups a caller intended.
 */
uint64
PgColumnarZoneMapProbes(PgColumnarReadState *readState)
{
	return readState->zmSession.probes;
}
