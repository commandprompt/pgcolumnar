/*-------------------------------------------------------------------------
 *
 * pgcolumnar_write_state.c
 *		The columnar writer: batch rows into chunk groups and stripes, and
 *		flush a stripe (data pages + catalog rows) when it fills or at
 *		transaction pre-commit (spec 4, 9).
 *
 * Pending writes are held per relation for the life of the transaction. On
 * commit they are flushed at pre-commit; on abort they are discarded with
 * the transaction memory.
 *
 *-------------------------------------------------------------------------
 */
#include "columnar.h"
#include "columnar_encdesc.h"

#include "columnar_metadata.h"
#include "columnar_reader.h"
#include "columnar_storage.h"
#include "columnar_write_state.h"
#include "columnar_cid_registry.h"
#include "columnar_compat.h"
#include "access/detoast.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "access/xact.h"
#include "storage/procarray.h"
#include "catalog/pg_authid.h"	/* BOOTSTRAP_SUPERUSERID (#2275 review) */
#include "catalog/pg_type.h"
#include "executor/tuptable.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "storage/latch.h"
#include "libpq/pqsignal.h"
#include "port/atomics.h"
#include "port/pg_bitutils.h"
#include "postmaster/bgworker.h"
#include "storage/dsm.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lmgr.h"
#include "storage/lock.h"
#include "storage/predicate.h"
#include "storage/proc.h"		/* LockTimeout (#2271) */
#include "storage/shm_toc.h"
#include "tcop/tcopprot.h"
#if PG_VERSION_NUM >= 160000
#include "utils/wait_event.h"	/* PG_WAIT_EXTENSION */
#else
#include "pgstat.h"
#endif
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/fmgroids.h"
#include "utils/fmgrprotos.h"
#include "utils/guc.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/rangetypes.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/typcache.h"

/*
 * The encoding-descriptor entry and header lengths must equal the field widths
 * columnar_encdesc.h packs and columnar_reader.c parses. If a field is added or
 * a width changed without updating these, a reader stride lands mid-field; pin it
 * at compile time so the mismatch is a build error, not a DATA_CORRUPTED at read.
 */
StaticAssertDecl(COLUMNAR_NATIVE_ENCDESC_ENTRY_LEN == 1 + 3 * (int) sizeof(uint32),
				 "encdesc entry length drifted from its field widths");
StaticAssertDecl(COLUMNAR_NATIVE_ENCDESC_HEADER_LEN == 2 + (int) sizeof(uint32),
				 "encdesc header length drifted from its field widths");

#ifndef DSM_HANDLE_INVALID
#define DSM_HANDLE_INVALID 0
#endif

/*
 * The most value bytes one row group buffers, summed over its columns (#2071).
 *
 * Every buffer the writer builds is a StringInfo, and a StringInfo cannot pass
 * MaxAllocSize (1 GB). A chunk group's value stream holds one column's values,
 * the flush copies a column's streams into one region and encodes it, and the
 * row group's data is every column's chunk in one buffer. Row counts alone
 * bound none of these: 150000 rows of 8 KB put 1.2 GB into one column. So the
 * writer also closes a row group before a row would take it past this many
 * bytes. Every chunk group is part of its row group, so this bounds each value
 * stream too. 256 MB leaves room for an encoding or a block codec that makes
 * data larger, and matches the export cap, PGC_EXPORT_GROUP_BYTES_MAX (#1811).
 */
#define PGC_WRITE_GROUP_BYTES_MAX	((uint64) 256 * 1024 * 1024)

/*
 * The most bytes one row's values may take, uncompressed, summed over its
 * columns (#2178). PGC_WRITE_ROW_BYTES_MAX is in columnar.h, beside the test
 * setting that may lower it.
 *
 * A row larger than PGC_WRITE_GROUP_BYTES_MAX gets a row group of its own, but
 * the flush still builds that row group's column chunks in one buffer, and a
 * buffer cannot pass MaxAllocSize. Before this limit, a row whose values summed
 * past 1 GB failed partway through its flush with PostgreSQL's raw buffer error,
 * or the backend was killed for memory first. So the writer measures the row
 * before it buffers anything and refuses it with 54000.
 *
 * A value is counted at the size it takes in the value stream: its
 * uncompressed size with a 4-byte header (toast_raw_datum_size), which reads
 * only the header, so a TOASTed value is measured without being detoasted. The
 * limit sits 16 MiB under MaxAllocSize. The block codecs allocate their
 * worst-case output first, which for a 1 GB input is about 4 MB over it, and a
 * column that holds a null adds one byte of validity bitmap per row.
 *
 * A value in a column whose zone map keeps a minimum and a maximum may take at
 * most half the row limit. A one-row chunk's zone-map row holds that value
 * twice, once as the minimum and once as the maximum, and the catalog row is
 * built in one allocation too. Before this, a 600 MB text value failed in that
 * allocation with "invalid memory alloc request size", after the row group's
 * data had been written.
 */
static uint64
row_bytes_limit(void)
{
	if (pgcolumnar_row_bytes_limit_test > 0)
		return (uint64) pgcolumnar_row_bytes_limit_test;
	return PGC_WRITE_ROW_BYTES_MAX;
}

/* -------------------------------------------------------------------------
 * #445 slice 3: dispatch the per-column flush across background workers.
 *
 * One input DSM segment carries every column's flush_one_column input (the
 * slice-2 serialize_column_input blobs) plus the shared FSST verdict cache;
 * N workers claim columns off an atomic counter, run flush_one_column, and
 * publish their results in a per-worker OUTPUT segment whose handle they store
 * in their slot. The backend waits, collects every DONE worker's columns, and
 * completes any column a worker did not finish serially in-process, so the set
 * of columns written is always exactly [0, natts) -- slot starvation or a
 * worker error degrades to the serial path, never to a wrong row count.
 * ------------------------------------------------------------------------- */
#define PFLUSH_MAGIC		0x50464c53	/* 'PFLS' */
#define PFLUSH_KEY_HEADER	0
#define PFLUSH_KEY_INPUTS	1
#define PFLUSH_KEY_INOFFS	2
#define PFLUSH_KEY_VERDICTS 3
#define PFLUSH_KEY_SLOTS	4
#define PFLUSH_KEY_CLAIM	5
#define PFLUSH_KEY_ATTRS	6
#define PFLUSH_MAX_WORKERS	8

typedef enum PflushState
{
	PFLUSH_PENDING = 0,			/* not finished (also: worker never started) */
	PFLUSH_DONE,				/* columns written; outHandle is valid */
	PFLUSH_FAILED				/* worker caught an error; see errmsg */
} PflushState;

typedef struct PflushWorkerSlot
{
	pg_atomic_uint32 state;		/* PflushState */
	dsm_handle	outHandle;		/* this worker's OUTPUT segment (valid on DONE) */
	uint32		outLen;			/* its byte length */
	int			sqlerrcode;
	char		errmsg[512];
	char		errdetail[512];	/* passed on to the backend's WARNING (#2256) */
	char		errhint[256];	/* passed on to the backend's WARNING (#2256) */
	pg_atomic_uint32 running;	/* 1 once the worker holds its run lock (#2256) */
} PflushWorkerSlot;

typedef struct PflushHeader
{
	Oid			dbid;
	Oid			roleid;			/* the caller's user id, with secContext */
	int			secContext;
	Oid			authid;			/* the authenticated user, which workers connect as below 17 (#1585) */
	bool		roleIsSuperuser;	/* roleid's superuser flag, for the worker's session user */
	uint64		storageId;
	uint64		groupNumber;
	uint64		rowCount;
	int			validityBytes;
	int			encodeEffort;
	int			compressionType;
	int			compressionLevel;
	int			natts;
	int			nworkers;
	bool		bloomEnabled;
	uint32		runLockKey;		/* names this flush's run locks (#2256) */
	int			lockTimeout;	/* the caller's lock_timeout in ms, applied by each worker (#2271) */

	/*
	 * Byte-identity: these encoding GUCs are read live inside flush_one_column
	 * (and its encoder), not captured into the write state, so a worker -- a
	 * fresh backend that never saw the launching session's SET -- would encode
	 * different bytes than the serial path under a non-default session value.
	 * Thread the launcher's live values so the worker reproduces them exactly.
	 */
	int			fsstVerdictReuse;
	int			fsstMinGainPercent;
	int			encodingSampleRows;
} PflushHeader;

/* KEY_VERDICTS: the FSST verdict cache, one seed per column (#472). */
typedef struct PflushVerdict
{
	int8		verdict;
	int32		age;
} PflushVerdict;

/*
 * How many bytes of a column chunk to run through both candidates when deciding
 * whether FSST still pays once the block compressor has had its turn.
 *
 * Bounded because the buffer is a copy of bytes already resident. Set from
 * measurement rather than taste: on four text shapes at 300,000 rows, deciding
 * over 256 kB (the table's training sample) gets one of them backwards, 1 MB
 * gets all four right but lands 4% off the best size on one, and 4 MB matches
 * the answer a whole-chunk decision gives on every shape. Four shapes is what
 * this was calibrated on, so treat it as a floor that worked rather than a
 * tuned optimum -- if a shape is found where it decides wrong, raise it.
 *
 * It trades write time for that accuracy, because the bytes judged here are
 * FSST-encoded once to judge them and again per vector when the answer is yes.
 * Medians of three at 300,000 rows, against main: 4 MB costs 12% on 's' || g
 * and 63% on the e-mail shape while matching main's size on both; 1 MB costs
 * nothing measurable on either but writes the e-mail shape 4% larger. Both are
 * roughly 4x faster than main on high-entropy text, which is where the encoding
 * was pure waste. Size is the guarantee worth keeping for a storage format, so
 * the larger value is the default; lowering it here is the throughput trade.
 */
#define COLUMNAR_FSST_DECIDE_CAP (4 * 1024 * 1024)

/*
 * Direct comparison kinds for the zone min/max (issue #155).
 *
 * Tracking a chunk's min and max costs two comparisons per value per column, and
 * routing each through fmgr is most of what they cost: removing min/max tracking
 * entirely saved 15% of a five-int-column load, where the comparison itself is a
 * subtraction. These are the types whose stored Datum can be read as a C value
 * and compared without a collation. Anything else keeps the fmgr path.
 *
 * float4 and float8 are deliberately NOT here, and the reason is worth keeping
 * whatever else changes. btree float ordering puts NaN above every other value, which a C
 * comparison gets wrong: every comparison against NaN is false, so NaN would read
 * as equal and never become a chunk's maximum. A zone map with a maximum that is
 * too low makes the reader skip a row group that does hold matching rows, and the
 * query silently returns fewer rows. A path that compares to answer one
 * predicate could take the shortcut, because it does not build stored bounds
 * that a later scan trusts; this one does, so it cannot.
 */
typedef enum PgColumnarFastCmp
{
	COLUMNAR_FASTCMP_NONE = 0,
	COLUMNAR_FASTCMP_I16,
	COLUMNAR_FASTCMP_I32,
	COLUMNAR_FASTCMP_I64
} PgColumnarFastCmp;

/* per-column, per-write-state facts needed for the min/max skip list */
typedef struct PgColumnarColumnDef
{
	bool		orderable;		/* type has a default btree comparison proc */
	FmgrInfo	cmpFn;			/* the comparison proc, when orderable */
	Oid			collation;		/* collation to compare under */
	PgColumnarFastCmp fastCmp;	/* direct comparison, when the type allows */

	/*
	 * Range column (#1144): the zone map also records the greatest UPPER bound,
	 * which is the statistic overlap and containment need and which the btree
	 * min/max cannot supply. A range type is already `orderable` -- its cmp proc
	 * exists, which is why a range column already carries min/max -- so this is a
	 * second accumulator on a path that already runs, not a new path.
	 *
	 * rangeTce is the RANGE type's cache entry, needed by range_deserialize.
	 * The bound itself is a value of the ELEMENT type, so it is compared with the
	 * element's cmp proc and encoded with the element's byval/len.
	 */
	bool		isRange;
	TypeCacheEntry *rangeTce;
	FmgrInfo	elemCmpFn;
	Oid			elemCollation;
	bool		elemByVal;
	int16		elemLen;

	/*
	 * int2/int4 column: its exact sum fits an int64 accumulator, so the zone map
	 * carries a per-vector and per-chunk sum for the zone-map-only aggregate (D5).
	 * Other summable types (int8, numeric, float) are left with a null zone sum.
	 */
	bool		summableInt;

	/*
	 * Bloom-filter support (I7): hashable and non-collatable, so a value's hash
	 * is collation-independent and a probe of the same type is consistent. Only
	 * such columns accumulate hashes for a per-chunk bloom filter.
	 */
	bool		bloomable;
	FmgrInfo	hashFn;
	Oid			hashCollation;	/* collation to hash under (InvalidOid if none) */
	FmgrInfo	sketchFn;		/* extended hash for the column's sketch (#1309) */
	Oid			sketchCollation;

	/*
	 * Cached FSST keep/drop verdict and how many row groups have reused it
	 * (#472). COLUMNAR_FSST_UNKNOWN is the palloc0 default, so a fresh write
	 * state always asks once. The cache lives exactly as long as the write
	 * state, which is one statement: nothing is persisted and no on-disk
	 * structure changes.
	 */
	int8		fsstVerdict;
	int			fsstVerdictAge;
} PgColumnarColumnDef;

/* one column's two streams within one chunk group */
typedef struct ColumnChunkBuffer
{
	StringInfoData valueStream;
	StringInfoData existsStream;
	uint64		valueCount;

	/* running min/max of the non-null values seen in this chunk */
	bool		hasMinMax;
	Datum		minValue;		/* held in the stripe context */
	Datum		maxValue;

	/*
	 * Running greatest upper bound of a range column's values (#1144), with the
	 * three states the format carries: nothing seen, a bound, or "some value is
	 * unbounded above, so this unit can never be pruned on its upper side".
	 * An EMPTY range contributes neither -- it overlaps nothing and must not
	 * raise the bound -- which is why upper_inf() and isempty() are asked
	 * explicitly rather than testing the bound for NULL, since upper() is NULL
	 * for both and they need opposite treatment.
	 */
	bool		hasMaxUpper;
	bool		upperUnbounded;
	Datum		maxUpper;		/* element-type value, held in the stripe context */

	/* running exact sum of non-null int2/int4 values (zone map, D5) */
	int64		sum;

	/* accumulated 4-byte value hashes for the per-chunk bloom filter (I7) */
	StringInfoData hashBuf;

	/*
	 * Byte offset into valueStream where each row's value begins, indexed by the
	 * row's position within the chunk group. A null row records the offset it
	 * would have had, so the lookup needs no null accounting.
	 *
	 * NULL until the first buffered fetch of this chunk group builds it, and
	 * maintained on append after that. A load that never fetches never builds it
	 * and pays nothing, which is deliberate: the insert path is what #155 is
	 * about, and this exists only for the fetch path (#212).
	 */
	uint32	   *valOffsets;
	uint64		valOffsetsLen;
	uint64		valOffsetsCap;
} ColumnChunkBuffer;

/* one chunk group: all columns for a horizontal slice of rows */
typedef struct ChunkGroupBuffer
{
	uint64		rowCount;
	ColumnChunkBuffer *columns;		/* array [natts] */
} ChunkGroupBuffer;

struct PgColumnarWriteState
{
	Oid			relid;
	SubTransactionId subid;			/* subtransaction that owns the buffer */

	/*
	 * The owner's transaction id, set by each append if it has one (#2101). The
	 * buffer is flushed in its owner, so this is the xmin its row group will
	 * carry, and an index fetch of a buffered row answers it before the flush.
	 * Cleared when a commit hands the buffer to the parent, whose id the flush
	 * will then stamp; the parent's next append sets it again.
	 */
	TransactionId xid;

	/*
	 * Set while the buffer's rows are on disk under a subtransaction BELOW the
	 * owner, written by a read in that subtransaction (#1360); invalid otherwise.
	 * The buffer is kept until that subtransaction resolves: committed into the
	 * owner, the rows are the owner's and the buffer is dropped; aborted, the
	 * catalog rows go and the kept buffer is flushed again under the owner.
	 */
	SubTransactionId flushedUnder;

	/*
	 * Set once a read below the owner has had to write this buffer out (#1403
	 * review). The owner's next append then writes the buffer at once, under the
	 * owner, and clears it, so each read costs one write of the rows since the
	 * last and every row is written at most twice. Kept instead, the buffer grew
	 * with each row and every abort's re-write covered every earlier row
	 * (quadratic); eager until the statement ended, one early read made every
	 * later row its own row group.
	 */
	bool		eagerFlush;

	/*
	 * #2486: set while the buffer is half-way through a change -- a row being
	 * appended, or the buffer being flushed -- to the subtransaction current
	 * when the change began; invalid otherwise. Both run the column types' own
	 * support functions (the hash for the bloom, the comparison for min/max), and
	 * one of those may run a query. That query's ExecutorEnd, or a read of this
	 * table inside it, would flush this buffer from under the change: the flush
	 * reset the stripe context PgColumnarWriteRow was still writing into, and a
	 * nested flush wrote the row group a second time. A busy buffer is left to
	 * the flush that follows the change instead (see write_state_enter).
	 */
	SubTransactionId busyUnder;
	TupleDesc	tupdesc;			/* copy owned by writeContext */
	int			natts;

	/*
	 * True when `tupdesc` is relid's on-disk descriptor, so a #445-slice-3
	 * parallel-flush worker may flush its columns, from the attributes the
	 * backend copies into the shared segment (#2072). Set only by the base
	 * writer; false (fail-closed) for a projection's inner writer, whose tupdesc
	 * is a synthetic {rownumber, proj cols...} descriptor that does NOT match its
	 * base-table relid -- those flush on the serial path, which is
	 * byte-identical.
	 */
	bool		tupdescIsRel;
	int			stripeRowLimit;
	int			chunkGroupRowLimit;
	int			compressionType;	/* columnar.compression at open time */
	int			compressionLevel;	/* columnar.compression_level at open time */
	bool		bloomEnabled;		/* columnar.enable_bloom_filter at open time */
	int			encodeEffort;		/* per-table encode_effort at open time */
	uint64		storageId;

	/*
	 * pg_class.relfilenode when the state was opened (#2067). Every rewrite
	 * changes it, so a mismatch is the cheap sign that the table may have new
	 * storage and new column types since; PgColumnarGetWriteState then checks
	 * the storage id, which needs a metapage read.
	 */
	Oid			relfilenode;
	PgColumnarColumnDef *colDefs;		/* array [natts], in writeContext */

	/*
	 * #1309: one HyperLogLog register array per column named in sketch_columns,
	 * NULL for every other column, filled as rows are written and written out and
	 * cleared at each row-group flush. The leader keeps them, so a parallel flush
	 * writes the same sketch as a serial one. NULL as a whole for a projection's
	 * writer: a projection's storage gets no sketch.
	 */
	uint8	  **sketchRegs;

	MemoryContext writeContext;		/* all that this state owns, itself included */
	MemoryContext stripeContext;	/* reset after each stripe flush */

	List	   *chunkGroups;		/* list of ChunkGroupBuffer* */
	ChunkGroupBuffer *currentGroup;
	uint64		stripeRowCount;
	uint64		stripeValueBytes;	/* bytes the buffered rows add, #2071 */

	/*
	 * Reservation for the stripe currently being buffered (spec 2.2, 6). The
	 * stripe id and the first row number are reserved eagerly, when the first
	 * row of a stripe is buffered, so every row has a stable row number (and
	 * item pointer) at insert time for indexing. haveReservation is false
	 * between stripes; the file offset is reserved separately at flush.
	 */
	bool		haveReservation;
	uint64		stripeId;
	uint64		stripeFirstRowNumber;

	/*
	 * Which command wrote which rows of the buffered stripe (#2247), as runs:
	 * run i covers rows cidRunFirst[i] up to the next run's first row, and was
	 * written by cidRunCid[i]. Command ids only rise within one buffer, because
	 * a statement's buffers are flushed when it ends, so the rows a snapshot
	 * may see are always a prefix. writerCid is the id the table AM passed for
	 * the row being written, or InvalidCommandId for a path that passes none
	 * (a rewrite), whose rows are visible to every snapshot as before. In
	 * writeContext; emptied with the stripe, kept with a kept flush (#1360).
	 */
	CommandId	writerCid;
	int			nCidRuns;
	int			cidRunsSize;
	uint64	   *cidRunFirst;
	CommandId  *cidRunCid;

	/*
	 * Every stripe id this write state has reserved, appended as it is reserved
	 * (issue #311). The online reclustering path needs to know which row groups
	 * it wrote, and no property of the group tells it: a concurrent inserter's
	 * group takes a number above the retired ones exactly as the rewrite's own
	 * output does, and its row numbers can fall inside the rewrite's range,
	 * because reservations interleave. Recording the reservations is the only
	 * exact answer. One append per stripe, against the flush that follows it.
	 *
	 * A plain array of uint64 rather than a List: a stripe id is 64 bits and
	 * lappend_int would truncate it on a storage that has outlived INT_MAX
	 * stripes.
	 */
	uint64	   *reservedStripeIds;
	int			nReservedStripeIds;
	int			reservedStripeIdsSize;

	/*
	 * Phase 2 (gap 26): additional projections fanned out from this relation's
	 * inserts. projWriters hangs off the base write state so it shares the
	 * (relid, subid) lifecycle -- flush, discard, subxact abort/promote all
	 * follow the base automatically. projInited guards the one-time catalog
	 * lookup that builds the list.
	 */
	bool		projInited;
	List	   *projWriters;	/* list of PgColumnarProjWriter * */
};

/* per-backend registry of pending write states, in PgColumnarWriteContext */
static MemoryContext PgColumnarWriteContext = NULL;
static List *PgColumnarWriteStates = NIL;

/*
 * Counts the entries that left that list. A flush runs the column types'
 * comparison functions, and one that runs SQL can remove any entry. A walk that
 * flushes compares this after each entry and starts again if it changed: its
 * position is no longer right, and an entry already written has no rows left.
 */
static uint64 PgColumnarWriteStateRemovals = 0;
static void write_state_removed(PgColumnarWriteState *ws);

/*
 * #445 slice 3 GUC: dispatch the per-column flush across background workers.
 * Off by default so the merged behaviour is unchanged; the parallel path is
 * opt-in for testing (slice 4 makes it the measured, eventually-default
 * control). Externed in columnar.h; the DefineCustomBoolVariable lives with the
 * other GUCs in columnar_tableam.c.
 */
bool		pgcolumnar_parallel_flush = false;

static void pgcolumnar_flush_row_group(PgColumnarWriteState *writeState);
static void flush_row_group(PgColumnarWriteState *writeState, bool keep);
static void reset_stripe(PgColumnarWriteState *writeState);
static void flush_ws_projections(PgColumnarWriteState *writeState);
static void flush_ws_projections_ext(PgColumnarWriteState *writeState, bool keep);
static void reset_ws_projections(PgColumnarWriteState *writeState);
static bool ws_has_projection_rows(PgColumnarWriteState *writeState);
static ChunkGroupBuffer *pgcolumnar_start_chunk_group(PgColumnarWriteState *writeState);
static uint64 *grow_uint64_array(uint64 *arr, int oldSize, int newSize);
static void pgcolumnar_init_col_defs(PgColumnarWriteState *writeState);
static void pgcolumnar_init_sketches(PgColumnarWriteState *writeState, Oid relid);
static void build_column_def(Form_pg_attribute att, bool bloomEnabled,
							 MemoryContext cxt, PgColumnarColumnDef *def);

/* bgworker entry: found by name via RegisterDynamicBackgroundWorker (#445 slice 3) */
PGDLLEXPORT void pgcolumnar_parallel_flush_worker(Datum main_arg);

/*
 * pgcolumnar_cmp_value
 *		Compare two values of a column under its ordering, taking the direct
 *		route when the type allows one and fmgr otherwise. The integer kinds
 *		reproduce their btree comparison exactly, so which route is taken can
 *		never change the answer.
 */
static inline int32
pgcolumnar_cmp_value(PgColumnarColumnDef *def, Datum a, Datum b)
{
	switch (def->fastCmp)
	{
		case COLUMNAR_FASTCMP_I16:
			{
				int16		x = DatumGetInt16(a);
				int16		y = DatumGetInt16(b);

				return (x < y) ? -1 : (x > y) ? 1 : 0;
			}
		case COLUMNAR_FASTCMP_I32:
			{
				int32		x = DatumGetInt32(a);
				int32		y = DatumGetInt32(b);

				return (x < y) ? -1 : (x > y) ? 1 : 0;
			}
		case COLUMNAR_FASTCMP_I64:
			{
				int64		x = DatumGetInt64(a);
				int64		y = DatumGetInt64(b);

				return (x < y) ? -1 : (x > y) ? 1 : 0;
			}
		case COLUMNAR_FASTCMP_NONE:
			break;
	}

	return DatumGetInt32(FunctionCall2Coll(&def->cmpFn, def->collation, a, b));
}

/*
 * build_column_def
 *		Resolve one column's skip metadata into *def: the btree comparison proc
 *		(for the per-chunk min/max skip list, spec 7.2) and the hash proc (for
 *		the per-chunk bloom filter, I7), plus the direct-comparison kind and the
 *		int2/int4 summable flag. fmgr procs are copied into `cxt` (the caller's
 *		long-lived context). A dropped column is left fully zero.
 *
 *		Extracted from pgcolumnar_init_col_defs (#445 slice 3) so the flush
 *		workers reconstruct a column's def with byte-for-byte the same logic the
 *		backend's write-state setup uses -- worker and backend must agree exactly
 *		or the stored bytes diverge. *def is zeroed first, so a caller may pass a
 *		stack def; the FSST verdict cache (fsstVerdict/Age) is seeded separately.
 */
static void
build_column_def(Form_pg_attribute att, bool bloomEnabled, MemoryContext cxt,
				 PgColumnarColumnDef *def)
{
	TypeCacheEntry *tce;

	memset(def, 0, sizeof(PgColumnarColumnDef));

	if (att->attisdropped)
		return;

	tce = lookup_type_cache(att->atttypid,
							TYPECACHE_CMP_PROC_FINFO |
							TYPECACHE_HASH_PROC_FINFO);

	/*
	 * A range column also summarises its greatest UPPER bound (#1144). The
	 * element type's comparison and storage facts come from the range type's own
	 * cache entry; TYPECACHE_RANGE_INFO is what populates rngelemtype, and asking
	 * for the element's cmp proc separately is what makes rngelemtype->cmp_proc_finfo
	 * valid to copy. Multiranges are NOT handled here: they are a different
	 * deserialisation and the measurement that justifies this one did not cover
	 * them, so they keep today's behaviour rather than an untested new one.
	 */
	if (type_is_range(att->atttypid))
	{
		TypeCacheEntry *rtce = lookup_type_cache(att->atttypid,
												 TYPECACHE_RANGE_INFO);

		if (rtce->rngelemtype != NULL)
		{
			TypeCacheEntry *etce =
				lookup_type_cache(rtce->rngelemtype->type_id,
								  TYPECACHE_CMP_PROC_FINFO);

			if (OidIsValid(etce->cmp_proc_finfo.fn_oid))
			{
				def->isRange = true;
				def->rangeTce = rtce;
				fmgr_info_copy(&def->elemCmpFn, &etce->cmp_proc_finfo, cxt);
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
				def->elemCollation = rtce->rng_collation;
				def->elemByVal = etce->typbyval;
				def->elemLen = etce->typlen;
			}
		}
	}

	if (OidIsValid(tce->cmp_proc_finfo.fn_oid))
	{
		def->orderable = true;
		fmgr_info_copy(&def->cmpFn, &tce->cmp_proc_finfo, cxt);
		def->collation = att->attcollation;

		/*
		 * Resolve a direct comparison where the type permits one. These
		 * compare byte-for-byte under any collation, so the fast path
		 * cannot disagree with the operator it replaces; the zone map it
		 * feeds is read back through the same ordering.
		 */
		switch (att->atttypid)
		{
			case INT2OID:
				def->fastCmp = COLUMNAR_FASTCMP_I16;
				break;
			case INT4OID:
			case DATEOID:
				def->fastCmp = COLUMNAR_FASTCMP_I32;
				break;
			case INT8OID:
			case TIMESTAMPOID:
			case TIMESTAMPTZOID:
				def->fastCmp = COLUMNAR_FASTCMP_I64;
				break;
			default:
				def->fastCmp = COLUMNAR_FASTCMP_NONE;
				break;
		}
	}

	/* int2/int4: exact sum fits int64, carried in the zone map (D5) */
	def->summableInt =
		(att->atttypid == INT2OID || att->atttypid == INT4OID);

	/*
	 * Bloom filter for hashable columns whose collation is safe (I7, gap
	 * 25): non-collatable types and deterministic collations, so a value
	 * hashes consistently between this build and an equality probe. A
	 * nondeterministic collation is left unbloomed.
	 */
	if (bloomEnabled &&
		OidIsValid(tce->hash_proc_finfo.fn_oid) &&
		PgColumnarCollationIsDeterministic(att->attcollation))
	{
		def->bloomable = true;
		fmgr_info_copy(&def->hashFn, &tce->hash_proc_finfo, cxt);
		def->hashCollation = att->attcollation;
	}
}

/*
 * pgcolumnar_unsketchable_reason
 *		Why a column cannot carry a sketch (#1309), or NULL when it can. The ONE
 *		predicate, used by set_options (through pgcolumnar_check_sketch_column)
 *		and by the writer, so the two cannot disagree: the type needs an extended
 *		hash, and a collatable value a deterministic collation, or two values
 *		equal under the collation would hash apart and count twice.
 */
static const char *
pgcolumnar_unsketchable_reason(Form_pg_attribute att)
{
	TypeCacheEntry *tce = lookup_type_cache(att->atttypid, TYPECACHE_HASH_EXTENDED_PROC_FINFO);

	if (!OidIsValid(tce->hash_extended_proc_finfo.fn_oid))
		return psprintf("its type %s has no extended hash function",
						format_type_be(att->atttypid));
	if (!PgColumnarCollationIsDeterministic(att->attcollation))
		return "its collation is nondeterministic";
	return NULL;
}

PG_FUNCTION_INFO_V1(pgcolumnar_check_sketch_column);

/*
 * pgcolumnar_check_sketch_column
 *		SQL: pgcolumnar.check_sketch_column(regclass, name). Raises 0A000 when the
 *		named column cannot carry a sketch; set_options calls it for each column
 *		of sketch_columns, after its own existence check.
 */
Datum
pgcolumnar_check_sketch_column(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	Name		col = PG_GETARG_NAME(1);
	HeapTuple	tup = SearchSysCacheAttName(relid, NameStr(*col));
	const char *why;

	if (!HeapTupleIsValid(tup))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_COLUMN),
				 errmsg("column \"%s\" of relation \"%s\" does not exist",
						NameStr(*col), get_rel_name(relid))));
	why = pgcolumnar_unsketchable_reason((Form_pg_attribute) GETSTRUCT(tup));
	ReleaseSysCache(tup);
	if (why != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("column \"%s\" cannot have a sketch: %s", NameStr(*col), why)));
	PG_RETURN_VOID();
}

/*
 * pgcolumnar_init_sketches
 *		Give each column named in the relation's sketch_columns option a register
 *		array (#1309). set_options refuses a column that cannot be sketched; one
 *		that became unsketchable since (a type changed under it) is skipped here
 *		rather than refused, so the option cannot block a write.
 */
static void
pgcolumnar_init_sketches(PgColumnarWriteState *writeState, Oid relid)
{
	List	   *names;
	ListCell   *lc;

	if (!PgColumnarSketchCatalogPresent())
		return;
	names = PgColumnarReadSketchColumns(relid);
	if (names == NIL)
		return;

	writeState->sketchRegs = MemoryContextAllocZero(writeState->writeContext,
													sizeof(uint8 *) * writeState->natts);
	foreach(lc, names)
	{
		const char *name = (const char *) lfirst(lc);
		int			c;

		for (c = 0; c < writeState->natts; c++)
		{
			Form_pg_attribute att = TupleDescAttr(writeState->tupdesc, c);
			TypeCacheEntry *tce;

			if (att->attisdropped || strcmp(NameStr(att->attname), name) != 0)
				continue;
			if (pgcolumnar_unsketchable_reason(att) == NULL)
			{
				tce = lookup_type_cache(att->atttypid, TYPECACHE_HASH_EXTENDED_PROC_FINFO);
				fmgr_info_copy(&writeState->colDefs[c].sketchFn,
							   &tce->hash_extended_proc_finfo, writeState->writeContext);
				writeState->colDefs[c].sketchCollation = att->attcollation;
				writeState->sketchRegs[c] =
					MemoryContextAllocZero(writeState->writeContext, PGC_SKETCH_REGISTERS);
			}
			break;
		}
	}
}

/*
 * pgcolumnar_init_col_defs
 *		Allocate and fill writeState->colDefs: for each column, resolve the btree
 *		comparison proc (for the per-chunk min/max skip list, spec 7.2) and the
 *		hash proc (for the per-chunk bloom filter, I7). Shared by the base writer
 *		and the projection writer so both carry skip metadata.
 */
static void
pgcolumnar_init_col_defs(PgColumnarWriteState *writeState)
{
	int			c;

	writeState->colDefs = palloc0(sizeof(PgColumnarColumnDef) * writeState->natts);

	for (c = 0; c < writeState->natts; c++)
	{
		Form_pg_attribute att = TupleDescAttr(writeState->tupdesc, c);

		build_column_def(att, writeState->bloomEnabled, writeState->writeContext,
						 &writeState->colDefs[c]);
	}
}

/*
 * PgColumnarWriteStateStripeCount
 *		How many stripe reservations this write state has taken so far (#311).
 *
 *		A caller that wants to know which groups IT wrote records this before
 *		its writes and takes the tail afterwards, because PgColumnarGetWriteState
 *		can hand back a state that already holds another statement's entries.
 */
int
PgColumnarWriteStateStripeCount(PgColumnarWriteState *ws)
{
	return ws->nReservedStripeIds;
}

/*
 * PgColumnarWriteStateStripeIds
 *		The stripe ids this write state has reserved, in reservation order.
 *		Points at the write state's own array, which stays valid until the
 *		transaction ends.
 */
uint64 *
PgColumnarWriteStateStripeIds(PgColumnarWriteState *ws, int *n)
{
	*n = ws->nReservedStripeIds;
	return ws->reservedStripeIds;
}

/*
 * grow_uint64_array
 *		Enlarge (or first allocate) an array of uint64 in the current context.
 */
static uint64 *
grow_uint64_array(uint64 *arr, int oldSize, int newSize)
{
	if (arr == NULL)
		return (uint64 *) palloc(sizeof(uint64) * newSize);
	Assert(newSize > oldSize);
	return (uint64 *) repalloc(arr, sizeof(uint64) * newSize);
}

/*
 * write_state_descriptor_matches
 *		True when every column of the write state's descriptor has the type,
 *		typmod and collation the relation's descriptor has now. The caller has
 *		already checked that the column counts match. equalRowTypes would do
 *		this, but it first appeared in PostgreSQL 17.
 */
static bool
write_state_descriptor_matches(TupleDesc have, TupleDesc now)
{
	for (int i = 0; i < now->natts; i++)
	{
		Form_pg_attribute a = TupleDescAttr(have, i);
		Form_pg_attribute b = TupleDescAttr(now, i);

		if (a->atttypid != b->atttypid ||
			a->atttypmod != b->atttypmod ||
			a->attcollation != b->attcollation)
			return false;
	}
	return true;
}

/*
 * PgColumnarGetWriteState
 *		Find or create the pending write state for a relation.
 */
PgColumnarWriteState *
PgColumnarGetWriteState(Relation rel)
{
	Oid			relid = RelationGetRelid(rel);
	SubTransactionId subid = GetCurrentSubTransactionId();
	ListCell   *lc;
	MemoryContext oldContext;
	MemoryContext stateContext;
	PgColumnarWriteState *writeState;

	/*
	 * A write state is keyed by (relation, subtransaction) so that a buffer
	 * never mixes rows written under different subtransactions. That keeps the
	 * rollback of a subtransaction a simple matter of dropping its buffers
	 * (spec 9).
	 */
	foreach(lc, PgColumnarWriteStates)
	{
		writeState = (PgColumnarWriteState *) lfirst(lc);
		if (writeState->relid != relid || writeState->subid != subid)
			continue;

		/*
		 * The descriptor is snapshotted when the buffer is opened, so a buffer
		 * that predates an ALTER TABLE ... ADD COLUMN in this same transaction
		 * still has the old column count and silently drops every value written
		 * into the new column: the flushed chunks carry the old shape, and the
		 * reader then serves the column's missing value for those rows. Nothing
		 * else invalidates the buffer, since the write state registers no
		 * relcache callback.
		 *
		 * The buffered rows are correct under the descriptor they were written
		 * with, so flush them under it and open a new buffer for the new shape.
		 *
		 * A rewrite that keeps the column count is the other way the state goes
		 * stale (#2067). ALTER COLUMN TYPE, or any rewrite through a transient
		 * table, gives the table new storage and possibly new column types. A
		 * reused state flushed into the retired storage, so COMMIT lost the rows
		 * without an error; and a by-value Datum encoded under the old by-reference
		 * descriptor was dereferenced as a pointer. A rewrite always changes the
		 * relfilenode, so that is the trigger to look closer.
		 *
		 * A type or collation change that needs no rewrite (int4 to oid, a new
		 * collation on a text column) keeps the relfilenode but changes the
		 * descriptor. A reused state computed chunk min and max under the old
		 * type or collation, so a filtered read pruned the chunk that holds the
		 * match (#2067). Compare each column's type, typmod and collation too.
		 */
		if (writeState->natts == RelationGetDescr(rel)->natts &&
			writeState->relfilenode == RelationGetForm(rel)->relfilenode &&
			write_state_descriptor_matches(writeState->tupdesc, RelationGetDescr(rel)))
			return writeState;

		/*
		 * New storage: forget the state rather than flush it. Its storage is
		 * retired, and the rewrite already flushed its rows before copying them
		 * (the scan begins with a flush). Same storage: a new column count, or
		 * a type or collation change without a rewrite. Its rows belong to live
		 * storage and are correct under the descriptor they were written with:
		 * flush them under it.
		 */
		if (writeState->storageId == PgColumnarStorageId(rel))
		{
			if (writeState->stripeRowCount > 0)
				pgcolumnar_flush_row_group(writeState);
			flush_ws_projections(writeState);
		}

		/* by pointer: the flush may have run SQL that changed the list */
		if (list_member_ptr(PgColumnarWriteStates, writeState))
		{
			PgColumnarWriteStates = list_delete_ptr(PgColumnarWriteStates, writeState);
			write_state_removed(writeState);
		}
		break;
	}

	/*
	 * An unlogged table that crash recovery reset names storage 0 until a
	 * writer moves it to a fresh id (#2105). That move records the declared
	 * projections, which can open write states of its own, so look again
	 * afterwards rather than add a second state for this relation.
	 */
	if (PgColumnarPrepareUnloggedWrite(rel))
		return PgColumnarGetWriteState(rel);

	/*
	 * Before this write reaches a unique index insert, whose fetch reads the
	 * catalog under the btree leaf lock (#2447).
	 */
	PgColumnarLockIndexFetchCatalogs();

	if (PgColumnarWriteContext == NULL)
		PgColumnarWriteContext = AllocSetContextCreate(TopTransactionContext,
													 "columnar write",
													 ALLOCSET_DEFAULT_SIZES);

	/*
	 * All that the buffer owns is in a context of its own, so one that is dropped
	 * at the end of its block leaves nothing until commit (#2690).
	 */
	stateContext = AllocSetContextCreate(PgColumnarWriteContext,
										 "columnar write state",
										 ALLOCSET_DEFAULT_SIZES);
	oldContext = MemoryContextSwitchTo(stateContext);

	writeState = palloc0(sizeof(PgColumnarWriteState));
	writeState->writeContext = stateContext;
	writeState->writerCid = InvalidCommandId;
	writeState->relid = relid;
	writeState->subid = subid;
	/* CopyConstr (not CopyEntry) so attgenerated is preserved: the flush skips
	 * writing a chunk for virtual generated columns (attgenerated 'v'), which
	 * CreateTupleDescCopy would clear. */
	writeState->tupdesc = CreateTupleDescCopyConstr(RelationGetDescr(rel));
	writeState->natts = writeState->tupdesc->natts;
	writeState->tupdescIsRel = true;	/* matches relid, so workers may flush it */
	writeState->stripeRowLimit = pgcolumnar_stripe_row_limit;
	writeState->chunkGroupRowLimit = pgcolumnar_chunk_group_row_limit;
	writeState->compressionType = pgcolumnar_compression;
	writeState->compressionLevel = pgcolumnar_compression_level;

	/*
	 * Whether to build bloom filters at all, captured here with the other
	 * write-time settings rather than consulted per row, so one stripe is
	 * written under one decision.
	 */
	writeState->bloomEnabled = pgcolumnar_enable_bloom_filter;
	writeState->encodeEffort = COLUMNAR_ENCODE_EFFORT_FULL;
	writeState->storageId = PgColumnarStorageId(rel);
	writeState->relfilenode = RelationGetForm(rel)->relfilenode;

	/*
	 * Per-table options (spec 7.4) override the instance-wide GUC defaults for
	 * this relation's writes. They are read at write-state creation, so a value
	 * set with pgcolumnar.set_options takes effect for subsequent
	 * inserts (spec 9).
	 */
	{
		PgColumnarOptions opts;

		if (PgColumnarReadOptions(relid, &opts))
		{
			if (opts.stripeRowLimitSet)
				writeState->stripeRowLimit = opts.stripeRowLimit;
			if (opts.chunkGroupRowLimitSet)
				writeState->chunkGroupRowLimit = opts.chunkGroupRowLimit;
			if (opts.compressionSet)
				writeState->compressionType = opts.compressionType;
			if (opts.compressionLevelSet)
				writeState->compressionLevel = opts.compressionLevel;
			if (opts.encodeEffortSet)
				writeState->encodeEffort = opts.encodeEffort;
		}
	}

	pgcolumnar_init_col_defs(writeState);
	pgcolumnar_init_sketches(writeState, relid);

	writeState->stripeContext = AllocSetContextCreate(stateContext,
													  "columnar stripe",
													  ALLOCSET_DEFAULT_SIZES);
	writeState->chunkGroups = NIL;
	writeState->currentGroup = NULL;
	writeState->stripeRowCount = 0;
	writeState->stripeValueBytes = 0;
	writeState->haveReservation = false;
	writeState->stripeId = 0;
	writeState->stripeFirstRowNumber = 0;
	writeState->reservedStripeIds = NULL;
	writeState->nReservedStripeIds = 0;
	writeState->reservedStripeIdsSize = 0;

	/* the list outlives the buffer */
	MemoryContextSwitchTo(PgColumnarWriteContext);
	PgColumnarWriteStates = lappend(PgColumnarWriteStates, writeState);

	MemoryContextSwitchTo(oldContext);

	return writeState;
}

/*
 * PgColumnarEnsureStorageRow
 *		Create the native storage catalog row for `rel` if it does not exist,
 *		and one for each of its projections, with exactly the metadata a normal
 *		flush would record. Used by pgcolumnar.parallel_copy's coordinator to
 *		pre-create and commit the storage rows before launching concurrent
 *		loaders, so each loader (with pgcolumnar_bulk_parallel_writer set) sees
 *		them committed and skips the storage-row creation lock. Idempotent --
 *		PgColumnarInsertNativeStorageRow returns if the row already exists.
 *
 *		THE PROJECTIONS NEED IT AS MUCH AS THE BASE (#2161). Every loader fans
 *		its rows out to each projection, and a projection's flush records that
 *		projection's own storage row. A projection that holds no rows yet has
 *		none, so the first loader to flush it took the creation lock, and its
 *		PREPARE TRANSACTION kept the lock. The next loader to flush the same
 *		projection waited for it, while the coordinator waited for that loader
 *		before it would COMMIT PREPARED. A prepared transaction never waits, so
 *		the deadlock detector saw no cycle and the load ran until cancelled.
 *		A projection's writer takes its row group limit from the base write
 *		state, so its row gets the base's limit, as a one-loader load records.
 */
void
PgColumnarEnsureStorageRow(Relation rel)
{
	NativeStorageMetadata s;
	int			stripeRowLimit = pgcolumnar_effective_stripe_row_limit(RelationGetRelid(rel));
	uint64		baseStorageId = PgColumnarStorageId(rel);
	ListCell   *lc;

	s.storageId = baseStorageId;
	s.relationOid = RelationGetRelid(rel);
	s.formatVersion = COLUMNAR_NATIVE_FORMAT_VERSION;
	s.vectorLength = COLUMNAR_NATIVE_VECTOR_LENGTH;
	s.rowGroupLimit = stripeRowLimit;
	PgColumnarInsertNativeStorageRow(&s);

	foreach(lc, PgColumnarListProjections(baseStorageId))
	{
		PgColumnarProjection *p = (PgColumnarProjection *) lfirst(lc);

		if (p->projectionId == 0)
			continue;			/* the base projection is the table's own storage */
		s.storageId = p->projStorageId;
		PgColumnarInsertNativeStorageRow(&s);
	}
}

/*
 * buffered_note_offset
 *		Record where the next row's value begins, if this column is tracking
 *		offsets at all.
 *
 * Returns immediately when the array does not exist, which is the case for every
 * write that is never fetched from. The array is created only by
 * buffered_build_offsets, on the first buffered fetch of the chunk group.
 */
static void
buffered_note_offset(ColumnChunkBuffer *col, MemoryContext cxt, uint32 off)
{
	if (col->valOffsets == NULL)
		return;

	if (col->valOffsetsLen >= col->valOffsetsCap)
	{
		MemoryContext old = MemoryContextSwitchTo(cxt);

		col->valOffsetsCap *= 2;
		col->valOffsets = repalloc(col->valOffsets,
								   sizeof(uint32) * col->valOffsetsCap);
		MemoryContextSwitchTo(old);
	}
	col->valOffsets[col->valOffsetsLen++] = off;
}

/*
 * buffered_build_offsets
 *		Walk the column's value stream once and record where every row's value
 *		begins, so later fetches can address a row instead of walking to it.
 *
 * This is the O(n) pass that used to run on *every* fetch. Decoded values are
 * thrown away here, so they are built in a scratch context that is deleted at
 * the end rather than left in the stripe context.
 */
static void
buffered_build_offsets(ColumnChunkBuffer *col, Form_pg_attribute att,
					   MemoryContext cxt, uint64 rowCount)
{
	MemoryContext old;
	MemoryContext scratch;
	char	   *cursor = col->valueStream.data;
	uint64		i;

	old = MemoryContextSwitchTo(cxt);
	col->valOffsetsCap = Max(rowCount, 64);
	col->valOffsets = palloc(sizeof(uint32) * col->valOffsetsCap);
	col->valOffsetsLen = 0;
	MemoryContextSwitchTo(old);

	scratch = AllocSetContextCreate(CurrentMemoryContext,
									"columnar buffered offsets",
									ALLOCSET_SMALL_SIZES);

	for (i = 0; i < rowCount; i++)
	{
		/*
		 * Bounded by chunk_group_row_limit, which is user-settable, so this pass
		 * is a cancellation point for the same reason the decoders are. It is
		 * also on the unique-check fetch path, which had no interrupt check at
		 * all before #220 and still has none below pgcolumnar_fetch_row.
		 */
		CHECK_FOR_INTERRUPTS();

		col->valOffsets[col->valOffsetsLen++] =
			(uint32) (cursor - col->valueStream.data);

		if (col->existsStream.data[i])
			(void) PgColumnarDecodeValue(att, &cursor,
										 col->valueStream.data + col->valueStream.len,
										 scratch);
	}

	MemoryContextDelete(scratch);
}

/*
 * pgcolumnar_start_chunk_group
 *		Begin a new chunk group inside the current stripe, allocated in the
 *		stripe memory context.
 */
static ChunkGroupBuffer *
pgcolumnar_start_chunk_group(PgColumnarWriteState *writeState)
{
	MemoryContext oldContext = MemoryContextSwitchTo(writeState->stripeContext);
	ChunkGroupBuffer *group = palloc0(sizeof(ChunkGroupBuffer));
	int			c;

	group->rowCount = 0;
	group->columns = palloc0(sizeof(ColumnChunkBuffer) * writeState->natts);
	for (c = 0; c < writeState->natts; c++)
	{
		initStringInfo(&group->columns[c].valueStream);
		initStringInfo(&group->columns[c].existsStream);
		initStringInfo(&group->columns[c].hashBuf);
		group->columns[c].valueCount = 0;
	}

	writeState->chunkGroups = lappend(writeState->chunkGroups, group);
	writeState->currentGroup = group;

	MemoryContextSwitchTo(oldContext);
	return group;
}

/*
 * row_value_bytes
 *		An upper bound on the bytes one row adds to its value streams. A varlena
 *		is measured without detoasting it: toast_raw_datum_size reads only the
 *		header, and the encoder stores the value with a full 4-byte header.
 */
static uint64
row_value_bytes(PgColumnarWriteState *writeState, Datum *values, bool *nulls)
{
	uint64		bytes = 0;
	int			c;

	for (c = 0; c < writeState->natts; c++)
	{
		Form_pg_attribute att = TupleDescAttr(writeState->tupdesc, c);

		if (nulls[c])
			continue;
		if (att->attlen == -1)
			bytes += (uint64) toast_raw_datum_size(values[c]) + VARHDRSZ;
		else if (att->attlen > 0)
			bytes += (uint64) att->attlen;
	}
	return bytes;
}

/*
 * write_state_note_cid
 *		Start a new command-id run at rowNumber when the writer's command id
 *		differs from the last run's (#2247).
 */
static void
write_state_note_cid(PgColumnarWriteState *writeState, uint64 rowNumber)
{
	int			n = writeState->nCidRuns;
	MemoryContext old;

	if (n > 0 && writeState->cidRunCid[n - 1] == writeState->writerCid)
		return;
	old = MemoryContextSwitchTo(writeState->writeContext);
	if (n >= writeState->cidRunsSize)
	{
		int			newSize = writeState->cidRunsSize == 0 ? 4 : writeState->cidRunsSize * 2;

		writeState->cidRunFirst = grow_uint64_array(writeState->cidRunFirst,
													writeState->cidRunsSize, newSize);
		if (writeState->cidRunCid == NULL)
			writeState->cidRunCid = palloc(sizeof(CommandId) * newSize);
		else
			writeState->cidRunCid = repalloc(writeState->cidRunCid,
											 sizeof(CommandId) * newSize);
		writeState->cidRunsSize = newSize;
	}
	writeState->cidRunFirst[n] = rowNumber;
	writeState->cidRunCid[n] = writeState->writerCid;
	writeState->nCidRuns = n + 1;
	MemoryContextSwitchTo(old);
}

/*
 * write_state_row_cid
 *		The command id that wrote a buffered row: the last run starting at or
 *		before it. Runs are in row order, so a binary search finds it.
 */
static CommandId
write_state_row_cid(PgColumnarWriteState *ws, uint64 rowNumber)
{
	int			lo = 0;
	int			hi = ws->nCidRuns - 1;
	int			found = -1;

	while (lo <= hi)
	{
		int			mid = (lo + hi) / 2;

		if (ws->cidRunFirst[mid] <= rowNumber)
		{
			found = mid;
			lo = mid + 1;
		}
		else
			hi = mid - 1;
	}
	return found < 0 ? InvalidCommandId : ws->cidRunCid[found];
}

/*
 * PgColumnarWriteRowCid
 *		PgColumnarWriteRow for the table AM, which knows the writing command's
 *		id and records it for the row (#2247).
 */
uint64
PgColumnarWriteRowCid(PgColumnarWriteState *writeState, Relation rel,
					  Datum *values, bool *nulls, CommandId cid)
{
	volatile uint64 rowNumber = 0;

	writeState->writerCid = cid;
	PG_TRY();
	{
		rowNumber = PgColumnarWriteRow(writeState, rel, values, nulls);
	}
	PG_FINALLY();
	{
		writeState->writerCid = InvalidCommandId;
	}
	PG_END_TRY();
	return rowNumber;
}

/*
 * check_row_fits
 *		Refuse, with 54000, a row the flush could not hold (#2178): one whose
 *		values take more than row_bytes_limit() bytes uncompressed, or one with a
 *		value of more than half that in a column whose zone map keeps a minimum
 *		and a maximum. Reads each varlena's header only, so it allocates nothing.
 */
/*
 * write_state_enter / write_state_leave
 *		Bracket a change to the buffer during which a column type's support
 *		function may run (#2486). Every flush from outside the change skips a
 *		busy buffer and leaves it to the flush after the change: the statement's
 *		own end, the row-group limit, or commit. A read of the table inside the
 *		change therefore does not see the rows the statement has buffered so far
 *		(heap's would, through an index on the type; docs/limitations.md says so
 *		and hash_fn_query pins it). They are all there once the statement ends.
 *
 *		Four other flushes do not check the mark: PgColumnarGetWriteState,
 *		PgColumnarWriteStateAfterAppend, PgColumnarResetProjectionWritersForRelation
 *		and PgColumnarFlushAllPendingWrites. The last runs only at pre-commit, and
 *		the others only through a write or DDL, none of which a change runs. If one
 *		is ever reached inside a change, write_state_enter in the flush it makes
 *		raises an error rather than writing through a half-built row.
 *
 *		No PG_TRY: an error out of the change aborts the subtransaction it began
 *		in, or one above it. The buffer is either that subtransaction's, and is
 *		dropped with it, or an enclosing one's written by a kept flush (#1360),
 *		and PgColumnarWriteStateDiscardSubXact clears the mark when that
 *		subtransaction aborts. A subtransaction begun and aborted INSIDE the
 *		change (a plpgsql EXCEPTION block in the hash function) is younger than
 *		the mark, which stays.
 */
static inline bool
write_state_busy(PgColumnarWriteState *ws)
{
	return ws->busyUnder != InvalidSubTransactionId;
}

static void
write_state_enter(PgColumnarWriteState *ws)
{
	/* every caller checks first; this turns a missed one into an error, not a crash */
	if (write_state_busy(ws))
		elog(ERROR, "pgcolumnar write buffer of relation %u re-entered", ws->relid);
	ws->busyUnder = GetCurrentSubTransactionId();
}

static void
write_state_leave(PgColumnarWriteState *ws)
{
	ws->busyUnder = InvalidSubTransactionId;
}

/*
 * write_state_removed
 *		To call for each entry taken out of PgColumnarWriteStates: count it, and
 *		free the buffer. One whose change is still running keeps its memory until
 *		the transaction ends, because that change goes on using it.
 */
static void
write_state_removed(PgColumnarWriteState *ws)
{
	PgColumnarWriteStateRemovals++;
	if (!write_state_busy(ws))
		MemoryContextDelete(ws->writeContext);
}

static void
check_row_fits(PgColumnarWriteState *writeState, Relation rel,
			   Datum *values, bool *nulls)
{
	uint64		rowLimit = row_bytes_limit();
	uint64		valueLimit = rowLimit / 2;
	uint64		total = 0;
	uint64		widest = 0;
	int			widestCol = -1;
	int			c;

	for (c = 0; c < writeState->natts; c++)
	{
		Form_pg_attribute att = TupleDescAttr(writeState->tupdesc, c);
		uint64		bytes;

		if (nulls[c])
			continue;
		if (att->attlen == -1)
			bytes = (uint64) toast_raw_datum_size(values[c]);
		else if (att->attlen > 0)
			bytes = (uint64) att->attlen;
		else
			continue;

		if (writeState->colDefs[c].orderable && bytes > valueLimit)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("value in column \"%s\" of pgcolumnar table \"%s\" is too big: size %llu, maximum size %llu",
							NameStr(att->attname), RelationGetRelationName(rel),
							(unsigned long long) bytes,
							(unsigned long long) valueLimit),
					 errdetail("A column with a minimum and a maximum in its zone map holds a value of at most half the %llu bytes a row may take, because the zone map stores the value twice.",
							   (unsigned long long) rowLimit),
					 errhint("Store values this large in a heap table.")));

		total += bytes;
		if (bytes > widest)
		{
			widest = bytes;
			widestCol = c;
		}
	}

	if (total > rowLimit)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("row is too big for pgcolumnar table \"%s\": size %llu, maximum size %llu",
						RelationGetRelationName(rel),
						(unsigned long long) total,
						(unsigned long long) rowLimit),
				 errdetail("The size counts each value uncompressed. The largest value is in column \"%s\", %llu bytes.",
						   NameStr(TupleDescAttr(writeState->tupdesc, widestCol)->attname),
						   (unsigned long long) widest),
				 errhint("Store the largest values in a heap table, or split the row across tables.")));
}

/*
 * PgColumnarWriteRow
 *		Append one row to the current stripe, opening a new chunk group when
 *		the current one is full and flushing the stripe when it reaches the
 *		stripe row limit. Returns the stable 1-based row number assigned to the
 *		row (spec 6), so the caller can set the row's item pointer for indexing.
 */
uint64
PgColumnarWriteRow(PgColumnarWriteState *writeState, Relation rel,
				 Datum *values, bool *nulls)
{
	ChunkGroupBuffer *group;
	uint64		rowNumber;
	uint64		rowBytes;
	int			c;

	/*
	 * A write into this table from a support function its own write is
	 * running (#2486): the row in progress is half in the buffer, so a second
	 * one cannot go in beside it.
	 */
	if (write_state_busy(writeState))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("cannot write to table \"%s\" from a function called while a row of it is being written",
						RelationGetRelationName(rel)),
				 errhint("A hash or comparison function of one of the table's column types writes to the table.")));

	/*
	 * Refuse a row the flush could not hold before anything else (#2178): no
	 * earlier row group is flushed, no row number is reserved and no value is
	 * detoasted or buffered for it, so a savepoint rollback leaves nothing.
	 */
	check_row_fits(writeState, rel, values, nulls);

	/*
	 * Close the row group first if this row would take its buffered values past
	 * PGC_WRITE_GROUP_BYTES_MAX (#2071). A row alone in its row group is always
	 * buffered, so a row larger than the cap still gets a row group of its own.
	 * The flush ends the reservation, so the row reserves a fresh one below.
	 */
	rowBytes = row_value_bytes(writeState, values, nulls);
	if (writeState->stripeRowCount > 0 &&
		writeState->stripeValueBytes + rowBytes > PGC_WRITE_GROUP_BYTES_MAX)
		pgcolumnar_flush_row_group(writeState);
	write_state_enter(writeState);
	group = writeState->currentGroup;

	/*
	 * Reserve this stripe's id and row-number range when its first row is
	 * buffered (spec 2.2, 6). A whole stripe_row_limit worth of row numbers is
	 * reserved up front so the stripe's rows are numbered contiguously from
	 * stripeFirstRowNumber; the writer flushes at stripe_row_limit, so the run
	 * is never overrun. Any unused tail (a stripe flushed early) is a gap in
	 * the row-number space, and the space is finite: once it runs out, the
	 * reservation is refused until pgcolumnar.vacuum renumbers the rows
	 * (#2073).
	 */
	if (!writeState->haveReservation)
	{
		PgColumnarReserveRowNumbers(rel, (uint64) writeState->stripeRowLimit,
								  &writeState->stripeId,
								  &writeState->stripeFirstRowNumber);
		writeState->haveReservation = true;

		/*
		 * Record the reservation (#311). Allocated in writeContext, not
		 * stripeContext, because it must outlive the stripe flush that resets
		 * the latter.
		 */
		{
			MemoryContext old = MemoryContextSwitchTo(writeState->writeContext);

			if (writeState->nReservedStripeIds >= writeState->reservedStripeIdsSize)
			{
				int			newSize = writeState->reservedStripeIdsSize == 0
					? 16 : writeState->reservedStripeIdsSize * 2;

				writeState->reservedStripeIds =
					grow_uint64_array(writeState->reservedStripeIds,
									  writeState->reservedStripeIdsSize, newSize);
				writeState->reservedStripeIdsSize = newSize;
			}
			writeState->reservedStripeIds[writeState->nReservedStripeIds++] =
				writeState->stripeId;
			MemoryContextSwitchTo(old);
		}
	}

	rowNumber = writeState->stripeFirstRowNumber + writeState->stripeRowCount;
	write_state_note_cid(writeState, rowNumber);

	if (group == NULL ||
		group->rowCount >= (uint64) writeState->chunkGroupRowLimit)
		group = pgcolumnar_start_chunk_group(writeState);

	for (c = 0; c < writeState->natts; c++)
	{
		ColumnChunkBuffer *col = &group->columns[c];
		Form_pg_attribute att = TupleDescAttr(writeState->tupdesc, c);

		/*
		 * Where this row's value starts, recorded before it is written. Only
		 * costs anything once a buffered fetch has built the array; see
		 * buffered_note_offset.
		 */
		buffered_note_offset(col, writeState->stripeContext,
							 (uint32) col->valueStream.len);

		if (nulls[c])
		{
			appendStringInfoChar(&col->existsStream, 0);
		}
		else
		{
			Datum		v = values[c];
			struct varlena *flat = NULL;

			/*
			 * Detoast a varlena ONCE per row and reuse the flattened Datum for
			 * everything below. It is otherwise flattened up to four times -- by
			 * the encoder, the bloom hash, and each of the two min/max
			 * comparisons -- and for a toasted (compressed) value each of those
			 * is a full decompression, which #445's profile saw as detoast_attr
			 * on the write path. pg_detoast_datum returns the same pointer for an
			 * already-flat value, so the uncompressed common case copies and
			 * frees nothing; non-varlena types skip it entirely.
			 */
			if (att->attlen == -1)
			{
				flat = pg_detoast_datum((struct varlena *) DatumGetPointer(v));
				v = PointerGetDatum(flat);
			}

			appendStringInfoChar(&col->existsStream, 1);
			PgColumnarEncodeValue(&col->valueStream, att, v);
			col->valueCount++;

			/* accumulate the value's hash for the per-chunk bloom filter (I7) */
			if (writeState->colDefs[c].bloomable)
			{
				uint32		h = DatumGetUInt32(
					FunctionCall1Coll(&writeState->colDefs[c].hashFn,
									  writeState->colDefs[c].hashCollation,
									  v));

				appendBinaryStringInfo(&col->hashBuf, (char *) &h, sizeof(uint32));
			}

			/*
			 * #1309: the row group's HyperLogLog sketch. The low PGC_SKETCH_LOG2M
			 * bits of the type's extended hash (seed 0) pick the register; its
			 * value is the rank of the first set bit in the rest, kept as a max.
			 * Pinned by native_sketch: the registers are on disk, and merged with
			 * ones other builds wrote.
			 */
			if (writeState->sketchRegs != NULL && writeState->sketchRegs[c] != NULL)
				pgc_sketch_add(writeState->sketchRegs[c],
							   DatumGetUInt64(FunctionCall2Coll(&writeState->colDefs[c].sketchFn,
																writeState->colDefs[c].sketchCollation,
																v, Int64GetDatum(0))));

			/* maintain the per-chunk exact int sum for the zone map (D5) */
			if (writeState->colDefs[c].summableInt)
				col->sum += (att->atttypid == INT2OID)
					? (int64) DatumGetInt16(v)
					: (int64) DatumGetInt32(v);

			/* maintain the per-chunk min/max for orderable types */
			if (writeState->colDefs[c].orderable)
			{
				PgColumnarColumnDef *def = &writeState->colDefs[c];
				MemoryContext oldContext =
					MemoryContextSwitchTo(writeState->stripeContext);

				if (!col->hasMinMax)
				{
					col->minValue = datumCopy(v, att->attbyval, att->attlen);
					col->maxValue = datumCopy(v, att->attbyval, att->attlen);
					col->hasMinMax = true;
				}
				else
				{
					/*
					 * A value above the running maximum cannot also be below the
					 * running minimum, so the second comparison is only needed
					 * when the first does not settle it. Testing the maximum
					 * first makes the ascending case -- which is what a bulk load
					 * of a serial or timestamp column produces -- cost one
					 * comparison per value instead of two.
					 */
					int32		cmpMax = pgcolumnar_cmp_value(def, v,
														   col->maxValue);

					if (cmpMax > 0)
					{
						if (!att->attbyval)
							pfree(DatumGetPointer(col->maxValue));
						col->maxValue = datumCopy(v, att->attbyval, att->attlen);
					}
					else if (pgcolumnar_cmp_value(def, v, col->minValue) < 0)
					{
						if (!att->attbyval)
							pfree(DatumGetPointer(col->minValue));
						col->minValue = datumCopy(v, att->attbyval, att->attlen);
					}
				}

				MemoryContextSwitchTo(oldContext);
			}

			/*
			 * Maintain the per-chunk greatest UPPER bound for a range column
			 * (#1144). This runs BEFORE the flattened copy is freed below,
			 * because the bound points into the range value and is copied into
			 * the stripe context here.
			 *
			 * The three cases are asked explicitly rather than derived from a
			 * NULL bound, because upper() is NULL for BOTH an empty range and an
			 * unbounded one and they need opposite treatment: an empty range
			 * overlaps nothing and must not raise the bound, while an unbounded
			 * one must stop this unit ever being pruned on its upper side.
			 */
			if (writeState->colDefs[c].isRange)
			{
				PgColumnarColumnDef *def = &writeState->colDefs[c];
				RangeType  *r = DatumGetRangeTypeP(v);
				RangeBound	rlower;
				RangeBound	rupper;
				bool		rempty;

				range_deserialize(def->rangeTce, r, &rlower, &rupper, &rempty);

				if (rempty)
				{
					/* contributes no bound in either direction */
				}
				else if (rupper.infinite)
				{
					col->hasMaxUpper = true;
					col->upperUnbounded = true;
				}
				else if (!col->upperUnbounded)
				{
					MemoryContext upperContext =
						MemoryContextSwitchTo(writeState->stripeContext);

					if (!col->hasMaxUpper)
					{
						col->maxUpper = datumCopy(rupper.val, def->elemByVal,
												  def->elemLen);
						col->hasMaxUpper = true;
					}
					else if (DatumGetInt32(FunctionCall2Coll(&def->elemCmpFn,
															def->elemCollation,
															rupper.val,
															col->maxUpper)) > 0)
					{
						if (!def->elemByVal)
							pfree(DatumGetPointer(col->maxUpper));
						col->maxUpper = datumCopy(rupper.val, def->elemByVal,
												  def->elemLen);
					}

					MemoryContextSwitchTo(upperContext);
				}
			}

			/*
			 * Free the flattened copy if detoasting made one. Everything above
			 * has consumed it: the encoder and bloom copied the bytes out, and
			 * min/max datumCopy'd into the stripe context. Nothing was allocated
			 * when the value was already flat (flat == the original pointer).
			 */
			if (flat != NULL && (char *) flat != DatumGetPointer(values[c]))
				pfree(flat);
		}
	}

	group->rowCount++;
	writeState->stripeRowCount++;
	/*
	 * IfAny: an append never assigns an id, which a parallel worker may not do.
	 * tuple_insert, multi_insert and tuple_update assign it before they append,
	 * as heap does; a path that has not leaves this invalid, and a read of the
	 * row's xmin before the flush then fails as before rather than guess.
	 */
	writeState->xid = GetCurrentTransactionIdIfAny();
	writeState->stripeValueBytes += rowBytes;
	write_state_leave(writeState);

	if (writeState->stripeRowCount >= (uint64) writeState->stripeRowLimit)
		pgcolumnar_flush_row_group(writeState);

	return rowNumber;
}

/*
 * PgColumnarBufferedRowByNumber
 *		Reconstruct a single row that is still held in an unflushed write buffer,
 *		addressed by its row number (spec 6). Returns true and fills values/nulls
 *		(by-reference values copied into the current memory context) when the row
 *		is present in a pending stripe buffer for this relation; false otherwise.
 *
 *		This lets an index fetch see rows written earlier in the same statement
 *		but not yet flushed, which is what makes a unique constraint reject two
 *		duplicate rows inserted by a single statement: the btree uniqueness check
 *		fetches the first row's item pointer while both rows are still buffered.
 *		It reads only process-local memory, so it acquires no locks and is safe
 *		to call while the caller holds an index buffer lock.
 */
/*
 * PgColumnarBufferedRowXmin
 *		The xmin a row still in this transaction's write buffer will have once it
 *		is flushed (#2101): its owner's id, since the buffer is flushed in its
 *		owner. InvalidTransactionId when no buffer holds the row, or when its
 *		buffer was handed to a parent that has not appended since; the caller
 *		then has no answer and must not guess.
 */
TransactionId
PgColumnarBufferedRowXmin(Relation rel, uint64 rowNumber)
{
	Oid			relid = RelationGetRelid(rel);
	ListCell   *lc;

	foreach(lc, PgColumnarWriteStates)
	{
		PgColumnarWriteState *ws = (PgColumnarWriteState *) lfirst(lc);

		if (ws->relid == relid && ws->haveReservation &&
			rowNumber >= ws->stripeFirstRowNumber &&
			rowNumber < ws->stripeFirstRowNumber + ws->stripeRowCount)
			return ws->xid;
	}
	return InvalidTransactionId;
}

bool
PgColumnarBufferedRowByNumber(Relation rel, uint64 rowNumber, Snapshot snapshot,
							Datum *values, bool *nulls)
{
	Oid			relid = RelationGetRelid(rel);
	MemoryContext target = CurrentMemoryContext;
	ListCell   *lc;

	foreach(lc, PgColumnarWriteStates)
	{
		PgColumnarWriteState *ws = (PgColumnarWriteState *) lfirst(lc);
		uint64		offset;
		uint64		accumulated;
		ListCell   *glc;

		if (ws->relid != relid || !ws->haveReservation)
			continue;
		if (rowNumber < ws->stripeFirstRowNumber ||
			rowNumber >= ws->stripeFirstRowNumber + ws->stripeRowCount)
			continue;

		/*
		 * A row written by this snapshot's own command, or a later one, is not
		 * there for it (#2247). An MVCC snapshot only: the unique check's dirty
		 * snapshot and a trigger's re-fetch under SnapshotAny see every row.
		 */
		if (!PgColumnarCidVisible(snapshot, write_state_row_cid(ws, rowNumber)))
			return false;

		offset = rowNumber - ws->stripeFirstRowNumber;

		accumulated = 0;
		foreach(glc, ws->chunkGroups)
		{
			ChunkGroupBuffer *group = (ChunkGroupBuffer *) lfirst(glc);
			uint64		posInGroup;
			int			c;

			if (offset >= accumulated + group->rowCount)
			{
				accumulated += group->rowCount;
				continue;
			}

			posInGroup = offset - accumulated;

			for (c = 0; c < ws->natts; c++)
			{
				ColumnChunkBuffer *col = &group->columns[c];
				Form_pg_attribute att = TupleDescAttr(ws->tupdesc, c);
				char	   *existsBytes = col->existsStream.data;
				char	   *cursor;

				/*
				 * Address the row rather than walking to it.
				 *
				 * This loop used to decode and discard every earlier value in
				 * the chunk group, for every column, on every fetch, purely to
				 * advance the cursor. _bt_check_unique() calls this once per
				 * candidate while a statement buffers rows, so the cost was
				 * O(rows x columns) per fetch and quadratic across a statement.
				 * That is what pinned a core for three days in #212.
				 *
				 * The offsets are built once per chunk group on the first fetch
				 * and maintained on append after that, so a load that never
				 * fetches still pays nothing.
				 */
				if (col->valOffsets == NULL ||
					col->valOffsetsLen < group->rowCount)
					buffered_build_offsets(col, att, ws->stripeContext,
										   group->rowCount);

				cursor = col->valueStream.data + col->valOffsets[posInGroup];

				if (existsBytes[posInGroup])
				{
					values[c] = PgColumnarDecodeValue(att, &cursor,
													  col->valueStream.data + col->valueStream.len,
													  target);
					nulls[c] = false;
				}
				else
				{
					values[c] = (Datum) 0;
					nulls[c] = true;
				}
			}

			return true;
		}
	}

	return false;
}

/* rowNumber is in ws and in no row group: a kept buffer (#1360) is on disk too */
static bool
write_state_only_holds(PgColumnarWriteState *ws, uint64 rowNumber)
{
	return ws->haveReservation &&
		ws->flushedUnder == InvalidSubTransactionId &&
		rowNumber >= ws->stripeFirstRowNumber &&
		rowNumber < ws->stripeFirstRowNumber + ws->stripeRowCount;
}

/*
 * PgColumnarRowIsBuffered
 *		True when rowNumber is still in an unflushed write buffer of rel, so no
 *		row group covers it yet. A kept buffer (#1360) is on disk under a deeper
 *		subtransaction and does not count. Reads process-local memory only.
 */
bool
PgColumnarRowIsBuffered(Relation rel, uint64 rowNumber)
{
	Oid			relid = RelationGetRelid(rel);
	ListCell   *lc;

	foreach(lc, PgColumnarWriteStates)
	{
		PgColumnarWriteState *ws = (PgColumnarWriteState *) lfirst(lc);

		if (ws->relid == relid && write_state_only_holds(ws, rowNumber))
			return true;
	}

	return false;
}

/*
 * PgColumnarAnyRowBuffered
 *		Does this transaction's write buffer hold a row of [firstRow, lastRow]?
 */
bool
PgColumnarAnyRowBuffered(Relation rel, uint64 firstRow, uint64 lastRow)
{
	Oid			relid = RelationGetRelid(rel);
	ListCell   *lc;

	foreach(lc, PgColumnarWriteStates)
	{
		PgColumnarWriteState *ws = (PgColumnarWriteState *) lfirst(lc);

		if (ws->relid == relid && ws->haveReservation &&
			ws->stripeFirstRowNumber <= lastRow &&
			firstRow < ws->stripeFirstRowNumber + ws->stripeRowCount)
			return true;
	}
	return false;
}

/* the same question, for a caller that knows the storage and not the relation */
bool
PgColumnarStorageRowIsBuffered(uint64 storageId, uint64 rowNumber)
{
	ListCell   *lc;

	foreach(lc, PgColumnarWriteStates)
	{
		PgColumnarWriteState *ws = (PgColumnarWriteState *) lfirst(lc);

		if (ws->storageId == storageId && write_state_only_holds(ws, rowNumber))
			return true;
	}

	return false;
}

typedef struct FlushColumnResult
{
	StringInfo	chunk;			/* [validity][finalData] column-chunk bytes; NULL if skipped */
	char	   *descriptor;		/* encoding descriptor bytes; NULL if the column was skipped */
	uint32		descriptorLen;
	int			blockCodec;
	List	   *zoneRows;		/* NativeZoneMapMetadata * for this column (per-vector + whole-chunk) */
	NativeBloomMetadata *bloomRow;	/* per-chunk bloom for this column, or NULL */
} FlushColumnResult;

/*
 * flush_one_column
 *		Produce one column chunk's bytes, descriptor, block codec, zone maps and
 *		bloom from that column's buffered input, reading only its arguments (no
 *		writeState reach-through). The caller assembles the column chunks into the
 *		stripe in column order and performs all I/O and catalog writes. Output is
 *		byte-identical to the in-loop code this was extracted from (#445 slice 1).
 */
static FlushColumnResult
flush_one_column(Form_pg_attribute att, List *chunkGroups,
				 PgColumnarColumnDef *def, uint64 rowCount, int validityBytes,
				 int encodeEffort, int compressionType, int compressionLevel,
				 uint64 storageId, uint64 groupNumber, int columnIndex)
{
	FlushColumnResult result;
	char	   *codecBuf;		/* the block codec's buffer, freed below */
	List	   *zoneRows = NIL;
	NativeBloomMetadata *bloomRow = NULL;
	StringInfo	chunk = makeStringInfo();
	ListCell   *lc;
	uint8	   *validity = (uint8 *) palloc0(validityBytes);
	uint64		rowIdx = 0;
	uint64		presentCount = 0;	/* #1130: rows this chunk actually holds */
	uint8		descFlags = 0;
	StringInfo	encoded = makeStringInfo();
	StringInfo	desc = makeStringInfo();
	StringInfo	rawRegion = makeStringInfo();	/* #1132: the unencoded alternative */
	StringInfo	rawDesc = makeStringInfo();
	uint32		vectorCount = (uint32) list_length(chunkGroups);
	char	   *fsstTable = NULL;	/* chunk-shared FSST table (E3b), or NULL */
	uint32		fsstTableLen = 0;
	char	   *finalData;
	uint32		finalLen;
	int			blockCodec = COLUMNAR_COMPRESSION_NONE;
	int			vec = 0;
	bool		chunkHasMinMax = false;
	bool		chunkHasMaxUpper = false;	/* #1144: folded across this chunk's vectors */
	bool		chunkUpperUnbounded = false;
	Datum		chunkMaxUpper = (Datum) 0;
	Datum		chunkMin = (Datum) 0;
	Datum		chunkMax = (Datum) 0;
	uint64		chunkValueCount = 0;
	int64		chunkSum = 0;

	/*
	 * Virtual generated columns (attgenerated 'v', PostgreSQL 18+) are computed
	 * on read from their base columns and never stored, so writing an all-null
	 * chunk for them wastes space. Skip the chunk entirely: the reader finds no
	 * column_chunk for this column, treats it as absent, and returns its missing
	 * value (NULL via getmissingattr), while the executor expands the generated
	 * expression regardless. A NULL descriptor marks the column skipped for the
	 * column_chunk insertion pass below. ('v' is never set on PG15-17.)
	 */
	if (att->attgenerated == 'v')
	{
		result.chunk = NULL;
		result.descriptor = NULL;
		result.descriptorLen = 0;
		result.blockCodec = COLUMNAR_COMPRESSION_NONE;
		result.zoneRows = NIL;
		result.bloomRow = NULL;
		pfree(validity);
		return result;
	}

	foreach(lc, chunkGroups)
	{
		ChunkGroupBuffer *group = (ChunkGroupBuffer *) lfirst(lc);
		ColumnChunkBuffer *col = &group->columns[columnIndex];
		char	   *existsBytes = col->existsStream.data;
		uint64		i;

		for (i = 0; i < group->rowCount; i++, rowIdx++)
			if (existsBytes[i])
			{
				validity[rowIdx >> 3] |= (uint8) (1 << (rowIdx & 7));
				presentCount++;
			}
	}

	/*
	 * #1130: a chunk with no nulls does not store its bitmap.
	 *
	 * The bitmap is one bit per row and is written HERE, before the block codec
	 * below, which therefore never compresses it -- so an all-present column
	 * stores ceil(rowCount / 8) bytes of 0xFF forever. Measured on a
	 * 1,000,000-row ClickBench table with no null in any of its 105 columns,
	 * that was 16.80% of everything stored; on a column that encodes well it
	 * reaches 99.5% of the page.
	 *
	 * DECIDED FROM presentCount, not from the attribute's NOT NULL flag. What
	 * matters is whether this chunk actually holds a null, which is a property
	 * of the rows written; a nullable column whose rows happen to be complete
	 * gets the saving too, and a NOT NULL constraint added later cannot make an
	 * already-written chunk lie.
	 */
	if (presentCount == rowCount)
		descFlags |= COLUMNAR_ENCDESC_FLAG_NO_VALIDITY;
	else
		appendBinaryStringInfo(chunk, (char *) validity, validityBytes);

	/* descriptor header (columnar_encdesc.h owns the wire layout) */
	PgColumnarEncdescPutHeaderFlags(desc, vectorCount, descFlags);
	PgColumnarEncdescPutHeaderFlags(rawDesc, vectorCount, descFlags);

	/*
	 * E3b: build one FSST symbol table for the whole column chunk from a
	 * bounded sample of its value streams, so the costly table build is paid
	 * once here rather than once per vector. It is stored once as a trailing
	 * descriptor region and reused by every FSST vector below. Non-varlena
	 * columns and columns FSST cannot help leave it NULL.
	 */
	if (att->attlen == -1)
	{
		StringInfoData corpus;
		uint32		sampleLen = 0;
		/* `def` is the enclosing block's, at the top of this per-column
		 * loop. Re-declaring it here shadowed that one, which this project
		 * builds with -Wshadow=compatible-local and treats as an error. */
		bool		reuseVerdict;

		initStringInfo(&corpus);
		foreach(lc, chunkGroups)
		{
			ChunkGroupBuffer *group = (ChunkGroupBuffer *) lfirst(lc);
			ColumnChunkBuffer *col = &group->columns[columnIndex];

			if (col->valueStream.len > 0)
				appendBinaryStringInfo(&corpus, col->valueStream.data,
									   col->valueStream.len);
			if (sampleLen == 0 && corpus.len >= 262144)
				sampleLen = (uint32) corpus.len;	/* matches FSST_SAMPLE_CAP:
													 * train the one per-chunk
													 * table on a broad sample */
			if (corpus.len >= COLUMNAR_FSST_DECIDE_CAP)
				break;
		}
		if (sampleLen == 0)
			sampleLen = (uint32) corpus.len;

		/*
		 * encode_effort = fast skips the FSST substring search entirely:
		 * no symbol table, so no whole-corpus decision below and no
		 * per-vector encode either, since all three are reached only
		 * through a non-NULL fsstTable.
		 *
		 * This is where a text column's write cost lives (issue #155).
		 * Measured on 1,000,000 rows, one text column, the load runs 1.2x
		 * to 5.7x faster without it -- and on five of the seven shapes
		 * measured it produced byte-for-byte identical storage, so that
		 * time bought nothing at all. On the two where FSST does win it
		 * costs 2.7% and 12.2% more space, which is why this is a choice
		 * offered rather than a default changed.
		 */
		/*
		 * Skip the FSST symbol-table build when a cheap distinct probe shows
		 * the dictionary wins outright (#155): the build is the single largest
		 * cost of a text load, and for a low-cardinality column the table is
		 * built and then never used per vector. The probe reads the same corpus
		 * the keep/drop decision uses, and only skips when the dictionary is
		 * viable and wins for every vector, so the stored bytes are identical.
		 */
		/*
		 * Reuse this column's previous verdict when it is young enough
		 * (#472). A HURTS verdict skips the build as well as the question,
		 * since the vectors then take their ordinary encoding, which is
		 * what a freshly taken HURTS would have produced.
		 */
		reuseVerdict = (pgcolumnar_fsst_verdict_reuse > 0 &&
						def->fsstVerdict != COLUMNAR_FSST_UNKNOWN &&
						def->fsstVerdictAge < pgcolumnar_fsst_verdict_reuse);

		if (corpus.len > 0 &&
			encodeEffort != COLUMNAR_ENCODE_EFFORT_FAST &&
			!(reuseVerdict && def->fsstVerdict == COLUMNAR_FSST_HURTS) &&
			!PgColumnarFsstDictWins(corpus.data, (uint32) corpus.len))
			PgColumnarFsstBuildChunkTable(corpus.data, sampleLen, att,
										&fsstTable, &fsstTableLen);

		/*
		 * A table that shrinks every vector can still enlarge the chunk,
		 * because what lands on disk is this stream after the codec below
		 * has run, and FSST codes compress far worse than the text they
		 * replace. Ask before committing to it, and drop the table when the
		 * answer is no: the vectors below then take their ordinary encoding
		 * and skip the FSST attempt altogether, so the check pays for itself
		 * in write time exactly when it saves space.
		 *
		 * This is asked over a much longer run of bytes than the table is
		 * trained on, because the answer moves with volume and the sample
		 * size is not neutral: zstd needs a good deal of FSST output before
		 * it finds the structure in it. Measured on 300,000 e-mail-shaped
		 * rows, the 256 kB training sample says FSST is 24% worse while over
		 * the whole column it is 23% better -- a verdict that is not merely
		 * imprecise but inverted, so no margin on the sample would be safe.
		 */
		if (fsstTable != NULL)
		{
			bool		helps;

			/*
			 * A reused HELPS verdict still builds the table above, because
			 * the table is trained on THIS row group's corpus and stored
			 * with the chunk: reusing the table itself would change the
			 * stored bytes. Only the whole-corpus question is skipped, and
			 * that is the expensive half.
			 */
			if (reuseVerdict)
			{
				helps = (def->fsstVerdict == COLUMNAR_FSST_HELPS);
				def->fsstVerdictAge++;
			}
			else
			{
				/* the measure of #472's caching: one line for each decision (#2653) */
				if (message_level_is_interesting(DEBUG2))
					elog(DEBUG2, "pgcolumnar: FSST decision for column %d over %d bytes",
						 columnIndex, corpus.len);
				helps = PgColumnarFsstHelpsCompressed(corpus.data,
													(uint32) corpus.len,
													fsstTable, fsstTableLen,
													compressionType,
													compressionLevel);
				def->fsstVerdict = helps ? COLUMNAR_FSST_HELPS
					: COLUMNAR_FSST_HURTS;
				def->fsstVerdictAge = 0;
			}

			if (!helps)
			{
				pfree(fsstTable);
				fsstTable = NULL;
				fsstTableLen = 0;
			}
		}
		else if (reuseVerdict && def->fsstVerdict == COLUMNAR_FSST_HURTS)
		{
			/*
			 * The build was skipped on the strength of the cached verdict,
			 * so this row group counts as a reuse too. Without this the age
			 * would never advance on the common path and the bound would
			 * never re-take the verdict.
			 */
			def->fsstVerdictAge++;
		}

		pfree(corpus.data);
	}

	/* encode each vector (chunk group) and record its descriptor entry */
	foreach(lc, chunkGroups)
	{
		ChunkGroupBuffer *group = (ChunkGroupBuffer *) lfirst(lc);
		ColumnChunkBuffer *col = &group->columns[columnIndex];
		char	   *encData;
		uint32		encLen;
		int			encType;
		uint8		entryType;
		uint32		entryValueCount;
		uint32		entryRawLen;

		encType = PgColumnarEncodeChunk(col->valueStream.data,
									  col->valueStream.len, att,
									  col->valueCount, fsstTable, fsstTableLen,
									  &encData, &encLen);

		if (encLen > 0)
			appendBinaryStringInfo(encoded, encData, encLen);

		entryType = (uint8) encType;
		entryValueCount = (uint32) col->valueCount;
		entryRawLen = (uint32) col->valueStream.len;
		PgColumnarEncdescPutEntry(desc, entryType, entryValueCount,
								  entryRawLen, encLen);

		/*
		 * #1132: carry the unencoded alternative alongside. Encoding is chosen
		 * per vector on PRE-codec bytes, but the chunk is stored POST-codec, and
		 * bit-packing whitens a stream the codec was exploiting -- so a vector
		 * that shrank can still enlarge the stored chunk. Building both here
		 * lets the decision be made once, below, at the granularity the codec
		 * actually runs at.
		 *
		 * BUILT ONLY WHEN THE DECISION WILL BE TAKEN. This is a full copy of the
		 * column chunk's value stream, and what a flush holds is already a
		 * sensitivity here -- see the codec-buffer note below, measured on a
		 * 200,000-row load in #1075. With the choice off the copy is not made
		 * and the GUC costs nothing rather than costing memory silently.
		 */
		if (pgcolumnar_enable_post_codec_encoding_choice)
		{
			appendBinaryStringInfo(rawRegion, col->valueStream.data,
								   col->valueStream.len);
			PgColumnarEncdescPutEntry(rawDesc, COLUMNAR_ENCODING_NONE,
									  entryValueCount, entryRawLen, entryRawLen);
		}

		/* per-vector zone map (native spec 7.1, D5) */
		{
			NativeZoneMapMetadata *z = palloc0(sizeof(NativeZoneMapMetadata));

			z->storageId = storageId;
			z->groupNumber = groupNumber;
			z->columnIndex = columnIndex;
			z->vectorIndex = vec;
			z->valueCount = col->valueCount;
			z->nullCount = group->rowCount - col->valueCount;

			if (def->summableInt && col->valueCount > 0)
			{
				z->hasSum = true;
				z->sum = DirectFunctionCall1(int8_numeric,
											 Int64GetDatum(col->sum));
			}

			if (col->hasMinMax)
			{
				StringInfoData mn;
				StringInfoData mx;

				initStringInfo(&mn);
				initStringInfo(&mx);
				PgColumnarEncodeValue(&mn, att, col->minValue);
				PgColumnarEncodeValue(&mx, att, col->maxValue);
				z->hasMinMax = true;
				z->minimum = mn.data;
				z->minimumLen = (uint32) mn.len;
				z->maximum = mx.data;
				z->maximumLen = (uint32) mx.len;

				/* fold into the whole-chunk min/max via the btree cmp proc */
				if (!chunkHasMinMax)
				{
					chunkMin = col->minValue;
					chunkMax = col->maxValue;
					chunkHasMinMax = true;
				}
				else
				{
					if (DatumGetInt32(FunctionCall2Coll(&def->cmpFn,
														def->collation,
														col->minValue,
														chunkMin)) < 0)
						chunkMin = col->minValue;
					if (DatumGetInt32(FunctionCall2Coll(&def->cmpFn,
														def->collation,
														col->maxValue,
														chunkMax)) > 0)
						chunkMax = col->maxValue;
				}
			}

			/*
			 * The greatest upper bound of this VECTOR, and its fold into the
			 * chunk (#1144). Unbounded is absorbing in both directions: one
			 * unbounded value makes the vector unbounded, and one unbounded
			 * vector makes the chunk unbounded, because a unit that contains a
			 * range reaching to infinity can never be ruled out from above.
			 */
			if (col->hasMaxUpper)
			{
				z->hasMaxUpper = true;
				z->upperUnbounded = col->upperUnbounded;

				if (!col->upperUnbounded)
				{
					StringInfoData mu;

					initStringInfo(&mu);
					PgColumnarEncodeValueByLen(&mu, def->elemByVal, def->elemLen,
											   col->maxUpper);
					z->maxUpper = mu.data;
					z->maxUpperLen = (uint32) mu.len;
				}

				if (!chunkHasMaxUpper)
				{
					chunkHasMaxUpper = true;
					chunkUpperUnbounded = col->upperUnbounded;
					chunkMaxUpper = col->maxUpper;
				}
				else if (col->upperUnbounded)
				{
					chunkUpperUnbounded = true;
				}
				else if (!chunkUpperUnbounded &&
						 DatumGetInt32(FunctionCall2Coll(&def->elemCmpFn,
														 def->elemCollation,
														 col->maxUpper,
														 chunkMaxUpper)) > 0)
				{
					chunkMaxUpper = col->maxUpper;
				}
			}

			chunkValueCount += col->valueCount;
			chunkSum += col->sum;
			zoneRows = lappend(zoneRows, z);
		}
		vec++;
	}

	/*
	 * E3b: trailing chunk-shared FSST table region (added at descriptor version
	 * 2, unmoved by version 3, which spends the header's reserved byte).
	 * sharedTableLen is 0 when the chunk has no shared table; FSST vectors
	 * above reference this one table instead of embedding their own.
	 */
	appendBinaryStringInfo(desc, (char *) &fsstTableLen, sizeof(uint32));
	if (fsstTableLen > 0)
		appendBinaryStringInfo(desc, fsstTable, fsstTableLen);

	/*
	 * The unencoded alternative needs the same trailing region, but never a
	 * table: its entries are all COLUMNAR_ENCODING_NONE, so nothing can
	 * reference one. Writing the length unconditionally keeps the exact-length
	 * check in columnar_reader.c:1111-1115 satisfied either way.
	 */
	{
		uint32		noSharedTable = 0;

		appendBinaryStringInfo(rawDesc, (char *) &noSharedTable, sizeof(uint32));
	}

	/* whole-chunk zone map (vector_index -1) */
	{
		NativeZoneMapMetadata *z = palloc0(sizeof(NativeZoneMapMetadata));

		z->storageId = storageId;
		z->groupNumber = groupNumber;
		z->columnIndex = columnIndex;
		z->vectorIndex = -1;
		z->valueCount = chunkValueCount;
		z->nullCount = rowCount - chunkValueCount;

		if (def->summableInt && chunkValueCount > 0)
		{
			z->hasSum = true;
			z->sum = DirectFunctionCall1(int8_numeric,
										 Int64GetDatum(chunkSum));
		}

		if (chunkHasMinMax)
		{
			StringInfoData mn;
			StringInfoData mx;

			initStringInfo(&mn);
			initStringInfo(&mx);
			PgColumnarEncodeValue(&mn, att, chunkMin);
			PgColumnarEncodeValue(&mx, att, chunkMax);
			z->hasMinMax = true;
			z->minimum = mn.data;
			z->minimumLen = (uint32) mn.len;
			z->maximum = mx.data;
			z->maximumLen = (uint32) mx.len;
		}

		/* the chunk's greatest upper bound, folded from its vectors (#1144) */
		if (chunkHasMaxUpper)
		{
			z->hasMaxUpper = true;
			z->upperUnbounded = chunkUpperUnbounded;

			if (!chunkUpperUnbounded)
			{
				StringInfoData mu;

				initStringInfo(&mu);
				PgColumnarEncodeValueByLen(&mu, def->elemByVal, def->elemLen,
										   chunkMaxUpper);
				z->maxUpper = mu.data;
				z->maxUpperLen = (uint32) mu.len;
			}
		}

		zoneRows = lappend(zoneRows, z);
	}

	/* per-column-chunk bloom over hashable values (native spec 7.2, D5b) */
	if (def->bloomable)
	{
		StringInfoData hashes;
		char	   *bloom;
		uint32		bloomLen;

		initStringInfo(&hashes);
		foreach(lc, chunkGroups)
		{
			ChunkGroupBuffer *group = (ChunkGroupBuffer *) lfirst(lc);
			ColumnChunkBuffer *col = &group->columns[columnIndex];

			if (col->hashBuf.len > 0)
				appendBinaryStringInfo(&hashes, col->hashBuf.data,
									   col->hashBuf.len);
		}
		if (hashes.len > 0 &&
			PgColumnarBloomBuild((const uint32 *) hashes.data,
							   hashes.len / sizeof(uint32),
							   &bloom, &bloomLen))
		{
			NativeBloomMetadata *b = palloc0(sizeof(NativeBloomMetadata));

			b->storageId = storageId;
			b->groupNumber = groupNumber;
			b->columnIndex = columnIndex;
			b->filter = bloom;
			b->filterLen = bloomLen;
			bloomRow = b;
		}
	}

	/* optional block codec over the whole encoded region (spec 6) */
	finalData = encoded->data;
	finalLen = encoded->len;
	codecBuf = NULL;
	if (compressionType != COLUMNAR_COMPRESSION_NONE &&
		encoded->len > 0)
	{
		uint32		compLen;
		int			usedType;
		int			usedLevel;

		PgColumnarCompressValueStream(encoded->data, encoded->len,
									compressionType,
									compressionLevel,
									&codecBuf, &compLen,
									&usedType, &usedLevel);
		if (usedType != COLUMNAR_COMPRESSION_NONE)
		{
			finalData = codecBuf;
			finalLen = compLen;
			blockCodec = usedType;
		}

		/*
		 * #1132: THE ENCODING IS CHOSEN PRE-CODEC AND THE CHUNK IS STORED
		 * POST-CODEC, so ask the only question that decides the stored size --
		 * is the encoded region, once compressed, actually smaller than the raw
		 * one compressed? Measured on ClickBench hits_0.parquet, the answer was
		 * no on 16 of 77 fixed-width columns, costing 7.17% of their stored
		 * bytes, and ClientEventTime alone was stored 2.06x larger than raw.
		 *
		 * FSST already decides this way, through PgColumnarFsstHelpsCompressed.
		 * This is the same question asked for the rest.
		 *
		 * ONLY WHEN ENCODING CLAIMED A WIN. `rawRegion->len > encoded->len` is
		 * the cheap precondition: when the encoders all declined, the two
		 * regions are the same bytes and compressing twice would buy nothing.
		 * It also bounds the added cost to chunks where there is a decision to
		 * make.
		 */
		if (pgcolumnar_enable_post_codec_encoding_choice &&
			rawRegion->len > encoded->len)
		{
			char	   *rawCodecBuf = NULL;
			uint32		rawCompLen;
			int			rawUsedType;
			int			rawUsedLevel;

			/*
			 * A stored size is the only thing raw can win on, and only a codec
			 * that ran can win it: rawRegion->len > encoded->len >= finalLen.
			 */
			if (PgColumnarCompressValueStreamBelow(rawRegion->data, rawRegion->len,
												   compressionType,
												   compressionLevel, finalLen,
												   &rawCodecBuf, &rawCompLen,
												   &rawUsedType, &rawUsedLevel))
			{
				/*
				 * Storing it unencoded wins. The descriptor must describe the
				 * bytes actually written, so swap it for the all-NONE one built
				 * alongside; a descriptor that disagrees with its chunk is a
				 * decode error, not a size regression.
				 */
				if (codecBuf != NULL)
					pfree(codecBuf);
				codecBuf = rawCodecBuf;
				finalData = rawCodecBuf;
				finalLen = rawCompLen;
				blockCodec = rawUsedType;
				desc = rawDesc;
			}
		}
	}

	if (finalLen > 0)
		appendBinaryStringInfo(chunk, finalData, finalLen);

	/*
	 * The codec's buffer is dead on BOTH paths, and neither freed it.
	 *
	 * When the codec declines, PgColumnarCompressValueStream returns a palloc'd
	 * COPY of the raw bytes rather than NULL -- its documented contract, so every
	 * caller owns a buffer with the same ownership semantics. This caller never
	 * reads that copy: `finalData` still points at `encoded->data`. When the codec
	 * succeeds, appendBinaryStringInfo above has already copied the bytes into
	 * `chunk`, so the buffer is dead from that line on.
	 *
	 * Either way it is `encoded->len` or fewer bytes -- the whole encoded region of
	 * one column chunk -- left allocated until the row group's flush context is
	 * deleted, with every other column flushing in the meantime. It is bounded
	 * rather than a leak, and it roughly doubles what the flush holds for a column
	 * whose codec declines. Measured on a 200,000-row incompressible load, where
	 * lz4 declines on every chunk (#1075).
	 *
	 * Freed here rather than in each branch so the success path is covered too: a
	 * free placed only in the `declined` arm is the version that reads as complete
	 * and is not.
	 */
	if (codecBuf != NULL)
		pfree(codecBuf);

	result.chunk = chunk;
	result.descriptor = desc->data;
	result.descriptorLen = (uint32) desc->len;
	result.blockCodec = blockCodec;
	result.zoneRows = zoneRows;
	result.bloomRow = bloomRow;
	return result;
}

/*
 * serialize_column_input
 *		Serialise one column's flush_one_column input (its per-chunk-group
 *		buffers) into `out`, in the INPUT wire format (#445 slice 2). The bytes
 *		are later copied into a dsm segment behind a uint32 length prefix. Only
 *		the fields flush_one_column reads are written; the min/max Datums use
 *		datumSerialize with the column's byval/len.
 */
static void
serialize_column_input(StringInfo out, Form_pg_attribute att, List *chunkGroups,
					   int columnIndex)
{
	uint32		vectorCount = (uint32) list_length(chunkGroups);
	ListCell   *lc;

	appendBinaryStringInfo(out, (char *) &vectorCount, sizeof(uint32));

	foreach(lc, chunkGroups)
	{
		ChunkGroupBuffer *group = (ChunkGroupBuffer *) lfirst(lc);
		ColumnChunkBuffer *col = &group->columns[columnIndex];
		uint64		groupRowCount = group->rowCount;
		uint64		valueCount = col->valueCount;
		int64		sum = col->sum;
		uint8		hasMinMax = (uint8) (col->hasMinMax ? 1 : 0);
		uint32		existsLen = (uint32) col->existsStream.len;
		uint32		valueLen = (uint32) col->valueStream.len;
		uint32		hashLen = (uint32) col->hashBuf.len;

		appendBinaryStringInfo(out, (char *) &groupRowCount, sizeof(uint64));
		appendBinaryStringInfo(out, (char *) &valueCount, sizeof(uint64));
		appendBinaryStringInfo(out, (char *) &sum, sizeof(int64));
		appendBinaryStringInfo(out, (char *) &hasMinMax, sizeof(uint8));

		appendBinaryStringInfo(out, (char *) &existsLen, sizeof(uint32));
		if (existsLen > 0)
			appendBinaryStringInfo(out, col->existsStream.data, existsLen);
		appendBinaryStringInfo(out, (char *) &valueLen, sizeof(uint32));
		if (valueLen > 0)
			appendBinaryStringInfo(out, col->valueStream.data, valueLen);
		appendBinaryStringInfo(out, (char *) &hashLen, sizeof(uint32));
		if (hashLen > 0)
			appendBinaryStringInfo(out, col->hashBuf.data, hashLen);

		if (col->hasMinMax)
		{
			Size		minSpace = datumEstimateSpace(col->minValue, false,
													  att->attbyval, att->attlen);
			Size		maxSpace = datumEstimateSpace(col->maxValue, false,
													  att->attbyval, att->attlen);
			char	   *ptr;

			enlargeStringInfo(out, (int) minSpace);
			ptr = out->data + out->len;
			datumSerialize(col->minValue, false, att->attbyval, att->attlen,
						   &ptr);
			out->len += (int) minSpace;

			enlargeStringInfo(out, (int) maxSpace);
			ptr = out->data + out->len;
			datumSerialize(col->maxValue, false, att->attbyval, att->attlen,
						   &ptr);
			out->len += (int) maxSpace;

			out->data[out->len] = '\0';
		}
	}
}

/*
 * deserialize_column_input
 *		Rebuild the List *chunkGroups flush_one_column expects from a dsm segment
 *		written by serialize_column_input (#445 slice 2). dsmaddr points at a
 *		uint32 payload length followed by the payload. Every buffer is copied out
 *		of the dsm into freshly palloc'd memory so nothing points into the segment
 *		after it is detached. Each ChunkGroupBuffer's columns array is sized
 *		(columnIndex + 1) and only [columnIndex] is populated.
 */
static List *
deserialize_column_input(void *dsmaddr, Form_pg_attribute att, int columnIndex)
{
	char	   *base = (char *) dsmaddr;
	uint32		payloadLen PG_USED_FOR_ASSERTS_ONLY;
	char	   *cursor;
	uint32		vectorCount;
	uint32		v;
	List	   *chunkGroups = NIL;

	memcpy(&payloadLen, base, sizeof(uint32));
	cursor = base + sizeof(uint32);

	memcpy(&vectorCount, cursor, sizeof(uint32));
	cursor += sizeof(uint32);

	for (v = 0; v < vectorCount; v++)
	{
		ChunkGroupBuffer *group = palloc0(sizeof(ChunkGroupBuffer));
		ColumnChunkBuffer *col;
		uint64		groupRowCount;
		uint64		valueCount;
		int64		sum;
		uint8		hasMinMax;
		uint32		existsLen;
		uint32		valueLen;
		uint32		hashLen;

		group->columns = palloc0(sizeof(ColumnChunkBuffer) * (columnIndex + 1));
		col = &group->columns[columnIndex];

		memcpy(&groupRowCount, cursor, sizeof(uint64));
		cursor += sizeof(uint64);
		memcpy(&valueCount, cursor, sizeof(uint64));
		cursor += sizeof(uint64);
		memcpy(&sum, cursor, sizeof(int64));
		cursor += sizeof(int64);
		memcpy(&hasMinMax, cursor, sizeof(uint8));
		cursor += sizeof(uint8);

		group->rowCount = groupRowCount;
		col->valueCount = valueCount;
		col->sum = sum;
		col->hasMinMax = (hasMinMax != 0);

		memcpy(&existsLen, cursor, sizeof(uint32));
		cursor += sizeof(uint32);
		initStringInfo(&col->existsStream);
		if (existsLen > 0)
		{
			appendBinaryStringInfo(&col->existsStream, cursor, existsLen);
			cursor += existsLen;
		}

		memcpy(&valueLen, cursor, sizeof(uint32));
		cursor += sizeof(uint32);
		initStringInfo(&col->valueStream);
		if (valueLen > 0)
		{
			appendBinaryStringInfo(&col->valueStream, cursor, valueLen);
			cursor += valueLen;
		}

		memcpy(&hashLen, cursor, sizeof(uint32));
		cursor += sizeof(uint32);
		initStringInfo(&col->hashBuf);
		if (hashLen > 0)
		{
			appendBinaryStringInfo(&col->hashBuf, cursor, hashLen);
			cursor += hashLen;
		}

		if (col->hasMinMax)
		{
			bool		isnull;

			col->minValue = datumRestore(&cursor, &isnull);
			col->maxValue = datumRestore(&cursor, &isnull);
		}

		chunkGroups = lappend(chunkGroups, group);
	}

	Assert(cursor == base + sizeof(uint32) + payloadLen);
	return chunkGroups;
}

/*
 * serialize_column_result
 *		Serialise one column's flush_one_column result into `out`, in the RESULT
 *		wire format (#445 slice 2). The numeric zone sum is a varlena Datum
 *		(byval=false, len=-1); the encoded min/max and bloom filter are opaque
 *		byte buffers copied verbatim.
 */
static void
serialize_column_result(StringInfo out, FlushColumnResult *res)
{
	uint8		hasChunk = (uint8) (res->chunk != NULL ? 1 : 0);
	uint8		hasDescriptor = (uint8) (res->descriptor != NULL ? 1 : 0);
	int32		blockCodec = (int32) res->blockCodec;
	uint32		zoneCount = (uint32) list_length(res->zoneRows);
	uint8		hasBloom = (uint8) (res->bloomRow != NULL ? 1 : 0);
	ListCell   *lc;

	appendBinaryStringInfo(out, (char *) &hasChunk, sizeof(uint8));
	if (res->chunk != NULL)
	{
		uint32		chunkLen = (uint32) res->chunk->len;

		appendBinaryStringInfo(out, (char *) &chunkLen, sizeof(uint32));
		if (chunkLen > 0)
			appendBinaryStringInfo(out, res->chunk->data, chunkLen);
	}

	appendBinaryStringInfo(out, (char *) &hasDescriptor, sizeof(uint8));
	if (res->descriptor != NULL)
	{
		uint32		descLen = res->descriptorLen;

		appendBinaryStringInfo(out, (char *) &descLen, sizeof(uint32));
		if (descLen > 0)
			appendBinaryStringInfo(out, res->descriptor, descLen);
	}

	appendBinaryStringInfo(out, (char *) &blockCodec, sizeof(int32));
	appendBinaryStringInfo(out, (char *) &zoneCount, sizeof(uint32));

	foreach(lc, res->zoneRows)
	{
		NativeZoneMapMetadata *z = (NativeZoneMapMetadata *) lfirst(lc);
		uint64		storageId = z->storageId;
		uint64		groupNumber = z->groupNumber;
		int32		columnIndex = (int32) z->columnIndex;
		int32		vectorIndex = (int32) z->vectorIndex;
		uint64		valueCount = z->valueCount;
		uint64		nullCount = z->nullCount;
		uint8		hasSum = (uint8) (z->hasSum ? 1 : 0);
		uint8		zHasMinMax = (uint8) (z->hasMinMax ? 1 : 0);

		appendBinaryStringInfo(out, (char *) &storageId, sizeof(uint64));
		appendBinaryStringInfo(out, (char *) &groupNumber, sizeof(uint64));
		appendBinaryStringInfo(out, (char *) &columnIndex, sizeof(int32));
		appendBinaryStringInfo(out, (char *) &vectorIndex, sizeof(int32));
		appendBinaryStringInfo(out, (char *) &valueCount, sizeof(uint64));
		appendBinaryStringInfo(out, (char *) &nullCount, sizeof(uint64));

		appendBinaryStringInfo(out, (char *) &hasSum, sizeof(uint8));
		if (z->hasSum)
		{
			Size		sumSpace = datumEstimateSpace(z->sum, false, false, -1);
			char	   *ptr;

			enlargeStringInfo(out, (int) sumSpace);
			ptr = out->data + out->len;
			datumSerialize(z->sum, false, false, -1, &ptr);
			out->len += (int) sumSpace;
			out->data[out->len] = '\0';
		}

		appendBinaryStringInfo(out, (char *) &zHasMinMax, sizeof(uint8));
		if (z->hasMinMax)
		{
			uint32		minLen = z->minimumLen;
			uint32		maxLen = z->maximumLen;

			appendBinaryStringInfo(out, (char *) &minLen, sizeof(uint32));
			if (minLen > 0)
				appendBinaryStringInfo(out, z->minimum, minLen);
			appendBinaryStringInfo(out, (char *) &maxLen, sizeof(uint32));
			if (maxLen > 0)
				appendBinaryStringInfo(out, z->maximum, maxLen);
		}

		/*
		 * The range upper-bound summary (#1144). This stream is the parallel
		 * flush worker's handoff to the backend over DSM, not the on-disk
		 * format: both ends are the same binary, so a field may be added as long
		 * as BOTH SIDES MOVE TOGETHER. deserialize_column_result reads these in
		 * the same order.
		 */
		{
			uint8		zHasMaxUpper = (uint8) (z->hasMaxUpper ? 1 : 0);
			uint8		zUpperUnbounded = (uint8) (z->upperUnbounded ? 1 : 0);

			appendBinaryStringInfo(out, (char *) &zHasMaxUpper, sizeof(uint8));
			if (z->hasMaxUpper)
			{
				uint32		upLen = z->upperUnbounded ? 0 : z->maxUpperLen;

				appendBinaryStringInfo(out, (char *) &zUpperUnbounded,
									   sizeof(uint8));
				appendBinaryStringInfo(out, (char *) &upLen, sizeof(uint32));
				if (upLen > 0)
					appendBinaryStringInfo(out, z->maxUpper, upLen);
			}
		}
	}

	appendBinaryStringInfo(out, (char *) &hasBloom, sizeof(uint8));
	if (res->bloomRow != NULL)
	{
		NativeBloomMetadata *b = res->bloomRow;
		uint64		storageId = b->storageId;
		uint64		groupNumber = b->groupNumber;
		int32		columnIndex = (int32) b->columnIndex;
		uint32		filterLen = b->filterLen;

		appendBinaryStringInfo(out, (char *) &storageId, sizeof(uint64));
		appendBinaryStringInfo(out, (char *) &groupNumber, sizeof(uint64));
		appendBinaryStringInfo(out, (char *) &columnIndex, sizeof(int32));
		appendBinaryStringInfo(out, (char *) &filterLen, sizeof(uint32));
		if (filterLen > 0)
			appendBinaryStringInfo(out, b->filter, filterLen);
	}
}

/*
 * deserialize_column_result
 *		Rebuild a FlushColumnResult from a dsm segment written by
 *		serialize_column_result (#445 slice 2). dsmaddr points at a uint32 payload
 *		length followed by the payload. Every buffer (chunk, descriptor, zone
 *		min/max, bloom filter) and the numeric sum Datum are copied out of the dsm
 *		into palloc'd memory so nothing points into the segment after detach.
 */
static FlushColumnResult
deserialize_column_result(void *dsmaddr)
{
	char	   *base = (char *) dsmaddr;
	uint32		payloadLen PG_USED_FOR_ASSERTS_ONLY;
	char	   *cursor;
	FlushColumnResult result;
	uint8		hasChunk;
	uint8		hasDescriptor;
	int32		blockCodec;
	uint32		zoneCount;
	uint32		z;
	uint8		hasBloom;
	List	   *zoneRows = NIL;

	memcpy(&payloadLen, base, sizeof(uint32));
	cursor = base + sizeof(uint32);

	result.chunk = NULL;
	result.descriptor = NULL;
	result.descriptorLen = 0;
	result.blockCodec = COLUMNAR_COMPRESSION_NONE;
	result.zoneRows = NIL;
	result.bloomRow = NULL;

	memcpy(&hasChunk, cursor, sizeof(uint8));
	cursor += sizeof(uint8);
	if (hasChunk)
	{
		uint32		chunkLen;
		StringInfo	chunk = makeStringInfo();

		memcpy(&chunkLen, cursor, sizeof(uint32));
		cursor += sizeof(uint32);
		if (chunkLen > 0)
		{
			appendBinaryStringInfo(chunk, cursor, chunkLen);
			cursor += chunkLen;
		}
		result.chunk = chunk;
	}

	memcpy(&hasDescriptor, cursor, sizeof(uint8));
	cursor += sizeof(uint8);
	if (hasDescriptor)
	{
		uint32		descLen;

		memcpy(&descLen, cursor, sizeof(uint32));
		cursor += sizeof(uint32);
		if (descLen > 0)
		{
			char	   *desc = palloc(descLen);

			memcpy(desc, cursor, descLen);
			cursor += descLen;
			result.descriptor = desc;
		}
		else
			result.descriptor = palloc(0);
		result.descriptorLen = descLen;
	}

	memcpy(&blockCodec, cursor, sizeof(int32));
	cursor += sizeof(int32);
	result.blockCodec = blockCodec;

	memcpy(&zoneCount, cursor, sizeof(uint32));
	cursor += sizeof(uint32);

	for (z = 0; z < zoneCount; z++)
	{
		NativeZoneMapMetadata *zm = palloc0(sizeof(NativeZoneMapMetadata));
		uint64		storageId;
		uint64		groupNumber;
		int32		columnIndex;
		int32		vectorIndex;
		uint64		valueCount;
		uint64		nullCount;
		uint8		hasSum;
		uint8		zHasMinMax;

		memcpy(&storageId, cursor, sizeof(uint64));
		cursor += sizeof(uint64);
		memcpy(&groupNumber, cursor, sizeof(uint64));
		cursor += sizeof(uint64);
		memcpy(&columnIndex, cursor, sizeof(int32));
		cursor += sizeof(int32);
		memcpy(&vectorIndex, cursor, sizeof(int32));
		cursor += sizeof(int32);
		memcpy(&valueCount, cursor, sizeof(uint64));
		cursor += sizeof(uint64);
		memcpy(&nullCount, cursor, sizeof(uint64));
		cursor += sizeof(uint64);

		zm->storageId = storageId;
		zm->groupNumber = groupNumber;
		zm->columnIndex = columnIndex;
		zm->vectorIndex = vectorIndex;
		zm->valueCount = valueCount;
		zm->nullCount = nullCount;

		memcpy(&hasSum, cursor, sizeof(uint8));
		cursor += sizeof(uint8);
		if (hasSum)
		{
			bool		isnull;

			zm->hasSum = true;
			zm->sum = datumRestore(&cursor, &isnull);
		}

		memcpy(&zHasMinMax, cursor, sizeof(uint8));
		cursor += sizeof(uint8);
		if (zHasMinMax)
		{
			uint32		minLen;
			uint32		maxLen;

			zm->hasMinMax = true;

			memcpy(&minLen, cursor, sizeof(uint32));
			cursor += sizeof(uint32);
			if (minLen > 0)
			{
				char	   *mn = palloc(minLen);

				memcpy(mn, cursor, minLen);
				cursor += minLen;
				zm->minimum = mn;
			}
			else
				zm->minimum = palloc(0);
			zm->minimumLen = minLen;

			memcpy(&maxLen, cursor, sizeof(uint32));
			cursor += sizeof(uint32);
			if (maxLen > 0)
			{
				char	   *mx = palloc(maxLen);

				memcpy(mx, cursor, maxLen);
				cursor += maxLen;
				zm->maximum = mx;
			}
			else
				zm->maximum = palloc(0);
			zm->maximumLen = maxLen;
		}

		/* the range upper-bound summary, in the order serialize wrote it (#1144) */
		{
			uint8		zHasMaxUpper;

			memcpy(&zHasMaxUpper, cursor, sizeof(uint8));
			cursor += sizeof(uint8);
			if (zHasMaxUpper)
			{
				uint8		zUpperUnbounded;
				uint32		upLen;

				zm->hasMaxUpper = true;
				memcpy(&zUpperUnbounded, cursor, sizeof(uint8));
				cursor += sizeof(uint8);
				zm->upperUnbounded = (zUpperUnbounded != 0);

				memcpy(&upLen, cursor, sizeof(uint32));
				cursor += sizeof(uint32);
				if (upLen > 0)
				{
					char	   *mu = palloc(upLen);

					memcpy(mu, cursor, upLen);
					cursor += upLen;
					zm->maxUpper = mu;
				}
				else
					zm->maxUpper = palloc(0);
				zm->maxUpperLen = upLen;
			}
		}

		zoneRows = lappend(zoneRows, zm);
	}
	result.zoneRows = zoneRows;

	memcpy(&hasBloom, cursor, sizeof(uint8));
	cursor += sizeof(uint8);
	if (hasBloom)
	{
		NativeBloomMetadata *b = palloc0(sizeof(NativeBloomMetadata));
		uint64		storageId;
		uint64		groupNumber;
		int32		columnIndex;
		uint32		filterLen;

		memcpy(&storageId, cursor, sizeof(uint64));
		cursor += sizeof(uint64);
		memcpy(&groupNumber, cursor, sizeof(uint64));
		cursor += sizeof(uint64);
		memcpy(&columnIndex, cursor, sizeof(int32));
		cursor += sizeof(int32);
		memcpy(&filterLen, cursor, sizeof(uint32));
		cursor += sizeof(uint32);

		b->storageId = storageId;
		b->groupNumber = groupNumber;
		b->columnIndex = columnIndex;
		if (filterLen > 0)
		{
			char	   *f = palloc(filterLen);

			memcpy(f, cursor, filterLen);
			cursor += filterLen;
			b->filter = f;
		}
		else
			b->filter = palloc(0);
		b->filterLen = filterLen;

		result.bloomRow = b;
	}

	Assert(cursor == base + sizeof(uint32) + payloadLen);
	return result;
}

/*
 * pflush_auto_workers
 *		Worker count for the parallel flush: half the admin's max_parallel_workers
 *		budget, at least one, capped at PFLUSH_MAX_WORKERS. Mirrors the export
 *		path's pexport_auto_workers (that copy is static in another file).
 */
static int
pflush_auto_workers(void)
{
	const char *s = GetConfigOption("max_parallel_workers", true, false);
	int			budget = (s != NULL) ? atoi(s) : 8;
	int			n = budget / 2;

	if (n < 1)
		n = 1;
	if (n > PFLUSH_MAX_WORKERS)
		n = PFLUSH_MAX_WORKERS;
	return n;
}

/*
 * The backend waits for its flush workers in the lock manager (#2256).
 *
 * A worker reads the type cache for each column it encodes, and for a
 * composite the type cache opens the composite's table with ACCESS SHARE, in
 * the worker's own transaction. The worker is not in the backend's lock group.
 * The backend used to wait for its workers on a latch, which the deadlock
 * detector does not follow. So when another session held a lock on that table
 * (LOCK TABLE, TRUNCATE, ALTER TABLE) and then asked for a lock the inserting
 * transaction holds, such as SHARE on the columnar table, the detector saw a
 * worker waiting for that session and that session waiting for the backend,
 * and no cycle. The INSERT waited until statement_timeout. pflush_type_needs_
 * backend (#2182) covers a lock the inserting transaction holds itself; this
 * covers one another session holds.
 *
 * So each worker takes an exclusive lock of class PGCOLUMNAR_LOCKCLASS_PFLUSH_RUN
 * on (flush, its index) as soon as it has attached the shared segment, before
 * it connects and so before it asks for any other lock, and says so in shared
 * memory. The backend waits for each
 * of those in SHARE mode in turn, until the worker has reported and released
 * it. The wait-for graph then has an edge from the backend to the worker it
 * waits for, the cycle above is closed, and the deadlock detector ends it with
 * 40P01 after deadlock_timeout. When the detector picks the worker, the worker
 * reports the error, and the backend logs it as a WARNING with the worker's
 * SQLSTATE, detail and hint, then encodes the worker's columns itself, as it
 * does for any failed worker. Its own type cache already holds the entry, so
 * the INSERT finishes. When it picks the backend or the other session, that
 * statement fails with 40P01, and the other side goes on.
 *
 * The run lock is a session lock, so it goes with the process if the process
 * dies. The backend's waits on it are waits for the flush, not lock contention,
 * so lock_timeout does not apply to them and log_lock_waits does not report
 * them; both are restored once the waits end. A wait for a worker that has not
 * taken its lock yet is a latch wait, but a worker takes it before it connects,
 * so before it asks for any lock at all: connecting reads pg_database with
 * ACCESS SHARE, which a cycle can hold up too (#2270 review).
 *
 * parallel_copy (#2229) and parallel_export_parquet (#2245) do the same with
 * classes of their own; a separate class keeps the lock tags apart.
 */
static void
pflush_run_locktag(LOCKTAG *tag, const PflushHeader *hdr, int idx)
{
	SET_LOCKTAG_ADVISORY(*tag, hdr->dbid, hdr->runLockKey, (uint32) idx,
						 PGCOLUMNAR_LOCKCLASS_PFLUSH_RUN);
}

/*
 * pflush_release_run_lock_at_exit
 *		before_shmem_exit callback of a flush worker: release its run lock, and
 *		any other session lock of the user lock method, which it holds none of.
 *		Registered before the worker connects, so it also runs when the worker
 *		exits while connecting. A no-op once the lock is released.
 */
static void
pflush_release_run_lock_at_exit(int code, Datum arg)
{
	LockReleaseSession(USER_LOCKMETHOD);
}

/*
 * pflush_wait_for_workers
 *		The backend: for each started worker in turn, wait until it has taken its
 *		run lock, or has stopped without it, then wait in the lock manager until
 *		it releases it. See above.
 */
static void
pflush_wait_for_workers(PflushHeader *hdr, PflushWorkerSlot *slots,
						BackgroundWorkerHandle **handles, int nstarted)
{
	int			nest = NewGUCNestLevel();
	int			i;

	(void) set_config_option("lock_timeout", "0", PGC_SUSET, PGC_S_SESSION,
							 GUC_ACTION_SAVE, true, 0, false);
	(void) set_config_option("log_lock_waits", "off", PGC_SUSET, PGC_S_SESSION,
							 GUC_ACTION_SAVE, true, 0, false);
	for (i = 0; i < nstarted; i++)
	{
		LOCKTAG		tag;
		bool		running = true;

		while (pg_atomic_read_u32(&slots[i].running) == 0)
		{
			pid_t		pid;

			if (pg_atomic_read_u32(&slots[i].state) != PFLUSH_PENDING ||
				handles[i] == NULL ||
				GetBackgroundWorkerPid(handles[i], &pid) == BGWH_STOPPED)
			{
				running = false;
				break;
			}
			(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
							 10L, PG_WAIT_EXTENSION);
			ResetLatch(MyLatch);
			CHECK_FOR_INTERRUPTS();
		}
		if (!running)
			continue;
		pflush_run_locktag(&tag, hdr, i);
		(void) LockAcquire(&tag, ShareLock, false, false);
		LockRelease(&tag, ShareLock, false);
	}
	AtEOXact_GUC(true, nest);
}

/*
 * pgcolumnar_parallel_flush_worker
 *		Background-worker entry (#445 slice 3): attach the input DSM, connect,
 *		and run flush_one_column for every column it can claim off the shared
 *		atomic counter, publishing the results in its own OUTPUT segment.
 *
 *		Modelled on pgcolumnar_parallel_export_worker. Unlike the export path
 *		this does NOT import the launcher's snapshot: the value data lives in the
 *		DSM, not the table, so the worker reads only committed catalog (the type
 *		cache). It never opens the relation (#2072): the column attributes come
 *		from the backend's tuple descriptor, copied into KEY_ATTRS.
 *		StartTransactionCommand plus a pushed GetTransactionSnapshot is enough
 *		for the type-cache reads; no ExportSnapshot/ImportSnapshot is needed
 *		(owner's default decision).
 */
PGDLLEXPORT void
pgcolumnar_parallel_flush_worker(Datum main_arg)
{
	dsm_segment *seg;
	shm_toc    *toc;
	PflushHeader *hdr;
	PflushWorkerSlot *slots;
	char	   *inputs;
	uint64	   *inoffs;
	PflushVerdict *verds;
	pg_atomic_uint32 *claim;
	FormData_pg_attribute *attrs;
	PflushWorkerSlot *me;
	int			widx;

	memcpy(&widx, MyBgworkerEntry->bgw_extra, sizeof(int));

	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	seg = dsm_attach(DatumGetUInt32(main_arg));
	if (seg == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("pgcolumnar parallel_flush worker could not attach to the shared segment")));
	toc = shm_toc_attach(PFLUSH_MAGIC, dsm_segment_address(seg));
	if (toc == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("pgcolumnar parallel_flush worker found a bad shared segment")));
	hdr = (PflushHeader *) shm_toc_lookup(toc, PFLUSH_KEY_HEADER, false);
	inputs = (char *) shm_toc_lookup(toc, PFLUSH_KEY_INPUTS, false);
	inoffs = (uint64 *) shm_toc_lookup(toc, PFLUSH_KEY_INOFFS, false);
	verds = (PflushVerdict *) shm_toc_lookup(toc, PFLUSH_KEY_VERDICTS, false);
	slots = (PflushWorkerSlot *) shm_toc_lookup(toc, PFLUSH_KEY_SLOTS, false);
	claim = (pg_atomic_uint32 *) shm_toc_lookup(toc, PFLUSH_KEY_CLAIM, false);
	attrs = (FormData_pg_attribute *) shm_toc_lookup(toc, PFLUSH_KEY_ATTRS, false);
	me = &slots[widx];

	/*
	 * The run lock, before the worker connects (#2256, #2270 review); see "The
	 * backend waits for its flush workers in the lock manager". Connecting reads
	 * pg_database with ACCESS SHARE, so a session holding ACCESS EXCLUSIVE on it
	 * could hold the worker up there, and a backend waiting on a latch until the
	 * lock is taken would not see that cycle. The tag names the caller's
	 * database and this flush's segment, not MyDatabaseId, and a session lock
	 * needs only this process's PGPROC and the local lock table, which
	 * BackgroundWorkerMain has set up (InitProcess, BaseInit). It is held until
	 * this worker has reported. The exit callback releases it if the worker
	 * dies first, including while it connects, before InitPostgres has
	 * registered the callback that releases session locks.
	 */
	before_shmem_exit(pflush_release_run_lock_at_exit, (Datum) 0);
	{
		LOCKTAG		tag;

		pflush_run_locktag(&tag, hdr, widx);
		(void) LockAcquire(&tag, ExclusiveLock, true, false);
		pg_atomic_write_u32(&me->running, 1);
	}

	/*
	 * The caller's lock_timeout, before the worker connects (#2271). A worker is
	 * a session of its own, so it would wait as long as the server's or its
	 * role's setting allows. Its waits are the caller's waits: for a composite
	 * column it opens the composite's table with ACCESS SHARE, a lock the
	 * caller's own serial flush does not need, and connecting reads pg_database
	 * with ACCESS SHARE. A session holding ACCESS EXCLUSIVE on either held the
	 * INSERT up past its lock_timeout. Now the worker gives up after the same
	 * time with 55P03. After connecting, that reaches the backend, which logs it
	 * as a WARNING and encodes the worker's columns itself; while connecting the
	 * worker ends without a report, and its columns are encoded serially too.
	 * Set as a session value before InitPostgres, so a database or role setting
	 * of lock_timeout, which InitPostgres applies at a lower priority, does not
	 * replace it. A caller's 0 is passed too: no limit, as for the caller.
	 *
	 * The role is named here (#2275 review). There is no user before
	 * InitPostgres, and SetConfigOption takes an interactive source's role
	 * from GetUserId(), which asserts that one exists: on an assert-enabled
	 * build every flush worker aborted. set_config_option_ext has the same
	 * arguments on every supported major (15 and later).
	 */
	{
		char		buf[32];

		snprintf(buf, sizeof(buf), "%d", hdr->lockTimeout);
		(void) set_config_option_ext("lock_timeout", buf, PGC_SUSET, PGC_S_SESSION,
									 BOOTSTRAP_SUPERUSERID, GUC_ACTION_SET, true,
									 ERROR, false);
	}

	columnar_worker_connect_as(hdr->dbid, hdr->authid, hdr->roleid,
							   hdr->roleIsSuperuser);

	/*
	 * A fresh snapshot for type-cache reads only; no ImportSnapshot, because the
	 * worker never reads the backend's uncommitted rows -- the value bytes are
	 * all in the DSM.
	 *
	 * The worker does NOT open the relation (#2072). The column attributes come
	 * from the backend's own tuple descriptor, copied into KEY_ATTRS. Opening it
	 * took ACCESS SHARE outside the backend's lock group, and the backend waits
	 * for its workers on a latch the deadlock detector cannot see: an INSERT whose
	 * transaction held ACCESS EXCLUSIVE (TRUNCATE, LOCK TABLE, ALTER TABLE), or
	 * one with another session's ALTER TABLE queued behind it, waited forever.
	 * The backend's ROW EXCLUSIVE keeps the table in place while the workers run.
	 *
	 * Everything from here on reports its error to the backend, which logs it
	 * with its SQLSTATE, detail and hint (#2256). A deadlock in which this worker
	 * is the victim then reaches the backend as 40P01. An error while connecting
	 * ends the worker without a report; its columns are encoded serially.
	 */
	PG_TRY();
	{
		StringInfoData recbuf;
		uint32		count = 0;
		dsm_segment *outseg;
		char	   *obase;

		StartTransactionCommand();
		PushActiveSnapshot(GetTransactionSnapshot());

		/*
		 * Adopt the launcher's live encoding GUCs so the bytes this worker
		 * produces match the serial path exactly (see PflushHeader).
		 */
		pgcolumnar_fsst_verdict_reuse = hdr->fsstVerdictReuse;
		pgcolumnar_fsst_min_gain_percent = hdr->fsstMinGainPercent;
		pgcolumnar_encoding_sample_rows = hdr->encodingSampleRows;

		/*
		 * The record outlives the transaction: it is copied into the OUTPUT
		 * segment after the commit below (#1747).
		 */
		{
			MemoryContext oldcxt = MemoryContextSwitchTo(TopMemoryContext);

			initStringInfo(&recbuf);
			MemoryContextSwitchTo(oldcxt);
		}

		for (;;)
		{
			uint32		c = pg_atomic_fetch_add_u32(claim, 1);
			Form_pg_attribute att;
			PgColumnarColumnDef def;
			List	   *groups;
			FlushColumnResult res;
			StringInfoData outbuf;
			uint32		resultLen;
			int8		verdict;
			int32		age;

			if (c >= (uint32) hdr->natts)
				break;

			att = &attrs[c];

			/* reconstruct the column def with the SAME logic the backend uses */
			build_column_def(att, hdr->bloomEnabled, CurrentMemoryContext, &def);
			def.fsstVerdict = verds[c].verdict;
			def.fsstVerdictAge = verds[c].age;

			/* rebuild this column's input from the DSM and flush it */
			groups = deserialize_column_input(inputs + inoffs[c], att, (int) c);
			res = flush_one_column(att, groups, &def, hdr->rowCount,
								   hdr->validityBytes, hdr->encodeEffort,
								   hdr->compressionType, hdr->compressionLevel,
								   hdr->storageId, hdr->groupNumber, (int) c);

			/* record (c, updated verdict/age, serialized result) */
			initStringInfo(&outbuf);
			serialize_column_result(&outbuf, &res);
			resultLen = (uint32) outbuf.len;
			verdict = def.fsstVerdict;
			age = (int32) def.fsstVerdictAge;

			appendBinaryStringInfo(&recbuf, (char *) &c, sizeof(uint32));
			appendBinaryStringInfo(&recbuf, (char *) &verdict, sizeof(int8));
			appendBinaryStringInfo(&recbuf, (char *) &age, sizeof(int32));
			appendBinaryStringInfo(&recbuf, (char *) &resultLen, sizeof(uint32));
			if (resultLen > 0)
				appendBinaryStringInfo(&recbuf, outbuf.data, outbuf.len);
			count++;
		}

		/*
		 * Publish one OUTPUT segment: {uint32 count; per column: uint32 c,
		 * int8 verdict, int32 age, uint32 resultLen, result bytes}. The
		 * (resultLen, result bytes) pair is exactly the length-prefixed payload
		 * deserialize_column_result reads, so the backend deserialises straight
		 * from the record. Pin the segment so it survives this worker's exit --
		 * the backend attaches only after WaitForBackgroundWorkerShutdown, by
		 * which point an unpinned segment (zero mappings) would be gone.
		 *
		 * COMMIT FIRST, PIN LAST (#1747). A worker that raised after the pin
		 * reported FAILED, and the dispatcher's collect loop unpins only a DONE
		 * slot, so the pinned segment stayed until postmaster restart. Everything
		 * that can raise -- the commit, the create -- now runs before the pin;
		 * after it there is only the detach and the DONE write. A segment created
		 * and not yet pinned is freed when this worker exits.
		 */
		PopActiveSnapshot();
		CommitTransactionCommand();

		outseg = dsm_create((Size) sizeof(uint32) + recbuf.len, 0);
		obase = (char *) dsm_segment_address(outseg);
		memcpy(obase, &count, sizeof(uint32));
		if (recbuf.len > 0)
			memcpy(obase + sizeof(uint32), recbuf.data, recbuf.len);
		/* the handle first: the dispatcher's error cleanup frees what it names */
		me->outLen = (uint32) (sizeof(uint32) + recbuf.len);
		me->outHandle = dsm_segment_handle(outseg);
		pg_write_barrier();
		dsm_pin_segment(outseg);
		dsm_detach(outseg);		/* pinned: persists for the backend to attach */
		pg_atomic_write_u32(&me->state, PFLUSH_DONE);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(TopMemoryContext);
		edata = CopyErrorData();
		me->sqlerrcode = edata->sqlerrcode;
		strlcpy(me->errmsg,
				edata->message ? edata->message : "parallel_flush worker failed",
				sizeof(me->errmsg));
		strlcpy(me->errdetail, edata->detail ? edata->detail : "", sizeof(me->errdetail));
		strlcpy(me->errhint, edata->hint ? edata->hint : "", sizeof(me->errhint));
		FlushErrorState();
		FreeErrorData(edata);
		AbortOutOfAnyTransaction();
		pg_atomic_write_u32(&me->state, PFLUSH_FAILED);
	}
	PG_END_TRY();

	if (pg_atomic_read_u32(&me->running) != 0)
	{
		LOCKTAG		tag;

		pflush_run_locktag(&tag, hdr, widx);
		LockRelease(&tag, ExclusiveLock, true);
	}
	dsm_detach(seg);
	proc_exit(0);
}

/*
 * pflush_error_cleanup
 *		Runs on an error during the parallel flush's wait/collect (#445 slice 4).
 *		Terminates any still-running workers, then frees every published-but-
 *		uncollected output segment. The collect loop invalidates each slot's handle
 *		as it frees it, so this only attaches segments still pinned by a worker --
 *		valid handles, safe to map -- and never double-frees one the happy path
 *		already released. Without this, a statement cancel inside WaitForBackground-
 *		WorkerShutdown would leak the pinned segments until postmaster restart.
 */
typedef struct PflushCleanup
{
	BackgroundWorkerHandle **handles;
	int			nstarted;
	PflushWorkerSlot *slots;
	int			nworkers;
} PflushCleanup;

static void
pflush_error_cleanup(int code, Datum arg)
{
	PflushCleanup *cl = (PflushCleanup *) DatumGetPointer(arg);
	int			i;

	/*
	 * NOTHING HERE MAY BE CUT SHORT (#1745). This runs inside the error being
	 * handled, and WaitForBackgroundWorkerShutdown checks for interrupts: a
	 * second cancel landing in the wait raised out of this function before the
	 * loop below, leaving every published output segment pinned until
	 * postmaster restart, and reported the second cancel in place of the first.
	 * The wait is as long as a single cancel's already is -- a terminated worker
	 * exits at its next interrupt check, after the column it is encoding -- so
	 * holding interrupts adds no latency; it only stops a second cancel (or a
	 * terminate, which still fires once this returns) from abandoning it.
	 */
	HOLD_INTERRUPTS();
	for (i = 0; i < cl->nstarted; i++)
		if (cl->handles[i] != NULL)
			TerminateBackgroundWorker(cl->handles[i]);
	for (i = 0; i < cl->nstarted; i++)
		if (cl->handles[i] != NULL)
			WaitForBackgroundWorkerShutdown(cl->handles[i]);
	RESUME_INTERRUPTS();

	/*
	 * Every worker has exited, so a valid outHandle is a segment it published,
	 * whatever state it reached after: the worker records the handle BEFORE
	 * pinning, so one that died in between left an unpinned segment that is
	 * already gone (dsm_attach returns NULL), and one that died after pinning
	 * but before writing DONE is still freed here.
	 */
	for (i = 0; i < cl->nworkers; i++)
		if (cl->slots[i].outHandle != DSM_HANDLE_INVALID)
		{
			dsm_segment *s = dsm_attach(cl->slots[i].outHandle);

			if (s != NULL)
			{
				dsm_unpin_segment(cl->slots[i].outHandle);
				dsm_detach(s);
			}
		}
}

/*
 * pflush_metrics
 *		Sum a stripe's buffered column sizes for the parallel_flush dispatch log
 *		(#445). One pass over the .len fields already in hand; reads no data and
 *		allocates nothing, so it does not perturb the flush. bufBytes is the total
 *		the parallel path would copy through shared memory; valBytes and valCount
 *		describe the value payload alone.
 */
static void
pflush_metrics(PgColumnarWriteState *writeState, uint64 *bufBytes,
			   uint64 *valBytes, uint64 *valCount)
{
	ListCell   *lc;
	uint64		bb = 0;
	uint64		vb = 0;
	uint64		vc = 0;

	foreach(lc, writeState->chunkGroups)
	{
		ChunkGroupBuffer *group = (ChunkGroupBuffer *) lfirst(lc);
		int			c;

		for (c = 0; c < writeState->natts; c++)
		{
			ColumnChunkBuffer *col = &group->columns[c];

			bb += (uint64) col->existsStream.len + (uint64) col->valueStream.len +
				(uint64) col->hashBuf.len;
			vb += (uint64) col->valueStream.len;
			vc += col->valueCount;
		}
	}
	*bufBytes = bb;
	*valBytes = vb;
	*valCount = vc;
}

/*
 * flush_columns_parallel
 *		The #445 slice-3 parallel flush: dispatch flush_one_column across a pool
 *		of background workers and fill colResults[natts] with every column's
 *		result. Registration failure or a worker error is not fatal -- the
 *		backend completes any column a worker did not produce serially, in this
 *		process, so colResults ends up populated for all of [0, natts). The FSST
 *		verdict cache in writeState->colDefs is updated in column order (each
 *		column is owned by exactly one flush, so there is no cross-worker race).
 *		The caller assembles colResults and does all I/O and catalog writes.
 */
static void
flush_columns_parallel(PgColumnarWriteState *writeState, uint64 groupNumber,
					   uint64 rowCount, int validityBytes,
					   FlushColumnResult *colResults)
{
	int			natts = writeState->natts;
	int			nworkers = Min(natts, pflush_auto_workers());
	bool	   *done = palloc0(sizeof(bool) * natts);
	StringInfoData inputs;
	uint64	   *inoffs = palloc(sizeof(uint64) * (natts + 1));
	shm_toc_estimator est;
	Size		segsize;
	Size		inputsChunk;
	dsm_segment *seg;
	shm_toc    *toc;
	PflushHeader *hdr;
	char	   *inbuf;
	uint64	   *offs;
	PflushVerdict *verds;
	PflushWorkerSlot *slots;
	pg_atomic_uint32 *claim;
	FormData_pg_attribute *attrs;
	uint32		dsmh;
	BackgroundWorker bw;
	BackgroundWorkerHandle **handles;
	PflushCleanup cleanup;
	int			nstarted = 0;
	int			nWorkerCols = 0;
	int			c;
	int			i;

	/* concatenate every column's length-prefixed serialize_column_input blob */
	initStringInfo(&inputs);
	for (c = 0; c < natts; c++)
	{
		Form_pg_attribute att = TupleDescAttr(writeState->tupdesc, c);
		StringInfoData one;
		uint32		len;

		inoffs[c] = (uint64) inputs.len;
		initStringInfo(&one);
		serialize_column_input(&one, att, writeState->chunkGroups, c);
		len = (uint32) one.len;
		appendBinaryStringInfo(&inputs, (char *) &len, sizeof(uint32));
		if (len > 0)
			appendBinaryStringInfo(&inputs, one.data, one.len);
		pfree(one.data);
	}
	inoffs[natts] = (uint64) inputs.len;

	/* one input DSM segment: header, inputs, offsets, verdict seeds, slots, claim */
	inputsChunk = (inputs.len > 0) ? (Size) inputs.len : 1;
	shm_toc_initialize_estimator(&est);
	shm_toc_estimate_chunk(&est, sizeof(PflushHeader));
	shm_toc_estimate_chunk(&est, inputsChunk);
	shm_toc_estimate_chunk(&est, mul_size(sizeof(uint64), natts + 1));
	shm_toc_estimate_chunk(&est, mul_size(sizeof(PflushVerdict), natts));
	shm_toc_estimate_chunk(&est, mul_size(sizeof(PflushWorkerSlot), nworkers));
	shm_toc_estimate_chunk(&est, sizeof(pg_atomic_uint32));
	shm_toc_estimate_chunk(&est, mul_size(sizeof(FormData_pg_attribute), natts));
	shm_toc_estimate_keys(&est, 7);
	segsize = shm_toc_estimate(&est);

	seg = dsm_create(segsize, 0);
	toc = shm_toc_create(PFLUSH_MAGIC, dsm_segment_address(seg), segsize);

	hdr = (PflushHeader *) shm_toc_allocate(toc, sizeof(PflushHeader));
	shm_toc_insert(toc, PFLUSH_KEY_HEADER, hdr);
	inbuf = (char *) shm_toc_allocate(toc, inputsChunk);
	shm_toc_insert(toc, PFLUSH_KEY_INPUTS, inbuf);
	offs = (uint64 *) shm_toc_allocate(toc, mul_size(sizeof(uint64), natts + 1));
	shm_toc_insert(toc, PFLUSH_KEY_INOFFS, offs);
	verds = (PflushVerdict *) shm_toc_allocate(toc, mul_size(sizeof(PflushVerdict), natts));
	shm_toc_insert(toc, PFLUSH_KEY_VERDICTS, verds);
	slots = (PflushWorkerSlot *) shm_toc_allocate(toc,
												  mul_size(sizeof(PflushWorkerSlot), nworkers));
	shm_toc_insert(toc, PFLUSH_KEY_SLOTS, slots);
	claim = (pg_atomic_uint32 *) shm_toc_allocate(toc, sizeof(pg_atomic_uint32));
	shm_toc_insert(toc, PFLUSH_KEY_CLAIM, claim);
	attrs = (FormData_pg_attribute *) shm_toc_allocate(toc,
													   mul_size(sizeof(FormData_pg_attribute), natts));
	shm_toc_insert(toc, PFLUSH_KEY_ATTRS, attrs);

	if (inputs.len > 0)
		memcpy(inbuf, inputs.data, inputs.len);
	memcpy(offs, inoffs, sizeof(uint64) * (natts + 1));
	for (c = 0; c < natts; c++)
	{
		verds[c].verdict = writeState->colDefs[c].fsstVerdict;
		verds[c].age = (int32) writeState->colDefs[c].fsstVerdictAge;
		memcpy(&attrs[c], TupleDescAttr(writeState->tupdesc, c),
			   sizeof(FormData_pg_attribute));
	}
	pg_atomic_init_u32(claim, 0);

	hdr->dbid = MyDatabaseId;
	GetUserIdAndSecContext(&hdr->roleid, &hdr->secContext);
	hdr->authid = GetAuthenticatedUserId();
	hdr->roleIsSuperuser = superuser_arg(hdr->roleid);
	hdr->storageId = writeState->storageId;
	hdr->groupNumber = groupNumber;
	hdr->rowCount = rowCount;
	hdr->validityBytes = validityBytes;
	hdr->encodeEffort = writeState->encodeEffort;
	hdr->compressionType = writeState->compressionType;
	hdr->compressionLevel = writeState->compressionLevel;
	hdr->natts = natts;
	hdr->nworkers = nworkers;
	hdr->bloomEnabled = writeState->bloomEnabled;
	hdr->fsstVerdictReuse = pgcolumnar_fsst_verdict_reuse;
	hdr->fsstMinGainPercent = pgcolumnar_fsst_min_gain_percent;
	hdr->encodingSampleRows = pgcolumnar_encoding_sample_rows;
	hdr->lockTimeout = LockTimeout;	/* before the waits below set it to 0 */

	for (i = 0; i < nworkers; i++)
	{
		pg_atomic_init_u32(&slots[i].state, PFLUSH_PENDING);
		slots[i].outHandle = DSM_HANDLE_INVALID;
		slots[i].outLen = 0;
		slots[i].sqlerrcode = 0;
		slots[i].errmsg[0] = '\0';
		slots[i].errdetail[0] = '\0';
		slots[i].errhint[0] = '\0';
		pg_atomic_init_u32(&slots[i].running, 0);
	}

	dsmh = dsm_segment_handle(seg);
	hdr->runLockKey = (uint32) dsmh;	/* unique among live segments */

	/*
	 * Register the workers. A registration failure is NOT an error: the started
	 * workers self-balance via the claim counter (a single worker will claim
	 * every column), and any column left unclaimed is completed serially below.
	 */
	handles = (BackgroundWorkerHandle **)
		palloc0(sizeof(BackgroundWorkerHandle *) * nworkers);

	memset(&bw, 0, sizeof(bw));
	bw.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	bw.bgw_start_time = BgWorkerStart_RecoveryFinished;
	bw.bgw_restart_time = BGW_NEVER_RESTART;
	strlcpy(bw.bgw_library_name, "pgcolumnar", BGW_MAXLEN);
	strlcpy(bw.bgw_function_name, "pgcolumnar_parallel_flush_worker", BGW_MAXLEN);
	snprintf(bw.bgw_name, BGW_MAXLEN, "pgcolumnar parallel_flush worker");
	snprintf(bw.bgw_type, BGW_MAXLEN, "pgcolumnar parallel_flush worker");
	bw.bgw_main_arg = UInt32GetDatum(dsmh);
	bw.bgw_notify_pid = MyProcPid;

	for (i = 0; i < nworkers; i++)
	{
		memcpy(bw.bgw_extra, &i, sizeof(int));
		if (RegisterDynamicBackgroundWorker(&bw, &handles[i]))
			nstarted++;
		else
		{
			handles[i] = NULL;
			break;				/* slot exhausted: the rest is done serially */
		}
	}

	/*
	 * Arm the cancel-safe cleanup over the wait+collect: an error here (a
	 * statement cancel inside the wait is the realistic one) terminates the
	 * workers and frees any pinned output segment not yet collected, so nothing
	 * leaks to postmaster restart. Disarmed at PG_END below on the normal path.
	 */
	cleanup.handles = handles;
	cleanup.nstarted = nstarted;
	cleanup.slots = slots;
	cleanup.nworkers = nworkers;

	PG_ENSURE_ERROR_CLEANUP(pflush_error_cleanup, PointerGetDatum(&cleanup));
	{
	/*
	 * Wait for each worker in the lock manager (#2256), then for every started
	 * worker to finish (SIGTERM handler is die).
	 */
	pflush_wait_for_workers(hdr, slots, handles, nstarted);
	for (i = 0; i < nstarted; i++)
		if (handles[i] != NULL)
			WaitForBackgroundWorkerShutdown(handles[i]);

	/*
	 * Collect. For each DONE worker, attach its OUTPUT segment and stash every
	 * column it produced, applying the returned FSST verdict. A FAILED worker's
	 * columns are left undone (a WARNING is logged); a worker that never started
	 * leaves state PENDING. Everything not done is completed serially afterwards.
	 */
	for (i = 0; i < nstarted; i++)
	{
		uint32		st = pg_atomic_read_u32(&slots[i].state);

		if (st == PFLUSH_DONE && slots[i].outHandle != DSM_HANDLE_INVALID)
		{
			dsm_segment *outseg = dsm_attach(slots[i].outHandle);
			char	   *obase;
			char	   *cursor;
			uint32		count;
			uint32		k;

			if (outseg == NULL)
				continue;		/* lost the segment: fall to serial completion */

			/*
			 * Release the worker's pin now that we hold a mapping: the segment
			 * lives until our dsm_detach below, and if anything between here and
			 * there throws, the resource owner detaches our (now unpinned) mapping
			 * and the segment is freed rather than leaked to postmaster restart.
			 */
			dsm_unpin_segment(slots[i].outHandle);

			/*
			 * Forget the handle at once (#1753). The segment is ours to free now,
			 * through our mapping; if anything below raises, the error cleanup
			 * must not attach it again ("can't attach the same segment more than
			 * once" would replace the original error and cut the cleanup short,
			 * leaving the other workers' segments pinned).
			 */
			slots[i].outHandle = DSM_HANDLE_INVALID;

			obase = (char *) dsm_segment_address(outseg);
			memcpy(&count, obase, sizeof(uint32));
			cursor = obase + sizeof(uint32);
			for (k = 0; k < count; k++)
			{
				uint32		col;
				int8		verdict;
				int32		age;
				uint32		resultLen;

				memcpy(&col, cursor, sizeof(uint32));
				cursor += sizeof(uint32);
				memcpy(&verdict, cursor, sizeof(int8));
				cursor += sizeof(int8);
				memcpy(&age, cursor, sizeof(int32));
				cursor += sizeof(int32);
				memcpy(&resultLen, cursor, sizeof(uint32));

				/* cursor points at [uint32 resultLen][payload] -> deserialize */
				colResults[col] = deserialize_column_result(cursor);
				cursor += sizeof(uint32) + resultLen;

				writeState->colDefs[col].fsstVerdict = verdict;
				writeState->colDefs[col].fsstVerdictAge = age;
				done[col] = true;
				nWorkerCols++;
			}
			dsm_detach(outseg);
		}
		else if (st == PFLUSH_FAILED)
		{
			/* with the worker's SQLSTATE, detail and hint (#2256) */
			ereport(WARNING,
					(slots[i].sqlerrcode ? errcode(slots[i].sqlerrcode) : 0,
					 errmsg("pgcolumnar parallel_flush worker %d failed, completing its columns serially: %s",
							i, slots[i].errmsg[0] ? slots[i].errmsg : "unknown error"),
					 slots[i].errdetail[0] ? errdetail("%s", slots[i].errdetail) : 0,
					 slots[i].errhint[0] ? errhint("%s", slots[i].errhint) : 0));
		}

		/*
		 * A segment this loop did not collect is freed here (#1747): the worker
		 * pins last, so nothing should raise after it, but one it named and did
		 * not report DONE for would otherwise stay pinned to postmaster restart.
		 * A named segment that was never pinned is already gone (attach NULL).
		 */
		if (slots[i].outHandle != DSM_HANDLE_INVALID)
		{
			dsm_segment *s = dsm_attach(slots[i].outHandle);

			if (s != NULL)
			{
				dsm_unpin_segment(slots[i].outHandle);
				dsm_detach(s);
			}
			slots[i].outHandle = DSM_HANDLE_INVALID;
		}
	}
	}
	PG_END_ENSURE_ERROR_CLEANUP(pflush_error_cleanup, PointerGetDatum(&cleanup));

	dsm_detach(seg);
	pfree(inputs.data);

	/*
	 * Observability + the test premise: how the flush was actually split. A run
	 * with the GUC on but every column done serially (slot starvation) reports 0
	 * worker columns, so a silent fall-back to serial cannot be mistaken for a
	 * working parallel flush.
	 */
	elog(DEBUG1, "pgcolumnar parallel_flush: %d of %d columns by %d worker(s), %d serial",
		 nWorkerCols, natts, nstarted, natts - nWorkerCols);

	/*
	 * Serial completion of the remainder: every column no worker produced
	 * (unstarted slot, failed worker, or lost segment). flush_one_column mutates
	 * writeState->colDefs[c] in place, so its verdict is applied by the call.
	 */
	for (c = 0; c < natts; c++)
	{
		Form_pg_attribute att;
		PgColumnarColumnDef *def;

		if (done[c])
			continue;

		att = TupleDescAttr(writeState->tupdesc, c);
		def = &writeState->colDefs[c];
		colResults[c] = flush_one_column(att, writeState->chunkGroups, def,
										 rowCount, validityBytes,
										 writeState->encodeEffort,
										 writeState->compressionType,
										 writeState->compressionLevel,
										 writeState->storageId, groupNumber, c);
	}
}

/*
 * rel_new_in_current_xact
 *		True if the relation was created in the current transaction, so its
 *		pg_class row is not yet committed. Such a flush stays serial, silently.
 *		(#445 slice 4)
 *
 *		Why it was added: a parallel-flush worker used to open the relation on a
 *		fresh snapshot to read its tuple descriptor. For a table created and
 *		loaded in one transaction (CREATE TABLE ...; INSERT ..., or CREATE TABLE
 *		AS) that open failed, so every worker failed, logged a WARNING, and the
 *		backend redid the whole flush serially.
 *
 *		Since #2072 no worker opens the relation: workers take the column
 *		attributes from the backend's copy. The check stays so that such a
 *		flush keeps its old serial behaviour. A worker still reads the type
 *		cache on its own snapshot; pflush_type_needs_backend keeps a flush
 *		serial when that read would wait or fail (#2182).
 */
static bool
rel_new_in_current_xact(Oid relid)
{
	Relation	rel = table_open(relid, NoLock);	/* the INSERT already holds a lock */
	bool		isnew = (rel->rd_createSubid != InvalidSubTransactionId);

	table_close(rel, NoLock);
	return isnew;
}

/*
 * pflush_type_needs_backend
 *		True if a flush worker could not resolve typid in its own transaction
 *		without waiting on this one, or could not see it at all (#2182). Such a
 *		flush stays serial, silently.
 *
 *		A worker reads the type cache for each column it encodes: build_column_def
 *		looks up the comparison and hash procs, and the encoders run them. For a
 *		composite type the type cache opens the composite's relation with ACCESS
 *		SHARE to build its tuple descriptor, and record_cmp and hash_record do the
 *		same for each composite field. The worker is not in this backend's lock
 *		group, and this backend waits for it on a latch the deadlock detector
 *		cannot see. So after TRUNCATE, LOCK TABLE or ALTER TABLE on the
 *		composite's table in the inserting transaction, the INSERT waited until
 *		statement_timeout. That is #2072's wait on another table: #2072 stopped
 *		the workers opening the columnar table, not the type's.
 *
 *		Letting the worker past the lock is not safe either. It runs on its own
 *		snapshot, so it cannot see what this transaction did under the lock, such
 *		as an attribute added to the composite. For the same reason a type created
 *		(or changed) in this transaction is invisible to it: the worker failed,
 *		logged a WARNING, and its columns were redone serially.
 *
 *		So the walk follows every type a worker would resolve: a domain's base, an
 *		array's element, a range's subtype, a multirange's range, and a
 *		composite's fields. It answers true for a type whose pg_type row this
 *		transaction wrote, or a composite whose relation this transaction holds
 *		in a mode that conflicts with ACCESS SHARE (read from the lock method's
 *		conflict table: today that is ACCESS EXCLUSIVE only).
 */
static bool
pflush_type_needs_backend(Oid typid)
{
	HeapTuple	tup;
	Form_pg_type typ;
	char		typtype;
	Oid			typrelid;
	Oid			next = InvalidOid;
	bool		mine;

	check_stack_depth();

	tup = SearchSysCache1(TYPEOID, ObjectIdGetDatum(typid));
	if (!HeapTupleIsValid(tup))
		elog(ERROR, "cache lookup failed for type %u", typid);
	typ = (Form_pg_type) GETSTRUCT(tup);
	mine = TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetXmin(tup->t_data));
	typtype = typ->typtype;
	typrelid = typ->typrelid;
	if (typtype == TYPTYPE_DOMAIN)
		next = typ->typbasetype;
	else if (IsTrueArrayType(typ))
		next = typ->typelem;
	ReleaseSysCache(tup);

	if (mine)
		return true;
	if (typtype == TYPTYPE_RANGE)
		next = get_range_subtype(typid);
	else if (typtype == TYPTYPE_MULTIRANGE)
		next = get_multirange_range(typid);

	if (typtype == TYPTYPE_COMPOSITE && OidIsValid(typrelid))
	{
		LOCKMODE	held;
		TupleDesc	tupdesc;
		bool		needs = false;
		int			i;

		for (held = MaxLockMode; held > NoLock; held--)
		{
			if (DoLockModesConflict(held, AccessShareLock) &&
				CheckRelationOidLockedByMe(typrelid, held, false))
				return true;
		}

		tupdesc = lookup_rowtype_tupdesc(typid, -1);
		for (i = 0; i < tupdesc->natts && !needs; i++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, i);

			if (!att->attisdropped)
				needs = pflush_type_needs_backend(att->atttypid);
		}
		ReleaseTupleDesc(tupdesc);
		return needs;
	}

	return OidIsValid(next) && pflush_type_needs_backend(next);
}

/*
 * pflush_collation_is_mine
 *		True if this transaction wrote collid's pg_collation row (#2182, #2250
 *		review). A worker compares and hashes the column under it on its own
 *		snapshot, where such a collation does not exist: the worker failed with
 *		"cache lookup failed for collation", logged a WARNING, and its columns
 *		were redone serially.
 */
static bool
pflush_collation_is_mine(Oid collid)
{
	HeapTuple	tup;
	bool		mine;

	tup = SearchSysCache1(COLLOID, ObjectIdGetDatum(collid));
	if (!HeapTupleIsValid(tup))
		elog(ERROR, "cache lookup failed for collation %u", collid);
	mine = TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetXmin(tup->t_data));
	ReleaseSysCache(tup);
	return mine;
}

/*
 * pflush_columns_need_backend
 *		True if any live column's type needs the backend (#2182), see
 *		pflush_type_needs_backend, or its collation was created in this
 *		transaction.
 *
 *		Only the column's own collation is checked. A composite field's
 *		collation changes only under ACCESS EXCLUSIVE on the composite's table,
 *		and a range's or a domain's collation is fixed when the type is created,
 *		which the pg_type test covers.
 */
static bool
pflush_columns_need_backend(PgColumnarWriteState *writeState)
{
	int			c;

	for (c = 0; c < writeState->natts; c++)
	{
		Form_pg_attribute att = TupleDescAttr(writeState->tupdesc, c);

		if (att->attisdropped)
			continue;
		if (pflush_type_needs_backend(att->atttypid))
			return true;
		if (OidIsValid(att->attcollation) &&
			pflush_collation_is_mine(att->attcollation))
			return true;
	}
	return false;
}

/*
 * pgcolumnar_flush_row_group
 *		Native-format (PGCN v1) flush. Lay out the accumulated rows as one row
 *		group: each column is a column chunk of [validity bitmap][values], where
 *		the validity bitmap is one bit per row (LSB-first) and the values are the
 *		concatenated present-value streams encoded per-vector via the adaptive
 *		cascade and then optionally block-compressed. Compute per-vector and
 *		whole-chunk zone maps plus a per-chunk bloom filter. Write the bytes to
 *		the relation file and record the native catalog rows (storage, row_group,
 *		column_chunk, zone_map, bloom).
 */
static void
pgcolumnar_flush_row_group(PgColumnarWriteState *writeState)
{
	flush_row_group(writeState, false);
}

/*
 * reset_stripe
 *		Drop the buffered stripe once its rows are the owner's on disk; the next
 *		row reserves a fresh stripe id (row group).
 */
static void
reset_stripe(PgColumnarWriteState *writeState)
{
	MemoryContextReset(writeState->stripeContext);
	writeState->chunkGroups = NIL;
	writeState->currentGroup = NULL;
	writeState->stripeRowCount = 0;
	writeState->stripeValueBytes = 0;
	writeState->haveReservation = false;
	writeState->nCidRuns = 0;

	/*
	 * The sketch registers belong to the buffer, so they are cleared with it and
	 * nowhere else (#1309). A kept flush (#1360) writes the buffer and keeps it,
	 * and if its subtransaction aborts the same rows are written again: had the
	 * flush cleared the registers, that rewrite would sketch none of them.
	 */
	if (writeState->sketchRegs != NULL)
	{
		int			c;

		for (c = 0; c < writeState->natts; c++)
			if (writeState->sketchRegs[c] != NULL)
				memset(writeState->sketchRegs[c], 0, PGC_SKETCH_REGISTERS);
	}
}

/*
 * flush_hold
 *		Dev/test pause (#2266): wait pgcolumnar.flush_hold_ms, interruptibly,
 *		before a flush inserts its row_group row. Zero (the default) returns at
 *		once.
 */
static void
flush_hold(void)
{
	long		remaining = (long) pgcolumnar_flush_hold_ms;

	while (remaining > 0)
	{
		long		slice = Min(remaining, 1000L);
		int			rc;

		rc = WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
					   slice, PG_WAIT_EXTENSION);
		if (rc & WL_LATCH_SET)
			ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();
		remaining -= slice;
	}
}

/*
 * flush_row_group
 *		Write the buffered stripe as one row group. With `keep`, the buffer and
 *		its reservation survive the write, so the same rows can be written again,
 *		with the same group number and row numbers, if the subtransaction the
 *		catalog rows went under aborts (#1360).
 */
static void
flush_row_group(PgColumnarWriteState *writeState, bool keep)
{
	MemoryContext flushContext;
	MemoryContext oldContext;
	Relation	rel;
	int			natts = writeState->natts;
	StringInfo	data;
	uint64	   *chunkOffset;
	uint64	   *chunkLength;
	char	  **chunkDescriptor;
	uint32	   *chunkDescriptorLen;
	int		   *chunkBlockCodec;
	uint64		rowCount = writeState->stripeRowCount;
	/*
	 * The row group number is the stripe id reserved from the metapage when this
	 * stripe began buffering (persistent and unique per storage), so incremental
	 * inserts across transactions never collide on (storage_id, group_number).
	 * A per-write-state counter would restart at 0 and clash with existing groups.
	 */
	uint64		groupNumber = writeState->stripeId;
	uint64		fileOffset;
	uint64		dataLength;
	bool		reusedOffset;
	FullTransactionId reusedXid = InvalidFullTransactionId;
	int			validityBytes = (int) ((rowCount + 7) / 8);
	ListCell   *lc;
	int			c;
	bool		pushedSnapshot = false;
	bool		goParallel;
	List	   *zoneRows = NIL;		/* NativeZoneMapMetadata * to insert (D5) */
	List	   *bloomRows = NIL;		/* NativeBloomMetadata * to insert (D5b) */

	/*
	 * Nothing buffered: a flush of an empty write state must be a no-op. The
	 * stripe id is only consumed by a group that actually holds rows, so writing
	 * a zero-row group here would reuse a stale stripe id and collide with the
	 * group already written for it (duplicate row_group_pkey). This guards every
	 * caller, including the unconditional pre-commit flush.
	 */
	if (rowCount == 0)
		return;
	write_state_enter(writeState);

	/*
	 * Open before the encoding below, which runs the column types' comparison
	 * functions. While it is open, SQL that such a function runs cannot TRUNCATE,
	 * rewrite or drop this table (55006), as heap's write refuses it. It could
	 * otherwise: a flush at the end of the statement or at commit has no executor
	 * that holds the table open, and the rows went to storage already replaced.
	 */
	rel = table_open(writeState->relid, RowExclusiveLock);

	if (!ActiveSnapshotSet())
	{
		PushActiveSnapshot(GetTransactionSnapshot());
		pushedSnapshot = true;
	}

	flushContext = AllocSetContextCreate(CurrentMemoryContext,
										 "columnar native flush",
										 ALLOCSET_DEFAULT_SIZES);
	oldContext = MemoryContextSwitchTo(flushContext);

	data = makeStringInfo();
	chunkOffset = palloc0(sizeof(uint64) * natts);
	chunkLength = palloc0(sizeof(uint64) * natts);
	chunkDescriptor = palloc0(sizeof(char *) * natts);
	chunkDescriptorLen = palloc0(sizeof(uint32) * natts);
	chunkBlockCodec = palloc0(sizeof(int) * natts);

	/*
	 * Build the row group column-major: each column chunk is
	 * [validity bitmap][values]. The values region is encoded per 1024-value
	 * vector (one chunk group) with the lightweight adaptive selector (D4), then
	 * an optional block codec runs over the whole encoded region. The chosen
	 * scheme is recorded in the encoding descriptor so the reader reconstructs
	 * the exact raw bytes. A vector whose selector returns NONE is stored raw,
	 * so an incompressible column stays byte-for-byte the D2b baseline plus the
	 * descriptor.
	 */
	/*
	 * #445 slice 3: with pgcolumnar.parallel_flush on and at least two columns
	 * to spread, dispatch flush_one_column across a worker pool, degrading to
	 * serial completion of any column a worker did not produce (byte-identical to
	 * the serial path either way). tupdescIsRel keeps a projection's inner writer
	 * (synthetic tupdesc, not the base table's) on the serial path, and so does a
	 * column type a worker cannot resolve without waiting on this transaction
	 * (#2182). With the GUC off, keep slice 2's in-backend round-trip loop
	 * unchanged.
	 *
	 * The GUC stays OFF by default. A gate to turn it on by default was measured
	 * and REFUTED (#445): no metric computable here -- natts, buffered bytes, or
	 * bytes per value -- separates the win from the losses, because the deciding
	 * variable is per-column encode CPU and its balance across columns, which the
	 * buffered .len fields do not carry. Two shapes with byte-identical
	 * (natts, bufbytes) had opposite best: 20 int2 and 5 int8 both buffer the same
	 * bytes yet one wins and one regresses, and a random int column ties a
	 * constant one on the metric while differing three-fold in fact. So do NOT add
	 * a (natts, bufbytes, width) gate here; it would mispredict. The dispatch log
	 * below records the metrics, so the refutation stays checkable and an opt-in
	 * user can see how a flush was split. test/parallel_flush_optin.sh pins this.
	 */
	/*
	 * A row group past PGC_WRITE_GROUP_BYTES_MAX is one row alone (#2071), and
	 * it flushes serially too (#2178). The parallel path copies each column's
	 * values, and its minimum and maximum, into one input buffer, about three
	 * times the row's bytes; a 400 MB row passed MaxAllocSize there and failed
	 * with the raw buffer error. The cap bounds every other row group's copy at
	 * three times 256 MiB.
	 */
	goParallel = pgcolumnar_parallel_flush && natts >= 2 &&
		writeState->stripeValueBytes <= PGC_WRITE_GROUP_BYTES_MAX &&
		writeState->tupdescIsRel && !rel_new_in_current_xact(writeState->relid) &&
		!pflush_columns_need_backend(writeState);

	if (message_level_is_interesting(DEBUG1))
	{
		uint64		bufBytes;
		uint64		valBytes;
		uint64		valCount;

		pflush_metrics(writeState, &bufBytes, &valBytes, &valCount);
		elog(DEBUG1, "pgcolumnar parallel_flush dispatch: rows=%lu natts=%d "
			 "bufbytes=%lu valbytes=%lu valcount=%lu -> %s",
			 (unsigned long) rowCount, natts, (unsigned long) bufBytes,
			 (unsigned long) valBytes, (unsigned long) valCount,
			 goParallel ? "parallel" : "serial");
	}

	if (goParallel)
	{
		FlushColumnResult *colResults = palloc0(sizeof(FlushColumnResult) * natts);

		flush_columns_parallel(writeState, groupNumber, rowCount, validityBytes,
							   colResults);

		/* assemble in column order (identical to the serial assembly) */
		for (c = 0; c < natts; c++)
		{
			FlushColumnResult *r = &colResults[c];

			chunkOffset[c] = data->len;
			if (r->chunk != NULL && r->chunk->len > 0)
				appendBinaryStringInfo(data, r->chunk->data, r->chunk->len);
			chunkLength[c] = data->len - chunkOffset[c];
			chunkDescriptor[c] = r->descriptor;
			chunkDescriptorLen[c] = r->descriptorLen;
			chunkBlockCodec[c] = r->blockCodec;
			if (r->zoneRows != NIL)
				zoneRows = list_concat(zoneRows, r->zoneRows);
			if (r->bloomRow != NULL)
				bloomRows = lappend(bloomRows, r->bloomRow);
		}
	}
	else
	{
		/*
		 * Serial / non-dispatched path: call flush_one_column directly, no dsm.
		 * The serialize/dsm round-trip only earns its cost when a worker will read
		 * the bytes across a process boundary; in-backend-serial it is pure
		 * overhead (a per-column dsm_create pair), so the non-dispatched path is
		 * the same direct call as slice 1 (#589) and OFF stays byte-identical to
		 * and as fast as main. The dsm crossing lives solely in
		 * flush_columns_parallel, on the worker path where it pays for itself.
		 */
		for (c = 0; c < natts; c++)
		{
			Form_pg_attribute att = TupleDescAttr(writeState->tupdesc, c);
			FlushColumnResult res = flush_one_column(att, writeState->chunkGroups,
													 &writeState->colDefs[c], rowCount,
													 validityBytes, writeState->encodeEffort,
													 writeState->compressionType,
													 writeState->compressionLevel,
													 writeState->storageId, groupNumber, c);

			chunkOffset[c] = data->len;
			if (res.chunk != NULL && res.chunk->len > 0)
				appendBinaryStringInfo(data, res.chunk->data, res.chunk->len);
			chunkLength[c] = data->len - chunkOffset[c];
			chunkDescriptor[c] = res.descriptor;
			chunkDescriptorLen[c] = res.descriptorLen;
			chunkBlockCodec[c] = res.blockCodec;
			if (res.zoneRows != NIL)
				zoneRows = list_concat(zoneRows, res.zoneRows);
			if (res.bloomRow != NULL)
				bloomRows = lappend(bloomRows, res.bloomRow);
		}
	}

	dataLength = data->len;

	/*
	 * Physical reclaim (Phase F): an online compaction (which holds
	 * ShareUpdateExclusiveLock and is self-serialized, so it is the only writer
	 * that can reuse space at a time) reserves from a previously freed range whose
	 * freeing transaction the oldest-xmin horizon has passed, instead of advancing
	 * the file highwater. Reuse is done here, before the relation extension lock,
	 * so the free_space catalog access is not under that lock. Plain inserts (which
	 * hold only RowExclusiveLock) always append, so they never race a reuse.
	 */
	reusedOffset = false;
	if (dataLength > 0 &&
		CheckRelationLockedByMe(rel, ShareUpdateExclusiveLock, false))
	{
		/*
		 * Not for its value: it brings this backend's horizon up to date, which
		 * the GlobalVisCheckRemovableFullXid gate inside relies on, as btree's
		 * recycling does (nbtpage.c, _bt_pendingfsm_finalize).
		 */
		(void) PgColumnarOldestXmin(rel);
		reusedOffset = PgColumnarAllocateFreeSpace(rel, PgColumnarStorageId(rel),
												 dataLength, &fileOffset,
												 &reusedXid);
	}

	/*
	 * The reuse gate above knows only the primary's snapshots. Before the reused
	 * range's first page is WAL-logged, log its freeing xid as a conflict horizon,
	 * so recovery cancels every standby snapshot that still sees the group the
	 * range held, instead of letting it read these bytes (#2440).
	 */
	if (reusedOffset)
		PgColumnarLogReuseConflict(rel, reusedXid,
								   (BlockNumber) (fileOffset / COLUMNAR_BYTES_PER_PAGE));

	LockRelationForExtension(rel, ExclusiveLock);
	if (!reusedOffset)
		PgColumnarReserveOffset(rel, dataLength, &fileOffset);
	if (dataLength > 0)
		PgColumnarWriteLogicalData(rel, fileOffset, data->data, dataLength);
	UnlockRelationForExtension(rel, ExclusiveLock);

	{
		NativeStorageMetadata s;

		s.storageId = writeState->storageId;
		s.relationOid = writeState->relid;
		s.formatVersion = COLUMNAR_NATIVE_FORMAT_VERSION;
		s.vectorLength = COLUMNAR_NATIVE_VECTOR_LENGTH;
		s.rowGroupLimit = writeState->stripeRowLimit;
		PgColumnarInsertNativeStorageRow(&s);
	}

	/*
	 * A group written OUTSIDE the recorded ordered run retracts the scan's claim
	 * to be sorted (#751), and that claim lives in a PLAN rather than in a
	 * catalog object the plan cache watches. Nothing invalidates a cached plan
	 * on an append, so a plan prepared while the relation was fully ordered would
	 * keep its ordered path and answer ORDER BY ... LIMIT from the run alone.
	 *
	 * That is a WRONG ANSWER, not a stale cost. Measured before this call
	 * existed, on a relation sorted on k and then given 600 rows with k from -1
	 * to -600: a prepared "SELECT k FROM pc ORDER BY k NULLS LAST LIMIT 5"
	 * returned 0,0,0,0,0 instead of -600,-599,-598,-597,-596. Pinned by the
	 * cached-plan arm of test/sorted_pathkeys.sh.
	 *
	 * Gated on the storage actually having a mark, and on this group falling
	 * outside it, so an ordinary bulk load into an unordered relation invalidates
	 * nothing. When it does fire it is once per row group, not once per row. A
	 * rewrite's own groups do not fire it: a rewrite writes into a fresh storage
	 * whose mark is not set until it finishes, and the relfilenode swap
	 * invalidates the relation anyway.
	 */
	{
		int64		sortedFrom,
					sortedThrough;
		List	   *sortedNames;
		char	   *sortedKind;

		PgColumnarGetSortedInfo(writeState->storageId, &sortedFrom, &sortedThrough,
								&sortedNames, &sortedKind);
		if (sortedThrough >= 0 &&
			((int64) groupNumber > sortedThrough || (int64) groupNumber < sortedFrom))
			CacheInvalidateRelcacheByRelid(writeState->relid);
	}
	/*
	 * #445: share one open per metadata table across this flush's inserts. The
	 * PG_TRY drops the session on error so a later open never reuses a relation
	 * the aborting subtransaction has freed; the resource owner closes them.
	 */
	PgColumnarBeginMetadataFlush();
	PG_TRY();
	{
		for (c = 0; c < natts; c++)
		{
			NativeColumnChunkMetadata cc;

			/* skipped virtual generated column (no chunk written) */
			if (chunkDescriptor[c] == NULL)
				continue;

			cc.storageId = writeState->storageId;
			cc.groupNumber = groupNumber;
			cc.columnIndex = c;
			cc.valueCount = rowCount;
			cc.encodingDescriptor = chunkDescriptor[c];
			cc.encodingDescriptorLen = chunkDescriptorLen[c];
			cc.blockCodec = chunkBlockCodec[c];
			cc.pageOffset = fileOffset + chunkOffset[c];
			cc.pageLength = chunkLength[c];
			PgColumnarInsertColumnChunkRow(&cc);
		}
		foreach(lc, zoneRows)
			PgColumnarInsertZoneMapRow((NativeZoneMapMetadata *) lfirst(lc));
		foreach(lc, bloomRows)
			PgColumnarInsertBloomRow((NativeBloomMetadata *) lfirst(lc));
		if (writeState->sketchRegs != NULL)
			for (c = 0; c < natts; c++)
				if (writeState->sketchRegs[c] != NULL)
				{
					PgColumnarInsertSketchRow(writeState->storageId, groupNumber, c,
											  writeState->sketchRegs[c],
											  PGC_SKETCH_REGISTERS);
				}

		/*
		 * THE row_group ROW GOES LAST (#2266). A reader finds a group through
		 * its row_group row, and a dirty or SnapshotAny reader sees this
		 * transaction's rows as soon as they are inserted: the unique check of
		 * a concurrent INSERT ... ON CONFLICT does, and then decodes the row.
		 * Inserted first, the row_group row was visible to it before its
		 * column_chunk rows, and the reader's refusal of a group with data and
		 * no chunks fired on a correct statement. Inserted last, whoever sees
		 * the row_group row also sees every other catalog row of the group,
		 * and the data bytes, written above, are already on disk. Before this
		 * insert the rows are as invisible to other backends as rows still
		 * buffered in memory, which the unique-key locks already cover.
		 */
		flush_hold();
		{
			NativeRowGroupMetadata rg;

			rg.storageId = writeState->storageId;
			rg.groupNumber = groupNumber;
			rg.fileOffset = fileOffset;
			rg.rowCount = rowCount;
			rg.byteLength = dataLength;
			rg.firstRowNumber = writeState->stripeFirstRowNumber;
			PgColumnarInsertRowGroupRow(&rg, writeState->xid);
		}

		PgColumnarEndMetadataFlush();
	}
	PG_CATCH();
	{
		PgColumnarResetMetadataFlush();
		PG_RE_THROW();
	}
	PG_END_TRY();

	/*
	 * Check for serializable readers again, now that the row group is in the
	 * catalog (#2724). The insert checked when it buffered the row, and one that
	 * read the table since then took its lock after that check, and saw no
	 * group. One whose lock is not here yet will find the group, and report it.
	 */
	CheckForSerializableConflictIn(rel, NULL, InvalidBlockNumber);

	/*
	 * And each new row by its address. Its index entry is there from the moment
	 * the row was buffered, so a read by key can have found the entry, locked the
	 * address and seen no row. Without an index there is no entry to find.
	 */
	if (IsolationIsSerializable() && writeState->tupdescIsRel &&
		rel->rd_rel->relhasindex)
	{
		uint64		i;

		for (i = 0; i < rowCount; i++)
		{
			ItemPointerData tid;

			PgColumnarRowNumberToItemPointer(writeState->stripeFirstRowNumber + i, &tid);
			CheckForSerializableConflictIn(rel, &tid, ItemPointerGetBlockNumber(&tid));
		}
	}

	/*
	 * Record which command wrote each run of these rows (#2247), so a fetch
	 * can hide them from a snapshot of that command or an earlier one. Under
	 * the subtransaction the catalog rows went under, so an abort of it
	 * forgets them with the rows.
	 */
	{
		int			i;
		uint64		end = writeState->stripeFirstRowNumber + rowCount;

		for (i = 0; i < writeState->nCidRuns; i++)
		{
			uint64		first = writeState->cidRunFirst[i];
			uint64		next = (i + 1 < writeState->nCidRuns)
				? writeState->cidRunFirst[i + 1] : end;

			PgColumnarCidRegisterRows(writeState->storageId, first, next - first,
									  writeState->cidRunCid[i]);
		}
	}

	/*
	 * The column extent (#1304 option 5) folds this group's whole-chunk zone
	 * maps; the transaction writes its row at pre-commit. The base table only:
	 * a projection's writer has its own tuple descriptor, and nothing reads a
	 * projection's extent.
	 */
	if (writeState->tupdescIsRel)
		foreach(lc, zoneRows)
		{
			NativeZoneMapMetadata *z = (NativeZoneMapMetadata *) lfirst(lc);

			if (z->vectorIndex == -1)
				PgColumnarExtentNote(writeState->relid, writeState->storageId,
									 z->columnIndex, z);
		}

	/*
	 * This flush ends the reservation, so hand back the row numbers it did not
	 * use (#2180). Rows take stripeFirstRowNumber + stripeRowCount in order, and
	 * stripeRowCount only grows within a reservation, so no number at or past
	 * that point was handed out as an item pointer. A kept flush (#1360) keeps
	 * its reservation and may still hand out those numbers, so it gives back
	 * nothing; a kept buffer later dropped by the subtransaction callback keeps
	 * its gap.
	 */
	if (!keep && writeState->haveReservation)
		PgColumnarGiveBackRowNumbers(rel,
									 writeState->stripeFirstRowNumber +
									 (uint64) writeState->stripeRowLimit,
									 writeState->stripeFirstRowNumber +
									 writeState->stripeRowCount);

	table_close(rel, RowExclusiveLock);

	MemoryContextSwitchTo(oldContext);
	MemoryContextDelete(flushContext);

	if (!keep)
		reset_stripe(writeState);
	write_state_leave(writeState);

	if (pushedSnapshot)
		PopActiveSnapshot();
}

/* -------------------------------------------------------------------------
 * projection write fan-out (gap 26, phase 2)
 *
 * Each additional projection of a table has its own storage id but shares the
 * table's relation file and row-number space. On insert, the projected columns
 * plus the base row number are buffered; at flush the batch is sorted on the
 * projection's sort key and written as a stripe to the projection's storage,
 * reusing the base stripe encoder (PgColumnarWriteRow + pgcolumnar_flush_row_group).
 * The base row number is stored as a leading int8 column so the projection can
 * be joined back to the base; deletes/visibility come from the base delete_vector, so
 * DELETE does not rewrite the projection. UPDATE is delete-old plus insert-new
 * and must fan the new number out or a covering projection scan will miss it
 * (see design/gaps/26-IMPL-projections-phase2-plan.md).
 * ------------------------------------------------------------------------- */

/* one buffered projection row: [rownumber, projcol1..projcolK] */
typedef struct ProjRow
{
	Datum	   *values;
	bool	   *nulls;
} ProjRow;

typedef struct PgColumnarProjWriter
{
	uint64		projStorageId;
	int			ncols;			/* number of projection columns (K) */
	AttrNumber *colAttnums;		/* table attnums of the K columns (1-based) */
	TupleDesc	projTupdesc;	/* [rownumber int8, projcol1..projcolK] */

	int			nsort;
	int		   *sortBufIdx;		/* index into a row's values[] for each sort col */
	FmgrInfo   *sortCmp;		/* btree cmp proc per sort col */
	Oid		   *sortColl;		/* collation per sort col */

	int			stripeRowLimit;
	int			chunkGroupRowLimit;
	int			compType;
	int			compLevel;

	ProjRow    *rows;			/* buffered rows (capacity stripeRowLimit) */
	int			nrows;
	MemoryContext ctx;			/* persists: struct arrays, projTupdesc */
	MemoryContext rowCtx;		/* reset after each stripe flush: row datums */
	PgColumnarWriteState *innerWs;	/* reused stripe encoder for this projection */
} PgColumnarProjWriter;
/*
 * PgColumnarWriteStateProjStripeIds
 *		The stripe ids this write state's projection fan-out drew (#345).
 *
 *		A projection writes through its own inner write state but reserves from
 *		the BASE relation's stripe counter, because PgColumnarWriteRow is called
 *		with the base relation (see flush_proj_writer). Its groups are recorded
 *		under the projection's own storage id, so they never appear in the base
 *		relation's row group list.
 *
 *		That combination is why the caller needs these separately. To
 *		record_online_sorted_extent, an id drawn by its own projection fan-out is
 *		indistinguishable from one taken by another session: both leave a gap in
 *		the base write state's ids. Treating the former as foreign truncated the
 *		ordered run at the first projection flush, so a fully reclustered table
 *		with a projection reported almost all of itself as decayed.
 *
 *		Returns a palloc'd array in the caller's context, or NULL when this write
 *		state has no projection writers.
 */
uint64 *
PgColumnarWriteStateProjStripeIds(PgColumnarWriteState *ws, int *n)
{
	ListCell   *lc;
	uint64	   *ids = NULL;
	int			total = 0;
	int			k = 0;

	*n = 0;
	if (ws->projWriters == NIL)
		return NULL;

	foreach(lc, ws->projWriters)
	{
		PgColumnarProjWriter *w = (PgColumnarProjWriter *) lfirst(lc);

		if (w->innerWs != NULL)
			total += w->innerWs->nReservedStripeIds;
	}
	if (total == 0)
		return NULL;

	ids = (uint64 *) palloc(sizeof(uint64) * total);
	foreach(lc, ws->projWriters)
	{
		PgColumnarProjWriter *w = (PgColumnarProjWriter *) lfirst(lc);
		int			i;

		if (w->innerWs == NULL)
			continue;
		for (i = 0; i < w->innerWs->nReservedStripeIds; i++)
			ids[k++] = w->innerWs->reservedStripeIds[i];
	}
	*n = k;
	return ids;
}


/*
 * pgcolumnar_build_write_state
 *		Allocate a standalone stripe encoder for the given tuple descriptor and
 *		storage id, not registered in PgColumnarWriteStates. Used for a
 *		projection's inner writer; carries the same per-chunk min/max and bloom
 *		skip metadata as the base writer so a sorted projection gives tight
 *		min/max ranges for the planner (gap 26). Its memory is a child of parent.
 */
static PgColumnarWriteState *
pgcolumnar_build_write_state(Oid relid, TupleDesc srcTupdesc, uint64 storageId,
						   int stripeRowLimit, int chunkGroupRowLimit,
						   int compType, int compLevel, MemoryContext parent)
{
	MemoryContext oldContext;
	MemoryContext stateContext;
	PgColumnarWriteState *ws;

	stateContext = AllocSetContextCreate(parent,
										 "columnar proj write state",
										 ALLOCSET_DEFAULT_SIZES);
	oldContext = MemoryContextSwitchTo(stateContext);

	ws = palloc0(sizeof(PgColumnarWriteState));
	ws->writeContext = stateContext;
	ws->writerCid = InvalidCommandId;
	ws->relid = relid;
	ws->subid = GetCurrentSubTransactionId();
	ws->tupdesc = CreateTupleDescCopy(srcTupdesc);
	ws->natts = ws->tupdesc->natts;
	ws->stripeRowLimit = stripeRowLimit;
	ws->chunkGroupRowLimit = chunkGroupRowLimit;
	ws->compressionType = compType;
	ws->compressionLevel = compLevel;

	/*
	 * A projection is written under the same bloom decision as its base
	 * relation. Leaving this unset would zero it, silently dropping bloom
	 * filters from projections while the setting was on.
	 */
	ws->bloomEnabled = pgcolumnar_enable_bloom_filter;

	/*
	 * And under the same encode_effort as its base, for the same reason: a
	 * projection written at a different effort from the table it projects would
	 * make the setting mean something different depending on which copy you read.
	 */
	ws->encodeEffort = COLUMNAR_ENCODE_EFFORT_FULL;
	{
		PgColumnarOptions opts;

		if (PgColumnarReadOptions(relid, &opts) && opts.encodeEffortSet)
			ws->encodeEffort = opts.encodeEffort;
	}
	ws->storageId = storageId;
	pgcolumnar_init_col_defs(ws);	/* min/max + bloom skip metadata for projections */
	ws->stripeContext = AllocSetContextCreate(stateContext,
											  "columnar proj stripe",
											  ALLOCSET_DEFAULT_SIZES);
	ws->chunkGroups = NIL;
	ws->currentGroup = NULL;
	ws->stripeRowCount = 0;
	ws->haveReservation = false;

	MemoryContextSwitchTo(oldContext);
	return ws;
}

/* qsort_arg comparator: ascending, NULLS LAST, over the projection sort key */
static int
proj_row_cmp(const void *a, const void *b, void *arg)
{
	const ProjRow *ra = (const ProjRow *) a;
	const ProjRow *rb = (const ProjRow *) b;
	PgColumnarProjWriter *w = (PgColumnarProjWriter *) arg;
	int			i;

	for (i = 0; i < w->nsort; i++)
	{
		int			idx = w->sortBufIdx[i];
		bool		na = ra->nulls[idx];
		bool		nb = rb->nulls[idx];
		int32		c;

		if (na && nb)
			continue;
		if (na)
			return 1;			/* nulls last */
		if (nb)
			return -1;
		c = DatumGetInt32(FunctionCall2Coll(&w->sortCmp[i], w->sortColl[i],
											ra->values[idx], rb->values[idx]));
		if (c != 0)
			return c;
	}
	return 0;
}

/*
 * flush_proj_writer
 *		Sort the buffered rows on the projection's sort key and write them as one
 *		stripe to the projection's storage, then reset the buffer.
 */
static void
flush_proj_writer(PgColumnarProjWriter *w, Relation tableRel, bool keep)
{
	int			i;

	if (w->nrows == 0)
		return;

	if (w->nsort > 0)
		qsort_arg(w->rows, w->nrows, sizeof(ProjRow), proj_row_cmp, w);

	if (w->innerWs == NULL)
		w->innerWs = pgcolumnar_build_write_state(RelationGetRelid(tableRel),
												w->projTupdesc, w->projStorageId,
												w->stripeRowLimit,
												w->chunkGroupRowLimit,
												w->compType, w->compLevel, w->ctx);

	for (i = 0; i < w->nrows; i++)
		PgColumnarWriteRow(w->innerWs, tableRel, w->rows[i].values, w->rows[i].nulls);

	if (w->innerWs->stripeRowCount > 0)
		pgcolumnar_flush_row_group(w->innerWs);

	/*
	 * Kept rows are written again, re-encoded under a new projection group, if
	 * the subtransaction this write went under aborts (#1360). Each carries its
	 * base row number, which is what a projection is joined back on.
	 */
	if (keep)
		return;
	MemoryContextReset(w->rowCtx);
	w->nrows = 0;
}

/*
 * build_proj_writer
 *		Construct a PgColumnarProjWriter for one projection catalog row. Its
 *		memory is a child of parent.
 */
static PgColumnarProjWriter *
build_proj_writer(Relation rel, const PgColumnarProjection *proj,
				  int stripeRowLimit, int chunkGroupRowLimit,
				  int compType, int compLevel, MemoryContext parent)
{
	TupleDesc	tableDesc = RelationGetDescr(rel);
	MemoryContext ctx;
	MemoryContext oldContext;
	PgColumnarProjWriter *w;
	int			i;

	ctx = AllocSetContextCreate(parent, "columnar proj writer",
								ALLOCSET_DEFAULT_SIZES);
	oldContext = MemoryContextSwitchTo(ctx);

	w = palloc0(sizeof(PgColumnarProjWriter));
	w->projStorageId = proj->projStorageId;
	w->ncols = proj->columnsLen;
	w->stripeRowLimit = stripeRowLimit;
	w->chunkGroupRowLimit = chunkGroupRowLimit;
	w->compType = compType;
	w->compLevel = compLevel;
	w->ctx = ctx;
	w->rowCtx = AllocSetContextCreate(ctx, "columnar proj rows",
									  ALLOCSET_DEFAULT_SIZES);
	w->rows = palloc0(sizeof(ProjRow) * stripeRowLimit);
	w->nrows = 0;
	w->innerWs = NULL;

	w->colAttnums = palloc(sizeof(AttrNumber) * w->ncols);
	for (i = 0; i < w->ncols; i++)
		w->colAttnums[i] = (AttrNumber) proj->columns[i];

	/* synthetic tuple descriptor: rownumber int8, then the projection columns */
	w->projTupdesc = CreateTemplateTupleDesc(w->ncols + 1);
	TupleDescInitEntry(w->projTupdesc, 1, "rownumber", INT8OID, -1, 0);
	for (i = 0; i < w->ncols; i++)
		TupleDescCopyEntry(w->projTupdesc, i + 2, tableDesc, w->colAttnums[i]);

	/* sort-key comparators; each sort attnum is one of the projection columns */
	w->nsort = proj->sortKeyLen;
	if (w->nsort > 0)
	{
		w->sortBufIdx = palloc(sizeof(int) * w->nsort);
		w->sortCmp = palloc(sizeof(FmgrInfo) * w->nsort);
		w->sortColl = palloc(sizeof(Oid) * w->nsort);
		for (i = 0; i < w->nsort; i++)
		{
			int16		attno = proj->sortKey[i];
			Form_pg_attribute att = TupleDescAttr(tableDesc, attno - 1);
			TypeCacheEntry *tce;
			int			p;

			/* position of this sort column within the projection's columns */
			w->sortBufIdx[i] = -1;
			for (p = 0; p < w->ncols; p++)
				if (w->colAttnums[p] == attno)
				{
					w->sortBufIdx[i] = p + 1;	/* +1 for the leading rownumber */
					break;
				}
			if (w->sortBufIdx[i] < 0)
				elog(ERROR, "columnar: sort column not in projection columns");

			tce = lookup_type_cache(att->atttypid, TYPECACHE_CMP_PROC_FINFO);
			if (!OidIsValid(tce->cmp_proc_finfo.fn_oid))
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("cannot sort projection on column of type %s",
								format_type_be(att->atttypid))));
			fmgr_info_copy(&w->sortCmp[i], &tce->cmp_proc_finfo, ctx);
			w->sortColl[i] = att->attcollation;
		}
	}

	MemoryContextSwitchTo(oldContext);
	return w;
}

/*
 * append_proj_row
 *		Buffer one row (the base row number plus the projection's columns) into a
 *		projection writer, flushing a stripe when the buffer fills. Shared by the
 *		insert fan-out and the add-projection back-fill.
 */
static void
append_proj_row(PgColumnarProjWriter *w, Relation rel, TupleDesc tableDesc,
				uint64 rowNumber, Datum *values, bool *nulls)
{
	MemoryContext oldContext = MemoryContextSwitchTo(w->rowCtx);
	ProjRow    *r = &w->rows[w->nrows];
	int			i;

	r->values = palloc(sizeof(Datum) * (w->ncols + 1));
	r->nulls = palloc(sizeof(bool) * (w->ncols + 1));
	r->values[0] = Int64GetDatum((int64) rowNumber);
	r->nulls[0] = false;
	for (i = 0; i < w->ncols; i++)
	{
		AttrNumber	a = w->colAttnums[i];
		Form_pg_attribute att = TupleDescAttr(tableDesc, a - 1);

		if (nulls[a - 1])
		{
			r->nulls[i + 1] = true;
			r->values[i + 1] = (Datum) 0;
		}
		else
		{
			r->nulls[i + 1] = false;
			r->values[i + 1] = datumCopy(values[a - 1], att->attbyval,
										 att->attlen);
		}
	}
	w->nrows++;
	MemoryContextSwitchTo(oldContext);

	if (w->nrows >= w->stripeRowLimit)
		flush_proj_writer(w, rel, false);
}

/*
 * PgColumnarProjectionFanoutRow
 *		Buffer a freshly inserted row into each additional projection of the
 *		relation. rowNumber is the base row number returned by PgColumnarWriteRow.
 *		The projection writers hang off the base write state, so they share its
 *		(relid, subid) lifecycle.
 */
void
PgColumnarProjectionFanoutRow(Relation rel, PgColumnarWriteState *baseWs,
							uint64 rowNumber, Datum *values, bool *nulls)
{
	TupleDesc	tableDesc = RelationGetDescr(rel);
	ListCell   *lc;

	if (!baseWs->projInited)
	{
		List	   *projs = PgColumnarListProjections(baseWs->storageId);
		MemoryContext oldContext = MemoryContextSwitchTo(baseWs->writeContext);
		ListCell   *pc;

		foreach(pc, projs)
		{
			PgColumnarProjection *p = (PgColumnarProjection *) lfirst(pc);

			if (p->projectionId == 0)
				continue;		/* base projection is the table itself */
			baseWs->projWriters =
				lappend(baseWs->projWriters,
						build_proj_writer(rel, p, baseWs->stripeRowLimit,
										  baseWs->chunkGroupRowLimit,
										  baseWs->compressionType,
										  baseWs->compressionLevel,
										  baseWs->writeContext));
		}
		baseWs->projInited = true;
		MemoryContextSwitchTo(oldContext);
	}

	if (baseWs->projWriters == NIL)
		return;

	foreach(lc, baseWs->projWriters)
		append_proj_row((PgColumnarProjWriter *) lfirst(lc), rel, tableDesc,
						rowNumber, values, nulls);
}

/*
 * PgColumnarBackfillProjection
 *		Populate a newly declared projection from the table's existing live rows
 *		(gap 26): scan the base and buffer-sort-flush each row into the
 *		projection's storage. Called by add_projection so a projection added to a
 *		populated table is complete. The caller must hold a lock that blocks
 *		concurrent writers (ShareLock) so no row is missed.
 *
 * WHICH ROWS (#2273). The caller's statement took its snapshot before it
 * waited for that lock. A write that was open then and committed during the
 * wait is invisible to that snapshot, so a back-fill read with it missed the
 * write's rows for good: the projection held fewer rows than the table, and a
 * projection scan answered without them. So the back-fill reads a snapshot
 * taken here, after the lock, as CREATE INDEX reads every row committed before
 * its lock was granted.
 *
 * At REPEATABLE READ and SERIALIZABLE the caller keeps its transaction's
 * snapshot, which may predate that write. A projection scan filters each row by
 * the base's liveness under the scan's snapshot (PgColumnarBuildLivenessCache),
 * so a row inserted after the transaction's snapshot is hidden from it there as
 * in the base. A row deleted after it is the opposite case: the transaction
 * still sees it in the base, and the newer snapshot does not, so the projection
 * would lack it. So at those levels a second pass adds every row the
 * transaction's snapshot sees that is not live under the newer one: rows
 * deleted, or moved by a rewrite, after the transaction's snapshot. The
 * projection then holds every row either snapshot sees, as heap's CREATE INDEX
 * indexes every tuple a running transaction may still see, and each reader's
 * liveness test picks its own. Neither pass refuses.
 */
void
PgColumnarBackfillProjection(Relation rel, const PgColumnarProjection *proj)
{
	TupleDesc	tableDesc = RelationGetDescr(rel);
	Oid			relid = RelationGetRelid(rel);
	int			stripeRowLimit = pgcolumnar_stripe_row_limit;
	int			chunkGroupRowLimit = pgcolumnar_chunk_group_row_limit;
	int			compType = pgcolumnar_compression;
	int			compLevel = pgcolumnar_compression_level;
	PgColumnarOptions opts;
	PgColumnarProjWriter *w;
	PgColumnarReadState *readState;
	Snapshot	snapshot;
	Datum	   *values;
	bool	   *nulls;
	uint64		rowNumber;

	if (PgColumnarWriteContext == NULL)
		PgColumnarWriteContext = AllocSetContextCreate(TopTransactionContext,
													 "columnar write",
													 ALLOCSET_DEFAULT_SIZES);

	if (PgColumnarReadOptions(relid, &opts))
	{
		if (opts.stripeRowLimitSet)
			stripeRowLimit = opts.stripeRowLimit;
		if (opts.chunkGroupRowLimitSet)
			chunkGroupRowLimit = opts.chunkGroupRowLimit;
		if (opts.compressionSet)
			compType = opts.compressionType;
		if (opts.compressionLevelSet)
			compLevel = opts.compressionLevel;
	}

	/* flush any pending base writes so the scan sees this transaction's rows */
	PgColumnarFlushWriteStateForRelation(relid);
	PgColumnarFlushDeleteVectorForRelation(rel);

	w = build_proj_writer(rel, proj, stripeRowLimit, chunkGroupRowLimit,
						  compType, compLevel, PgColumnarWriteContext);

	/*
	 * Taken after the caller's lock (#2273), and registered: PgColumnarBeginRead
	 * derives a PgColumnarCatalogSnapshot copy that must inherit a nonzero
	 * regd_count, as the rewrite paths in columnar_vacuum.c document.
	 */
	snapshot = RegisterSnapshot(GetLatestSnapshot());
	values = palloc(sizeof(Datum) * tableDesc->natts);
	nulls = palloc(sizeof(bool) * tableDesc->natts);

	readState = PgColumnarBeginRead(rel, snapshot, NULL, NULL, 0, NULL);
	while (PgColumnarReadNextRow(readState, values, nulls, &rowNumber))
		append_proj_row(w, rel, tableDesc, rowNumber, values, nulls);
	PgColumnarEndRead(readState);

	/* the rows only the transaction's snapshot still sees (#2273) */
	if (IsolationUsesXactSnapshot())
	{
		Snapshot	xactSnap = RegisterSnapshot(GetTransactionSnapshot());
		PgColumnarLivenessCache *latest = PgColumnarBuildLivenessCache(rel, snapshot);

		readState = PgColumnarBeginRead(rel, xactSnap, NULL, NULL, 0, NULL);
		while (PgColumnarReadNextRow(readState, values, nulls, &rowNumber))
			if (!PgColumnarLivenessCacheIsLive(latest, rowNumber))
				append_proj_row(w, rel, tableDesc, rowNumber, values, nulls);
		PgColumnarEndRead(readState);
		PgColumnarFreeLivenessCache(latest);
		UnregisterSnapshot(xactSnap);
	}
	UnregisterSnapshot(snapshot);

	flush_proj_writer(w, rel, false);
	MemoryContextDelete(w->ctx);	/* w itself too */
}

/* Flush all projection writers hanging off a base write state. */
static void
flush_ws_projections(PgColumnarWriteState *ws)
{
	flush_ws_projections_ext(ws, false);
}

/* Whether any projection writer holds buffered rows. */
static bool
ws_has_projection_rows(PgColumnarWriteState *ws)
{
	ListCell   *lc;

	foreach(lc, ws->projWriters)
		if (((PgColumnarProjWriter *) lfirst(lc))->nrows > 0)
			return true;
	return false;
}

/* Drop every projection writer's kept rows (#1360). */
static void
reset_ws_projections(PgColumnarWriteState *ws)
{
	ListCell   *lc;

	foreach(lc, ws->projWriters)
	{
		PgColumnarProjWriter *w = (PgColumnarProjWriter *) lfirst(lc);

		MemoryContextReset(w->rowCtx);
		w->nrows = 0;
	}
}

static void
flush_ws_projections_ext(PgColumnarWriteState *ws, bool keep)
{
	ListCell   *lc;
	Relation	rel;
	bool		any = false;
	bool		pushedSnapshot = false;

	foreach(lc, ws->projWriters)
		if (((PgColumnarProjWriter *) lfirst(lc))->nrows > 0)
			any = true;
	if (!any)
		return;
	write_state_enter(ws);

	/*
	 * AN ACTIVE SNAPSHOT FOR THE CATALOG READS (#2092). The flush reads the
	 * options catalog and others with the active snapshot, or else with
	 * GetTransactionSnapshot(), which nobody has registered. A SELECT such as
	 * import_arrow() ends in portal cleanup, where no snapshot is active, and an
	 * assert build aborted on the first catalog tuple it examined. The base
	 * flush pushes one for the same reason; this path needs its own, because
	 * the base flush pops its snapshot before the projections are written.
	 */
	if (!ActiveSnapshotSet())
	{
		PushActiveSnapshot(GetTransactionSnapshot());
		pushedSnapshot = true;
	}

	rel = table_open(ws->relid, RowExclusiveLock);
	foreach(lc, ws->projWriters)
		flush_proj_writer((PgColumnarProjWriter *) lfirst(lc), rel, keep);
	table_close(rel, RowExclusiveLock);
	write_state_leave(ws);

	if (pushedSnapshot)
		PopActiveSnapshot();
}

/*
 * PgColumnarResetProjectionWritersForRelation
 *		Drop the cached projection-writer list for `relid` so the next write
 *		rebuilds it from the catalog.
 *
 * PgColumnarProjectionFanoutRow builds that list on first use and latches it,
 * including when it comes back EMPTY. That is correct while the projection set
 * cannot change under an open write state, and add_projection() is exactly the
 * operation that changes it: a write before it latches an empty list, the
 * back-fill then populates the new projection from the rows that already exist,
 * and every later write in the same transaction skips it silently (#875).
 *
 * Buffered projection rows are flushed before the list is dropped, or they would
 * be lost with the writers that hold them.
 */
void
PgColumnarResetProjectionWritersForRelation(Oid relid)
{
	ListCell   *lc;

restart:
	foreach(lc, PgColumnarWriteStates)
	{
		PgColumnarWriteState *writeState = (PgColumnarWriteState *) lfirst(lc);
		uint64		removals = PgColumnarWriteStateRemovals;

		if (writeState->relid != relid)
			continue;
		flush_ws_projections(writeState);
		writeState->projWriters = NIL;
		writeState->projInited = false;

		if (removals != PgColumnarWriteStateRemovals)
			goto restart;
	}
}

/*
 * PgColumnarFlushWriteStateForRelation
 *		Flush any pending partial stripe for a single relation. Used at scan
 *		start so data written earlier in this transaction is persisted.
 *
 *		A BUFFER AN ENCLOSING SUBTRANSACTION OWNS IS WRITTEN AND KEPT (#1360). A
 *		read inside a plpgsql EXCEPTION block must see the rows the enclosing
 *		statement has buffered so far, as heap's does, so they are written. But
 *		the catalog rows go under the block's subtransaction, and its rollback
 *		took them: an INSERT ... SELECT f(g) of 3000 rows, where f's block read
 *		the table and raised, kept one row. So the buffer is kept, with its
 *		reservation, until that subtransaction resolves (see flushedUnder). The
 *		enclosing statement cannot add a row meanwhile: it runs only in the
 *		owner, and the block is below it. Once written, a kept buffer is not
 *		written again for a deeper read: the rows are already visible there.
 */
void
PgColumnarFlushWriteStateForRelation(Oid relid)
{
	SubTransactionId current = GetCurrentSubTransactionId();
	ListCell   *lc;

restart:
	foreach(lc, PgColumnarWriteStates)
	{
		PgColumnarWriteState *writeState = (PgColumnarWriteState *) lfirst(lc);
		uint64		removals = PgColumnarWriteStateRemovals;
		bool		keep = (writeState->subid != current);

		if (writeState->relid != relid)
			continue;
		if (writeState->flushedUnder != InvalidSubTransactionId)
			continue;
		/* #2486: a read inside the buffer's own change; see write_state_enter */
		if (write_state_busy(writeState))
			continue;
		if (keep && writeState->stripeRowCount == 0 &&
			!ws_has_projection_rows(writeState))
			continue;
		if (writeState->stripeRowCount > 0)
			flush_row_group(writeState, keep);
		flush_ws_projections_ext(writeState, keep);
		if (keep)
		{
			writeState->flushedUnder = current;
			writeState->eagerFlush = true;
		}

		if (removals != PgColumnarWriteStateRemovals)
			goto restart;
	}
}

/*
 * PgColumnarWriteStateAfterAppend
 *		Called after a row and its projection fan-out are buffered. A buffer in
 *		eager mode (see eagerFlush) is written out once, under its owner, which is
 *		the current subtransaction whenever the owner appends; it then buffers as
 *		before until the next read below the owner.
 */
void
PgColumnarWriteStateAfterAppend(PgColumnarWriteState *writeState)
{
	if (!writeState->eagerFlush ||
		writeState->subid != GetCurrentSubTransactionId() ||
		writeState->flushedUnder != InvalidSubTransactionId)
		return;
	if (writeState->stripeRowCount > 0)
		pgcolumnar_flush_row_group(writeState);
	flush_ws_projections(writeState);
	writeState->eagerFlush = false;
}

/*
 * PgColumnarForgetWriteStateForRelation
 *		Drop the cached write state for a relation without flushing it. Used
 *		after the relation's storage is swapped (columnar.vacuum): the cached
 *		state holds the old storage id, so it must be discarded and a fresh one
 *		created for the new storage. The caller must have flushed first if any
 *		buffered rows still needed persisting.
 */
void
PgColumnarForgetWriteStateForRelation(Oid relid)
{
	ListCell   *lc;

	foreach(lc, PgColumnarWriteStates)
	{
		PgColumnarWriteState *writeState = (PgColumnarWriteState *) lfirst(lc);

		if (writeState->relid == relid)
		{
			PgColumnarWriteStates = foreach_delete_current(PgColumnarWriteStates, lc);
			write_state_removed(writeState);
		}
	}
}

/*
 * PgColumnarFlushAllPendingWrites
 *		Flush every pending write state. Called at transaction pre-commit.
 */
void
PgColumnarFlushAllPendingWrites(void)
{
	ListCell   *lc;

restart:
	foreach(lc, PgColumnarWriteStates)
	{
		PgColumnarWriteState *writeState = (PgColumnarWriteState *) lfirst(lc);
		uint64		removals = PgColumnarWriteStateRemovals;

		/* every subtransaction has resolved by now, and with it every kept buffer */
		Assert(writeState->flushedUnder == InvalidSubTransactionId);
		pgcolumnar_flush_row_group(writeState);
		flush_ws_projections(writeState);

		if (removals != PgColumnarWriteStateRemovals)
			goto restart;
	}
}

/*
 * PgColumnarFlushPendingWritesOfSubXact
 *		Flush only the write states the given subtransaction owns (#1341).
 *
 *		A flush writes catalog rows under the subtransaction that is CURRENT, not
 *		the one that buffered the rows. So flushing an enclosing statement's buffer
 *		while a child subtransaction is current -- a statement inside a plpgsql
 *		EXCEPTION block ends -- attributes the parent's rows to the child, and the
 *		block's rollback takes them away. Measured before this: an INSERT ... SELECT
 *		f(g) of 5000 rows, where f's EXCEPTION block wrote a columnar table and rolled
 *		back, kept one row. A parent's buffer waits for its own statement's end.
 */
void
PgColumnarFlushPendingWritesOfSubXact(SubTransactionId subid)
{
	ListCell   *lc;

restart:
	foreach(lc, PgColumnarWriteStates)
	{
		PgColumnarWriteState *writeState = (PgColumnarWriteState *) lfirst(lc);
		uint64		removals = PgColumnarWriteStateRemovals;

		if (writeState->subid != subid)
			continue;

		/*
		 * #2486: a statement a support function ran, ending inside this
		 * buffer's own change. The change's statement flushes it at its end.
		 */
		if (write_state_busy(writeState))
			continue;
		pgcolumnar_flush_row_group(writeState);
		flush_ws_projections(writeState);
		writeState->eagerFlush = false;

		if (removals != PgColumnarWriteStateRemovals)
			goto restart;
	}
}

/*
 * PgColumnarDiscardAllPendingWrites
 *		Forget all pending write states. The backing memory is freed with the
 *		transaction context, so we only clear our static references.
 */
void
PgColumnarDiscardAllPendingWrites(void)
{
	PgColumnarWriteStates = NIL;
	PgColumnarWriteContext = NULL;
}

/*
 * PgColumnarWriteStateDiscardSubXact
 *		Drop buffered (unflushed) writes made in an aborting subtransaction.
 *		Stripes already flushed by that subtransaction are made invisible by
 *		the subtransaction abort itself (their catalog rows), so only the
 *		in-memory buffers need discarding here (spec 9).
 */
void
PgColumnarWriteStateDiscardSubXact(SubTransactionId subid)
{
	ListCell   *lc;

	foreach(lc, PgColumnarWriteStates)
	{
		PgColumnarWriteState *writeState = (PgColumnarWriteState *) lfirst(lc);

		/*
		 * Its memory goes now, not at commit: a loop whose EXCEPTION blocks fail
		 * kept 2.4 MB for each one with a projection (#2699). A flush further
		 * up that walks the list starts again (PgColumnarWriteStateRemovals).
		 */
		if (writeState->subid == subid)
		{
			PgColumnarWriteStates = foreach_delete_current(PgColumnarWriteStates, lc);
			write_state_leave(writeState);	/* the abort unwound its change */
			write_state_removed(writeState);
			continue;
		}

		/*
		 * An enclosing statement's buffer this subtransaction wrote out (#1360):
		 * the abort takes the catalog rows, and the kept buffer, reservation and
		 * row numbers included, is written again under its owner.
		 */
		if (writeState->flushedUnder == subid)
			writeState->flushedUnder = InvalidSubTransactionId;

		/*
		 * A change begun in this subtransaction or a younger one was unwound
		 * by the abort (#2486). One begun in an older one is still running.
		 */
		if (write_state_busy(writeState) && writeState->busyUnder >= subid)
			write_state_leave(writeState);
	}
}

/*
 * PgColumnarWriteStatePromoteSubXact
 *		On subtransaction commit, reassign its buffered writes to the parent so
 *		they are flushed when the parent (eventually the top transaction)
 *		commits.
 */
void
PgColumnarWriteStatePromoteSubXact(SubTransactionId subid, SubTransactionId parent)
{
	ListCell   *lc;

	foreach(lc, PgColumnarWriteStates)
	{
		PgColumnarWriteState *writeState = (PgColumnarWriteState *) lfirst(lc);
		bool		mine = writeState->subid == subid;

		if (mine)
		{
			writeState->subid = parent;
			writeState->xid = InvalidTransactionId;
		}

		/*
		 * A kept buffer (#1360) whose catalog rows now belong to its owner is
		 * done with: drop it. Committed into a subtransaction still below the
		 * owner, it waits for that one instead, since that one can still abort.
		 */
		if (writeState->flushedUnder == subid)
		{
			if (parent == writeState->subid)
			{
				reset_stripe(writeState);
				reset_ws_projections(writeState);
				writeState->flushedUnder = InvalidSubTransactionId;
			}
			else
				writeState->flushedUnder = parent;
		}

		/*
		 * A block that wrote its rows out hands over an empty buffer. Kept, one
		 * stays for each EXCEPTION block of a loop, and every later row walks
		 * them all (#2690). A flush further up that walks the list starts again
		 * (PgColumnarWriteStateRemovals).
		 */
		if (mine && writeState->stripeRowCount == 0 && !writeState->haveReservation &&
			writeState->flushedUnder == InvalidSubTransactionId &&
			!write_state_busy(writeState) && !ws_has_projection_rows(writeState))
		{
			PgColumnarWriteStates = foreach_delete_current(PgColumnarWriteStates, lc);
			write_state_removed(writeState);
		}
	}
}
