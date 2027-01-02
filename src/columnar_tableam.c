/*-------------------------------------------------------------------------
 *
 * pgcolumnar_tableam.c
 *		Table access method handler for pgColumnar and extension glue:
 *		GUCs, the pre-commit flush hook, and drop-time metadata cleanup.
 *
 * Implements the TableAmRoutine callbacks: create, bulk insert, sequential
 * scan, delete and update via the delete vector, fetch by tid, size
 * estimation, non-transactional truncate, index fetch/build, lazy VACUUM, and
 * TABLESAMPLE through the sample callbacks (#2104).
 *
 *-------------------------------------------------------------------------
 */
#include "columnar.h"

#include "columnar_customscan.h"
#include "columnar_sink.h"
#include "columnar_delete_vector.h"
#include "columnar_cid_registry.h"
#include "columnar_row_mark.h"
#include "columnar_metadata.h"
#include "columnar_reader.h"
#include "columnar_storage.h"
#include "columnar_write_state.h"
#include "columnar_reloptions.h"
#include "access/multixact.h"
#include "access/genam.h"
#include "access/table.h"
#include "access/relation.h"
#include "access/relscan.h"
#include "access/xact.h"
#include "catalog/index.h"
#include "catalog/objectaccess.h"
#include "catalog/pg_class.h"
#include "catalog/storage.h"
#include "catalog/storage_xlog.h"
#include "commands/defrem.h"
#include "commands/extension.h"
#include "storage/predicate.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "commands/trigger.h"
#include "catalog/dependency.h"
#include "access/htup_details.h"
#include "access/brin_internal.h"
#include "nodes/tidbitmap.h"
#include "pgstat.h"
#include "access/tsmapi.h"
#include "utils/datum.h"
#include "utils/acl.h"
#include "commands/vacuum.h"
#include "executor/executor.h"
#include "executor/spi.h"
#include "executor/tuptable.h"
#include "miscadmin.h"
#include "nodes/pathnodes.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/plancat.h"
#include "port/atomics.h"
#include "storage/bufmgr.h"
#if PG_VERSION_NUM >= 170000
/* the read-stream ANALYZE rework landed in PG17, and so did this header */
#include "storage/read_stream.h"
#endif
#include "storage/lmgr.h"
#include "storage/latch.h"
#include "storage/smgr.h"
#include "storage/spin.h"
#include "utils/builtins.h"
#include "utils/tuplesort.h"
#include "catalog/pg_operator_d.h"
#include "catalog/pg_type_d.h"
#include "optimizer/planner.h"
#include "optimizer/planmain.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "parser/parsetree.h"
#include "utils/guc.h"
#include "catalog/indexing.h"
#include "catalog/namespace.h"
#include "catalog/pg_am.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_constraint.h"
#include "tcop/utility.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "columnar_objstore.h"
#include "columnar_iceberg.h"	/* the Iceberg JSON budget settings (#2434) */

PG_MODULE_MAGIC;

/* GUC-backed instance defaults (spec 8.3) */
int			pgcolumnar_stripe_row_limit = 150000;
int			pgcolumnar_chunk_group_row_limit = 10000;
int			pgcolumnar_fsst_verdict_reuse = 16;
int			pgcolumnar_encoding_sample_rows = 2048;

int			pgcolumnar_compression = COLUMNAR_COMPRESSION_ZSTD;
int			pgcolumnar_compression_level = 3;
int			pgcolumnar_fsst_min_gain_percent = 5;
int			pgcolumnar_qual_skipvec_min_payload_cols = 20;	/* #595 width gate */
bool		pgcolumnar_enable_qual_pushdown = true;
bool		pgcolumnar_enable_post_codec_encoding_choice = true;
bool		pgcolumnar_enable_late_materialization = true;
bool		pgcolumnar_enable_column_projection = true;
bool		pgcolumnar_enable_bloom_filter = true;
bool		pgcolumnar_objstore_buffered = true;	/* #393 */
bool		pgcolumnar_objstore_pin_reads = true;	/* #1866 */
int			pgcolumnar_objstore_part_size = 0;	/* #394 remote part size */
char	   *pgcolumnar_objstore_allowed_endpoints = NULL;	/* #393 allow-list */
bool		pgcolumnar_iceberg_rest_allow_local_metadata = false;	/* #2435 */
static char *pgcolumnar_objstore_debug_connect_to = NULL;	/* #2123 test hook */
int			pgcolumnar_objstore_s3_addressing = COLUMNAR_S3_ADDRESSING_PATH;	/* #621, #2091 */
bool		pgcolumnar_autovacuum = false;		/* #415 daemon master switch */
int			pgcolumnar_autovacuum_naptime = 60;
double		pgcolumnar_autovacuum_compact_threshold = 0.2;
double		pgcolumnar_autovacuum_recluster_threshold = 0.05;
bool		pgcolumnar_autovacuum_expire = false;
int			pgcolumnar_maintenance_hold_ms = 0;	/* dev/test fault injection */
int			pgcolumnar_rewrite_lock_timeout = 10000;	/* ms; 0 waits without limit (#2074) */
int			pgcolumnar_vm_set_hold_ms = 0;	/* dev/test: #2059 second-pass race */
int			pgcolumnar_flush_hold_ms = 0;	/* dev/test: #2266 flush catalog order */
int			pgcolumnar_merge_hold_ms = 0;	/* dev/test: #2254 merge between choosing and locking */
int			pgcolumnar_row_bytes_limit_test = 0;	/* dev/test: #2178 row size limit */
int			pgcolumnar_vm_set_release_hold_ms = 0;	/* dev/test: #2268 set-to-release window */
int			pgcolumnar_delete_flush_hold_ms = 0;	/* dev/test: #2268 flush lock-to-row window */
int			pgcolumnar_validate_hold_ms = 0;	/* dev/test: #2099 reference snapshot to first row group */

/* pgcolumnar.objstore_s3_addressing (#621, #2091) */
static const struct config_enum_entry pgcolumnar_count_hold_options[] = {
	{"none", PGCOLUMNAR_COUNT_HOLD_NONE, false},
	{"publish", PGCOLUMNAR_COUNT_HOLD_PUBLISH, false},
	{"pointer", PGCOLUMNAR_COUNT_HOLD_POINTER, false},
	{"locker", PGCOLUMNAR_COUNT_HOLD_LOCKER, false},
	{"pin", PGCOLUMNAR_COUNT_HOLD_PIN, false},
	{"test", PGCOLUMNAR_COUNT_HOLD_TEST, false},
	{"gate", PGCOLUMNAR_COUNT_HOLD_GATE, false},
	{"rewritten", PGCOLUMNAR_COUNT_HOLD_REWRITTEN, false},
	{"retake", PGCOLUMNAR_COUNT_HOLD_RETAKE, false},
	{"refused", PGCOLUMNAR_COUNT_HOLD_REFUSED, false},
	{"premark", PGCOLUMNAR_COUNT_HOLD_PREMARK, false},
	{"pretag", PGCOLUMNAR_COUNT_HOLD_PRETAG, false},
	{"capture", PGCOLUMNAR_COUNT_HOLD_CAPTURE, false},
	{"live", PGCOLUMNAR_COUNT_HOLD_LIVE, false},
	{"marks", PGCOLUMNAR_COUNT_HOLD_MARKS, false},
	{"markrow", PGCOLUMNAR_COUNT_HOLD_MARKROW, false},
	{"entry", PGCOLUMNAR_COUNT_HOLD_ENTRY, false},
	{"decode", PGCOLUMNAR_COUNT_HOLD_DECODE, false},
	{NULL, 0, false}
};

static const struct config_enum_entry pgcolumnar_s3_addressing_options[] = {
	{"path", COLUMNAR_S3_ADDRESSING_PATH, false},
	{"virtual", COLUMNAR_S3_ADDRESSING_VIRTUAL, false},
	{NULL, 0, false}
};

/* value set for columnar.compression (spec 5, 8.3) */
static const struct config_enum_entry pgcolumnar_compression_options[] = {
	{"none", COLUMNAR_COMPRESSION_NONE, false},
	{"pglz", COLUMNAR_COMPRESSION_PGLZ, false},
	{"lz4", COLUMNAR_COMPRESSION_LZ4, false},
	{"zstd", COLUMNAR_COMPRESSION_ZSTD, false},
	{NULL, 0, false}
};

/* forward declaration of the AM routine so hooks can compare against it */
static const TableAmRoutine pgcolumnar_am_methods;

/*
 * Relations whose columnar storage was replaced, recorded by
 * pgcolumnar_relation_set_new_filelocator and drained by
 * pgcolumnar_process_utility so their projections can be re-recorded (#876, #887).
 *
 * THE RECORDING IS WIDER THAN THE DRAIN, deliberately, and this is the invariant
 * to hold in mind: the callback records every replaced storage, while the drain
 * runs only for AlterTableStmt, TruncateStmt and RefreshMatViewStmt. So the list
 * can hold a relid nothing will drain -- pgcolumnar.vacuum() rewrites through the
 * same callback, and it is a function call, not a utility statement
 * (@jdatcmd, #892 review).
 *
 * Narrowing the recording to match the drain was considered and not done, because
 * nothing observable follows from the asymmetry and a change no test can redden is
 * worse than a stated invariant. Two reasons it is inert. A relid recorded outside
 * a utility statement is cleared by pgcolumnar_forget_rewritten() when the next
 * outermost one begins, before that statement records anything of its own. And a
 * relid recorded by a nested call -- a vacuum() run from a trigger inside an ALTER
 * -- is drained by the enclosing statement, where the repair finds the projection
 * already present and returns under AccessShareLock without doing work.
 *
 * Recorded rather than re-derived from the statement, because the statement does
 * not name everything it rewrites. TRUNCATE ... CASCADE reaches a table through a
 * foreign key: it is neither listed in TruncateStmt->relations nor an inheritance
 * descendant of anything listed, so a repair that walks the statement misses it
 * (@linuxhikerpm, #892 review). The callback, by contrast, fires on every relation
 * whose storage is actually replaced, which is the set we want by definition.
 *
 * Only relations that took the rewrite branch land here, so a transient relation
 * built by make_new_heap never does: at its creation there is no columnar fork and
 * the branch is not taken. That matters, because such a relation is dropped before
 * this list is drained.
 *
 * TopMemoryContext, because the callback runs inside the statement's context and
 * the list has to outlive it. Cleared when a utility statement starts, drained and
 * cleared when one finishes, and cleared at transaction end so an ERROR between
 * those two points cannot carry a relid into the next statement.
 */
static List *pgcolumnar_rewritten_relids = NIL;
static bool pgcolumnar_xact_cb_registered = false;

/*
 * How deep we are in nested pgcolumnar_process_utility calls.
 *
 * ProcessUtility is RE-ENTRANT. An AFTER TRUNCATE trigger whose function runs any
 * utility statement calls it again from inside the outer statement, after the
 * callback has already recorded the truncated relation. Measured with the callback
 * logging its own order:
 *
 *     entry: clearing, had 0          the outer TRUNCATE starts
 *     record: relid=16573             the cascaded child is recorded
 *     entry: clearing, had 1          the trigger's nested utility clears it
 *     drain: recorded=0               the outer drain has nothing left
 *
 * A directly named table survives that, because the statement's own relation list
 * supplies it as a second source. A table reached by FK CASCADE does not: the
 * recorded list is its only route, so the projection stays absent and
 * read_projection raises 42704. Reproduced with a trigger on the cascaded child.
 *
 * So the list is cleared only when the OUTERMOST utility statement begins, and a
 * drain removes the relids it repaired rather than emptying the list, because an
 * inner statement must not discard what an outer one is still holding.
 */
static int pgcolumnar_utility_depth = 0;

static void
pgcolumnar_forget_rewritten(void)
{
	if (pgcolumnar_rewritten_relids != NIL)
	{
		list_free(pgcolumnar_rewritten_relids);
		pgcolumnar_rewritten_relids = NIL;
	}
}

static void
pgcolumnar_rewritten_xact_callback(XactEvent event, void *arg)
{
	/* Any transaction end, committed or not: the list belongs to one statement. */
	pgcolumnar_forget_rewritten();
	pgcolumnar_utility_depth = 0;
	PgColumnarOptionsReset();
}

static void
pgcolumnar_record_rewritten(Oid relid)
{
	MemoryContext old;

	if (!pgcolumnar_xact_cb_registered)
	{
		RegisterXactCallback(pgcolumnar_rewritten_xact_callback, NULL);
		pgcolumnar_xact_cb_registered = true;
	}

	if (list_member_oid(pgcolumnar_rewritten_relids, relid))
		return;

	old = MemoryContextSwitchTo(TopMemoryContext);
	pgcolumnar_rewritten_relids = lappend_oid(pgcolumnar_rewritten_relids, relid);
	MemoryContextSwitchTo(old);
}

static object_access_hook_type prev_object_access_hook = NULL;
static ProcessUtility_hook_type prev_process_utility_hook = NULL;
static ExecutorStart_hook_type prev_executor_start_hook = NULL;
static ExecutorEnd_hook_type prev_executor_end_hook = NULL;
static ExecutorRun_hook_type prev_executor_run_hook = NULL;
static ExecutorFinish_hook_type prev_executor_finish_hook = NULL;

/*
 * How deep we are in the executor and in ProcessUtility, counted the way
 * pg_stat_statements counts its nesting level (#1907 second review). It is 0
 * outside every statement and while a top-level statement's ExecutorEnd runs
 * or its ProcessUtility returns, and above 0 inside any statement that one
 * runs, such as a query in a plpgsql function. The object-store module drops
 * its per-statement pins when it is 0 there; statement_timestamp() cannot
 * tell those apart, because PostgreSQL sets it once for all the statements of
 * one simple-query string. pgColumnar is in shared_preload_libraries, so the
 * count starts with the session and is never off by a frame entered earlier.
 */
static int pgcolumnar_exec_depth = 0;
#if PG_VERSION_NUM >= 190000
static build_simple_rel_hook_type prev_build_simple_rel_hook = NULL;
#else
static get_relation_info_hook_type prev_get_relation_info_hook = NULL;
#endif

/* our scan descriptor wraps the base scan and the reader state */
/*
 * ANALYZE sampling state (issue #154).
 *
 * The scan_analyze_next_block contract is block-oriented: core's block sampler
 * picks physical blocks, hands one to the AM at a time, and the AM offers the
 * rows on it. A columnar block holds encoded column bytes rather than rows, so
 * the rows "on" it have to be defined rather than read off it.
 *
 * Defining a block as a whole row group would be cluster sampling. A table sorted
 * or Z-ordered on a key holds a narrow slice of that key per group, so whole-group
 * sampling underestimates n_distinct and skews the MCV list -- and does so worst
 * on the tables pgcolumnar.vacuum_sorted and Z-ordering work hardest to produce.
 * Confidently wrong statistics are worse than none.
 *
 * Instead a block maps to the *slice* of its row group that the block's position
 * within that group represents: a group of R rows spanning K blocks is cut into K
 * equal row slices, and block j of the group offers slice j. That keeps the heap
 * analogue exact -- a sampled block offers its own rows and no others, so core's
 * liverows-per-block scaling stays honest -- while spreading the sample across the
 * whole of every group core touches, which is what defeats the clustering trap.
 * A row is offered by exactly one block, so no row can be sampled twice.
 */
typedef struct PgColumnarAnalyzeState
{
	List	   *rowGroups;		/* NativeRowGroupMetadata *, in row order */
	Snapshot	metaSnapshot;
	MemoryContext cx;

	/* the slice the current block maps to; sliceRows == 0 means "no rows here" */
	uint64		sliceFirstRow;
	uint64		sliceRows;
	uint64		sliceNext;		/* next offset within the slice */
	uint64		sliceGroup;		/* the row group the slice belongs to */

	Datum	   *values;
	bool	   *nulls;

	/*
	 * A forward reader over the group the current slice belongs to.
	 *
	 * The rows a slice offers are a contiguous run of row numbers, slices within
	 * a group are visited in ascending order, and groups likewise, so one
	 * forward scan per group serves every slice in it. Fetching each row by
	 * number instead -- which this did first -- re-reads the row group list from
	 * the catalog and re-locates the row on every call, and ANALYZE offers every
	 * row of every block core samples: 250,000 fetches on a 250,000-row table,
	 * which ran for over 200 seconds and did not improve when the statistics
	 * target was lowered, because the work is per row offered rather than per row
	 * kept.
	 */
	PgColumnarReadState *rs;		/* NULL until the first slice with rows */
	uint64		rsGroup;		/* group number rs is restricted to */
	bool		rsHavePending;	/* pendingRow/values hold an unconsumed row */
	uint64		pendingRow;
	Datum	   *pendingValues;
	bool	   *pendingNulls;
} PgColumnarAnalyzeState;

/*
 * TABLESAMPLE sampling state (#2104).
 *
 * Core's sample methods choose blocks and offsets: SYSTEM and tsm_system_rows
 * pick blocks through NextSampleBlock, and every method then asks NextSampleTuple
 * which offsets of the block to look at, BERNOULLI by a per-offset test. A
 * columnar block holds encoded column bytes rather than rows, so the rows "on" a
 * block are defined by the synthetic item pointer instead: row r has item pointer
 * (r / K, r % K + 1), K = COLUMNAR_VALID_ITEMPOINTER_OFFSETS, so block B holds
 * rows B*K .. B*K + K - 1 and offset o is row B*K + o - 1. A sampled row comes
 * back with the item pointer a sequential scan gives it.
 *
 * WHICH BLOCKS. Row numbers have gaps -- a retired row group, numbers given back
 * by a short transaction (#2180), the test hook that jumps to the end -- so block
 * numbers up to the highest row's block are mostly empty on some tables: one with
 * rows near both ends of the row numbers spans 4.29 billion blocks. Walking those
 * would never finish. So the method is shown only the blocks some row group's row
 * range reaches, numbered densely 0 .. nblocks - 1 in ascending order, and each
 * dense number is mapped back to its item-pointer block through a list of runs of
 * consecutive blocks. NextSampleBlock chooses among the dense numbers; the tuple
 * test is asked about the real block, as heap asks it about the page.
 *
 * WHICH ROWS. The rows of a block are read through the sequential reader,
 * restarted at the row group that holds them, under the scan's snapshot. So a
 * sample sees exactly the rows a sequential scan sees, deletes and this
 * transaction's own writes included, with no visibility rule of its own. The
 * reader goes forward, and blocks within a group are usually asked for in
 * ascending order, so it moves to another group, or back to the start of the
 * same one, only when the method asks for a block behind it. The visible rows of
 * the block are held by offset, so the method may ask for offsets in any order.
 */
typedef struct PgColumnarSampleGroup
{
	uint64		first;			/* the group holds rows first .. first + count - 1 */
	uint64		count;
	int			listIndex;		/* its position in the reader's group list */
} PgColumnarSampleGroup;

typedef struct PgColumnarSampleRun
{
	uint64		firstBlock;		/* item-pointer block the run starts at */
	uint64		nblocks;
	uint64		before;			/* dense blocks in the runs before this one */
} PgColumnarSampleRun;

typedef struct PgColumnarSampleState
{
	MemoryContext cx;
	MemoryContext blockCx;		/* the current block's rows; reset per block */
	MemoryContext pendingCx;	/* the held row; reset when another is held */
	TupleDesc	tupdesc;
	int			natts;
	PgColumnarReadState *rs;

	PgColumnarSampleGroup *groups;	/* by first row */
	int			ngroups;
	bool		overlapping;	/* two groups share row numbers: scan them all */
	PgColumnarSampleRun *runs;
	int			nruns;
	BlockNumber nblocks;		/* dense blocks the method may choose from */
	BlockNumber nextDense;		/* a sequential walk's next dense block */

	BlockNumber block;			/* the current block, as an item-pointer block */
	OffsetNumber maxOffset;		/* the last offset a group reaches in it */
	bool	   *present;		/* [offset - 1]: a visible row has that offset */
	Datum	   *values;			/* [(offset - 1) * natts + attnum - 1] */
	bool	   *nulls;

	/* where the reader is */
	int			rsGroup;		/* index into groups, or -1 before the first read */
	uint64		rsPassed;		/* every row of rsGroup below this was passed */
	bool		rsExhausted;	/* rsGroup has no rows left */
	bool		rsHavePending;	/* a row read past the last range, held */
	uint64		pendingRow;
	Datum	   *pendingValues;
	bool	   *pendingNulls;
	Datum	   *rowValues;		/* what the reader fills */
	bool	   *rowNulls;
} PgColumnarSampleState;

typedef struct PgColumnarScanDescData
{
	TableScanDescData rs_base;
	PgColumnarReadState *readState;

	/*
	 * The context the scan descriptor itself was allocated in. The read state
	 * is built on the first getnextslot, where the current context is usually a
	 * per-tuple one that is reset before the scan ends, so it is allocated here
	 * instead and outlives the row that triggered it.
	 */
	MemoryContext scanContext;
	PgColumnarAnalyzeState *analyzeState;
	PgColumnarSampleState *sampleState;	/* TABLESAMPLE, built on first block */

	/*
	 * A TID range scan: the inclusive row-number bounds scan_set_tidrange
	 * derived from the requested item pointers, and the row groups that
	 * intersect them. The reader is restricted to those groups when it is
	 * built, so a range over the tail of a table reads the tail only.
	 */
	bool		hasRowRange;
	uint64		minRow;
	uint64		maxRow;
	uint64	   *rangeGroups;
	int			numRangeGroups;

	/*
	 * A bitmap heap scan (#2108): the block of the bitmap being returned and
	 * how far into it the scan is. A block is 291 row numbers, the ones
	 * PgColumnarRowNumberToItemPointer gives that block. An exact block names
	 * some of them in bmOffsets; a lossy one stands for all of them, and the
	 * executor rechecks each. bmNext is the index into bmOffsets for an exact
	 * block and the next offset to try for a lossy one.
	 */
	bool		bmHaveBlock;
	int			bmCount;		/* candidate rows of the block */
	int			bmNext;			/* the next of them to return */
	uint64		bmStorageId;	/* 0 until the first block */
	PgColumnarGroupMarks bmMarks;	/* the last group's delete marks */
	uint64		bmRows[MaxHeapTuplesPerPage];
	bool		bmLive[MaxHeapTuplesPerPage];
#if PG_VERSION_NUM >= 180000
	bool		bmRecheck;
	bool		bmDone;			/* the iterator returned no more blocks */
#endif
} PgColumnarScanDescData;
typedef struct PgColumnarScanDescData *PgColumnarScanDesc;

PG_FUNCTION_INFO_V1(pgcolumnar_handler);

static void pgcolumnar_sample_free(PgColumnarScanDesc scan);

/* -------------------------------------------------------------------------
 * slot / scan callbacks
 * ------------------------------------------------------------------------- */

/*
 * Slot operations for a columnar relation (issue #154).
 *
 * These are TTSOpsVirtual with one callback replaced. A virtual slot's
 * copy_heap_tuple is heap_form_tuple over the slot's values, which leaves the
 * new tuple's t_self invalid and never looks at tts_tid -- the slot's item
 * pointer is simply dropped on the way out.
 *
 * That is fatal for ANALYZE rather than merely lossy. acquire_sample_rows
 * collects the sample with ExecCopySlotHeapTuple and then sorts it by item
 * pointer, and ItemPointerGetBlockNumber asserts the pointer is valid, so an
 * assert-enabled backend dies on the sort:
 *
 *     TRAP: failed Assert("ItemPointerIsValid(pointer)"), itemptr.h:105
 *
 * On a non-assert build the same invalid pointers are read as garbage and the
 * sample is sorted into an arbitrary order, which is the silent form of it: the
 * correlation statistic is then computed over rows in no particular order and
 * comes out as noise.
 *
 * Carrying tts_tid into t_self fixes both, and costs nothing on the scan path
 * because copy_heap_tuple is not on it -- a scan stores values into the slot and
 * the executor reads them from there.
 *
 * The slot is no longer "virtual" by TTS_IS_VIRTUAL, which is a pointer identity
 * test against TTSOpsVirtual. That is safe here: nothing in core requires it,
 * the paths that check it fall back to the general case, and the one that would
 * error -- tts_virtual_getsomeattrs -- is unreachable because
 * ExecStoreVirtualTuple sets tts_nvalid to the full attribute count, so
 * slot_getsomeattrs never calls it. The full suite is run on an assert-enabled
 * build to keep that reasoning honest.
 */
static TupleTableSlotOps PgColumnarSlotOps;

/*
 * A slot that can defer its decode (issue #157).
 *
 * An index fetch used to reconstruct every column of the row before returning,
 * because a virtual slot holds values and nothing else. On a wide table that is
 * ruinous: the decoded row group exceeds the fetch cache's size cap, the entry is
 * dropped after every fetch, and each row re-reads and re-decodes the whole
 * group. Measured at 41 columns, 2,000 index fetches reading one column took
 * about seventeen minutes.
 *
 * The executor never tells the access method which columns it will read, so there
 * is no projection to pass down. But it does ask, through slot_getsomeattrs, and
 * it asks for the smallest prefix it needs. So the slot carries the row's address
 * instead of its values, and decodes when asked.
 *
 * Only the index fetch defers. Everything else stores values eagerly with
 * ExecStoreVirtualTuple, which sets tts_nvalid to the full count, so getsomeattrs
 * is never reached for those and their behaviour is unchanged.
 */
typedef struct PgColumnarSlot
{
	/*
	 * VirtualTupleTableSlot, not TupleTableSlot, and it must come first. Every
	 * callback inherited from TTSOpsVirtual casts the slot to its own type and
	 * uses the `data` pointer that follows the base: tts_virtual_materialize
	 * writes it and tts_virtual_clear pfrees it. Deriving from TupleTableSlot
	 * puts our own first field exactly where `data` belongs, so materialising a
	 * slot would scribble on it and clearing one would free it.
	 */
	VirtualTupleTableSlot vslot;

	/* set when the slot holds a row's address rather than its values */
	bool		deferred;
	Relation	rel;
	Snapshot	snapshot;
	uint64		rowNumber;

	/*
	 * The row's xmin, set only by pgcolumnar_tuple_satisfies_snapshot when it
	 * answers "not visible", and read back by core through getsysattr (#2060).
	 * InvalidTransactionId otherwise.
	 */
	TransactionId xmin;

	/*
	 * The new version's xmax, set only by tuple_update when this transaction
	 * holds a lock on the old row (#2095, section 6a). Invalid otherwise, and
	 * then xmax reads 0.
	 */
	TransactionId xmax;

	/*
	 * #2057: the 0-based columns the index scan owning this slot can read, set
	 * once at executor start by pgcolumnar_narrow_index_scan. `narrowed` false
	 * means not known, and a fetch then decodes the whole prefix it is asked
	 * for. These describe the slot, not the row in it, so clearing the slot
	 * leaves them alone. `sparse` is per row: the last decode left out columns
	 * inside its prefix, so tts_nvalid alone no longer says the row is whole.
	 */
	bool		narrowed;
	Bitmapset  *wanted;
	bool		sparse;

	/*
	 * #2108: a bitmap scan settled this row's visibility for its whole block
	 * (PgColumnarRowsLive), in this storage, so the decode does not decide it
	 * again. 0 when the decode must, as for an index fetch.
	 */
	uint64		settledStorageId;

	/*
	 * #2727: the transaction that was still inserting the row when a dirty read
	 * found it. It can roll back before the decode, and the row is gone then.
	 * Invalid when the row had no open writer.
	 */
	TransactionId openWriter;

	/*
	 * #2648: the values a deferred decode made. The executor may ask for them
	 * in memory it frees while it still uses the row, as for the recheck of a
	 * lossy index, so they live here until the slot moves on. NULL until the
	 * first decode. This is the slot's own, so clearing the slot only empties it.
	 */
	MemoryContext valueCx;

	/*
	 * #2101: the scan that stored the row, so getsysattr can find its row
	 * group under the scan's own snapshot. Per row, like rel above; NULL when
	 * the row did not come from a scan, and then xmin is not answered.
	 */
	Relation	scanRel;
	Snapshot	scanSnapshot;

	/*
	 * #2101: every row group that snapshot sees, with the xmin its rows report,
	 * loaded on the first system-column read and kept for the rest of the scan.
	 * These describe the scan, not the row, so clearing the slot keeps them;
	 * the key says when they no longer apply.
	 */
	Relation	gxRel;
	uint64		gxStorageId;
	Snapshot	gxSnapshot;
	CommandId	gxCurcid;
	TransactionId gxSnapXmin;
	int			gxCount;
	int			gxLast;
	struct PgColumnarGroupXmin *gx;
} PgColumnarSlot;

/*
 * The fields above must sit past everything the inherited callbacks touch. If
 * VirtualTupleTableSlot ever grows, this fails to compile rather than silently
 * aliasing.
 */
StaticAssertDecl(offsetof(PgColumnarSlot, deferred) >= sizeof(VirtualTupleTableSlot),
				 "PgColumnarSlot fields must not overlap VirtualTupleTableSlot");

/*
 * pgcolumnar_slot_decode_upto
 *		Materialise attributes 0 .. natts-1 of a deferred slot.
 *
 *		slot_getsomeattrs asks for a prefix, the largest attribute number the
 *		caller needs, so a query reading column 2 of 41 decodes two columns,
 *		not forty-one.
 *
 *		A prefix is still too much for a late column: reading column 41 of 41
 *		decoded all 41 (#2057). When the slot knows every column its index scan
 *		can read (narrowed), only those are decoded within the prefix. The rest
 *		read as null, and that is safe only because nothing else reads this
 *		slot: pgcolumnar_narrow_index_scan says why. `all` decodes the whole
 *		prefix whatever the slot knows, for callers that take the row whole.
 */
static void
pgcolumnar_slot_decode_upto(TupleTableSlot *slot, int natts, bool all)
{
	PgColumnarSlot *cslot = (PgColumnarSlot *) slot;
	Bitmapset  *needed = NULL;
	MemoryContext scratch;
	MemoryContext oldContext;
	bool		narrow = cslot->narrowed && !all;
	int			ndecode = 0;
	int			i;

	Assert(cslot->deferred);

	/*
	 * Build the needed-column set in a private context, not the caller's. This
	 * runs from a slot materialization during tuplesort_puttupleslot, whose
	 * current context on PG17 is a bump context that forbids pfree (#720); a
	 * Bitmapset built and freed there would trip "pfree is not supported by the
	 * bump memory allocator". Only the transient set lives here, and deleting
	 * the context frees it without a pfree upstream. The decoded values go to
	 * the slot's own context, which outlives the caller's (#2648).
	 */
	scratch = AllocSetContextCreate(CurrentMemoryContext, "columnar decode-upto",
									ALLOCSET_SMALL_SIZES);
	oldContext = MemoryContextSwitchTo(scratch);
	for (i = 0; i < natts; i++)
	{
		if (narrow && !bms_is_member(i, cslot->wanted))
			continue;
		needed = bms_add_member(needed, i);
		ndecode++;
	}
	if (cslot->valueCx == NULL)
		cslot->valueCx = AllocSetContextCreate(slot->tts_mcxt,
											   "columnar slot values",
											   ALLOCSET_SMALL_SIZES);
	MemoryContextSwitchTo(cslot->valueCx);

	/*
	 * The deterministic measure of #2057: how many columns this fetch decodes
	 * out of the prefix it was asked for. One line per decode, so it is
	 * guarded, and costs one test when DEBUG2 is not wanted.
	 */
	if (message_level_is_interesting(DEBUG2))
		elog(DEBUG2, "pgcolumnar: deferred fetch decodes %d of %d columns",
			 ndecode, natts);

	if (cslot->snapshot == SnapshotAny)
		PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_DECODE);	/* a test pauses here */

	/*
	 * Visibility was settled when the slot was filled, so this cannot fail for a
	 * row that was live then, with one exception. A dirty read also finds a row
	 * whose writer is still open, and that writer can roll back before this
	 * (#2727). The row is gone then, and its columns read as NULL. That is the
	 * right answer for core's exclusion check: its recheck takes NULL as "no
	 * conflict", and without a recheck it waits for the writer and starts again.
	 *
	 * The decode can still miss a row held only in an unflushed write buffer,
	 * which is where the buffered reader comes in; that path reconstructs the
	 * whole row, which is correct if not lazy, and it is bounded by what one
	 * transaction has buffered. A row that is in neither place must not leave
	 * the slot unfilled and marked as filled: a caller would use null pointers.
	 */
	if (TransactionIdIsValid(cslot->openWriter))
	{
		if (!PgColumnarReadOpenRowCols(cslot->rel, cslot->openWriter,
									   cslot->rowNumber, slot->tts_values,
									   slot->tts_isnull, needed))
			for (i = 0; i < slot->tts_tupleDescriptor->natts; i++)
			{
				slot->tts_values[i] = (Datum) 0;
				slot->tts_isnull[i] = true;
			}
	}
	else if (!(cslot->settledStorageId != 0 ?
			   PgColumnarDecodeLiveRowCols(cslot->rel, cslot->snapshot,
										   cslot->settledStorageId, cslot->rowNumber,
										   slot->tts_values, slot->tts_isnull, needed) :
			   PgColumnarReadRowByNumberCols(cslot->rel, cslot->snapshot,
											 cslot->rowNumber, slot->tts_values,
											 slot->tts_isnull, needed)) &&
			 !PgColumnarBufferedRowByNumber(cslot->rel, cslot->rowNumber,
											cslot->snapshot,
											slot->tts_values, slot->tts_isnull))
		elog(ERROR, "row " UINT64_FORMAT " of relation \"%s\" is gone before its columns were read",
			 cslot->rowNumber, RelationGetRelationName(cslot->rel));

	MemoryContextSwitchTo(oldContext);
	MemoryContextDelete(scratch);

	/*
	 * Attributes past the prefix hold nothing meaningful yet. tts_nvalid is what
	 * tells the executor how far it may read, so leaving them is correct, but a
	 * later call asking for more has to decode again from the start rather than
	 * assume the earlier ones are still there -- which they are, so it does not.
	 */
	slot->tts_nvalid = natts;
	cslot->sparse = (ndecode < natts);
}

static void
pgcolumnar_slot_getsomeattrs(TupleTableSlot *slot, int natts)
{
	PgColumnarSlot *cslot = (PgColumnarSlot *) slot;

	if (!cslot->deferred)
	{
		/*
		 * A slot filled eagerly has tts_nvalid at the full count already, so
		 * nothing should reach here. Erroring matches the virtual slot this
		 * otherwise behaves as, rather than silently returning junk.
		 */
		elog(ERROR, "getsomeattrs on a columnar slot that was filled eagerly");
	}

	pgcolumnar_slot_decode_upto(slot, natts, false);
}

/*
 * Anything that wants the row whole -- materialising, copying, forming a tuple
 * -- has to finish the decode first.
 */
static void
pgcolumnar_slot_force_full(TupleTableSlot *slot)
{
	PgColumnarSlot *cslot;

	/*
	 * Callers hand us slots that are not ours. copyslot in particular takes a
	 * source of any type -- the executor copies an ordinary virtual slot into a
	 * columnar one on every INSERT -- and casting that to PgColumnarSlot reads
	 * past the end of it, so the deferred flag is whatever happened to be in
	 * the next word and the relation pointer behind it is garbage. That is a
	 * segfault on the plainest INSERT there is, which is how it was found.
	 */
	if (slot->tts_ops != &PgColumnarSlotOps)
		return;

	cslot = (PgColumnarSlot *) slot;
	/* a row decoded for its index scan's columns only is not whole (#2057) */
	if (cslot->deferred &&
		(cslot->sparse || slot->tts_nvalid < slot->tts_tupleDescriptor->natts))
		pgcolumnar_slot_decode_upto(slot, slot->tts_tupleDescriptor->natts, true);
}

/*
 * The added fields have to start out cleared: a slot that is never used for a
 * deferred fetch still has them read, and MakeTupleTableSlot does not know they
 * are there.
 */
static void
pgcolumnar_slot_init(TupleTableSlot *slot)
{
	PgColumnarSlot *cslot = (PgColumnarSlot *) slot;

	TTSOpsVirtual.init(slot);
	cslot->deferred = false;
	cslot->rel = NULL;
	cslot->snapshot = NULL;
	cslot->rowNumber = 0;
	cslot->xmin = InvalidTransactionId;
	cslot->xmax = InvalidTransactionId;
	cslot->narrowed = false;
	cslot->wanted = NULL;
	cslot->sparse = false;
	cslot->settledStorageId = 0;
	cslot->openWriter = InvalidTransactionId;
	cslot->valueCx = NULL;
	cslot->scanRel = NULL;
	cslot->scanSnapshot = NULL;
	cslot->gxRel = NULL;
	cslot->gxStorageId = 0;
	cslot->gxSnapshot = NULL;
	cslot->gxCurcid = InvalidCommandId;
	cslot->gxSnapXmin = InvalidTransactionId;
	cslot->gxCount = 0;
	cslot->gxLast = 0;
	cslot->gx = NULL;
}

static void
pgcolumnar_slot_clear(TupleTableSlot *slot)
{
	PgColumnarSlot *cslot = (PgColumnarSlot *) slot;

	Assert(slot->tts_ops == &PgColumnarSlotOps);
	cslot->deferred = false;
	cslot->rel = NULL;
	cslot->snapshot = NULL;
	cslot->rowNumber = 0;
	cslot->xmin = InvalidTransactionId;
	cslot->xmax = InvalidTransactionId;
	cslot->sparse = false;		/* narrowed and wanted describe the slot: kept */
	cslot->settledStorageId = 0;
	cslot->openWriter = InvalidTransactionId;
	cslot->scanRel = NULL;		/* the gx cache describes the scan: kept */
	cslot->scanSnapshot = NULL;
	TTSOpsVirtual.clear(slot);
	if (cslot->valueCx != NULL)
		MemoryContextReset(cslot->valueCx);
}

/* the values' context hangs off a context that may outlive the slot (#2648) */
static void
pgcolumnar_slot_release(TupleTableSlot *slot)
{
	PgColumnarSlot *cslot = (PgColumnarSlot *) slot;

	if (cslot->valueCx != NULL)
		MemoryContextDelete(cslot->valueCx);
	cslot->valueCx = NULL;
	TTSOpsVirtual.release(slot);
}

/*
 * PgColumnarSlotNoteScan
 *		Record the scan that stored the row in slot (#2101), after the store.
 *		A slot of another kind is left alone.
 */
void
PgColumnarSlotNoteScan(TupleTableSlot *slot, Relation rel, Snapshot snapshot)
{
	PgColumnarSlot *cslot = (PgColumnarSlot *) slot;

	if (slot->tts_ops != &PgColumnarSlotOps)
		return;
	cslot->scanRel = rel;
	cslot->scanSnapshot = snapshot;
}

/*
 * The row a write just stored in slot is this (sub)transaction's own (#2101,
 * OffgridwithJD's B1): INSERT and UPDATE ... RETURNING xmin read it straight
 * from this slot, before any scan. Heap answers GetCurrentTransactionId()
 * there, and the buffered row is flushed into a group stamped with that same
 * id, which system_columns checks against the row's later xmin. COPY's
 * multi_insert has no RETURNING, so no read reaches its slots.
 */
static void
pgcolumnar_slot_note_write(TupleTableSlot *slot)
{
	if (slot->tts_ops == &PgColumnarSlotOps)
		((PgColumnarSlot *) slot)->xmin = GetCurrentTransactionId();
}

/*
 * A row a fetch reconstructed from this transaction's write buffer has no row
 * group yet, so a lookup among groups cannot find it (OffgridwithJD, review of
 * #2354: an AFTER ROW trigger reading its own row through an Index Scan). Its
 * xmin is the buffer owner's id, which the flush will stamp on its group;
 * invalid when unknown, and then the read fails as it did.
 */
static void
pgcolumnar_slot_note_buffered(TupleTableSlot *slot, Relation rel, uint64 rowNumber)
{
	if (slot->tts_ops == &PgColumnarSlotOps)
		((PgColumnarSlot *) slot)->xmin = PgColumnarBufferedRowXmin(rel, rowNumber);
}

/*
 * The xmin of the row in a slot a scan filled (#2101), into *xmin; false when
 * it cannot be known, and then the caller fails as a virtual slot does rather
 * than guess. The row's group is found among the groups the scan's snapshot
 * sees, loaded once per scan. A sequential or custom scan flushes this
 * transaction's write buffer before it reads, so a row it returns is in a
 * flushed group. A fetch by row number (an index, bitmap or row-version fetch)
 * can return a row still in the buffer: it sets the slot's xmin itself, with
 * pgcolumnar_slot_note_buffered. A row in no group is refused, never given
 * the current transaction id untested.
 */
/* the index of the group of g[0..n) (sorted by firstRow) holding rowNumber, or -1 */
static int
group_xmin_find(const PgColumnarGroupXmin *g, int n, uint64 rowNumber)
{
	int			lo = 0;
	int			hi = n - 1;

	while (lo <= hi)
	{
		int			mid = lo + (hi - lo) / 2;

		if (rowNumber < g[mid].firstRow)
			hi = mid - 1;
		else if (rowNumber - g[mid].firstRow >= g[mid].rowCount)
			lo = mid + 1;
		else
			return mid;
	}
	return -1;
}

static bool
pgcolumnar_slot_row_xmin(PgColumnarSlot *cslot, TransactionId *xmin)
{
	TupleTableSlot *slot = (TupleTableSlot *) cslot;
	Relation	rel = cslot->scanRel;
	Snapshot	snap = cslot->scanSnapshot;
	uint64		storageId;
	uint64		rowNumber;
	int			lo;

	if (rel == NULL || !ItemPointerIsValid(&slot->tts_tid))
		return false;
	rowNumber = PgColumnarItemPointerToRowNumber(&slot->tts_tid);
	/*
	 * The storage id is read from the metapage, a buffer read: once per scan,
	 * not per row. A relation open for the scan keeps its storage, because
	 * anything that gives it new storage (TRUNCATE, a rewrite) takes a lock
	 * the scan's lock conflicts with.
	 */
	storageId = (rel == cslot->gxRel && cslot->gx != NULL)
		? cslot->gxStorageId : PgColumnarStorageId(rel);
	/*
	 * The key holds the snapshot, its curcid and its xmin too. No SQL reaches a
	 * slot with a second snapshot today, because an executor's es_snapshot is
	 * fixed (OffgridwithJD, review of #2354: mutant MC survives), but a stale
	 * array would answer wrongly and silently, so the key costs three compares
	 * per row to rule that out. For a snapshot that is not MVCC the key holds
	 * that snapshot, while the loader reads under the active snapshot.
	 */
	if (cslot->gx == NULL || cslot->gxRel != rel || cslot->gxStorageId != storageId ||
		cslot->gxSnapshot != snap ||
		(snap != NULL && (cslot->gxCurcid != snap->curcid ||
						  cslot->gxSnapXmin != snap->xmin)))
	{
		if (cslot->gx != NULL)
			pfree(cslot->gx);
		cslot->gx = NULL;
		cslot->gxCount = PgColumnarRowGroupXmins(storageId, snap, false,
												 slot->tts_mcxt, &cslot->gx);
		cslot->gxRel = rel;
		cslot->gxStorageId = storageId;
		cslot->gxSnapshot = snap;
		cslot->gxCurcid = snap != NULL ? snap->curcid : InvalidCommandId;
		cslot->gxSnapXmin = snap != NULL ? snap->xmin : InvalidTransactionId;
		cslot->gxLast = 0;
	}
	/* a scan reads groups in order: try the last one first */
	lo = cslot->gxLast;
	if (lo < cslot->gxCount && rowNumber >= cslot->gx[lo].firstRow &&
		rowNumber - cslot->gx[lo].firstRow < cslot->gx[lo].rowCount)
	{
		*xmin = cslot->gx[lo].xmin;
		return true;
	}
	lo = group_xmin_find(cslot->gx, cslot->gxCount, rowNumber);
	if (lo >= 0)
	{
		cslot->gxLast = lo;
		*xmin = cslot->gx[lo].xmin;
		return true;
	}

	/*
	 * Not among the groups the scan's snapshot sees: a group this transaction
	 * flushed under the current command, after the snapshot was taken, as when
	 * an AFTER ROW trigger's first read flushes its own statement's row
	 * (OffgridwithJD's B2). Look once more among this transaction's own groups
	 * only. Rare, so not cached.
	 */
	{
		PgColumnarGroupXmin *own;
		int			n = PgColumnarRowGroupXmins(storageId, snap, true,
												CurrentMemoryContext, &own);
		int			k = group_xmin_find(own, n, rowNumber);
		bool		found = k >= 0;

		if (found)
			*xmin = own[k].xmin;
		pfree(own);
		return found;
	}
}

/*
 * The xmin of the row in slot, into *xmin: the one a write, a buffered fetch
 * or pgcolumnar_tuple_satisfies_snapshot noted first, else the row's group's.
 * False when neither is known.
 */
static bool
pgcolumnar_slot_xmin(PgColumnarSlot *cslot, TransactionId *xmin)
{
	if (TransactionIdIsValid(cslot->xmin))
	{
		*xmin = cslot->xmin;
		return true;
	}
	return pgcolumnar_slot_row_xmin(cslot, xmin);
}

/*
 * The system columns of a columnar row (#2101). Columnar keeps no
 * transaction id per row, but no transaction appends to another's row group,
 * so the group's xmin is the xmin of every row in it: pgcolumnar_slot_row_xmin.
 * xmax, cmin and cmax are 0: no row version is ever locked or replaced in
 * place, and no command id is kept. They are answered only for a row with a
 * columnar address.
 *
 * An xmin that pgcolumnar_tuple_satisfies_snapshot found comes first (#2060):
 * core's ExecCheckTupleVisible reads it straight after that callback answers
 * "not visible", to decide whether the row is this transaction's own.
 * Anything else fails as the virtual slot does.
 */
static Datum
pgcolumnar_slot_getsysattr(TupleTableSlot *slot, int attnum, bool *isnull)
{
	PgColumnarSlot *cslot = (PgColumnarSlot *) slot;
	TransactionId xmin;

	if (attnum == MinTransactionIdAttributeNumber)
	{
		if (pgcolumnar_slot_xmin(cslot, &xmin))
		{
			*isnull = false;
			return TransactionIdGetDatum(xmin);
		}
	}
	else if ((attnum == MaxTransactionIdAttributeNumber ||
			  attnum == MinCommandIdAttributeNumber ||
			  attnum == MaxCommandIdAttributeNumber) &&
			 (cslot->scanRel != NULL || TransactionIdIsValid(cslot->xmin)) &&
			 ItemPointerIsValid(&slot->tts_tid))
	{
		*isnull = false;
		return attnum == MaxTransactionIdAttributeNumber
			? TransactionIdGetDatum(cslot->xmax)
			: CommandIdGetDatum(0);
	}

	return TTSOpsVirtual.getsysattr(slot, attnum, isnull);
}

#if PG_VERSION_NUM >= 170000
/*
 * Whether this transaction, or one of its subtransactions, inserted the row in
 * slot (#2450). From 17, RI_FKey_fk_upd_check_required asks this of the old row
 * of every UPDATE of a table with a foreign key: a row of this transaction's
 * own is checked even when its key is unchanged, because the UPDATE makes the
 * INSERT's own check skip it. 15 and 16 read xmin through getsysattr instead,
 * so the answer comes from the same xmin, tested as heap's slot tests its raw
 * xmin.
 *
 * In practice the answer is always the row group's xmin (#2451 review). The
 * only caller's old row comes from GetTupleForTrigger, which fetches it into
 * the trigger's old-row slot with pgcolumnar_tuple_fetch_row_version, and that
 * clears the slot first. The fetch notes an xmin only for a row it takes from
 * the write buffer, but pgcolumnar_tuple_update has already flushed a buffered
 * old row (pgcolumnar_flush_if_buffered), so the fetch finds it in a group.
 * The noted xmin is still read first, so that this answer and getsysattr's
 * come from one place. The fetch also notes its scan, and the old row was
 * flushed either before the statement's snapshot or by this transaction, so
 * pgcolumnar_slot_row_xmin finds its group. The virtual slot's error below is
 * therefore a guard, not a tested behaviour: no SQL is known to reach it, and
 * it never answers for a row it cannot place.
 */
static bool
pgcolumnar_slot_is_current_xact_tuple(TupleTableSlot *slot)
{
	TransactionId xmin;

	Assert(!TTS_EMPTY(slot));
	if (pgcolumnar_slot_xmin((PgColumnarSlot *) slot, &xmin))
		return TransactionIdIsCurrentTransactionId(xmin);
	return TTSOpsVirtual.is_current_xact_tuple(slot);
}
#endif

static void
pgcolumnar_slot_materialize(TupleTableSlot *slot)
{
	pgcolumnar_slot_force_full(slot);
	TTSOpsVirtual.materialize(slot);
}

/*
 * The virtual slot's copyslot leaves tts_tid alone. Heap's keeps it, since a
 * heap copy carries t_self. The apply worker's sequential search copies the
 * matching row into its own slot and then locks &outslot->tts_tid
 * (RelationFindReplTupleSeq), so the copy must carry the row number (#2095).
 */
static void
pgcolumnar_slot_copyslot(TupleTableSlot *dstslot, TupleTableSlot *srcslot)
{
	pgcolumnar_slot_force_full(srcslot);
	TTSOpsVirtual.copyslot(dstslot, srcslot);
	dstslot->tts_tid = srcslot->tts_tid;
}

static MinimalTuple
pgcolumnar_slot_copy_minimal_tuple(COLUMNAR_COPY_MINIMAL_TUPLE_ARGS)
{
	pgcolumnar_slot_force_full(slot);
	return TTSOpsVirtual.copy_minimal_tuple
		COLUMNAR_COPY_MINIMAL_TUPLE_FWD(slot);
}

/*
 * PgColumnarSlotStoreDeferred
 *		Point the slot at a row without decoding it. The caller has already
 *		established that the row is visible.
 */
static void
PgColumnarSlotStoreDeferred(TupleTableSlot *slot, Relation rel,
						  Snapshot snapshot, uint64 rowNumber)
{
	PgColumnarSlot *cslot = (PgColumnarSlot *) slot;

	ExecClearTuple(slot);
	cslot->deferred = true;
	cslot->rel = rel;
	cslot->snapshot = snapshot;
	cslot->rowNumber = rowNumber;
	cslot->settledStorageId = 0;
	cslot->openWriter = InvalidTransactionId;

	slot->tts_flags &= ~TTS_FLAG_EMPTY;
	slot->tts_nvalid = 0;
}

static HeapTuple
pgcolumnar_slot_copy_heap_tuple(TupleTableSlot *slot)
{
	HeapTuple	tuple;

	Assert(!TTS_EMPTY(slot));

	pgcolumnar_slot_force_full(slot);

	tuple = heap_form_tuple(slot->tts_tupleDescriptor,
							slot->tts_values, slot->tts_isnull);
	tuple->t_self = slot->tts_tid;
	tuple->t_tableOid = slot->tts_tableOid;

	return tuple;
}

static const TupleTableSlotOps *
pgcolumnar_slot_callbacks(Relation relation)
{
	return &PgColumnarSlotOps;
}

/* the columnar slot's operations, for a scan node that makes its own (#2101) */
const TupleTableSlotOps *
PgColumnarSlotCallbacks(void)
{
	return &PgColumnarSlotOps;
}

static TableScanDesc
pgcolumnar_scan_begin(Relation rel, Snapshot snapshot, int nkeys,
					ScanKey key, ParallelTableScanDesc pscan, uint32 flags)
{
	PgColumnarScanDesc scan;

	RelationIncrementReferenceCount(rel);

	/*
	 * Persist any data and delete marks written earlier in this transaction so
	 * they reach the catalog before this scan reads it. The reader consults the
	 * catalog with a command-id-advanced snapshot (PgColumnarCatalogSnapshot), so
	 * these become visible to this same scan: same-transaction read-your-writes
	 * (spec 9).
	 */
	PgColumnarFlushWriteStateForRelation(RelationGetRelid(rel));
	/* a bitmap scan fetches row by row, and that reads the buffered marks (#2760) */
	if (!(flags & SO_TYPE_BITMAPSCAN))
		PgColumnarFlushDeleteVectorForRelation(rel);

	scan = (PgColumnarScanDesc) palloc0(sizeof(PgColumnarScanDescData));
	scan->rs_base.rs_rd = rel;
	scan->rs_base.rs_snapshot = snapshot;
	scan->rs_base.rs_nkeys = nkeys;
	scan->rs_base.rs_flags = flags;
	scan->rs_base.rs_parallel = pscan;

	/*
	 * The read state is built on the first getnextslot, not here, because the
	 * shape to decode against arrives with the slot and is not always the
	 * relation's current one.
	 *
	 * ALTER TABLE ... ALTER COLUMN TYPE is where they differ (#178). Phase 2 of
	 * ATRewriteTable has already updated pg_attribute when phase 3 scans the old
	 * relation, so RelationGetDescr(rel) describes the new types while the bytes
	 * on disk are still the old ones. Core hands the scan a slot built from
	 * tab->oldDesc for exactly that reason; decoding against the relation
	 * instead read 4-byte values as 8-byte ones and worse.
	 *
	 * For every other scan the slot's descriptor is the relation's, so this
	 * costs a branch and changes nothing.
	 *
	 * Phase 2 projects all columns for a plain sequential scan (there is no
	 * per-scan projection channel in the table AM without the custom scan of
	 * a later phase), so we pass a NULL projection set. Any ScanKeys the
	 * executor supplies are forwarded for chunk-group skipping.
	 */
	scan->rs_base.rs_key = key;
	scan->readState = NULL;
	scan->scanContext = CurrentMemoryContext;

	return (TableScanDesc) scan;
}

/*
 * pgcolumnar_scan_read_state
 *		The scan's reader, built on first use against the descriptor the caller
 *		is asking for.
 *
 * Deferring it is what lets a rewrite decode against tab->oldDesc (#178). It
 * also means no caller may assume scan->readState is already set: the parallel
 * index build reads it straight off the scan without ever going through
 * getnextslot, and dereferenced NULL the first time this was written that way.
 * Everything that wants the reader comes through here.
 *
 * The read state is allocated in the context the scan descriptor itself lives
 * in. The current context on first use is usually a per-tuple one that is reset
 * before the scan ends, and PgColumnarEndRead then frees an already-freed pointer.
 */
static PgColumnarReadState *
pgcolumnar_scan_read_state(PgColumnarScanDesc scan, TupleDesc tupdesc)
{
	if (scan->readState == NULL)
	{
		MemoryContext oldContext = MemoryContextSwitchTo(scan->scanContext);

		scan->readState =
			PgColumnarBeginReadWithStorage(scan->rs_base.rs_rd,
										 scan->rs_base.rs_snapshot,
										 PgColumnarStorageId(scan->rs_base.rs_rd),
										 tupdesc,
										 scan->rs_base.rs_parallel, NULL,
										 scan->rs_base.rs_nkeys,
										 scan->rs_base.rs_key);
		if (scan->hasRowRange)
			PgColumnarReadRestrictToGroups(scan->readState, scan->rangeGroups,
										 scan->numRangeGroups);
		MemoryContextSwitchTo(oldContext);
	}

	return scan->readState;
}

static void
pgcolumnar_scan_end(TableScanDesc sscan)
{
	PgColumnarScanDesc scan = (PgColumnarScanDesc) sscan;

	if (scan->readState != NULL)
		PgColumnarEndRead(scan->readState);

	if (scan->bmMarks.cx != NULL)
		MemoryContextDelete(scan->bmMarks.cx);

	if (scan->analyzeState != NULL)
	{
		if (scan->analyzeState->rs != NULL)
			PgColumnarEndRead(scan->analyzeState->rs);
		MemoryContextDelete(scan->analyzeState->cx);
	}
	pgcolumnar_sample_free(scan);

	/* release a snapshot restored+registered for a parallel worker */
	if (scan->rs_base.rs_flags & SO_TEMP_SNAPSHOT)
		UnregisterSnapshot(scan->rs_base.rs_snapshot);

	RelationDecrementReferenceCount(scan->rs_base.rs_rd);
	pfree(scan);
}

static void
pgcolumnar_scan_rescan(TableScanDesc sscan, ScanKey key, bool set_params,
					 bool allow_strat, bool allow_sync, bool allow_pagemode)
{
	PgColumnarScanDesc scan = (PgColumnarScanDesc) sscan;

	if (scan->readState != NULL)
		PgColumnarRescanRead(scan->readState);

	/*
	 * A Sample Scan rescans through here (table_rescan_set_params), after the
	 * method's BeginSampleScan has run again, possibly with a new seed. The next
	 * block starts the sample over.
	 */
	pgcolumnar_sample_free(scan);

	/* a bitmap rescan starts again from a new bitmap (#2108) */
	scan->bmHaveBlock = false;
	scan->bmMarks.valid = false;
	scan->bmMarks.gapStorageId = 0;
#if PG_VERSION_NUM >= 180000
	scan->bmDone = false;
#endif
}

static bool
pgcolumnar_scan_getnextslot(TableScanDesc sscan, ScanDirection direction,
						  TupleTableSlot *slot)
{
	PgColumnarScanDesc scan = (PgColumnarScanDesc) sscan;
	uint64		rowNumber;

	ExecClearTuple(slot);

	/*
	 * Honour the direction, or refuse it. This used to ignore the argument
	 * entirely and advance forward whatever was asked, so a scrollable cursor
	 * that reached the AM rather than the custom scan answered FETCH BACKWARD
	 * with more forward rows -- 6 7 8 where the heap gave 4 3 2 -- and FETCH
	 * LAST with nothing at all.
	 *
	 * NoMovement is a real request for no row and is answered as such.
	 *
	 * Backward is refused rather than emulated. The reader walks row groups and
	 * decodes vectors forwards, so scanning the other way is a feature rather
	 * than a correction, and inventing an answer is the one thing that must not
	 * happen here. Refusing is visible, and at shipped defaults the custom scan
	 * serves these cursors, so the refusal is reached only when that path has
	 * been turned off.
	 */
	if (unlikely(direction != ForwardScanDirection))
	{
		if (direction == NoMovementScanDirection)
			return false;

		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar tables do not support backward scans"),
				 errdetail("A scrollable cursor over relation \"%s\" asked for a "
						   "backward fetch, which native storage cannot serve.",
						   RelationGetRelationName(scan->rs_base.rs_rd)),
				 errhint("Leave pgcolumnar.enable_custom_scan on, or add an "
						 "ORDER BY so the cursor is materialized.")));
	}

	if (!PgColumnarReadNextRow(pgcolumnar_scan_read_state(scan,
													 slot->tts_tupleDescriptor),
							 slot->tts_values, slot->tts_isnull, &rowNumber))
		return false;

	ExecStoreVirtualTuple(slot);
	PgColumnarRowNumberToItemPointer(rowNumber, &slot->tts_tid);
	slot->tts_tableOid = RelationGetRelid(scan->rs_base.rs_rd);
	PgColumnarSlotNoteScan(slot, scan->rs_base.rs_rd, scan->rs_base.rs_snapshot);

	return true;
}

/*
 * pgcolumnar_scan_set_tidrange
 *		Bound the scan to the item pointers [mintid, maxtid], inclusive.
 *
 * Item pointers here are synthetic row addresses (columnar.h), so the bounds
 * become row numbers and the row groups that hold any of them are found from
 * the row-group catalog at the scan's snapshot. Rows outside the range in a
 * boundary group are filtered by getnextslot_tidrange.
 *
 * Called before the first getnextslot_tidrange and again after each rescan,
 * so a reader built for an earlier range is ended here; the next row builds a
 * fresh one restricted to the new groups.
 */
static void
pgcolumnar_scan_set_tidrange(TableScanDesc sscan, ItemPointer mintid,
							 ItemPointer maxtid)
{
	PgColumnarScanDesc scan = (PgColumnarScanDesc) sscan;
	uint64		lo;
	uint64		hi;
	List	   *groups;
	ListCell   *lc;
	MemoryContext oldContext;

	if (scan->readState != NULL)
	{
		PgColumnarEndRead(scan->readState);
		scan->readState = NULL;
	}

	/*
	 * A bound may name an offset no row uses: 0, or anything past the
	 * COLUMNAR_VALID_ITEMPOINTER_OFFSETS a block holds -- the executor turns
	 * "ctid < '(B,0)'" into an upper bound of (B-1, 65535). Rows of block B
	 * are B*K + (offset - 1) for offset 1..K, so a lower bound below offset 1
	 * means the block's first row and one past K the next block's first row;
	 * an upper bound past K means the block's last row and one below offset 1
	 * the row before the block, which is no row at all for block 0.
	 */
	{
		uint64		k = COLUMNAR_VALID_ITEMPOINTER_OFFSETS;
		uint64		blk = ItemPointerGetBlockNumberNoCheck(mintid);
		uint64		off = ItemPointerGetOffsetNumberNoCheck(mintid);

		if (off < FirstOffsetNumber)
			lo = blk * k;
		else if (off > k)
			lo = (blk + 1) * k;
		else
			lo = blk * k + (off - FirstOffsetNumber);

		blk = ItemPointerGetBlockNumberNoCheck(maxtid);
		off = ItemPointerGetOffsetNumberNoCheck(maxtid);
		if (off > k)
			hi = blk * k + (k - 1);
		else if (off >= FirstOffsetNumber)
			hi = blk * k + (off - FirstOffsetNumber);
		else if (blk > 0)
			hi = blk * k - 1;
		else
		{
			/* below row 0, which no row uses: an empty range */
			lo = 1;
			hi = 0;
		}
	}

	scan->hasRowRange = true;
	scan->minRow = lo;
	scan->maxRow = hi;

	oldContext = MemoryContextSwitchTo(scan->scanContext);
	if (scan->rangeGroups != NULL)
		pfree(scan->rangeGroups);
	scan->numRangeGroups = 0;
	groups = (lo <= hi) ?
		PgColumnarReadRowGroupList(PgColumnarStorageIdForSnapshot(sscan->rs_rd,
																   sscan->rs_snapshot),
								   sscan->rs_snapshot) : NIL;
	scan->rangeGroups = (uint64 *) palloc(sizeof(uint64) *
										  Max(list_length(groups), 1));
	foreach(lc, groups)
	{
		NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);

		if (rg->rowCount == 0 ||
			rg->firstRowNumber > hi ||
			rg->firstRowNumber + rg->rowCount - 1 < lo)
			continue;
		scan->rangeGroups[scan->numRangeGroups++] = rg->groupNumber;
	}
	list_free_deep(groups);
	MemoryContextSwitchTo(oldContext);
}

/*
 * pgcolumnar_scan_getnextslot_tidrange
 *		The next row whose item pointer is inside the range set above.
 *
 * The reader visits only the groups that intersect the range; rows of those
 * groups outside it are skipped. A row past the upper bound does not end the
 * scan: group order is not row-number order once compaction has moved rows
 * into later groups, so stopping there could drop rows that are in range.
 */
static bool
pgcolumnar_scan_getnextslot_tidrange(TableScanDesc sscan,
									 ScanDirection direction,
									 TupleTableSlot *slot)
{
	PgColumnarScanDesc scan = (PgColumnarScanDesc) sscan;

	Assert(scan->hasRowRange);
	if (scan->minRow > scan->maxRow || scan->numRangeGroups == 0)
	{
		ExecClearTuple(slot);
		return false;
	}

	while (pgcolumnar_scan_getnextslot(sscan, direction, slot))
	{
		uint64		row = PgColumnarItemPointerToRowNumber(&slot->tts_tid);

		if (row >= scan->minRow && row <= scan->maxRow)
			return true;
	}
	return false;
}

/*
 * Cursors over a TID range scan (#1306 review).
 *
 * PostgreSQL counts a TID range scan as able to scan backward
 * (ExecSupportsBackwardScan), so it puts no Material above one under a cursor
 * that may scroll, and a backward fetch reaches the access method, which reads
 * forward only and refuses (pgcolumnar_scan_getnextslot). That covers a SCROLL
 * cursor, and a plain DECLARE too: the portal makes a cursor scrollable when
 * its plan claims backward support. So when a cursor's plan holds a TID range
 * scan of a columnar table, a Material goes on top, as standard_planner does
 * for a SCROLL cursor over a plan that cannot run backward.
 */
static planner_hook_type pgcolumnar_prev_planner_hook = NULL;

static bool
pgcolumnar_plan_has_columnar_tidrange(Plan *plan, List *rtable, int *maxid)
{
	bool		found = false;
	ListCell   *lc;

	if (plan == NULL)
		return false;
	*maxid = Max(*maxid, plan->plan_node_id);
	if (IsA(plan, TidRangeScan))
	{
		RangeTblEntry *rte = rt_fetch(((Scan *) plan)->scanrelid, rtable);

		if (rte->rtekind == RTE_RELATION && PgColumnarIsColumnarRelation(rte->relid))
			found = true;
	}
	found |= pgcolumnar_plan_has_columnar_tidrange(plan->lefttree, rtable, maxid);
	found |= pgcolumnar_plan_has_columnar_tidrange(plan->righttree, rtable, maxid);
	switch (nodeTag(plan))
	{
		case T_Append:
			foreach(lc, ((Append *) plan)->appendplans)
				found |= pgcolumnar_plan_has_columnar_tidrange(lfirst(lc), rtable, maxid);
			break;
		case T_MergeAppend:
			foreach(lc, ((MergeAppend *) plan)->mergeplans)
				found |= pgcolumnar_plan_has_columnar_tidrange(lfirst(lc), rtable, maxid);
			break;
		case T_SubqueryScan:
			found |= pgcolumnar_plan_has_columnar_tidrange(((SubqueryScan *) plan)->subplan,
														 rtable, maxid);
			break;
		case T_CustomScan:
			foreach(lc, ((CustomScan *) plan)->custom_plans)
				found |= pgcolumnar_plan_has_columnar_tidrange(lfirst(lc), rtable, maxid);
			break;
		default:
			break;
	}
	return found;
}

/* PostgreSQL 19 passes the planner hook an ExplainState as well */
#if PG_VERSION_NUM >= 190000
#define PGC_PLANNER_PARAMS	Query *parse, const char *query_string, int cursorOptions, \
							ParamListInfo boundParams, ExplainState *es
#define PGC_PLANNER_ARGS	parse, query_string, cursorOptions, boundParams, es
#else
#define PGC_PLANNER_PARAMS	Query *parse, const char *query_string, int cursorOptions, \
							ParamListInfo boundParams
#define PGC_PLANNER_ARGS	parse, query_string, cursorOptions, boundParams
#endif

#ifdef USE_ASSERT_CHECKING
/* Every plan_node_id in a plan tree, and whether any repeats. */
static void
pgcolumnar_plan_ids(Plan *plan, Bitmapset **seen, bool *dup)
{
	ListCell   *lc;

	if (plan == NULL)
		return;
	if (bms_is_member(plan->plan_node_id, *seen))
		*dup = true;
	*seen = bms_add_member(*seen, plan->plan_node_id);
	pgcolumnar_plan_ids(plan->lefttree, seen, dup);
	pgcolumnar_plan_ids(plan->righttree, seen, dup);
	switch (nodeTag(plan))
	{
		case T_Append:
			foreach(lc, ((Append *) plan)->appendplans)
				pgcolumnar_plan_ids(lfirst(lc), seen, dup);
			break;
		case T_MergeAppend:
			foreach(lc, ((MergeAppend *) plan)->mergeplans)
				pgcolumnar_plan_ids(lfirst(lc), seen, dup);
			break;
		case T_SubqueryScan:
			pgcolumnar_plan_ids(((SubqueryScan *) plan)->subplan, seen, dup);
			break;
		case T_CustomScan:
			foreach(lc, ((CustomScan *) plan)->custom_plans)
				pgcolumnar_plan_ids(lfirst(lc), seen, dup);
			break;
		default:
			break;
	}
}
#endif

/*
 * The rewrite turnstile, before a DELETE, UPDATE or MERGE runs (#2185).
 *
 * A statement that may delete from a columnar table waits here, while it is
 * planned, for a rewrite of that table that holds the turnstile, for at most
 * deadlock_timeout in all. Planning comes before the statement takes the
 * snapshot it scans with, so a writer that waited reads the groups the rewrite
 * wrote, not the ones it retired (see PgColumnarRewriteTurnstileBeforeWrite).
 * An INSERT retires nothing and does not wait.
 */
static void
pgcolumnar_turnstile_before_write(PlannedStmt *stmt)
{
	TimestampTz deadline = 0;
#if PG_VERSION_NUM >= 190000
	int			rti = -1;
#else
	ListCell   *lc;
#endif

	if (stmt->commandType == CMD_INSERT)
		return;
	/*
	 * At REPEATABLE READ and SERIALIZABLE the transaction's snapshot already
	 * exists, so a writer held until the rewrite commits would read the groups
	 * it retired and fail with 40001; it goes on as on main instead (review of
	 * #2253 at 3de3537e; see PgColumnarRewriteTurnstileBeforeWrite).
	 */
	if (IsolationUsesXactSnapshot())
		return;
	/* PostgreSQL 19 keeps the result relations as a Bitmapset of RT indexes */
#if PG_VERSION_NUM >= 190000
	while ((rti = bms_next_member(stmt->resultRelationRelids, rti)) >= 0)
	{
		RangeTblEntry *rte = rt_fetch(rti, stmt->rtable);
#else
	foreach(lc, stmt->resultRelations)
	{
		RangeTblEntry *rte = rt_fetch(lfirst_int(lc), stmt->rtable);
#endif
		Relation	rel;
		uint64		storageId;

		if (rte->rtekind != RTE_RELATION || !PgColumnarIsColumnarRelation(rte->relid))
			continue;
		/* the parser locked every result relation */
		rel = relation_open(rte->relid, NoLock);
		storageId = PgColumnarStorageId(rel);
		relation_close(rel, NoLock);
		if (deadline == 0)
			deadline = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), DeadlockTimeout);
		PgColumnarRewriteTurnstileBeforeWrite(storageId, deadline);
	}
}

static PlannedStmt *
pgcolumnar_planner(PGC_PLANNER_PARAMS)
{
	PlannedStmt *stmt;
	int			maxid = 0;

	stmt = pgcolumnar_prev_planner_hook
		? pgcolumnar_prev_planner_hook(PGC_PLANNER_ARGS)
		: standard_planner(PGC_PLANNER_ARGS);

	pgcolumnar_turnstile_before_write(stmt);

	/*
	 * A cursor that may scroll: SCROLL, or a DECLARE (CURSOR_OPT_FAST_PLAN)
	 * that did not say NO SCROLL. Nothing else fetches backward.
	 */
	if ((cursorOptions & CURSOR_OPT_NO_SCROLL) ||
		!(cursorOptions & (CURSOR_OPT_SCROLL | CURSOR_OPT_FAST_PLAN)) ||
		stmt->planTree == NULL || IsA(stmt->planTree, Material))
		return stmt;
	if (pgcolumnar_plan_has_columnar_tidrange(stmt->planTree, stmt->rtable, &maxid))
	{
		Plan	   *sub = stmt->planTree;
		Plan	   *mat = materialize_finished_plan(sub);
		List	   *tlist = NIL;
		ListCell   *lc;

		/*
		 * The plan is already finished, so the Material's target list is built
		 * as set_plan_references would build it: one OUTER_VAR per column of
		 * the plan below. It gets a node id of its own.
		 */
		foreach(lc, sub->targetlist)
		{
			TargetEntry *tle = (TargetEntry *) lfirst(lc);
			Var		   *v = makeVar(OUTER_VAR, tle->resno, exprType((Node *) tle->expr),
									exprTypmod((Node *) tle->expr),
									exprCollation((Node *) tle->expr), 0);

			tlist = lappend(tlist, makeTargetEntry((Expr *) v, tle->resno,
												   tle->resname, tle->resjunk));
		}
		mat->targetlist = tlist;

		/*
		 * A node id of its own, above every id in the final plan:
		 * set_plan_references numbers the main tree and then the subplans from
		 * one counter, so the main tree's largest id is not the largest (#1306
		 * review). The walker above stops at the main tree, so the subplans'
		 * ids are folded in here.
		 */
		foreach(lc, stmt->subplans)
		{
			int			subid = 0;

			(void) pgcolumnar_plan_has_columnar_tidrange((Plan *) lfirst(lc),
														 stmt->rtable, &subid);
			maxid = Max(maxid, subid);
		}
		mat->plan_node_id = maxid + 1;
		stmt->planTree = mat;
#ifdef USE_ASSERT_CHECKING
		{
			/* plannodes.h: plan_node_id is unique across the final plan tree */
			Bitmapset  *seen = NULL;
			bool		dup = false;

			pgcolumnar_plan_ids(stmt->planTree, &seen, &dup);
			foreach(lc, stmt->subplans)
				pgcolumnar_plan_ids((Plan *) lfirst(lc), &seen, &dup);
			if (dup)
				elog(ERROR, "pgcolumnar: duplicate plan_node_id after adding a Material above a cursor's plan");
		}
#endif
	}
	return stmt;
}

/* -------------------------------------------------------------------------
 * parallel scan: shared group claim via phs_nallocated (see pgcolumnar_reader.c)
 * ------------------------------------------------------------------------- */

static Size
pgcolumnar_parallelscan_estimate(Relation rel)
{
	return sizeof(ParallelBlockTableScanDescData);
}

static Size
pgcolumnar_parallelscan_initialize(Relation rel, ParallelTableScanDesc pscan)
{
	ParallelBlockTableScanDesc bpscan = (ParallelBlockTableScanDesc) pscan;

	memset(bpscan, 0, sizeof(ParallelBlockTableScanDescData));
	COLUMNAR_PARALLELSCAN_SET_REL(bpscan, rel);
	bpscan->phs_nblocks = 0;
	SpinLockInit(&bpscan->phs_mutex);
	bpscan->phs_startblock = InvalidBlockNumber;
	pg_atomic_init_u64(&bpscan->phs_nallocated, 0);

	return sizeof(ParallelBlockTableScanDescData);
}

static void
pgcolumnar_parallelscan_reinitialize(Relation rel, ParallelTableScanDesc pscan)
{
	ParallelBlockTableScanDesc bpscan = (ParallelBlockTableScanDesc) pscan;

	pg_atomic_write_u64(&bpscan->phs_nallocated, 0);
}

/* -------------------------------------------------------------------------
 * insert callbacks
 * ------------------------------------------------------------------------- */

/*
 * pgcolumnar_serializable_conflict_in
 *		Report a write to a columnar table to SSI (#2498).
 *
 * A serializable scan of a columnar table takes a predicate lock on the whole
 * relation (PgColumnarBeginReadWithStorage, and since #2733 bitmap scans and
 * metadata aggregates), as heap's sequential scan does. The index and row-version
 * fetches lock the row (pgcolumnar_serializable_lock_row, #2724). Each write checks
 * both here, as heap_insert, heap_delete and heap_update do with their own checks. Without
 * this the only protection was heap SSI on columnar's catalog. That missed a
 * write skew of two DELETEs in one row group: the second delete updates the
 * first one's newer delete_vector row in place, which the first reader never read.
 * A no-op outside SERIALIZABLE.
 *
 * A delete or update names its row: tid, and so the row's synthetic block. A
 * fetch-free index-only read never reaches the index fetch, so it takes no
 * lock there. Core locks the page of each TID it returns instead
 * (PredicateLockPage in nodeIndexonlyscan.c), and only a check that names the
 * page sees that lock, as heap_delete's does. An insert names no row, as in
 * heap_insert.
 *
 * A delete's marks reach the catalog later than this, so the flush checks again
 * once they are written (#2733, delete_vector_flush_buffer). That check alone
 * would do for a delete. This one fails before the row is marked, as heap's does.
 */
static inline void
pgcolumnar_serializable_conflict_in(Relation rel, ItemPointer tid)
{
	CheckForSerializableConflictIn(rel, tid,
								   tid ? ItemPointerGetBlockNumber(tid) : InvalidBlockNumber);
}

static void
pgcolumnar_tuple_insert(Relation rel, TupleTableSlot *slot, CommandId cid,
					  COLUMNAR_TABLE_OPTIONS options,
					  struct BulkInsertStateData *bistate)
{
	PgColumnarWriteState *writeState = PgColumnarGetWriteState(rel);
	uint64		rowNumber;

	pgcolumnar_serializable_conflict_in(rel, NULL);	/* #2498 */
	slot_getallattrs(slot);

	/*
	 * Serialize concurrent inserters of the same unique key (issue #5) before
	 * the executor runs its btree uniqueness check on this row, so the check
	 * runs only after any conflicting transaction has committed and flushed.
	 */
	PgColumnarLockUniqueKeys(rel, slot, false);

	/*
	 * Assign this (sub)transaction's id before the row is buffered, as
	 * heap_insert does (#2101): the buffer records its owner's id at each append,
	 * and an index fetch of the still-buffered row answers it as the row's xmin.
	 * Assigned after, the first row a savepoint or a COPY wrote had none.
	 */
	(void) GetCurrentTransactionId();
	rowNumber = PgColumnarWriteRowCid(writeState, rel, slot->tts_values,
									slot->tts_isnull, cid);

	/* fan the row out to every additional projection of this table (gap 26) */
	PgColumnarProjectionFanoutRow(rel, writeState, rowNumber, slot->tts_values,
								slot->tts_isnull);
	PgColumnarWriteStateAfterAppend(writeState);	/* #1403 review */

	/* the insert half of a partition move completes the delete's memo (#2446) */
	PgColumnarUpdateMemoMoveInsert(rel, rowNumber, cid);

	/*
	 * A new row makes its block not all-visible; clear any VM bit so an
	 * index-only scan never skips the fetch for a block that just changed
	 * (gap 28). A no-op unless a prior vacuum had marked the block visible.
	 */
	PgColumnarVMClearForRow(rel, rowNumber);

	/*
	 * Publish the row's synthetic item pointer (spec 6) so the executor can
	 * insert correct (index value, TID) entries into any indexes on this
	 * relation and enforce unique constraints (spec 9).
	 */
	PgColumnarRowNumberToItemPointer(rowNumber, &slot->tts_tid);
	slot->tts_tableOid = RelationGetRelid(rel);
	pgcolumnar_slot_note_write(slot);
}

static void
pgcolumnar_multi_insert(Relation rel, TupleTableSlot **slots, int nslots,
					  CommandId cid, COLUMNAR_TABLE_OPTIONS options,
					  struct BulkInsertStateData *bistate)
{
	PgColumnarWriteState *writeState = PgColumnarGetWriteState(rel);
	int			i;

	pgcolumnar_serializable_conflict_in(rel, NULL);	/* #2498 */
	(void) GetCurrentTransactionId();	/* as heap_multi_insert does: see tuple_insert */
	for (i = 0; i < nslots; i++)
	{
		uint64		rowNumber;

		slot_getallattrs(slots[i]);
		PgColumnarLockUniqueKeys(rel, slots[i], false);	/* issue #5 */
		rowNumber = PgColumnarWriteRowCid(writeState, rel, slots[i]->tts_values,
										slots[i]->tts_isnull, cid);
		PgColumnarProjectionFanoutRow(rel, writeState, rowNumber,
									slots[i]->tts_values, slots[i]->tts_isnull);
		PgColumnarWriteStateAfterAppend(writeState);	/* #1403 review */
		PgColumnarVMClearForRow(rel, rowNumber);	/* gap 28: block changed */
		PgColumnarRowNumberToItemPointer(rowNumber, &slots[i]->tts_tid);
		slots[i]->tts_tableOid = RelationGetRelid(rel);
	}
}

static void
pgcolumnar_finish_bulk_insert(Relation rel, COLUMNAR_TABLE_OPTIONS options)
{
	/*
	 * End of a bulk-load path (COPY, CREATE TABLE AS, ALTER TABLE rewrite).
	 * Flush now, under this operation's subtransaction, so the buffer never
	 * spans a later statement or savepoint boundary (spec 9).
	 */
	PgColumnarFlushWriteStateForRelation(RelationGetRelid(rel));
	PgColumnarFlushDeleteVectorForRelation(rel);
}

/* -------------------------------------------------------------------------
 * DDL callbacks
 * ------------------------------------------------------------------------- */

/*
 * pgcolumnar_delete_storage_tree
 *		Drop catalog rows for one storage id and any projections hanging off it.
 *		Options and projection declarations are keyed by relation OID and are
 *		left to the caller: they still apply after a rewrite, and they must go
 *		on DROP.
 */
static void
pgcolumnar_delete_storage_tree(uint64 storageId)
{
	List	   *projs = PgColumnarListProjections(storageId);
	ListCell   *lc;

	foreach(lc, projs)
	{
		PgColumnarProjection *p = (PgColumnarProjection *) lfirst(lc);

		if (p->projStorageId != storageId)
			PgColumnarDeleteMetadata(p->projStorageId);
		PgColumnarDeleteProjectionRow(storageId, p->projectionId);
	}

	PgColumnarDeleteMetadata(storageId);
}

static void pgcolumnar_forget_unlogged_storage(Oid relid, uint64 keep);
/*
 * Set while pgcolumnar's own rewrites replace a table's storage (#2318).
 *
 * relation_set_new_filelocator below is reached with the old storage attached
 * by two kinds of caller. TRUNCATE empties the table, so the table's load
 * fingerprints (pgcolumnar.parallel_copy dedup) must go: they say a file's rows
 * are there, and a dedup load would skip a file whose rows the TRUNCATE removed.
 * pgcolumnar.vacuum, vacuum_sorted and cluster rewrite every live row into the
 * new storage, so the fingerprints are still true and must stay. Core's other
 * rewrites (ALTER TYPE, VACUUM FULL, CLUSTER) write a transient relation and
 * never take that branch.
 */
static bool pgcolumnar_new_storage_keeps_rows = false;

/*
 * PgColumnarSetNewStorageKeepingRows (#2318)
 *		RelationSetNewRelfilenumber for a rewrite that copies every live row into
 *		the new storage, so the table's load fingerprints stay. Reset on error
 *		too, or a later TRUNCATE in this session would keep them.
 */
void
PgColumnarSetNewStorageKeepingRows(Relation rel)
{
	pgcolumnar_new_storage_keeps_rows = true;
	PG_TRY();
	{
		RelationSetNewRelfilenumber(rel, rel->rd_rel->relpersistence);
	}
	PG_FINALLY();
	{
		pgcolumnar_new_storage_keeps_rows = false;
	}
	PG_END_TRY();
}

static void
pgcolumnar_relation_set_new_filelocator(Relation rel,
									  const RelFileLocator *newrlocator,
									  char persistence,
									  TransactionId *freezeXid,
									  MultiXactId *minmulti)
{
	SMgrRelation srel;
	SMgrRelation oldsrel;
	uint64		storageId;

	*freezeXid = InvalidTransactionId;
	*minmulti = InvalidMultiXactId;

	/*
	 * CREATE TABLE calls this with no existing main fork. TRUNCATE and other
	 * rewrites call it while the old fork is still attached, so the metapage
	 * still names the storage id whose catalog rows would otherwise remain
	 * after the new file is installed. DROP only deletes the current id, so
	 * a TRUNCATE-then-DROP left every previous storage behind.
	 */
	oldsrel = RelationGetSmgr(rel);
	if (smgrexists(oldsrel, MAIN_FORKNUM) &&
		smgrnblocks(oldsrel, MAIN_FORKNUM) >= COLUMNAR_INITIALIZED_NBLOCKS)
	{
		/*
		 * Remember that this relation was rewritten, before the storage tree that
		 * proves it goes away. pgcolumnar_process_utility drains the list.
		 */
		PgColumnarMetapage meta;

		pgcolumnar_record_rewritten(RelationGetRelid(rel));

		PgColumnarReadMetapage(rel, &meta);
		pgcolumnar_delete_storage_tree(meta.storageId);

		/*
		 * A TRUNCATE of an unlogged table that crash recovery reset, before
		 * anything wrote to it again (#2105): the metapage names storage 0,
		 * and the storage the table had before the crash is reachable only
		 * through pgcolumnar.storage.relation_oid.
		 */
		if (meta.unloggedReset)
			pgcolumnar_forget_unlogged_storage(RelationGetRelid(rel), meta.storageId);

		/*
		 * And drop the cached write state, which still names the storage id
		 * whose rows were just deleted. Without this, a transaction that
		 * writes, truncates and writes again COMMITS into storage nothing
		 * reads: the second insert reuses the stale state, flushes into the
		 * retired storage id, and the relation then reads the new one and
		 * finds it empty.
		 *
		 * Before the delete above existed, the retired storage's catalog rows
		 * survived and the stale flush collided with them on the primary key,
		 * so the transaction ERRORed and rolled back. That collision was the
		 * only thing making this safe, and deleting the rows removed it. A
		 * loud failure became silent loss of committed data, which is why this
		 * call belongs in the same branch rather than anywhere else.
		 *
		 * Forget rather than flush: the rows this state buffers are exactly the
		 * rows the rewrite is discarding.
		 */
		PgColumnarForgetWriteStateForRelation(RelationGetRelid(rel));

		/*
		 * A TRUNCATE leaves no rows, so no file is loaded any more (#2318). A
		 * pgcolumnar rewrite copies them all and keeps the fingerprints.
		 */
		if (!pgcolumnar_new_storage_keeps_rows)
			PgColumnarForgetLoadFingerprints(RelationGetRelid(rel));
	}

	srel = PgColumnarRelationCreateStorage(*newrlocator, persistence);
	storageId = PgColumnarNextStorageId();
	PgColumnarWriteNewMetapage(newrlocator, srel, persistence, storageId);

	/*
	 * An unlogged relation needs an init fork, which crash recovery copies over
	 * the main fork (#2105). heapam_relation_set_new_filelocator creates an
	 * empty one; ours holds a metapage naming no storage id, so a reset table
	 * reads empty although its old catalog rows survive. log_smgrcreate and the
	 * metapage's log_newpage are what let recovery rebuild the fork itself.
	 */
	if (persistence == RELPERSISTENCE_UNLOGGED)
	{
		smgrcreate(srel, INIT_FORKNUM, false);
		log_smgrcreate(newrlocator, INIT_FORKNUM);
		PgColumnarWriteInitForkMetapage(srel);
	}
}

/*
 * pgcolumnar_forget_unlogged_storage (#2105)
 *		Delete every storage pgcolumnar.storage records for relid except keep,
 *		with its projections' storage and projection rows, and the files a
 *		deduplicating parallel_copy recorded as loaded into it.
 *
 * For an unlogged table that crash recovery reset. Its main fork now names
 * storage 0, so the storage it had before the crash, and the storage of every
 * earlier crash, can be found only by relation_oid. Nothing reads those rows
 * once the metapage stops naming them, so this is about not keeping a dead
 * table's worth of catalog rows per crash, with one exception that is about
 * correctness: a load fingerprint would make a dedup load skip a file whose
 * rows the crash took.
 *
 * relation_oid names the base relation for its projections' storage too, and
 * a rewrite through a transient relation repoints it at the user's relation
 * when the statement ends (PgColumnarRetargetStorageRelation), so every row
 * found here is this relation's.
 */
static void
pgcolumnar_forget_unlogged_storage(Oid relid, uint64 keep)
{
	ListCell   *lc;

	foreach(lc, PgColumnarStorageIdsOfRelation(relid))
	{
		uint64		id = *(uint64 *) lfirst(lc);

		if (id != keep)
			pgcolumnar_delete_storage_tree(id);
	}
	PgColumnarDeleteLoadFingerprints(relid);
	CommandCounterIncrement();
}

/*
 * PgColumnarPrepareUnloggedWrite (#2105)
 *		Before the first write to an unlogged table that crash recovery reset,
 *		move it to a fresh storage id. Returns true when this call did that.
 *
 * Crash recovery copies the init fork over the main fork, so the metapage then
 * names storage 0 with unloggedReset set (PgColumnarWriteInitForkMetapage).
 * Readers need nothing: storage 0 has no catalog rows, so the table reads
 * empty, and that is the right answer. A writer cannot write under storage 0,
 * which every reset table shares, so it takes a fresh id first, under a lock
 * keyed by the relation and held to transaction end:
 *
 *   1. the metapage is pointed at the new id, with the flag still set;
 *   2. the storage of before the crash is deleted (see
 *      pgcolumnar_forget_unlogged_storage);
 *   3. the new id's storage row is inserted, and the declared projections are
 *      recorded under it, empty.
 *
 * The metapage write in 1 is not transactional and the rest is. If this
 * transaction aborts, the metapage names an id with no storage row and no
 * projection rows, and readers see an empty table, which is still right. The
 * flag is what stops a later writer from writing into such an id, which would
 * lose the projections: under the lock, a set flag over an id whose storage
 * row another transaction COMMITTED means that move finished, so the flag is
 * cleared and the table is an ordinary one again; an id with no storage row
 * means the move aborted, so it is done again with another id. A row this
 * transaction inserted means the move is its own, and nothing is left to do.
 *
 * The lock is kept to transaction end only by the transaction that moves the
 * table, so the next writer finds the move committed or aborted.
 *
 * Called where a write first touches the table in a (sub)transaction: when
 * PgColumnarGetWriteState creates a write state, when a projection is
 * materialised, and in parallel_copy's coordinator before it commits the
 * storage rows its loaders share. A catalog writer handed storage 0 anyway
 * refuses it rather than file rows every reset table would read.
 */
bool
PgColumnarPrepareUnloggedWrite(Relation rel)
{
	PgColumnarMetapage meta;
	LOCKTAG		tag;
	uint64		newId;

	if (rel->rd_rel->relpersistence != RELPERSISTENCE_UNLOGGED)
		return false;
	PgColumnarReadMetapage(rel, &meta);
	if (!meta.unloggedReset)
		return false;

	SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, RelationGetRelid(rel), 0,
						 PGCOLUMNAR_LOCKCLASS_UNLOGGED_RESET);
	(void) LockAcquire(&tag, ExclusiveLock, false, false);

	/*
	 * Released at once when there is nothing left to move. Held to transaction
	 * end it would be held through a PREPARE TRANSACTION too: parallel_copy's
	 * loaders each pass here after the coordinator committed the move, and a
	 * loader waiting for a sibling's prepared transaction, while the
	 * coordinator waits for every loader to prepare, is a wait the deadlock
	 * detector cannot see (measured: the load ran into statement_timeout).
	 */
	PgColumnarReadMetapage(rel, &meta);
	if (meta.unloggedReset && meta.storageId != 0)
	{
		switch (PgColumnarStorageRowState(meta.storageId))
		{
			case PGCOLUMNAR_STORAGE_ROW_OWN:
				meta.unloggedReset = false;		/* this transaction's own move */
				break;
			case PGCOLUMNAR_STORAGE_ROW_COMMITTED:
				PgColumnarSetUnloggedStorage(rel, meta.storageId, false);
				meta.unloggedReset = false;
				break;
			case PGCOLUMNAR_STORAGE_ROW_ABSENT:
				break;			/* that move aborted */
		}
	}
	if (!meta.unloggedReset)
	{
		LockRelease(&tag, ExclusiveLock, false);
		return false;
	}

	newId = PgColumnarNextStorageId();
	PgColumnarSetUnloggedStorage(rel, newId, true);
	pgcolumnar_forget_unlogged_storage(RelationGetRelid(rel), newId);
	PgColumnarEnsureStorageRow(rel);
	CommandCounterIncrement();
	PgColumnarMaterializeDeclaredProjections(rel);
	CommandCounterIncrement();
	return true;
}

static void
pgcolumnar_relation_nontransactional_truncate(Relation rel)
{
	uint64		storageId;
	List	   *projs;
	ListCell   *lc;

	/*
	 * Make this transaction's own catalog writes visible first (#2496). An ON
	 * COMMIT DELETE ROWS table is truncated here from PreCommit_on_commit_actions,
	 * which runs right after our XACT_EVENT_PRE_COMMIT callback. That callback
	 * writes catalog rows with no CommandCounterIncrement after them: the extent
	 * pre-commit deletes and re-inserts column_extent rows. A row deleted in the
	 * current command is still visible to the delete's scan, and deleting it
	 * again failed with "tuple already updated by self", so every COMMIT after a
	 * write failed. A row inserted in the current command would be invisible,
	 * and so left behind. Doing it here covers every pre-commit writer.
	 */
	CommandCounterIncrement();

	storageId = PgColumnarStorageId(rel);
	projs = PgColumnarListProjections(storageId);

	PgColumnarDeleteMetadata(storageId);

	/*
	 * A projection keeps its own storage id, so clearing the base storage is
	 * not enough. This path cleared only the base and left every projection's
	 * row groups in place; the next write to the projection then collided with
	 * them (#896):
	 *
	 *     ERROR:  duplicate key value violates unique constraint "row_group_pkey"
	 *     DETAIL:  Key (storage_id, group_number)=(10000000001, 2) already exists.
	 *
	 * The PROJECTION ROWS THEMSELVES STAY, which is why this is not
	 * pgcolumnar_delete_storage_tree. That function also deletes the
	 * pgcolumnar.projection rows, and it is right to for a rewrite: the base
	 * storage id changes there, so the rows are retired and re-recorded under
	 * the new id. Here the metapage keeps its storage id, so the projection
	 * rows still describe this relation correctly. Only their CONTENT is being
	 * truncated away.
	 */
	foreach(lc, projs)
	{
		PgColumnarProjection *p = (PgColumnarProjection *) lfirst(lc);

		if (p->projStorageId != storageId)
			PgColumnarDeleteMetadata(p->projStorageId);
	}
	list_free(projs);

	/* the old rows' marks must not answer for the new rows of the same numbers (#2647, #2659) */
	PgColumnarCidRegistryDiscardStorage(storageId);
	PgColumnarForgetGoneRows(rel);

	/*
	 * The same stale-write-state hazard as the rewrite path above, reached the
	 * other way: ExecuteTruncateGuts calls heap_truncate_one_rel, and so this
	 * callback, when the relation got its filelocator in the current
	 * subtransaction. The metapage keeps its storage id here, but the buffered
	 * rows are still the ones being truncated away.
	 */
	PgColumnarForgetWriteStateForRelation(RelationGetRelid(rel));

	/* the rows are gone, so the load fingerprints go too (#2318) */
	PgColumnarForgetLoadFingerprints(RelationGetRelid(rel));

	RelationTruncate(rel, 2);
	PgColumnarResetMetapage(rel);
}

/* -------------------------------------------------------------------------
 * miscellaneous callbacks
 * ------------------------------------------------------------------------- */

/*
 * The table a BRIN bitmap is being built for, while it is (#2108). See
 * pgcolumnar_brin_getbitmap.
 */
static Oid	pgcolumnar_brin_scan_relid = InvalidOid;
static bool pgcolumnar_relation_is_columnar(Oid relid);

static uint64
pgcolumnar_relation_size(Relation rel, ForkNumber forkNumber)
{
	SMgrRelation srel = RelationGetSmgr(rel);

	/*
	 * A BRIN bitmap covers the blocks 0 .. RelationGetNumberOfBlocks - 1, and
	 * a columnar table's item pointers address synthetic blocks, a block per
	 * 291 row numbers, not the pages of its file. Compressed, the file is far
	 * smaller: 100,000 rows in 3 pages against 344 synthetic blocks. Answered
	 * with the file's size, BRIN would leave every row past the third block
	 * out of the bitmap, and the scan would miss them. While BRIN builds a
	 * bitmap for this table the answer is the synthetic count instead, the
	 * blocks of every row number handed out (pgcolumnar_brin_getbitmap). It
	 * is that count even where the file is larger: a block past it holds no
	 * row, and through PG 16, which does not mark empty ranges at build, BRIN
	 * would hand each such block over whole.
	 */
	if (forkNumber == MAIN_FORKNUM &&
		OidIsValid(pgcolumnar_brin_scan_relid) &&
		RelationGetRelid(rel) == pgcolumnar_brin_scan_relid)
	{
		PgColumnarMetapage meta;
		uint64		rowBlocks;

		PgColumnarReadMetapage(rel, &meta);
		rowBlocks = (meta.reservedRowNumber + COLUMNAR_VALID_ITEMPOINTER_OFFSETS - 1) /
			COLUMNAR_VALID_ITEMPOINTER_OFFSETS;
		rowBlocks = Min(rowBlocks, (uint64) MaxBlockNumber + 1);
		return rowBlocks * BLCKSZ;
	}

	/*
	 * Compute size from smgr directly. We must not call
	 * RelationGetNumberOfBlocksInFork here: for a table AM it dispatches back
	 * into this very callback.
	 */
	if (forkNumber != MAIN_FORKNUM && !smgrexists(srel, forkNumber))
		return 0;

	return (uint64) smgrnblocks(srel, forkNumber) * BLCKSZ;
}

static bool
pgcolumnar_relation_needs_toast_table(Relation rel)
{
	/* the writer detoasts and stores values inline in the value stream */
	return false;
}

/*
 * pgcolumnar_sibling_projection_pages
 *		Pages occupied by every non-base projection stored in this
 *		relation's file.
 *
 *		The main fork holds the base plus every projection. The planner's
 *		rel->pages is smgrnblocks of that file, so a BASE scan is charged
 *		for pages it will not read. Subtracting this count is a no-op
 *		when the table has no extra projection.
 *
 *		When projections DO exist this walks every projection's row-group
 *		list on every estimate_size call (every plan of the table). That is
 *		planning-time catalog work proportional to projections times groups;
 *		the no-projection case remains free.
 */
static BlockNumber
pgcolumnar_sibling_projection_pages(uint64 baseStorageId, Snapshot snapshot)
{
	List	   *projs;
	ListCell   *lc;
	uint64		bytes = 0;

	projs = PgColumnarListProjections(baseStorageId);
	foreach(lc, projs)
	{
		PgColumnarProjection *pr = (PgColumnarProjection *) lfirst(lc);
		List	   *rgs;
		ListCell   *rgc;

		if (pr->projectionId == 0)
			continue;
		if (pr->projStorageId == 0 || pr->projStorageId == baseStorageId)
			continue;
		rgs = PgColumnarReadRowGroupList(pr->projStorageId, snapshot);
		foreach(rgc, rgs)
		{
			NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(rgc);

			bytes += COLUMNAR_PAGE_ROUND_UP(rg->byteLength);
		}
	}
	return (BlockNumber) (bytes / COLUMNAR_BYTES_PER_PAGE);
}

static void
pgcolumnar_relation_estimate_size(Relation rel, int32 *attr_widths,
								BlockNumber *pages, double *tuples,
								double *allvisfrac)
{
	BlockNumber nblocks = RelationGetNumberOfBlocks(rel);
	uint64		storageId = PgColumnarStorageId(rel);
	Snapshot	snapshot;
	List	   *rowGroupList;
	ListCell   *lc;
	double		liveRows = 0;
	uint64		deleted;

	/*
	 * Estimate the row count from row-group metadata, not from the metapage
	 * reservation high-water mark: row numbers are reserved a whole row group at
	 * a time, so the reservation overcounts. An accurate estimate keeps the
	 * planner from mis-costing scans (spec 6, 9).
	 */
	snapshot = ActiveSnapshotSet() ? GetActiveSnapshot() : GetTransactionSnapshot();
	snapshot = PgColumnarCatalogSnapshot(snapshot);
	rowGroupList = PgColumnarReadForEstimate(storageId, snapshot, &deleted);

	/*
	 * row_group.row_count is the physical occupancy, including rows later
	 * marked in delete_vector. The planner uses this callback instead of
	 * pg_class.reltuples, so leaving those rows in *tuples prices every scan
	 * as if DELETE had not happened.
	 */
	{
		uint64		physicalRows = 0;

		foreach(lc, rowGroupList)
		{
			NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);

			physicalRows += rg->rowCount;
		}

		/*
		 * One catalog scan summing delete_vector.deleted_count, not one scan
		 * and a bitmap walk per row group. This runs on every plan of a
		 * columnar relation, so a per-group fold is paid per plan.
		 *
		 * Summing is exact, not an approximation: the unique index on
		 * (storage_id, group_number) means one delete_vector row per group, so
		 * no two summands can count the same row. An earlier comment here
		 * justified the per-group fold by saying a group can have several
		 * delete_vector rows whose bitmaps overlap. The catalog forbids that,
		 * and the expensive path was defended by a premise the schema rules
		 * out.
		 *
		 * The clamp is against the storage total rather than per group, which
		 * is what the per-group clamp was doing in aggregate. It matters only
		 * if the count is ever inconsistent with the row groups, and an
		 * estimate must not go negative.
		 *
		 * Both reads take the same catalog snapshot as the row-group list
		 * above, deliberately, so the count cannot straddle two snapshots and
		 * report more deletes than there are rows.
		 */
		if (deleted > physicalRows)
			deleted = physicalRows;
		liveRows = (double) (physicalRows - deleted);
	}

	/*
	 * rel->pages is smgrnblocks of the one shared file: base row groups
	 * plus every projection stored beside them. A base scan reads only
	 * the base storage. Subtract the sibling projection footprints so
	 * the planner does not charge that scan for pages it will not visit.
	 *
	 * Without a projection this is a no-op, so tables that never grew a
	 * second copy keep the same page count they had.
	 */
	{
		BlockNumber projPages;

		projPages = pgcolumnar_sibling_projection_pages(storageId, snapshot);
		if (nblocks > projPages)
			nblocks -= projPages;
		else
		{
			/*
			 * Sibling footprints meeting or exceeding the file should not
			 * happen (they live in the same file), but stale or orphaned
			 * projection row groups, a rewrite, or PAGE_ROUND_UP can reach
			 * it. Floor at one page rather than underflow; a one-page
			 * estimate for a large table is the wrong answer that would
			 * otherwise look like a planner bug somewhere else.
			 */
			nblocks = 1;
		}
	}

	*pages = Max(nblocks, 1);
	*tuples = Max(liveRows, 0);

	/*
	 * The all-visible fraction, from the catalog rather than hardcoded (#507).
	 *
	 * This callback is the ONLY place the planner learns it: core's
	 * estimate_rel_size delegates to the AM, so a hardcoded zero here overrides
	 * pg_class entirely and no amount of VACUUM recording the truth can reach
	 * cost_index. That is worth stating plainly because it is not visible from
	 * either end -- the catalog looks right and the plan stays wrong, and a test
	 * that asserts relallvisible is green while the defect is untouched.
	 *
	 * Zero is not a safe default here either. cost_index scales an index-only
	 * scan's heap-fetch estimate by (1 - allvisfrac), so zero prices every
	 * index-only scan as though it fetched every row -- on a 500,000-row fixture
	 * that is the difference between an index-only scan priced 5,505 and the same
	 * scan priced as high as 21,284, and it decides the plan.
	 *
	 * Same derivation core uses for a heap: the recorded all-visible pages over
	 * the pages we are reporting, clamped, since the two are read at different
	 * moments and a relation that shrank between them could otherwise exceed one.
	 *
	 * The two ends deliberately use different page counts, and it is not an
	 * oversight: vacuum scales the numerator by the CATALOG relpages when it
	 * records it, and this divides by the LIVE block count at plan time. Heap has
	 * the same property -- vac_update_relstats writes relallvisible against the
	 * pages it counted, and estimate_rel_size divides by curpages -- and both
	 * directions are safe. A relation that grew since its vacuum divides an old
	 * numerator by a larger denominator, so the fraction decays exactly where the
	 * new pages are the ones not yet all-visible; one that shrank is caught by
	 * the clamp. test/analyze_stats.sh pins the growth direction.
	 */
	if (nblocks > 0 && rel->rd_rel->relallvisible > 0)
	{
		double		frac = (double) rel->rd_rel->relallvisible / (double) nblocks;

		*allvisfrac = (frac > 1.0) ? 1.0 : frac;
	}
	else
		*allvisfrac = 0.0;
}

/*
 * pgcolumnar_analyze_state
 *		The sampling state for this scan, built on first use. The row group list
 *		is read once: ANALYZE holds ShareUpdateExclusiveLock, so no group is added
 *		or retired under us, and re-reading it per block would put a catalog scan
 *		in the middle of the sample loop.
 */
static PgColumnarAnalyzeState *
pgcolumnar_analyze_state(PgColumnarScanDesc scan)
{
	PgColumnarAnalyzeState *st = scan->analyzeState;
	Relation	rel = scan->rs_base.rs_rd;
	MemoryContext oldContext;

	if (st != NULL)
		return st;

	st = palloc0(sizeof(PgColumnarAnalyzeState));
	st->cx = AllocSetContextCreate(CurrentMemoryContext, "columnar analyze",
								   ALLOCSET_DEFAULT_SIZES);
	oldContext = MemoryContextSwitchTo(st->cx);
	st->metaSnapshot = PgColumnarCatalogSnapshot(scan->rs_base.rs_snapshot);
	st->rowGroups = PgColumnarReadRowGroupList(PgColumnarStorageId(rel),
											 st->metaSnapshot);
	st->values = palloc(sizeof(Datum) * RelationGetDescr(rel)->natts);
	st->nulls = palloc(sizeof(bool) * RelationGetDescr(rel)->natts);
	st->pendingValues = palloc(sizeof(Datum) * RelationGetDescr(rel)->natts);
	st->pendingNulls = palloc(sizeof(bool) * RelationGetDescr(rel)->natts);
	MemoryContextSwitchTo(oldContext);

	scan->analyzeState = st;
	return st;
}

/*
 * pgcolumnar_analyze_set_slice
 *		Point the sampler at the rows a physical block stands for.
 *
 *		The block's logical byte offset locates the row group it falls in; its
 *		position within that group's byte range gives the slice ordinal, and the
 *		group's rows are cut into as many equal slices as it spans blocks. A block
 *		that lands outside every group -- the metapage, or space reserved but not
 *		yet written -- yields an empty slice, which is the columnar equivalent of
 *		sampling an empty heap page and is reported the same way: the block counts
 *		as visited and offers nothing.
 */
static void
pgcolumnar_analyze_set_slice(PgColumnarAnalyzeState *st, BlockNumber blockno)
{
	uint64		logicalOffset;
	ListCell   *lc;

	st->sliceFirstRow = 0;
	st->sliceRows = 0;
	st->sliceNext = 0;

	/* blocks 0 and 1 are the metapage and its reserve; no logical data there */
	if ((uint64) blockno * COLUMNAR_BYTES_PER_PAGE < COLUMNAR_FIRST_LOGICAL_OFFSET)
		return;

	/*
	 * A row group's file_offset is already an absolute logical offset -- the
	 * first one a table can have is COLUMNAR_FIRST_LOGICAL_OFFSET itself -- so
	 * the block's offset is compared to it directly. Subtracting the first
	 * offset here as well shifted every block two blocks low, and a table whose
	 * only group started at the very beginning matched no block at all:
	 * ANALYZE then scanned every page, was offered nothing, and recorded
	 * reltuples = 0 for a table with rows in it.
	 */
	logicalOffset = (uint64) blockno * COLUMNAR_BYTES_PER_PAGE;

	foreach(lc, st->rowGroups)
	{
		NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);
		uint64		span;
		uint64		nblocks;
		uint64		slice;
		uint64		firstOff;
		uint64		endOff;

		if (rg->rowCount == 0)
			continue;
		if (logicalOffset < rg->fileOffset)
			continue;

		/*
		 * A group's footprint is its data length rounded up to a page, so the
		 * blocks it owns are exactly those its rounded span covers. Using the
		 * unrounded length would leave the last block of every group unmatched
		 * and its slice of rows unreachable.
		 */
		span = COLUMNAR_PAGE_ROUND_UP(rg->byteLength);
		if (logicalOffset >= rg->fileOffset + span)
			continue;

		nblocks = span / COLUMNAR_BYTES_PER_PAGE;
		if (nblocks == 0)
			nblocks = 1;
		slice = (logicalOffset - rg->fileOffset) / COLUMNAR_BYTES_PER_PAGE;
		if (slice >= nblocks)
			slice = nblocks - 1;

		/*
		 * Cut the group's rows into nblocks slices. Computing both edges from the
		 * same expression makes the slices exactly partition the group however the
		 * division rounds, so every row belongs to one block and none to two.
		 */
		firstOff = (rg->rowCount * slice) / nblocks;
		endOff = (rg->rowCount * (slice + 1)) / nblocks;

		st->sliceFirstRow = rg->firstRowNumber + firstOff;
		st->sliceRows = endOff - firstOff;
		st->sliceNext = 0;
		st->sliceGroup = rg->groupNumber;
		return;
	}
}

/*
 * The block comes from a read stream from PG17 and as a plain BlockNumber
 * before that. pgcolumnar_compat.h supplies the parameter list and splits at the
 * same major; these two must agree, and when they did not, PG17 took the
 * pre-17 branch and failed to compile on a `blockno` its signature does not
 * have.
 */
#if PG_VERSION_NUM >= 170000
static bool
pgcolumnar_scan_analyze_next_block(COLUMNAR_ANALYZE_NEXT_BLOCK_ARGS)
{
	PgColumnarScanDesc cscan = (PgColumnarScanDesc) scan;
	PgColumnarAnalyzeState *st = pgcolumnar_analyze_state(cscan);
	Buffer		buf = read_stream_next_buffer(stream, NULL);

	if (!BufferIsValid(buf))
		return false;

	/*
	 * The stream chose the block; the buffer's contents are of no use here,
	 * because a columnar block holds encoded column bytes and the rows it stands
	 * for are read through the fetch path instead. Release the pin at once rather
	 * than holding it across the tuple loop as heap does.
	 */
	pgcolumnar_analyze_set_slice(st, BufferGetBlockNumber(buf));
	ReleaseBuffer(buf);
	return true;
}
#else
static bool
pgcolumnar_scan_analyze_next_block(COLUMNAR_ANALYZE_NEXT_BLOCK_ARGS)
{
	PgColumnarScanDesc cscan = (PgColumnarScanDesc) scan;

	pgcolumnar_analyze_set_slice(pgcolumnar_analyze_state(cscan), blockno);
	return true;
}
#endif

static bool
pgcolumnar_scan_analyze_next_tuple(COLUMNAR_ANALYZE_NEXT_TUPLE_ARGS)
{
	PgColumnarScanDesc cscan = (PgColumnarScanDesc) scan;
	PgColumnarAnalyzeState *st = pgcolumnar_analyze_state(cscan);
	Relation	rel = scan->rs_rd;
	TupleDesc	tupdesc = RelationGetDescr(rel);
	uint64		sliceEnd = st->sliceFirstRow + st->sliceRows;
	int			i;

	if (st->sliceRows == 0)
		return false;

	/* a slice in a new group needs a reader positioned on that group */
	if (st->rs == NULL || st->rsGroup != st->sliceGroup)
	{
		MemoryContext oldContext = MemoryContextSwitchTo(st->cx);

		if (st->rs != NULL)
			PgColumnarEndRead(st->rs);
		st->rs = PgColumnarBeginRead(rel, scan->rs_snapshot, NULL, NULL, 0, NULL);
		PgColumnarReadRestrictToGroups(st->rs, &st->sliceGroup, 1);
		st->rsGroup = st->sliceGroup;
		st->rsHavePending = false;
		MemoryContextSwitchTo(oldContext);
	}

	for (;;)
	{
		uint64		rowNumber;

		CHECK_FOR_INTERRUPTS();

		if (st->rsHavePending)
		{
			rowNumber = st->pendingRow;
			st->rsHavePending = false;
			memcpy(st->values, st->pendingValues,
				   sizeof(Datum) * tupdesc->natts);
			memcpy(st->nulls, st->pendingNulls, sizeof(bool) * tupdesc->natts);
		}
		else if (!PgColumnarReadNextRow(st->rs, st->values, st->nulls, &rowNumber))
		{
			/*
			 * The group is exhausted. Any rows of this slice not returned were
			 * removed by the delete vector, which the reader applies for us.
			 */
			*deadrows += (double) (sliceEnd - st->sliceFirstRow - st->sliceNext);
			st->sliceNext = st->sliceRows;
			return false;
		}

		/* rows before the slice belong to a block core has already visited */
		if (rowNumber < st->sliceFirstRow)
			continue;

		if (rowNumber >= sliceEnd)
		{
			/*
			 * Past the slice. Hold the row for the next one rather than losing
			 * it: the reader only goes forward, and re-reading the group per
			 * slice is what this design exists to avoid.
			 */
			memcpy(st->pendingValues, st->values, sizeof(Datum) * tupdesc->natts);
			memcpy(st->pendingNulls, st->nulls, sizeof(bool) * tupdesc->natts);
			st->pendingRow = rowNumber;
			st->rsHavePending = true;
			*deadrows += (double) (sliceEnd - st->sliceFirstRow - st->sliceNext);
			st->sliceNext = st->sliceRows;
			return false;
		}

		/*
		 * Rows the reader skipped between the last one and this are deleted; the
		 * live-row estimate core computes needs them counted, not merely left
		 * out of the sample.
		 */
		*deadrows += (double) (rowNumber - st->sliceFirstRow - st->sliceNext);
		st->sliceNext = rowNumber - st->sliceFirstRow + 1;

		ExecClearTuple(slot);
		for (i = 0; i < tupdesc->natts; i++)
		{
			slot->tts_values[i] = st->values[i];
			slot->tts_isnull[i] = st->nulls[i];
		}
		ExecStoreVirtualTuple(slot);

		/*
		 * Give the row its synthetic address. ANALYZE sorts the collected sample
		 * by item pointer before computing statistics, and the row-number mapping
		 * is monotonic, so this is what makes the sorted order the physical order
		 * -- which in turn is what makes the correlation statistic mean anything.
		 */
		PgColumnarRowNumberToItemPointer(rowNumber, &slot->tts_tid);

		*liverows += 1;
		return true;
	}
}

/*
 * pgcolumnar_leave_lazy_vacuum
 *		Take this backend out of PROC_IN_VACUUM before lazy VACUUM writes its
 *		first catalog row (#2263).
 *
 * Core sets PROC_IN_VACUUM for a lazy VACUUM, and GetSnapshotData leaves the
 * xid of such a backend out of every other backend's snapshot. Core's own lazy
 * VACUUM therefore writes nothing transactional: "we mustn't do any regular
 * updates" (vacuum.c, above vac_update_relstats). The retirement below deletes
 * catalog rows and inserts free_space rows. A reader that ran while the VACUUM
 * was still open found the deleting xid neither in its snapshot nor committed,
 * took it for aborted, and set HEAP_XMAX_INVALID on the tuple, so the delete
 * was lost when the VACUUM committed. Measured: the row_group row of a retired
 * group survived while its column_chunk and delete_vector rows were deleted,
 * and the group's one deleted row came back with every column NULL.
 *
 * Clearing the flag before this transaction has an xid is enough. A snapshot
 * taken before the xid exists has its xmax at or below it and treats it as
 * running, and every snapshot taken after the clear lists it. The flag's other
 * effect, that other VACUUMs ignore this backend's xmin, ends here too, which
 * only makes their horizon more conservative for the rest of this short
 * transaction. Core clears the remaining vacuum flags at transaction end.
 */
static void
pgcolumnar_leave_lazy_vacuum(void)
{
	/* nothing earlier in relation_vacuum writes, so there is no xid to hide */
	Assert(!TransactionIdIsValid(GetTopTransactionIdIfAny()));

	LWLockAcquire(ProcArrayLock, LW_EXCLUSIVE);
	MyProc->statusFlags &= ~PROC_IN_VACUUM;
	ProcGlobal->statusFlags[MyProc->pgxactoff] = MyProc->statusFlags;
	LWLockRelease(ProcArrayLock);
}

/* VACUUM: mark all-visible groups in the VM fork and retire fully-deleted
 * groups online, both under ShareUpdateExclusiveLock */
static void
pgcolumnar_relation_vacuum(Relation rel, COLUMNAR_VACUUM_PARAMS params,
						 BufferAccessStrategy bstrategy)
{
	/*
	 * Lazy vacuum (gap 28 phase 3): mark all-visible chunk groups in the VM
	 * fork so index-only scans can skip the columnar fetch. This only reads
	 * committed state and writes the VM fork -- no data rewrite -- so it runs
	 * fine under the ShareUpdateExclusiveLock a plain VACUUM/autovacuum holds,
	 * concurrent with readers and writers. The space-reclaiming rewrite stays in
	 * columnar.vacuum (AccessExclusiveLock, the VACUUM-FULL analog).
	 *
	 * The fork is bounded by the table's rows, not its highest row number, and
	 * a fork past the bound is truncated unless VACUUM (TRUNCATE false) or the
	 * vacuum_truncate reloption says not to, as for heap's trailing pages
	 * (#2313). core resolved params->truncate from the reloption already.
	 */
	BlockNumber vmTruncateTo = InvalidBlockNumber;
	uint64		visibleRows =
		PgColumnarVMSetVisibleForRelation(rel,
										  params->truncate != VACOPTVALUE_DISABLED
										  ? &vmTruncateTo : NULL);

	/*
	 * Record the result where the planner can see it (#507).
	 *
	 * Setting the VM bits is only half the job. rel->allvisfrac is derived from
	 * pg_class.relallvisible, and core's cost_index prices an index-only scan by
	 * it, so a relation whose VM is populated and whose relallvisible is 0 is
	 * priced as though every row still needs a fetch. Measured on 20,000,000
	 * rows: relallvisible stayed 0 where a heap on identical rows reached 186,914
	 * of 186,916 pages, and the planner refused an index-only scan running
	 * 187.8 ms in favour of one running 361.4 ms.
	 *
	 * Converted through the row count rather than counted in blocks, because the
	 * VM is keyed by SYNTHETIC blocks (rowNumber / K) while relpages counts
	 * stored pages -- 68,730 against 45,994 on that table. Core computes the
	 * fraction as relallvisible / relpages, so the numerator has to be in
	 * relpages units or the fraction exceeds 1 by arithmetic alone.
	 *
	 * relpages and reltuples are passed back unchanged: ANALYZE owns them, and a
	 * VACUUM that also rewrote them would make the two commands fight over the
	 * same fields. InvalidTransactionId and InvalidMultiXactId are core's own
	 * idiom for "leave the horizons alone".
	 */
	if (visibleRows > 0 && rel->rd_rel->reltuples > 0 && rel->rd_rel->relpages > 0)
	{
		double		frac = (double) visibleRows / (double) rel->rd_rel->reltuples;
		BlockNumber allvis;

		/*
		 * When the clamp can bind, and why it is not hiding an overshoot.
		 *
		 * visibleRows counts rows in blocks lying ENTIRELY within an all-visible
		 * run, so it is bounded by the true all-visible row count, which is
		 * bounded by the true live row count. The denominator is not a count at
		 * all -- reltuples is ANALYZE's estimate -- so the only way frac exceeds
		 * one is that the estimate sits below the rows actually there. The clamp
		 * therefore fires when the two inputs disagree, never when both are
		 * accurate, and the value it produces in that case (every page
		 * all-visible) is the right answer for a relation whose rows are all
		 * visible. It cannot mask a miscounted numerator, because a numerator
		 * that could overshoot on its own would have to count rows that do not
		 * exist.
		 *
		 * test/native_ios.sh asserts the outcome either way: relallvisible must
		 * not exceed relpages, and must still be most of the relation.
		 */
		if (frac > 1.0)
			frac = 1.0;
		/* truncating cast, not floor(): both are non-negative here, and this
		 * needs no <math.h> in a file that otherwise wants none */
		allvis = (BlockNumber) ((double) rel->rd_rel->relpages * frac);

		COLUMNAR_VAC_UPDATE_RELSTATS(rel,
									 rel->rd_rel->relpages,
									 rel->rd_rel->reltuples,
									 allvis,
									 rel->rd_rel->relhasindex,
									 InvalidTransactionId,
									 InvalidMultiXactId,
									 NULL, NULL,
									 false);
	}

	/*
	 * Online compaction (Phase F3a): retire row groups that are fully deleted
	 * as-of the oldest-xmin horizon, dropping their metadata so scans skip them.
	 * This is also read-mostly on data (it only deletes catalog rows for groups
	 * every snapshot agrees are dead) and is safe under ShareUpdateExclusiveLock,
	 * so a plain VACUUM / autovacuum reclaims fully-deleted groups online without
	 * the AccessExclusiveLock rewrite.
	 *
	 * Those catalog writes are transactional, so the VACUUM first stops
	 * hiding its xid from other snapshots (#2263). The steps above write only
	 * the VM fork and pg_class in place, and keep PROC_IN_VACUUM.
	 */
	pgcolumnar_leave_lazy_vacuum();
	PgColumnarRetireFullyDeletedGroups(rel);

	/*
	 * Records, pointers and rewrite maps no running transaction can need
	 * (#2095, finding 5; #2425 M3). The retire above keeps its groups' pointer
	 * rows since #2425, but its other catalog writes are made visible to this
	 * command's scans first all the same (#2095 step 4 recheck, finding 1).
	 */
	CommandCounterIncrement();
	(void) PgColumnarPruneRowLockCatalog(PgColumnarStorageId(rel),
										 PgColumnarOldestXmin(rel));

	/*
	 * Shrink an oversized VM fork (#2313) only now, out of PROC_IN_VACUUM:
	 * its AccessExclusiveLock is WAL-logged for standbys at wal_level >=
	 * replica, which assigns an xid, and an xid hidden by PROC_IN_VACUUM is
	 * the hazard pgcolumnar_leave_lazy_vacuum describes. The bound was taken
	 * before the retirement, so it still covers every bit set above.
	 */
	if (vmTruncateTo != InvalidBlockNumber)
		PgColumnarTruncateVMFork(rel, vmTruncateTo);
}

/* -------------------------------------------------------------------------
 * not-yet-supported callbacks (later phases)
 * ------------------------------------------------------------------------- */

#define COLUMNAR_UNSUPPORTED(feature) \
	ereport(ERROR, \
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED), \
			 errmsg("columnar: %s is not supported yet", \
					feature)))

/* our index-fetch descriptor is just the base plus nothing extra */
typedef struct PgColumnarIndexFetchData
{
	IndexFetchTableData xs_base;
} PgColumnarIndexFetchData;

static struct IndexFetchTableData *
pgcolumnar_index_fetch_begin(COLUMNAR_INDEX_FETCH_BEGIN_ARGS)
{
	PgColumnarIndexFetchData *scan = palloc0(sizeof(PgColumnarIndexFetchData));

	scan->xs_base.rel = rel;
	return &scan->xs_base;
}

static void
pgcolumnar_index_fetch_reset(struct IndexFetchTableData *scan)
{
}

static void
pgcolumnar_index_fetch_end(struct IndexFetchTableData *scan)
{
	pfree(scan);
}

/*
 * pgcolumnar_moved_to
 *		Where an online rewrite moved the row, or 0 when none did.
 */
static uint64
pgcolumnar_moved_to(Relation rel, uint64 rowNumber)
{
	SnapshotData dirty;
	PgColumnarRowForwardFate fate;

	InitDirtySnapshot(dirty);
	if (!PgColumnarRowForwardFind(PgColumnarStorageId(rel), rowNumber, &dirty, &fate))
		return 0;
	return fate.rewriteNext;
}

/*
 * pgcolumnar_serializable_lock_row
 *		Take the predicate lock of a serializable read of one row (#2724).
 *
 * The lock names the row's own number, as heap's names its ctid. An online rewrite
 * gives the row a new number, and a later write names that one. The rewrite retires
 * the row's group, and then turns the locks on the rows into one on the table
 * (rewrite_map_end). So the caller, which reads the group's catalog row after this,
 * either finds the group retired, and that read locks the table (report_all_writers,
 * #2742), or it took this lock before, and the rewrite finds it. Nothing asks here
 * whether the row moved: that read every update pointer of the group (#2768).
 */
static inline void
pgcolumnar_serializable_lock_row(Relation rel, uint64 rowNumber, Snapshot snapshot)
{
	ItemPointerData tid;

	if (!IsolationIsSerializable() ||
		snapshot == NULL || snapshot->snapshot_type != SNAPSHOT_MVCC)
		return;
	PgColumnarRowNumberToItemPointer(rowNumber, &tid);
	PredicateLockTID(rel, &tid, snapshot, InvalidTransactionId);
}

/*
 * pgcolumnar_index_fetch_tuple
 *		Fetch the columnar row addressed by an index item pointer (spec 6) into
 *		the slot. Returns false when the row is marked deleted in the delete vector
 *		or does not exist, so an index scan never returns a deleted row and a
 *		unique check does not treat a deleted row as a live duplicate (spec 9).
 *
 *		The row is looked up first in the flushed stripes, then in any unflushed
 *		write buffer for the relation. The latter lets a unique constraint catch
 *		two duplicate rows inserted within a single statement, where the first
 *		row's item pointer is fetched while both rows are still buffered. This
 *		function acquires no relation extension or metapage locks, so it is safe
 *		to call while the caller holds an index buffer lock (the uniqueness
 *		check path).
 */
static bool
pgcolumnar_index_fetch_tuple(struct IndexFetchTableData *scan, ItemPointer tid,
						   Snapshot snapshot, TupleTableSlot *slot,
						   bool *call_again, bool *all_dead)
{
	Relation	rel = scan->rel;
	uint64		entryRow = PgColumnarItemPointerToRowNumber(tid);
	uint64		rowNumber = entryRow;
	bool		noGroup = false;
	TransactionId marker;
	uint8		markKind;

	/* columnar rows are 1:1 with item pointers: no chain */
	*call_again = false;
	if (all_dead != NULL)
		*all_dead = false;
	if (snapshot != NULL && snapshot->snapshot_type == SNAPSHOT_DIRTY)
		PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_ENTRY);	/* a test pauses here */

	ExecClearTuple(slot);

follow:
	marker = InvalidTransactionId;

	/*
	 * A serializable read by address locks the row, as heap's does (#2724), and
	 * before it reads. The index's own locks cover the rows it did not find.
	 */
	pgcolumnar_serializable_lock_row(rel, rowNumber, snapshot);

	/*
	 * Honour the dirty-snapshot contract. _bt_check_unique() hands us its own
	 * on-stack SnapshotDirty and reads xmin/xmax back out afterwards to pick the
	 * xact to wait on; InitDirtySnapshot() leaves those fields uninitialised, and
	 * HeapTupleSatisfiesDirty() -- which never runs on a columnar row -- is what
	 * would reset and then set them for a heap row. Reset them here exactly as it
	 * does at entry, so the check never waits on stack garbage. The fetch below
	 * then sets them to THIS row's own writers (pgcolumnar_fetch_row): xmin to
	 * the transaction still inserting its row group, xmax to the one still
	 * deleting it. Another transaction's write to some other group of the table
	 * sets neither, and the check does not wait for it (#2390).
	 */
	if (snapshot != NULL && snapshot->snapshot_type == SNAPSHOT_DIRTY)
	{
		snapshot->xmin = snapshot->xmax = InvalidTransactionId;
		snapshot->speculativeToken = 0;
	}

	/*
	 * A row whose delete mark this transaction has flushed is gone for every
	 * snapshot that sees the mark, and the registry answers that from memory. A
	 * row that one transaction updates many times leaves an index entry for each
	 * old version, and a version is a row group of its own when every UPDATE is
	 * a statement. So each lookup of the key read the catalog twice for every old
	 * version. It comes before the buffer's check below, which walks a buffer
	 * for every subtransaction that has marked rows. The row is not dead to other
	 * transactions, so all_dead stays false.
	 */
	if (PgColumnarCidMarkSeen(PgColumnarStorageId(rel), rowNumber, snapshot))
		return false;

	/*
	 * No snapshot sees the row, and this session has proved it before (#2658). A
	 * SERIALIZABLE read does not use this, and asks PgColumnarRowDeadToAll below.
	 */
	if (!IsolationIsSerializable() &&
		PgColumnarRowKnownGone(rel, rowNumber))
	{
		if (all_dead != NULL)
			*all_dead = true;
		return false;
	}

	if (snapshot != NULL && snapshot->snapshot_type == SNAPSHOT_DIRTY)
	{
		/*
		 * A row this transaction has marked deleted, with the mark still in its
		 * buffer, needs no catalog read (#2589): it is gone, and nobody else is
		 * writing it. The writer waited for every other one when it published
		 * the mark, and holds the group's pin against a rewrite. When an UPDATE
		 * keeps a row's key, the unique check asks this about the row's old
		 * version, and each answer read the table's whole row-group list and
		 * the group's marks. This is not in the shared fetch below, because the
		 * publish finds another writer's flushed mark through that same fetch,
		 * after it has buffered its own (pgcolumnar_flushed_mark_writer).
		 */
		if (PgColumnarDeleteVectorBufferedDeleted(rel, rowNumber, snapshot))
			return false;

		/*
		 * Another transaction's mark of the row that is not in the catalog yet
		 * (#2760, review of #2771). An UPDATE that keeps the key holds no lock of
		 * the key, so until its statement ends this mark is all that says the row
		 * is being written. It is read BEFORE the row's liveness: a flush writes
		 * the catalog first and takes the mark out of the table after, so one of
		 * the two reads finds it. A writer that ends in between costs the caller
		 * one wait that returns at once, and it asks again.
		 */
		if (!PgColumnarRowMarkLookup(PgColumnarStorageId(rel), rowNumber,
									 &marker, &markKind, NULL) ||
			TransactionIdIsCurrentTransactionId(marker) ||
			!TransactionIdIsInProgress(marker))
			marker = InvalidTransactionId;
	}

	/*
	 * Settle visibility without decoding anything, then hand the slot the row's
	 * address rather than its values (issue #157). The columns are decoded when
	 * the executor asks for them, and it asks for the smallest prefix it needs.
	 *
	 * A row that is not in the flushed stripes may still be in this
	 * transaction's write buffer, and that reader reconstructs whole rows, so it
	 * is stored eagerly.
	 */
	if (snapshot != NULL && snapshot->snapshot_type == SNAPSHOT_DIRTY ?
		PgColumnarRowIsLiveDirty(rel, snapshot, rowNumber, &noGroup) :
		PgColumnarRowIsLive(rel, snapshot, rowNumber))
	{
		/*
		 * Under a dirty snapshot the decode must not settle the row again (#2712).
		 * That read the catalog twice more, and set the snapshot's xmin and xmax
		 * anew. Heap answers once, and the caller waits by that answer. So decode
		 * the row whatever its state, as for the deleted row below.
		 */
		bool		dirty = snapshot != NULL &&
			snapshot->snapshot_type == SNAPSHOT_DIRTY;

		PgColumnarSlotStoreDeferred(slot, rel, dirty ? SnapshotAny : snapshot,
									rowNumber);
		if (dirty)
			((PgColumnarSlot *) slot)->openWriter = snapshot->xmin;
		/* live, and being written: the caller waits for that one, as on heap */
		if (dirty && !TransactionIdIsValid(snapshot->xmax))
			snapshot->xmax = marker;
	}
	else if (PgColumnarBufferedRowByNumber(rel, rowNumber, snapshot,
										 slot->tts_values, slot->tts_isnull))
	{
		ExecStoreVirtualTuple(slot);
		pgcolumnar_slot_note_buffered(slot, rel, rowNumber);
	}
	else if (snapshot != NULL && snapshot->snapshot_type == SNAPSHOT_DIRTY &&
			 TransactionIdIsValid(snapshot->xmin) &&
			 snapshot->xmin == snapshot->xmax)
	{
		/*
		 * One open (sub)transaction both inserted the row and marked it, so the
		 * row is gone whichever way that one ends, and a unique check has nobody
		 * to wait for (#2736). ON CONFLICT withdraws a row this way. The ids must
		 * be equal: a mark that a later subtransaction made can roll back alone.
		 * This is asked here and not in the reader, because a row locker that
		 * follows an open transaction's versions does have to wait for it.
		 */
		snapshot->xmin = snapshot->xmax = InvalidTransactionId;
		return false;
	}
	else if (snapshot != NULL && snapshot->snapshot_type == SNAPSHOT_DIRTY &&
			 (TransactionIdIsValid(snapshot->xmin) ||
			  TransactionIdIsValid(snapshot->xmax)) &&
			 PgColumnarRowIsLive(rel, SnapshotAny, rowNumber))
	{
		/*
		 * A DELETE STILL IN PROGRESS IS NOT A DELETE YET (#1341). The row reads
		 * as gone only because another transaction's uncommitted delete-vector
		 * row says so, and the fetch above recorded that transaction in the
		 * dirty snapshot as the row's xmax. Answering "no such row" let _bt_check_unique insert
		 * a duplicate without waiting: when the delete then rolled back, the key
		 * had two live rows. Measured before this change: an INSERT of k racing
		 * an uncommitted DELETE of k, then a ROLLBACK, committed and left two
		 * rows with k.
		 *
		 * Heap answers such a row as present, with xmax naming the deleter, and
		 * the caller waits on it and asks again with the outcome known. Report
		 * the row the same way. The snapshot's xmin/xmax are left as the fetch
		 * set them, so the caller waits on that transaction. They name only this
		 * row's own writers (#2390): before, they named whichever catalog tuple
		 * the fetch had judged last, so this branch also answered "present" for
		 * a row this transaction had deleted itself, and the check waited on an
		 * unrelated writer of the table. The row's values are not needed by the
		 * uniqueness check, so they are fetched under SnapshotAny, as for a row
		 * the caller already knows the fate of.
		 */
		PgColumnarSlotStoreDeferred(slot, rel, SnapshotAny, rowNumber);
		((PgColumnarSlot *) slot)->openWriter = snapshot->xmin;
	}
	else
	{
		/*
		 * #2723: an online rewrite can move a live row between this entry and
		 * the read above. The row's new entry may be on a page the caller has
		 * copied already, so an exclusion check would see neither and let a
		 * conflicting row in. Follow the rewrite's map and ask the same about
		 * the row's new place: it can be deleted there by now. The caller's
		 * snapshot is older than such a rewrite, so the map is still there.
		 */
		if (noGroup)
		{
			uint64		moved = pgcolumnar_moved_to(rel, rowNumber);

			if (moved != 0)
			{
				CHECK_FOR_INTERRUPTS();
				rowNumber = moved;
				goto follow;
			}
		}

		/*
		 * Let the index mark the entry, as heap does, once nobody can see the
		 * row (#2645). Without the mark, every later scan and unique check
		 * looks the row up again. A standby ignores the marks.
		 */
		if (all_dead != NULL && !RecoveryInProgress())
			*all_dead = PgColumnarRowDeadToAll(rel, entryRow);
		return false;
	}

	/*
	 * The unique check's last question before it raises 23505, and a deferrable
	 * constraint's recheck: is the writer's own new row still live? For the new
	 * version of a row a concurrent rewrite moved and committed, answer with the
	 * flush's 40001 instead (#2446). See PgColumnarUpdateMemoCheckSelf.
	 */
	if (snapshot != NULL && snapshot->snapshot_type == SNAPSHOT_SELF)
		PgColumnarUpdateMemoCheckSelf(rel, rowNumber);

	PgColumnarRowNumberToItemPointer(rowNumber, &slot->tts_tid);
	slot->tts_tableOid = RelationGetRelid(rel);
	PgColumnarSlotNoteScan(slot, rel, snapshot);

	return true;
}

/*
 * pgcolumnar_tuple_fetch_row_version
 *		Fetch the row addressed by tid into slot (spec 6). Used by UPDATE, which
 *		re-fetches the old row by its item pointer. Returns false when the row
 *		does not exist or is marked deleted.
 */
/*
 * THE KEY CACHE (#2095, section 4, Q7 and M2). An UPDATE tests the old row's
 * lockers in Exclusive when it changes no key column, and in AccessExclusive
 * when it does, as heap_update decides with HeapDetermineColumnsInfo. The
 * comparison needs the old row's key columns. The executor fetches the old row
 * through tuple_fetch_row_version just before tuple_update (ExecModifyTable
 * builds the new row from it), so that fetch keeps a copy of the key columns
 * here, keyed by relation, relfilenode and row number. A miss decodes them.
 *
 * A columnar row version never changes once written, so the copy stays right
 * for that address whatever snapshot fetched it. A TRUNCATE gives the relation
 * a new relfilenode, except for a table created in the same transaction, which
 * no other backend can see (N3).
 */
static struct
{
	bool		valid;
	Oid			relid;
	Oid			relfilenode;
	uint64		rowNumber;
	Bitmapset  *attrs;			/* the cached columns, 0-based */
	Datum	   *values;
	bool	   *isnull;
	MemoryContext cxt;
}			pgcolumnar_key_cache;

/*
 * pgcolumnar_key_columns
 *		The key columns of rel, 0-based: heap's INDEX_ATTR_BITMAP_KEY without
 *		system columns.
 */
static Bitmapset *
pgcolumnar_key_columns(Relation rel)
{
	Bitmapset  *keys = RelationGetIndexAttrBitmap(rel, INDEX_ATTR_BITMAP_KEY);
	Bitmapset  *cols = NULL;
	int			natts = RelationGetDescr(rel)->natts;
	int			m = -1;

	while ((m = bms_next_member(keys, m)) >= 0)
	{
		int			attnum = m + FirstLowInvalidHeapAttributeNumber;

		if (attnum > 0 && attnum <= natts)
			cols = bms_add_member(cols, attnum - 1);
	}
	bms_free(keys);
	return cols;
}

/*
 * pgcolumnar_key_cache_fill
 *		Keep the key columns of the row the slot holds (section 4, M2).
 */
static void
pgcolumnar_key_cache_fill(Relation rel, uint64 rowNumber, TupleTableSlot *slot)
{
	TupleDesc	desc = RelationGetDescr(rel);
	Bitmapset  *cols;
	MemoryContext old;
	int			m = -1;

	pgcolumnar_key_cache.valid = false;
	if (pgcolumnar_key_cache.cxt == NULL)
		pgcolumnar_key_cache.cxt = AllocSetContextCreate(TopMemoryContext,
														 "pgcolumnar key cache",
														 ALLOCSET_SMALL_SIZES);
	MemoryContextReset(pgcolumnar_key_cache.cxt);
	old = MemoryContextSwitchTo(pgcolumnar_key_cache.cxt);
	cols = pgcolumnar_key_columns(rel);
	if (bms_is_empty(cols))
	{
		MemoryContextSwitchTo(old);
		return;
	}
	pgcolumnar_key_cache.values = palloc0(sizeof(Datum) * desc->natts);
	pgcolumnar_key_cache.isnull = palloc0(sizeof(bool) * desc->natts);
	pgcolumnar_key_cache.attrs = cols;
	slot_getallattrs(slot);
	while ((m = bms_next_member(cols, m)) >= 0)
	{
		Form_pg_attribute att = TupleDescAttr(desc, m);

		pgcolumnar_key_cache.isnull[m] = slot->tts_isnull[m];
		if (!slot->tts_isnull[m])
			pgcolumnar_key_cache.values[m] =
				datumCopy(slot->tts_values[m], att->attbyval, att->attlen);
	}
	MemoryContextSwitchTo(old);
	pgcolumnar_key_cache.relid = RelationGetRelid(rel);
	pgcolumnar_key_cache.relfilenode = rel->rd_rel->relfilenode;
	pgcolumnar_key_cache.rowNumber = rowNumber;
	pgcolumnar_key_cache.valid = true;
}

/*
 * pgcolumnar_update_changes_key
 *		Does the new row in slot change a key column of row oldRowNumber? Heap's
 *		test: datum_image_eq over the INDEX_ATTR_BITMAP_KEY columns. With no key
 *		column there is nothing to change. A row whose key columns cannot be
 *		read counts as changed, which only makes the UPDATE wait more.
 */
static bool
pgcolumnar_update_changes_key(Relation rel, uint64 oldRowNumber,
							  TupleTableSlot *slot)
{
	TupleDesc	desc = RelationGetDescr(rel);
	Bitmapset  *cols = pgcolumnar_key_columns(rel);
	Datum	   *values;
	bool	   *isnull;
	bool		allocated = false;
	bool		changed = false;
	int			m = -1;

	if (bms_is_empty(cols))
	{
		bms_free(cols);
		return false;
	}

	if (pgcolumnar_key_cache.valid &&
		pgcolumnar_key_cache.relid == RelationGetRelid(rel) &&
		pgcolumnar_key_cache.relfilenode == rel->rd_rel->relfilenode &&
		pgcolumnar_key_cache.rowNumber == oldRowNumber &&
		bms_is_subset(cols, pgcolumnar_key_cache.attrs))
	{
		values = pgcolumnar_key_cache.values;
		isnull = pgcolumnar_key_cache.isnull;
	}
	else
	{
		values = palloc0(sizeof(Datum) * desc->natts);
		isnull = palloc0(sizeof(bool) * desc->natts);
		allocated = true;
		if (!PgColumnarReadRowByNumberCols(rel, SnapshotAny, oldRowNumber,
										   values, isnull, cols))
		{
			pfree(values);
			pfree(isnull);
			bms_free(cols);
			return true;
		}
	}

	slot_getallattrs(slot);
	while ((m = bms_next_member(cols, m)) >= 0)
	{
		Form_pg_attribute att = TupleDescAttr(desc, m);

		if (isnull[m] != slot->tts_isnull[m])
		{
			changed = true;
			break;
		}
		if (!isnull[m] &&
			!datum_image_eq(values[m], slot->tts_values[m], att->attbyval,
							att->attlen))
		{
			changed = true;
			break;
		}
	}
	if (allocated)
	{
		pfree(values);
		pfree(isnull);
	}
	bms_free(cols);
	return changed;
}

static bool
pgcolumnar_tuple_fetch_row_version(Relation rel, ItemPointer tid,
								 Snapshot snapshot, TupleTableSlot *slot)
{
	uint64		rowNumber = PgColumnarItemPointerToRowNumber(tid);

	/* a serializable read by address locks the row, as heap's does (#2724) */
	pgcolumnar_serializable_lock_row(rel, rowNumber, snapshot);

	ExecClearTuple(slot);

	/*
	 * Fall back to this transaction's write buffer, as the index fetch does.
	 *
	 * A row is given its stripe reservation -- and so its row number and item
	 * pointer -- when it is buffered, not when the stripe is flushed. Between
	 * those two moments the row has an address that nothing on disk answers to,
	 * and a fetch by that address is not a fetch of a missing row.
	 *
	 * An AFTER INSERT ... FOR EACH ROW trigger lands exactly there (#179). The
	 * trigger machinery records the TID when it queues the event and re-fetches
	 * by it when the event fires, and after-row events fire in
	 * AfterTriggerEndQuery -- before ExecutorEnd, and so before
	 * finish_bulk_insert flushes the stripe. Every such trigger failed with
	 * "failed to fetch tuple1 for AFTER trigger", taking its own INSERT down
	 * with it.
	 *
	 * The buffered reader takes no locks and reads only process-local memory,
	 * so this costs a search of the pending stripe and never a flush: writing a
	 * partial stripe to satisfy a read would fragment storage for the sake of
	 * data already in hand.
	 */
	if (PgColumnarReadRowByNumber(rel, snapshot, rowNumber,
								slot->tts_values, slot->tts_isnull))
		ExecStoreVirtualTuple(slot);
	else if (PgColumnarBufferedRowByNumber(rel, rowNumber, snapshot,
										 slot->tts_values, slot->tts_isnull))
	{
		ExecStoreVirtualTuple(slot);
		pgcolumnar_slot_note_buffered(slot, rel, rowNumber);
	}
	else
		return false;

	/* the old row of an UPDATE: keep its key columns for the key test (Q7) */
	pgcolumnar_key_cache_fill(rel, rowNumber, slot);

	PgColumnarRowNumberToItemPointer(rowNumber, &slot->tts_tid);
	slot->tts_tableOid = RelationGetRelid(rel);
	PgColumnarSlotNoteScan(slot, rel, snapshot);

	return true;
}

static bool
pgcolumnar_tuple_tid_valid(TableScanDesc scan, ItemPointer tid)
{
	/*
	 * A TID scan asks this before it fetches a ctid it was given. A block
	 * holds offsets 1..COLUMNAR_VALID_ITEMPOINTER_OFFSETS, as
	 * PgColumnarRowNumberToItemPointer makes them. Offset 0 is no ctid at all
	 * and failed an assertion in the fetch; an offset past the last one read
	 * as a row of a later block, so '(0,292)' reached the row at (1,1)
	 * (#2058).
	 */
	return ItemPointerIsValid(tid) &&
		ItemPointerGetOffsetNumber(tid) <= COLUMNAR_VALID_ITEMPOINTER_OFFSETS;
}

/*
 * pgcolumnar_next_version
 *		The row number an UPDATE wrote row rowNumber's new version as, or 0
 *		when none did (#2095, section 6; a key UPDATE's too since #2425 B). The pointer is read as heap reads
 *		t_ctid, whoever wrote it: under a dirty snapshot, so an aborted writer's
 *		pointer is gone and an open writer's is followed to a version the
 *		caller's snapshot then judges.
 */
static uint64
pgcolumnar_next_version(uint64 storageId, uint64 rowNumber)
{
	SnapshotData dirty;
	PgColumnarRowForwardFate fate;

	/*
	 * #2425 M2: found by row number, so a version whose group an online
	 * rewrite retired still gives its user's pointer. A rewrite's own map is
	 * not a version: heap's VACUUM FULL cannot run beside an open cursor, and
	 * a cursor's row a rewrite moved stays as test/current_of.sh pins it.
	 */
	InitDirtySnapshot(dirty);
	if (!PgColumnarRowForwardFind(storageId, rowNumber, &dirty, &fate))
		return 0;
	return fate.updateNext;
}

/*
 * pgcolumnar_tuple_get_latest_tid
 *		The newest version of the row at `tid` that the scan's snapshot can see.
 *		A TID scan asks this for WHERE CURRENT OF, and currtid2() asks it too
 *		(#2100), each after table_tuple_get_latest_tid has range-checked the tid
 *		with tuple_tid_valid.
 *
 *		As heap_get_latest_tid does (#2513): walk the chain of versions from
 *		`tid` to its end, and leave `tid` at the last version on it that the
 *		scan's snapshot (rs_snapshot) can see. A version it cannot see, such as
 *		one a DELETE or another UPDATE removed, or one written by a later command
 *		or an open transaction, does not stop the walk, because a later version
 *		may still be visible; it just never becomes the answer. With no visible
 *		version past `tid`, `tid` stays where it is.
 *
 *		The chain is the forward pointers a non-key UPDATE records (#2095,
 *		section 6), read from the row_forward catalog only. Both callers begin
 *		the TID scan first, and scan_begin flushes this backend's delete marks
 *		for the relation, so the catalog holds this transaction's own pointers
 *		too: none is left only in the delete-vector buffer (measured: a walk
 *		that also read the buffer changed no result). It flushed the write
 *		buffer as well, so every version is on disk, and PgColumnarRowIsLive
 *		answers for it as the fetch that follows will. Row numbers only grow,
 *		so a pointer that does not move forward ends the walk, as a bogus
 *		t_ctid ends heap's.
 *
 *		A key UPDATE records its pointer too (#2425 phase B), so the walk goes
 *		on past it, and a second UPDATE ... WHERE CURRENT OF after it changes
 *		the new version, as heap's does. Pinned in test/current_of.sh.
 */
#define PGCOLUMNAR_LATEST_TID_MAX_HOPS 100000

static void
pgcolumnar_tuple_get_latest_tid(TableScanDesc scan, ItemPointer tid)
{
	Relation	rel = scan->rs_rd;
	Snapshot	snapshot = scan->rs_snapshot;
	uint64		storageId = PgColumnarStorageId(rel);
	uint64		row = PgColumnarItemPointerToRowNumber(tid);
	int			hops;

	for (hops = 0; hops < PGCOLUMNAR_LATEST_TID_MAX_HOPS; hops++)
	{
		uint64		next;

		CHECK_FOR_INTERRUPTS();
		next = pgcolumnar_next_version(storageId, row);
		if (next <= row)
			break;
		row = next;
		if (PgColumnarRowIsLive(rel, snapshot, row))
			PgColumnarRowNumberToItemPointer(row, tid);
	}
}

/*
 * pgcolumnar_moved_row_visible
 *		Whether a row that an online rewrite moved is, for `snapshot`, the row it
 *		was copied from (#2166). The snapshot cannot see the moved copy's group,
 *		which the rewrite's transaction wrote, so core would take the row for one
 *		another transaction changed: INSERT ... ON CONFLICT DO NOTHING at REPEATABLE
 *		READ or SERIALIZABLE raised 40001 for a row that had not changed.
 *
 *		The answer is yes only when all of these hold:
 *		- the snapshot is an MVCC snapshot (RI_FKey_check's SnapshotSelf never
 *		  gets here: it sees the committed rewrite);
 *		- the group's own xmin, the rewrite's transaction, committed and is the
 *		  one thing the snapshot cannot see;
 *		- every row the rewrite copied into the group was committed before the
 *		  snapshot: source_xmin, the newest of their xmins, precedes the
 *		  snapshot's xmin. A row committed after the snapshot makes it too new,
 *		  and the answer stays no;
 *		- the copy is live under SnapshotSelf, so a delete mark is never the
 *		  reason it is not visible.
 *
 *		Only this callback answers so. Scans read the old group, which the
 *		snapshot still sees, so they return each row once.
 */
static bool
pgcolumnar_moved_row_visible(Relation rel, uint64 rowNumber, Snapshot snapshot,
							 TransactionId groupXmin, FullTransactionId sourceXmin)
{
	if (!IsMVCCSnapshot(snapshot) || !TransactionIdIsNormal(snapshot->xmin))
		return false;
	if (!TransactionIdIsNormal(groupXmin) ||
		TransactionIdIsCurrentTransactionId(groupXmin) ||
		!TransactionIdDidCommit(groupXmin) ||
		!XidInMVCCSnapshot(groupXmin, snapshot))
		return false;
	if (!FullTransactionIdPrecedes(sourceXmin, PgColumnarFullXid(snapshot->xmin)))
		return false;
	return PgColumnarRowIsLive(rel, SnapshotSelf, rowNumber);
}

/*
 * pgcolumnar_row_satisfies_snapshot
 *		Can snapshot see row rowNumber? The answer of tuple_satisfies_snapshot,
 *		by row number, so the write paths can ask it of the crosscheck (#2462).
 *		On a "no", *xmin is the xid that inserted the row: this transaction's for
 *		a row it still buffers, else the row's group's, else invalid when no
 *		group holds the row.
 */
static bool
pgcolumnar_row_satisfies_snapshot(Relation rel, uint64 rowNumber, Snapshot snapshot,
								TransactionId *xmin)
{
	int			natts = RelationGetDescr(rel)->natts;
	Datum	   *values;
	bool	   *nulls;
	bool		buffered;

	*xmin = InvalidTransactionId;
	if (PgColumnarRowIsLive(rel, snapshot, rowNumber))
		return true;

	values = palloc(sizeof(Datum) * Max(natts, 1));
	nulls = palloc(sizeof(bool) * Max(natts, 1));
	buffered = PgColumnarBufferedRowByNumber(rel, rowNumber, snapshot, values, nulls);
	if (buffered)
	{
		pfree(values);
		pfree(nulls);
		return true;
	}

	/*
	 * Buffered, but written by this snapshot's own command or a later one
	 * (#2247): not visible, and this transaction's, which is what core reads
	 * xmin next to learn. Heap answers the same for its own row of the
	 * current command.
	 */
	if (PgColumnarBufferedRowByNumber(rel, rowNumber, SnapshotAny, values, nulls))
	{
		pfree(values);
		pfree(nulls);
		*xmin = GetCurrentTransactionId();
		return false;
	}
	pfree(values);
	pfree(nulls);

	{
		TransactionId groupXmin;
		bool		hasSource;
		FullTransactionId sourceXmin;

		if (PgColumnarRowGroupMoveInfo(PgColumnarStorageId(rel), rowNumber,
									   &groupXmin, &hasSource, &sourceXmin))
		{
			if (hasSource &&
				pgcolumnar_moved_row_visible(rel, rowNumber, snapshot, groupXmin, sourceXmin))
				return true;
		}
		else
			groupXmin = InvalidTransactionId;

		*xmin = groupXmin;
	}

	return false;
}

/*
 * pgcolumnar_tuple_satisfies_snapshot
 *		Can snapshot see the row the slot holds? (#2060)
 *
 *		This used to answer yes without looking. Core relies on the answer for
 *		INSERT ... ON CONFLICT DO NOTHING at REPEATABLE READ and SERIALIZABLE:
 *		when the snapshot cannot see the conflicting row, and another transaction
 *		inserted it, core raises a serialization failure. Answering yes skipped
 *		the row and committed instead.
 *
 *		The row is found by the slot's item pointer. A row still in this
 *		transaction's write buffer is visible: the transaction wrote it.
 *
 *		On a "no", the row group's xmin is kept in the slot, because core reads
 *		xmin next to decide whether the row is this transaction's own. When no
 *		row group holds the row, xmin stays invalid and getsysattr fails.
 */
static bool
pgcolumnar_tuple_satisfies_snapshot(Relation rel, TupleTableSlot *slot,
								  Snapshot snapshot)
{
	TransactionId xmin;

	if (pgcolumnar_row_satisfies_snapshot(rel,
										PgColumnarItemPointerToRowNumber(&slot->tts_tid),
										snapshot, &xmin))
		return true;
	if (slot->tts_ops == &PgColumnarSlotOps)
		((PgColumnarSlot *) slot)->xmin = xmin;
	return false;
}

/*
 * pgcolumnar_crosscheck_refuses
 *		A foreign-key action at REPEATABLE READ or SERIALIZABLE finds its rows at
 *		the latest snapshot and passes the transaction snapshot as crosscheck
 *		(#2462). A row the crosscheck cannot see was committed after the
 *		transaction began, and changing it would change a row the transaction
 *		never saw. heap_delete and heap_update return TM_Updated for it, before
 *		they change anything, and the executor raises 40001. So does this, and
 *		the callers ask it before any delete mark, new version or lock.
 *
 *		tmfd as heap fills it: ctid the row's own tid (it was not updated
 *		anywhere), xmax the row's update xid, which for a row no one changed is
 *		invalid, and cmax invalid.
 */
static bool
pgcolumnar_crosscheck_refuses(Relation rel, ItemPointer tid, Snapshot crosscheck,
							TM_FailureData *tmfd)
{
	TransactionId xmin;

	if (crosscheck == InvalidSnapshot)
		return false;
	if (pgcolumnar_row_satisfies_snapshot(rel, PgColumnarItemPointerToRowNumber(tid),
										crosscheck, &xmin))
		return false;

	ItemPointerCopy(tid, &tmfd->ctid);
	tmfd->xmax = InvalidTransactionId;
	tmfd->cmax = InvalidCommandId;
	return true;
}

/*
 * pgcolumnar_index_delete_tuples
 *		Opportunistic index tuple deletion. An index entry is deletable exactly
 *		when its row is no longer visible, i.e. PgColumnarReadRowByNumber cannot
 *		return it (deleted via the delete vector). Reporting deletability by actual
 *		liveness is required for correctness: nbtree's deletion pass (including
 *		bottom-up deletion of duplicate keys, which a same-key UPDATE produces)
 *		marks candidate items and calls this callback as the authority; leaving a
 *		genuinely dead item marked non-deletable would make nbtree assert
 *		(ndeletable > 0 || nupdatable > 0). Entries left in place are still
 *		filtered on fetch, so either way is correct. The snapshot conflict horizon
 *		of a removal is the newest transaction that could have deleted one of
 *		the rows (#2645): a standby query with an older snapshot may still need
 *		the entry.
 */
#if PG_VERSION_NUM < 140000
/*
 * PG13 spelling of the same policy: the callback is
 * compute_xid_horizon_for_tuples, which reports the snapshot conflict horizon
 * for a batch of index tuples the caller would like to remove. We never remove
 * index entries opportunistically, so an invalid (no-conflict) horizon is the
 * correct and always-safe answer.
 */
static TransactionId
pgcolumnar_compute_xid_horizon_for_tuples(Relation rel, ItemPointerData *tids,
										int nitems)
{
	return InvalidTransactionId;
}
#else
static TransactionId
pgcolumnar_index_delete_tuples(Relation rel, TM_IndexDeleteOp *delstate)
{
	/*
	 * The question here is "is this entry dead to EVERYONE", not "is this row
	 * invisible to me". nbtree acts on the answer in _bt_delitems_delete, which
	 * removes the items from the leaf page physically, inside a critical
	 * section, WAL-logged. Nothing restores them, and an abort does not.
	 *
	 * heapam answers from a global visibility test (InitNonVacuumableSnapshot
	 * over GlobalVisTestFor). This used to answer from the calling backend's
	 * MVCC snapshot, which is a different question with a different answer: a
	 * row the current, still-uncommitted transaction has deleted reads as "not
	 * live" while remaining live to everyone else, and PgColumnarRowIsLive
	 * consults this backend's unflushed delete buffer as well. Entries for live
	 * rows were therefore erased. Measured on 400 live rows churned on a
	 * non-indexed column: an index scan reached 0 of them after a ROLLBACK, and
	 * 228 of 400 after a COMMIT, while `count(*)` at shipped defaults answered
	 * 228 through an index-only scan and `count(b)` answered 400 through the
	 * columnar scan, on the same table in the same session.
	 *
	 * Native storage carries no per-row xid to compare against a global horizon:
	 * the delete vector is a bitmap, and its visibility comes from the MVCC
	 * catalog rows that hold it. So this cannot prove global deadness, and it
	 * vouches for nothing instead.
	 *
	 * For a bottom-up caller that is free: the work is speculative by contract,
	 * and _bt_delitems_delete_check returns cleanly on an empty deltids array
	 * (its Assert there is Assert(delstate->bottomup)). The cost is that version
	 * churn no longer reclaims leaf space on a columnar table, so such an index
	 * grows where it used to be compacted. That is a space cost, not an answer.
	 *
	 * A simple-deletion caller has already marked its entries knowndeletable
	 * from LP_DEAD hints and is not asking us to discover anything, so its marks
	 * are left exactly as they arrived. Zeroing ndeltids there would be wrong
	 * twice over: it would discard the caller's own findings and trip that
	 * Assert.
	 */
	if (delstate->bottomup)
	{
		delstate->ndeltids = 0;
		return InvalidTransactionId;
	}

	/*
	 * The marks come from PgColumnarRowDeadToAll. A standby snapshot that does
	 * not see every deleter it accepted may still need one of the entries.
	 */
	return PgColumnarNewestDeadHorizon();
}
#endif

/*
 * Speculative insertion, which INSERT ... ON CONFLICT uses whenever an arbiter
 * index exists (#1341). docs/limitations.md promised DO NOTHING "works", and it
 * raised 0A000 on any table with a unique index, which is the only table ON
 * CONFLICT arbitrates on.
 *
 * The executor's pre-check already skips a conflict it can see, without
 * inserting. What reaches here is a row that looked free: insert it as an
 * ordinary row, and if the arbiter index then reports a conflict (a concurrent
 * inserter won), withdraw it again by marking it deleted.
 *
 * NO SPECULATIVE TOKEN. Heap stamps the token so a waiter can wait on the
 * insertion rather than on the whole transaction. Here a waiter waits on the
 * transaction, which is correct and only coarser. The same unique-key lock the
 * ordinary insert takes (issue #5) serialises two inserters of one key.
 *
 * WITHDRAWN, NOT "SUPER-DELETED". Heap makes an aborted speculative tuple
 * invisible to everyone at once. A delete mark is transactional, but the row was
 * never visible outside this transaction, and it commits or aborts together
 * with the mark. So no other session can ever see it, and this one never does
 * either, since the executor does not return a withdrawn row.
 *
 * After a withdrawal DO UPDATE goes on to lock the existing row (#2095). So the
 * withdrawn row must hold no lock that the existing row's writer can need, and
 * nobody must wait for it: see pgcolumnar_tuple_complete_speculative (#2736).
 */
static void
pgcolumnar_tuple_insert_speculative(Relation rel, TupleTableSlot *slot,
								  CommandId cid, COLUMNAR_TABLE_OPTIONS options,
								  struct BulkInsertStateData *bistate,
								  uint32 specToken)
{
	PgColumnarUniqueAttemptStart();
	pgcolumnar_tuple_insert(rel, slot, cid, options, bistate);
	PgColumnarUniqueAttemptRow(PgColumnarItemPointerToRowNumber(&slot->tts_tid));
}

static void
pgcolumnar_tuple_complete_speculative(Relation rel, TupleTableSlot *slot,
									uint32 specToken, bool succeeded)
{
	if (succeeded)
		return;

	/*
	 * The row may still be buffered, and a delete mark needs the row group
	 * that covers it. Flush first, as the projection back-fill does before it
	 * reads this transaction's rows.
	 */
	PgColumnarFlushWriteStateForRelation(RelationGetRelid(rel));
	PgColumnarMarkRowDeleted(rel, PgColumnarItemPointerToRowNumber(&slot->tts_tid),
							 GetCurrentCommandId(false), PGCOLUMNAR_ROW_MARK_DELETE);

	/*
	 * Give the key's buckets back (#2736). The mark goes to the catalog first:
	 * another session's check finds the row's index entry, and without the mark
	 * it would wait for this transaction to end.
	 */
	PgColumnarFlushDeleteVectorForRelation(rel);
	PgColumnarUniqueAttemptWithdraw(PgColumnarItemPointerToRowNumber(&slot->tts_tid));
}

/*
 * pgcolumnar_flush_if_buffered
 *		A delete mark needs the row group that covers its row, and a row this
 *		backend still buffers has none: an AFTER INSERT trigger that deletes or
 *		updates NEW through an index scan fetches it from the buffer, since the
 *		inserting statement's flush comes at its ExecutorEnd, after its
 *		triggers. Flush first, as a scan's scan_begin and the speculative
 *		withdrawal do. Only for a buffered row, so an UPDATE whose new versions
 *		are buffered does not write a row group per updated row.
 */
static void
pgcolumnar_flush_if_buffered(Relation rel, uint64 rowNumber)
{
	if (PgColumnarRowIsBuffered(rel, rowNumber))
		PgColumnarFlushWriteStateForRelation(RelationGetRelid(rel));
}

/*
 * THE CARRIED RECORD (#2095, section 6, K1). pgcolumnar_records_may_exist says
 * whether storageId can have any record under snapshot, once per statement
 * rather than once per row: a bulk DELETE then costs no catalog probe per row.
 * Two MVCC snapshots in one transaction with the same xmin, xmax, in-progress
 * sets (xip and subxip, and whether subxip overflowed) and curcid see the
 * same transactions as committed and the same own commands, so they see the
 * same records. The cache compares all of that. It once keyed on the
 * snapshot's xact completion count instead, but CopySnapshot zeroes that
 * count, the executor's snapshot is a copy, and the cache never hit: a bulk
 * DELETE paid a catalog probe per row (#2095 review, finding 5).
 */
#if PG_VERSION_NUM >= 170000
#define PGC_TAM_MY_LXID (MyProc->vxid.lxid)
#else
#define PGC_TAM_MY_LXID (MyProc->lxid)
#endif

static struct
{
	bool		valid;
	bool		any;
	uint64		storageId;
	TransactionId xmin;
	TransactionId xmax;
	CommandId	curcid;
	LocalTransactionId lxid;
	bool		suboverflowed;
	uint32		xcnt;
	int32		subxcnt;
	TransactionId *xip;			/* copies, in TopMemoryContext */
	TransactionId *subxip;
	uint32		maxXip;
	int32		maxSubxip;
}			pgcolumnar_record_cache;

/* does snapshot see what the cached one saw? */
static bool
pgcolumnar_record_cache_matches(uint64 storageId, Snapshot snapshot)
{
	int32		subxcnt = PgColumnarSnapshotSubxids(snapshot);

	return pgcolumnar_record_cache.valid &&
		snapshot->snapshot_type == SNAPSHOT_MVCC &&
		pgcolumnar_record_cache.storageId == storageId &&
		pgcolumnar_record_cache.lxid == PGC_TAM_MY_LXID &&
		pgcolumnar_record_cache.curcid == snapshot->curcid &&
		pgcolumnar_record_cache.xmin == snapshot->xmin &&
		pgcolumnar_record_cache.xmax == snapshot->xmax &&
		pgcolumnar_record_cache.suboverflowed == snapshot->suboverflowed &&
		pgcolumnar_record_cache.xcnt == snapshot->xcnt &&
		pgcolumnar_record_cache.subxcnt == subxcnt &&
		(snapshot->xcnt == 0 ||
		 memcmp(pgcolumnar_record_cache.xip, snapshot->xip,
				sizeof(TransactionId) * snapshot->xcnt) == 0) &&
		(subxcnt <= 0 ||
		 memcmp(pgcolumnar_record_cache.subxip, snapshot->subxip,
				sizeof(TransactionId) * subxcnt) == 0);
}

static void
pgcolumnar_record_cache_store(uint64 storageId, Snapshot snapshot, bool any)
{
	int32		subxcnt = PgColumnarSnapshotSubxids(snapshot);

	pgcolumnar_record_cache.valid = false;
	if (snapshot->snapshot_type != SNAPSHOT_MVCC)
		return;
	if (snapshot->xcnt > pgcolumnar_record_cache.maxXip)
	{
		uint32		n = Max(snapshot->xcnt, 64);

		pgcolumnar_record_cache.xip = pgcolumnar_record_cache.xip == NULL
			? MemoryContextAlloc(TopMemoryContext, sizeof(TransactionId) * n)
			: repalloc(pgcolumnar_record_cache.xip, sizeof(TransactionId) * n);
		pgcolumnar_record_cache.maxXip = n;
	}
	if (subxcnt > pgcolumnar_record_cache.maxSubxip)
	{
		int32		n = Max(subxcnt, 64);

		pgcolumnar_record_cache.subxip = pgcolumnar_record_cache.subxip == NULL
			? MemoryContextAlloc(TopMemoryContext, sizeof(TransactionId) * n)
			: repalloc(pgcolumnar_record_cache.subxip, sizeof(TransactionId) * n);
		pgcolumnar_record_cache.maxSubxip = n;
	}
	if (snapshot->xcnt > 0)
		memcpy(pgcolumnar_record_cache.xip, snapshot->xip,
			   sizeof(TransactionId) * snapshot->xcnt);
	if (subxcnt > 0)
		memcpy(pgcolumnar_record_cache.subxip, snapshot->subxip,
			   sizeof(TransactionId) * subxcnt);
	pgcolumnar_record_cache.any = any;
	pgcolumnar_record_cache.storageId = storageId;
	pgcolumnar_record_cache.lxid = PGC_TAM_MY_LXID;
	pgcolumnar_record_cache.curcid = snapshot->curcid;
	pgcolumnar_record_cache.xmin = snapshot->xmin;
	pgcolumnar_record_cache.xmax = snapshot->xmax;
	pgcolumnar_record_cache.suboverflowed = snapshot->suboverflowed;
	pgcolumnar_record_cache.xcnt = snapshot->xcnt;
	pgcolumnar_record_cache.subxcnt = subxcnt;
	pgcolumnar_record_cache.valid = true;
}

static bool
pgcolumnar_records_may_exist(uint64 storageId, Snapshot snapshot)
{
	bool		any;

	if (snapshot == NULL)
		snapshot = GetActiveSnapshot();
	if (pgcolumnar_record_cache_matches(storageId, snapshot))
		return pgcolumnar_record_cache.any;

	any = PgColumnarRowLockRecordPresent() &&
		PgColumnarRowLockRecordAny(storageId, snapshot);
	pgcolumnar_record_cache_store(storageId, snapshot, any);
	return any;
}

/*
 * pgcolumnar_wait_carried
 *		A DELETE or key UPDATE of row rowNumber waits for each KeyShare holder
 *		carried to it that is still in progress (section 6, "the tester"). There
 *		is no walk: each UPDATE carried the holders forward, so a hot row costs
 *		what a cold one does.
 *
 *		Reads row_lock_record under GetLatestSnapshot() (#2474 review): ON
 *		CONFLICT DO UPDATE can update a conflicting row whose creating non-key
 *		UPDATE (and its carried record) committed after the statement's
 *		snapshot, so the caller's snapshot would miss the record.
 */
static void
pgcolumnar_wait_carried(Relation rel, uint64 storageId, uint64 rowNumber,
						Snapshot snapshot, ItemPointer tid, XLTW_Oper oper)
{
	TransactionId *xids = NULL;
	int			n = 0;
	int			i;
	Snapshot	latest;

	(void) snapshot;
	PushActiveSnapshot(GetLatestSnapshot());
	latest = GetActiveSnapshot();
	if (pgcolumnar_records_may_exist(storageId, latest))
		n = PgColumnarRowLockRecordRead(storageId, rowNumber, latest, &xids);
	PopActiveSnapshot();

	for (i = 0; i < n; i++)
		if (!TransactionIdIsCurrentTransactionId(xids[i]) &&
			TransactionIdIsInProgress(xids[i]))
			XactLockTableWait(xids[i], rel, tid, oper);
	if (xids != NULL)
		pfree(xids);
}

/*
 * pgcolumnar_carried_holder
 *		The first KeyShare holder carried to row rowNumber that is another
 *		transaction still in progress, or InvalidTransactionId (#2557). A writer
 *		takes its published mark back before it waits for one, as it does before
 *		it waits for a tag (#2471 review, B3).
 */
static TransactionId
pgcolumnar_carried_holder(uint64 storageId, uint64 rowNumber)
{
	TransactionId *xids = NULL;
	TransactionId found = InvalidTransactionId;
	int			n = 0;
	int			i;

	PushActiveSnapshot(GetLatestSnapshot());
	if (pgcolumnar_records_may_exist(storageId, GetActiveSnapshot()))
		n = PgColumnarRowLockRecordRead(storageId, rowNumber, GetActiveSnapshot(),
										&xids);
	PopActiveSnapshot();

	for (i = 0; i < n && !TransactionIdIsValid(found); i++)
		if (!TransactionIdIsCurrentTransactionId(xids[i]) &&
			TransactionIdIsInProgress(xids[i]))
			found = xids[i];
	if (xids != NULL)
		pfree(xids);
	return found;
}

/*
 * pgcolumnar_capture_holders
 *		For a non-key UPDATE of oldRowNumber: the KeyShare holders of its tag,
 *		and the holders carried to it that are still in progress (section 6,
 *		"the carried record"). Either a holder's tag came before this capture,
 *		so it is here, or its read came after the writer's mark, so it follows
 *		the forward pointer. Returns how many, in *xids.
 *
 *		Reads row_lock_record under GetLatestSnapshot() (#2474 review) for the
 *		same reason as pgcolumnar_wait_carried: a non-key ON CONFLICT DO UPDATE
 *		must not drop holders carried by a concurrent UPDATE that committed
 *		after the statement's snapshot.
 */
static int
pgcolumnar_capture_holders(Relation rel, uint64 storageId, uint64 oldRowNumber,
						   Snapshot snapshot, TransactionId **xids)
{
	TransactionId *carried = NULL;
	Snapshot	latest;
	int			n;
	int			m = 0;
	int			i;
	int			j;

	(void) snapshot;
	*xids = NULL;
	if (!PgColumnarRowLockRecordPresent())
		return 0;
	n = PgColumnarRowTagHolders(rel, oldRowNumber, xids);
	PgColumnarRowLockHold();	/* a locker here must follow the pointer */

	PushActiveSnapshot(GetLatestSnapshot());
	latest = GetActiveSnapshot();
	if (pgcolumnar_records_may_exist(storageId, latest))
		m = PgColumnarRowLockRecordRead(storageId, oldRowNumber, latest, &carried);
	PopActiveSnapshot();
	if (m == 0)
	{
		if (carried != NULL)
			pfree(carried);
		return n;
	}

	*xids = *xids == NULL ? palloc(sizeof(TransactionId) * m)
		: repalloc(*xids, sizeof(TransactionId) * (n + m));
	for (i = 0; i < m; i++)
	{
		bool		dup = false;

		if (TransactionIdIsCurrentTransactionId(carried[i]) ||
			!TransactionIdIsInProgress(carried[i]))
			continue;
		for (j = 0; j < n && !dup; j++)
			dup = TransactionIdEquals((*xids)[j], carried[i]);
		if (!dup)
			(*xids)[n++] = carried[i];
	}
	pfree(carried);
	return n;
}

static bool pgcolumnar_own_mark(Relation rel, uint64 storageId, uint64 rowNumber,
								CommandId *cid);

/*
 * #2425 E: A WRITER DECIDES BEFORE IT WRITES.
 *
 * heap_update and heap_delete look at the old tuple before they change
 * anything, and report a version another transaction has replaced as
 * TM_Updated, with tmfd->ctid its next version, or TM_Deleted. Under READ
 * COMMITTED the executor then locks the last version with
 * TUPLE_LOCK_FLAG_FIND_LAST_VERSION, rechecks its WHERE (EvalPlanQual) and
 * writes that version (nodeModifyTable.c, ExecUpdate and ExecDelete). A
 * columnar writer marked the row first and raised 40001 when the other writer
 * committed. Now it checks first, in pgcolumnar_write_precheck:
 *
 *	G1. A row this transaction's own command marked is TM_SelfModified, with
 *		cmax that command, as heap gives: the executor raises 27000 when the
 *		command is a later one (a BEFORE trigger, a volatile function).
 *	E1. Another transaction still writing the row: wait for it.
 *	E2. The row's group pin, taken and given back: it waits out an online
 *		rewrite still open, which holds the pin to its commit. The writer
 *		takes it again to keep, just before its mark (#2543,
 *		pgcolumnar_pin_mark_group).
 *	E3. A row the latest snapshot no longer shows live: its fate
 *		(pgcolumnar_row_fate) gives TM_Deleted, or TM_Updated with the next
 *		version, the moved-partitions marker, or the row's own tid when no next
 *		version is known. PgColumnarTupleLockLive follows the same fate, and
 *		raises 40001 itself where it knows no next version.
 *
 * A writer that commits after the precheck is met where the mark is
 * published (pgcolumnar_publish_mark, pgcolumnar_wait_flushed_mark): the
 * writer takes its mark back (PgColumnarUnmarkRowDeleted and
 * PgColumnarRowMarkWithdraw) and returns the same result (E4). A backend that
 * saw the withdrawn mark and waited on this transaction reads the row again
 * when it wakes, as every wait here does.
 */

/*
 * THE LIVENESS MEMO (E3's cost). A latest-snapshot read of the row's group
 * and its delete_vector row per written row is a catalog read per row, which
 * cost a 1M-row UPDATE several times its own time when step 6 measured it.
 * The answer for one group changes only when a transaction ends, which raises
 * the xact completion count GetLatestSnapshot reports (CopySnapshot zeroes it,
 * so it is read from the latest snapshot itself, not a copy), or when this
 * transaction marks rows, which the own-mark check G1 answers first. So the
 * group's merged marks are kept with the count, this transaction, its
 * subtransaction and the group's row range. A miss reads them again, after the
 * pin pass E2. The subtransaction test is belt-and-braces: an aborted
 * subtransaction's flushed marks vanish, but it took an xid to flush them, and
 * the abort of a subtransaction with an xid raises the completion count too
 * (XidCacheRemoveRunningXids, procarray.c, PG 15 to 19), so the count alone
 * already invalidates the memo (#2471 review).
 *
 * AN OPEN REWRITE'S PIN (#2471 review, B2). An online rewrite takes a group's
 * pin before it commits, which moves no completion count, and a writer must
 * wait for that pin (E2) however it knows the group. So the memo keeps the
 * count of group pins rewrites have taken (PgColumnarRowMarkRewritePinCount),
 * read before the pin pass that precedes its read, and is used only while
 * that count stands. A rewrite counts once it holds the pin, so a pin held
 * before the count was read is one the pass waited for, and one granted after
 * it moves the count and sends the next row to the pass. The count is shared
 * by every table: a rewrite elsewhere costs one read of the group per pin.
 * Uncontended, the check is one atomic load. 64 bits do not wrap. Without the
 * shared table (no shared_preload_libraries) there is no count, and no memo.
 */
static struct
{
	bool		valid;
	LocalTransactionId lxid;
	SubTransactionId subid;
	uint64		completions;
	uint64		rewritePins;
	uint64		storageId;
	uint64		firstRow;
	uint64		rowCount;
	char	   *mask;
	uint32		maskLen;
	MemoryContext cx;
}			write_live_memo;

/* snapshots pgcolumnar_write_live took in this backend, for the tests (#2597) */
static uint64 write_live_snapshots = 0;

uint64
PgColumnarWriteLiveSnapshots(void)
{
	return write_live_snapshots;
}

/*
 * pgcolumnar_completion_count
 *		How many transactions with an xid have ended, as GetLatestSnapshot would
 *		report it, without taking ProcArrayLock: writers ask once or twice per
 *		row, and the shared lock alone held concurrent writers back (#2597).
 *
 *		The count moves under that lock, held exclusively, before the ended
 *		transaction's callbacks run and its locks go. So whoever saw its mark or
 *		its lock gone reads the new count here. One read before the count moves is
 *		a snapshot taken before that transaction ended. The barrier keeps the read
 *		after the caller's own publish. A 32-bit machine could read half of the
 *		count, so it asks for the snapshot.
 */
static inline uint64
pgcolumnar_completion_count(void)
{
#if SIZEOF_VOID_P < 8
	return GetLatestSnapshot()->snapXactCompletionCount;
#else
	pg_memory_barrier();
#if PG_VERSION_NUM >= 170000
	return *((volatile uint64 *) &TransamVariables->xactCompletionCount);
#else
	return *((volatile uint64 *) &ShmemVariableCache->xactCompletionCount);
#endif
#endif
}

/*
 * pgcolumnar_write_live
 *		Is row live at the latest snapshot, for a writer about to change it?
 *		This transaction's own rows count as live: its own marks are G1's.
 */
static bool
pgcolumnar_write_live(Relation rel, uint64 storageId, uint64 row)
{
	Snapshot	latest;
	uint64		completions = pgcolumnar_completion_count();
	uint64		rewritePins = PgColumnarRowMarkRewritePinCount();
	NativeRowGroupMetadata *rg;
	Snapshot	catalog;
	List	   *marks;
	ListCell   *lc;
	MemoryContext old;
	uint32		len;

	if (write_live_memo.valid && completions != 0 &&
		write_live_memo.lxid == PGC_TAM_MY_LXID &&
		write_live_memo.subid == GetCurrentSubTransactionId() &&
		write_live_memo.completions == completions &&
		write_live_memo.rewritePins == rewritePins &&
		write_live_memo.storageId == storageId &&
		row >= write_live_memo.firstRow &&
		row - write_live_memo.firstRow < write_live_memo.rowCount)
		return !dv_row_deleted(write_live_memo.mask, write_live_memo.maskLen,
							   row - write_live_memo.firstRow);

	/* E2: the pin first, then the read (step 5's order, D2) */
	write_live_snapshots++;
	latest = GetLatestSnapshot();
	PushActiveSnapshot(latest);
	rg = PgColumnarLookupRowGroup(storageId,
								  PgColumnarCatalogSnapshot(GetActiveSnapshot()), row);
	PopActiveSnapshot();
	if (rg == NULL)
		return PgColumnarRowIsBuffered(rel, row);
	PgColumnarRowGroupPinPass(storageId, rg->groupNumber);

	latest = GetLatestSnapshot();
	completions = latest->snapXactCompletionCount;
	PushActiveSnapshot(latest);
	catalog = PgColumnarCatalogSnapshot(GetActiveSnapshot());
	rg = PgColumnarLookupRowGroup(storageId, catalog, row);
	if (rg == NULL)
	{
		PopActiveSnapshot();
		write_live_memo.valid = false;
		return PgColumnarRowIsBuffered(rel, row);
	}

	if (write_live_memo.cx == NULL)
		write_live_memo.cx = AllocSetContextCreate(TopMemoryContext,
												   "columnar write liveness",
												   ALLOCSET_SMALL_SIZES);
	MemoryContextReset(write_live_memo.cx);
	write_live_memo.valid = false;
	len = (uint32) ((rg->rowCount + 7) / 8);
	write_live_memo.mask = MemoryContextAllocZero(write_live_memo.cx, Max(len, 1));
	write_live_memo.maskLen = len;
	old = MemoryContextSwitchTo(write_live_memo.cx);
	marks = PgColumnarReadDeleteVectorListQuiet(storageId, rg->groupNumber, catalog);
	MemoryContextSwitchTo(old);
	PopActiveSnapshot();
	foreach(lc, marks)
	{
		DeleteVectorMetadata *dv = (DeleteVectorMetadata *) lfirst(lc);
		uint32		i;

		for (i = 0; i < len && i < dv->bitmapLen; i++)
			write_live_memo.mask[i] |= dv->bitmap[i];
	}
	write_live_memo.lxid = PGC_TAM_MY_LXID;
	write_live_memo.subid = GetCurrentSubTransactionId();
	write_live_memo.completions = completions;
	write_live_memo.rewritePins = rewritePins;
	write_live_memo.storageId = storageId;
	write_live_memo.firstRow = rg->firstRowNumber;
	write_live_memo.rowCount = rg->rowCount;
	write_live_memo.valid = completions != 0 && PgColumnarRowMarkAvailable();
	return !dv_row_deleted(write_live_memo.mask, len, row - rg->firstRowNumber);
}

/*
 * PgColumnarWriteRowLive
 *		pgcolumnar_write_live for PgColumnarSerializeRowNow, which asks with the
 *		row's bucket held (#2589). A miss waits for an online rewrite's pin of the
 *		group (E2). That is no new wait under the bucket: both callers go on to
 *		pgcolumnar_pin_mark_group, which waits for the same pin.
 */
bool
PgColumnarWriteRowLive(Relation rel, uint64 storageId, uint64 rowNumber)
{
	return pgcolumnar_write_live(rel, storageId, rowNumber);
}

/*
 * pgcolumnar_row_fate
 *		What became of a row that another, committed, transaction changed, read
 *		at the latest snapshot: the kind of its mark (DELETE, MOVE, UPDATE,
 *		NOKEY), or REWRITTEN, and *next, the version a user's UPDATE wrote or
 *		the row an online rewrite moved it to, or 0 when none is known.
 *
 *		A row whose group is gone was in a group an online rewrite retired
 *		(#2425 M1-M4). row_forward, found by row number, still holds the user's
 *		pointer, which comes first, and the rewrite's map: the row moved
 *		(REWRITTEN), or the kind of the mark that removed it before the rewrite
 *		(G2: a DELETE gives TM_Deleted, as on heap). Nothing at all, as in the
 *		upgrade window, gives the kind hint the caller has, or UNKNOWN.
 */
static uint8
pgcolumnar_row_fate(uint64 storageId, uint64 row, uint8 hint, uint64 *next)
{
	NativeRowGroupMetadata *rg;
	Snapshot	catalog;
	uint8		kind = PGCOLUMNAR_ROW_MARK_UNKNOWN;
	PgColumnarRowForwardFate f;

	*next = 0;
	PushActiveSnapshot(GetLatestSnapshot());
	catalog = PgColumnarCatalogSnapshot(GetActiveSnapshot());
	rg = PgColumnarLookupRowGroup(storageId, catalog, row);
	if (rg != NULL)
	{
		kind = PgColumnarDeleteVectorRowKind(storageId, rg->groupNumber,
											 row - rg->firstRowNumber, catalog);
		if ((kind == PGCOLUMNAR_ROW_MARK_NOKEY || kind == PGCOLUMNAR_ROW_MARK_UPDATE) &&
			PgColumnarRowForwardFind(storageId, row, catalog, &f))
			*next = f.updateNext;
	}
	else if (PgColumnarRowForwardFind(storageId, row, catalog, &f))
	{
		if (f.updateNext != 0)
		{
			kind = f.mapped && f.mapKind == PGCOLUMNAR_ROW_MARK_NOKEY
				? PGCOLUMNAR_ROW_MARK_NOKEY : PGCOLUMNAR_ROW_MARK_UPDATE;
			*next = f.updateNext;
		}
		else if (f.rewriteNext != 0)
		{
			kind = PGCOLUMNAR_ROW_MARK_REWRITTEN;
			*next = f.rewriteNext;
		}
		else
			kind = f.mapKind;
	}
	PopActiveSnapshot();
	if (kind == PGCOLUMNAR_ROW_MARK_UNKNOWN)
		kind = hint;
	/* a test pauses here, before the caller goes on to the moved row */
	if (kind == PGCOLUMNAR_ROW_MARK_REWRITTEN)
		PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_REWRITTEN);
	return kind;
}

/*
 * pgcolumnar_gone_write
 *		E3: the result tuple_update or tuple_delete reports for a row another
 *		transaction changed and committed, as heap fills tmfd before it changes
 *		anything. xmax is the writer waited for, when there was one.
 */
static TM_Result
pgcolumnar_gone_write(uint64 storageId, uint64 row, ItemPointer tid,
					  TransactionId xmax, TM_FailureData *tmfd)
{
	uint64		next;
	uint8		kind = pgcolumnar_row_fate(storageId, row,
										   PGCOLUMNAR_ROW_MARK_UNKNOWN, &next);

	ItemPointerCopy(tid, &tmfd->ctid);
	tmfd->xmax = xmax;
	tmfd->cmax = InvalidCommandId;
	if (kind == PGCOLUMNAR_ROW_MARK_DELETE)
		return TM_Deleted;
	if (kind == PGCOLUMNAR_ROW_MARK_MOVE)
		ItemPointerSetMovedPartitions(&tmfd->ctid);
	else if (next != 0)
		PgColumnarRowNumberToItemPointer(next, &tmfd->ctid);
	return TM_Updated;
}

static TransactionId pgcolumnar_flushed_mark_writer(Relation rel, uint64 storageId,
													uint64 rowNumber);

/*
 * pgcolumnar_write_precheck
 *		G1 and E1-E3 above, for the row at tid. False: write it. True:
 *		*result is the answer, and nothing was written.
 */
static bool
pgcolumnar_write_precheck(Relation rel, ItemPointer tid, XLTW_Oper oper,
						  TM_FailureData *tmfd, TM_Result *result)
{
	uint64		row = PgColumnarItemPointerToRowNumber(tid);
	uint64		storageId = PgColumnarStorageId(rel);
	TransactionId waited = InvalidTransactionId;
	CommandId	markCid;

	if (pgcolumnar_own_mark(rel, storageId, row, &markCid))
	{
		ItemPointerCopy(tid, &tmfd->ctid);
		tmfd->xmax = GetCurrentTransactionId();
		tmfd->cmax = markCid;
		*result = TM_SelfModified;
		return true;
	}

	for (;;)
	{
		TransactionId xwait = InvalidTransactionId;
		uint8		kind;
		uint64		forward;

		if (!(PgColumnarRowMarkLookup(storageId, row, &xwait, &kind, &forward) &&
			  !TransactionIdIsCurrentTransactionId(xwait) &&
			  TransactionIdIsInProgress(xwait)))
			xwait = pgcolumnar_flushed_mark_writer(rel, storageId, row);
		else if (PgColumnarRowTagHeldAgainst(rel, row, kind))
			break;				/* B3: that writer waits for this one's lock */
		if (!TransactionIdIsValid(xwait))
			break;
		/* the kind it published is not read: it may take its mark back (E4) */
		XactLockTableWait(xwait, rel, tid, oper);
		waited = xwait;
	}

	if (pgcolumnar_write_live(rel, storageId, row))
		return false;
	*result = pgcolumnar_gone_write(storageId, row, tid, waited, tmfd);
	return true;
}

/*
 * pgcolumnar_wait_flushed_mark
 *		Wait for another transaction still in progress whose mark of the row is
 *		flushed to the catalog (#2095 section 5: writers read the catalog with
 *		SnapshotDirty too). The caller has published its own mark first. A flush
 *		writes the catalog row before it removes its entries, so either the other
 *		writer's entry was in the table, and the publish waited for it, or its
 *		catalog row is here. If the other writer committed, the row has a newer
 *		version: 40001, as for an entry. If it aborted, the row is live.
 *
 *		Without this, a DELETE whose statement flushed its marks part way (a
 *		nested read) and a second DELETE of the same rows deadlocked: the second
 *		marked the first's next row, and the first's flush waited for the
 *		second's group lock (index_only, #2095 step 6).
 *
 *		THE FILTER. A dirty read per row cost a 1M-row UPDATE 4.3 s -> 19.5 s.
 *		A flush takes its group's lock (class 101) before it writes the catalog
 *		row and holds it to commit. So when no other transaction holds that
 *		lock, no other transaction still in progress has a flushed mark in the
 *		group. That answer stays true until a flush removes entries, which
 *		raises the flush count first; so it is cached with the count it was
 *		read under. The count is read before the lock test: a flush that takes
 *		the lock after the test raises the count after it too (step 6 review,
 *		F2). No arm reaches that window: COUNTAFTER survives.
 */
static uint64 flushed_mark_storage;
static uint64 flushed_mark_group;
static uint64 flushed_mark_count;
static bool flushed_mark_free = false;

static TransactionId
pgcolumnar_flushed_mark_writer(Relation rel, uint64 storageId, uint64 rowNumber)
{
	SnapshotData dirty;
	TransactionId xwait;
	uint64		count = PgColumnarRowMarkFlushCount();
	uint64		group;

	if (PgColumnarDeleteVectorGroupOf(rel, storageId, rowNumber, &group))
	{
		if (flushed_mark_free && flushed_mark_storage == storageId &&
			flushed_mark_group == group && flushed_mark_count == count)
			return InvalidTransactionId;
		if (!PgColumnarChunkGroupBusy(storageId, group))
		{
			flushed_mark_storage = storageId;
			flushed_mark_group = group;
			flushed_mark_count = count;
			flushed_mark_free = true;
			return InvalidTransactionId;
		}
	}

	InitDirtySnapshot(dirty);
	(void) PgColumnarRowIsLive(rel, &dirty, rowNumber);	/* the marker only (#2722) */
	xwait = dirty.xmax;
	if (!TransactionIdIsValid(xwait) || TransactionIdIsCurrentTransactionId(xwait))
		return InvalidTransactionId;
	return xwait;
}

/* give back the bucket that PgColumnarSerializeRowNow took, once (#2760) */
static void
pgcolumnar_give_bucket_back(Relation rel, uint64 rowNumber, bool *bucket)
{
	if (*bucket)
		PgColumnarSerializeRowGiveBack(rel, rowNumber);
	*bucket = false;
}

/*
 * The wait itself, and the row's liveness after it. True when the row is no
 * longer live (E4: the caller takes its mark back and reports the row's fate),
 * with *gone the writer waited for, if one committed.
 *
 * THE COMMITTED WRITER (#2471 review, B6). A writer that changed the row and
 * committed after this one's precheck and before its publish leaves no entry
 * and no open flushed mark: nothing here waits, and the publish alone cannot
 * see it. So the row's liveness is read again whether or not there was a
 * writer to wait for. Its memo answers from the precheck's read unless a
 * transaction ended since, which is the case it is there for.
 */
static bool
pgcolumnar_wait_flushed_mark(Relation rel, uint64 storageId, uint64 rowNumber,
							 ItemPointer tid, XLTW_Oper oper, TransactionId *gone,
							 bool *bucket)
{
	TransactionId xwait = pgcolumnar_flushed_mark_writer(rel, storageId, rowNumber);

	*gone = InvalidTransactionId;
	if (TransactionIdIsValid(xwait))
	{
		pgcolumnar_give_bucket_back(rel, rowNumber, bucket);
		XactLockTableWait(xwait, rel, tid, oper);
		if (TransactionIdDidCommit(xwait))
			*gone = xwait;
	}
	return !pgcolumnar_write_live(rel, storageId, rowNumber);
}

/*
 * pgcolumnar_publish_mark
 *		Publish a writer's mark of a row in the shared table (#2095, section 5).
 *		A full table makes the writer flush its marks of every relation instead,
 *		which writes the row's mark to the catalog, where a dirty read finds it,
 *		and frees the places all of them held (#2619).
 *		*dead: the row is no longer live, and the caller takes its mark back and
 *		reports the row's fate (#2425, E4), with *gone the writer that committed
 *		it, when this one waited for it.
 *
 *		*bucket: the caller holds the row's bucket (PgColumnarSerializeRowNow). It is
 *		given back before any wait for another transaction (#2760): that one may go
 *		on to write a row that shares the bucket, and the two would deadlock. The
 *		row's state is read again after each wait, so the bucket is not needed then.
 */
static bool
pgcolumnar_publish_mark(Relation rel, uint64 rowNumber, uint8 kind,
						ItemPointer tid, XLTW_Oper oper, bool *holders,
						bool *dead, TransactionId *gone, bool *bucket)
{
	TransactionId owner;
	TransactionId takeover = InvalidTransactionId;
	uint64		storageId = PgColumnarStorageId(rel);

	*dead = false;
	*gone = InvalidTransactionId;
	PgColumnarRowCountBeforeWrite();
	for (;;)
	{
		uint8		okind;
		TransactionId oxid;

		if (PgColumnarRowMarkPublish(storageId, rowNumber, kind,
									 &owner, RelationGetRelid(rel), holders,
									 takeover))
		{
			*dead = pgcolumnar_wait_flushed_mark(rel, storageId, rowNumber, tid,
												 oper, gone, bucket);
			return true;
		}
		if (!TransactionIdIsValid(owner))
			break;				/* the table is full */
		/* a test pauses here, refused and not yet looking the owner up */
		PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_REFUSED);

		/*
		 * #2471 review, B5: the owner's entry is gone, or another's. The owner
		 * took its mark back (it may wait for this transaction's lock of the
		 * row, and waiting for it would close a cycle), flushed it to the
		 * catalog, or ended. Publish again: a flushed mark is waited for
		 * after the publish, and a writer that committed is met by the
		 * liveness read there (B6).
		 */
		if (!PgColumnarRowMarkLookup(storageId, rowNumber, &oxid, &okind, NULL) ||
			!TransactionIdEquals(oxid, owner))
			continue;

		/*
		 * #2471 review, B3: an owner that waits for this transaction's lock of
		 * the row, before its tag test, gives its mark back. Waiting for it
		 * would close a cycle: take its entry over instead.
		 */
		if (!TransactionIdEquals(owner, takeover) &&
			PgColumnarRowTagHeldAgainst(rel, rowNumber, okind))
		{
			takeover = owner;
			continue;
		}

		/*
		 * Another writer of this row is still running (#2095 review, finding
		 * 1). Wait for it, as heap_update does. If it committed and the row
		 * is gone, the caller takes its own mark back and reports the row's
		 * fate (#2425, E4). If it aborted, or took its own mark back, the row
		 * is live: publish again.
		 */
		pgcolumnar_give_bucket_back(rel, rowNumber, bucket);
		XactLockTableWait(owner, rel, tid, oper);
		if (TransactionIdDidCommit(owner) &&
			!pgcolumnar_write_live(rel, storageId, rowNumber))
		{
			*dead = true;
			*gone = owner;
			return false;
		}
	}
	*dead = pgcolumnar_wait_flushed_mark(rel, storageId, rowNumber, tid, oper, gone,
										 bucket);
	if (*dead)
		return false;			/* not flushed: the caller takes it back */
	/* a mark in the catalog: the holders are not known, so test as before */
	*holders = true;
	PgColumnarFlushDeleteVectorsForRoom();
	PgColumnarRowMarkCountOverflow();
	return false;
}

/*
 * pgcolumnar_pin_mark_group
 *		#2543: just before a writer marks row in its buffer, pin the group the
 *		mark goes to, held to commit (PgColumnarRowGroupPinHold). The mark
 *		takes no lock on the group: the delete lock (class 101) comes only
 *		with the flush. Without the pin, an online rewrite that started after
 *		the precheck took the group's delete lock and pin, retired the group
 *		and committed, and the flush raised 40001 "row group was compacted
 *		concurrently", for one writer alone at READ COMMITTED. With it, the
 *		rewrite skips the group, as it skips a group a row lock pins.
 *
 *		No read of the group follows the pin (#2546 review). A pin new to the
 *		transaction may have waited for a rewrite, or come after one
 *		committed, and the group may be retired since the precheck. The
 *		liveness read after the mark's publish (#2471, B6) meets that as it
 *		meets a writer that committed after the precheck: the row is not
 *		live, so the caller takes its mark back and reports the row's fate.
 *		One rule, in one place. A row with no committed group is this
 *		transaction's own, still buffered: nothing to pin.
 *
 *		A pin stays once taken. A statement that waited for another writer
 *		and changed nothing before it marked holds none; a writer that finds
 *		its row dead after the publish keeps the pin it took, to commit.
 *
 *		THE LAST PIN, REMEMBERED. A bulk DELETE marks every row of a group in
 *		turn, and each asked the lock manager again for a pin this transaction
 *		held already: +4.7% on a 500k-row DELETE. pin_mark_last names the last
 *		group pinned here, and a mark in it again skips the call. It names the
 *		transaction (its local xid), since a transaction's pins end at its
 *		commit, and the subtransaction: ROLLBACK TO SAVEPOINT releases every
 *		lock taken since the savepoint, this pin among them, and the savepoint
 *		then runs as a new subtransaction. A pin taken in a subtransaction that
 *		commits passes to its parent, which a mark there asks for again once:
 *		the lock manager answers it is held. Set only once the pin is held, so
 *		an error in the wait leaves nothing remembered.
 */
static struct
{
	LocalTransactionId lxid;
	SubTransactionId subid;
	uint64		storageId;
	uint64		group;
}			pin_mark_last = {InvalidLocalTransactionId, InvalidSubTransactionId, 0, 0};

static void
pgcolumnar_pin_mark_group(Relation rel, uint64 storageId, uint64 row)
{
	uint64		group;

	if (!PgColumnarDeleteVectorGroupOf(rel, storageId, row, &group))
		return;
	if (pin_mark_last.lxid == PGC_TAM_MY_LXID &&
		pin_mark_last.subid == GetCurrentSubTransactionId() &&
		pin_mark_last.storageId == storageId && pin_mark_last.group == group)
		return;
	PgColumnarRowGroupPinHold(storageId, group);
	pin_mark_last.lxid = PGC_TAM_MY_LXID;
	pin_mark_last.subid = GetCurrentSubTransactionId();
	pin_mark_last.storageId = storageId;
	pin_mark_last.group = group;
}

/*
 * pgcolumnar_tuple_delete
 *		Mark the row addressed by tid as deleted in the delete vector (spec 9). The
 *		stripe is not rewritten. The tid is the synthetic item pointer the scan
 *		produced, which maps back to the row number.
 */
static TM_Result
pgcolumnar_tuple_delete(COLUMNAR_TUPLE_DELETE_ARGS)
{
	uint64		rowNumber = PgColumnarItemPointerToRowNumber(tid);
	TM_Result	conflict;
	bool		holders = true;

	pgcolumnar_flush_if_buffered(rel, rowNumber);

	/* issue #5: serialize on the row identity before marking it deleted */
	if (PgColumnarRowWriteConflict(rel, tid, cid, wait, tmfd, &conflict))
		return conflict;

	/* #2462: a row the crosscheck cannot see is not deleted */
	if (pgcolumnar_crosscheck_refuses(rel, tid, crosscheck, tmfd))
		return TM_Updated;

	for (;;)
	{
		bool		bucket = false;
		bool		passed;
		TransactionId carried = InvalidTransactionId;
		TransactionId gone;
		bool		dead;
		bool		published;
#if PG_VERSION_NUM >= 190000
		bool		moving = (options & TABLE_DELETE_CHANGING_PARTITION) != 0;
#else
		bool		moving = changingPart;
#endif
		uint8		kind = moving ? PGCOLUMNAR_ROW_MARK_MOVE : PGCOLUMNAR_ROW_MARK_DELETE;

		/* #2425 E: a row another transaction changed is reported, not marked */
		if (pgcolumnar_write_precheck(rel, tid, XLTW_Delete, tmfd, &conflict))
			return conflict;

		/*
		 * #2543: the group's pin, held to commit, before the mark, and before the
		 * row's bucket, because the pin can wait for a rewrite (#2760)
		 */
		PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_PREMARK);	/* a test pauses here */
		pgcolumnar_pin_mark_group(rel, PgColumnarStorageId(rel), rowNumber);

		/*
		 * A row moving to another partition is deleted here and inserted
		 * there, and the insert reaches the destination's unique check before
		 * this delete is flushed. Serialize it now, as the update path does,
		 * so a concurrent mover of the same row waits for this one rather than
		 * failing with 23505 (#1421). A writer that committed meanwhile is
		 * the row's fate, as at the precheck (#2471 review, B1).
		 */
		if (moving)
		{
			if (!PgColumnarSerializeRowNow(rel, rowNumber, &bucket))
				return pgcolumnar_gone_write(PgColumnarStorageId(rel), rowNumber,
											 tid, InvalidTransactionId, tmfd);
			/* the insert into the destination completes the memo (#2446) */
			PgColumnarUpdateMemoMoveDelete(PgColumnarStorageId(rel), rowNumber, cid);
		}

		/* after the waits, before the write, as heap_delete does (#2498) */
		pgcolumnar_serializable_conflict_in(rel, tid);

		PgColumnarMarkRowDeleted(rel, rowNumber, cid, kind);

		/* #2095: mark and publish first, then wait for the row's lockers (section 4) */
		published = pgcolumnar_publish_mark(rel, rowNumber, kind, tid, XLTW_Delete,
											&holders, &dead, &gone,
											&bucket);
		/* the mark stands for the row from here on: hold no bucket (#2760) */
		pgcolumnar_give_bucket_back(rel, rowNumber, &bucket);
		if (dead)
		{
			/* #2425 E4: a writer that committed after the precheck */
			PgColumnarUnmarkRowDeleted(rel, rowNumber);
			if (published)
				PgColumnarRowMarkWithdraw(PgColumnarStorageId(rel), rowNumber);
			return pgcolumnar_gone_write(PgColumnarStorageId(rel), rowNumber, tid,
										 gone, tmfd);
		}

		/*
		 * Step 4d: no transaction held a row lock on this relation when the
		 * mark was published, so there is no tag to test and no carried holder
		 * to wait for. Every later locker reads the mark.
		 */
		if (!holders)
		{
			PgColumnarRowCountFastWrite();
			return TM_Ok;
		}
		/* a test pauses here, published but not yet tested (#2461) */
		PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_TEST);
		if (!published)
		{
			/* the mark is in the catalog and cannot be taken back: wait with it */
			PgColumnarRowTagTestWrite(rel, rowNumber, LockTupleExclusive);
			pgcolumnar_wait_carried(rel, PgColumnarStorageId(rel), rowNumber,
									snapshot, tid, XLTW_Delete);
			break;
		}
		passed = PgColumnarRowTagTestWriteTry(rel, rowNumber, LockTupleExclusive);
		if (passed)
			carried = pgcolumnar_carried_holder(PgColumnarStorageId(rel), rowNumber);
		if (passed && !TransactionIdIsValid(carried) &&
			PgColumnarRowMarkStillMine(PgColumnarStorageId(rel), rowNumber))
			break;

		/*
		 * #2471 review, B3: a row lock is held, or its holder wrote the row
		 * and took this mark's entry over while this writer waited to test.
		 * Take the mark back, wait for the lock without it, and decide
		 * again: the holder may have written the row.
		 *
		 * #2557: a KeyShare holder carried to this version is waited for the
		 * same way. Heap waits before it sets xmax. A mark left up while this
		 * waits makes the holder's own next lock of the row, or its follow to
		 * this version, wait for this transaction: 40P01.
		 */
		PgColumnarUnmarkRowDeleted(rel, rowNumber);
		PgColumnarRowMarkWithdraw(PgColumnarStorageId(rel), rowNumber);
		if (!passed)
			PgColumnarRowTagTestWrite(rel, rowNumber, LockTupleExclusive);
		else if (TransactionIdIsValid(carried))
			XactLockTableWait(carried, rel, tid, XLTW_Delete);
	}
	return TM_Ok;
}

/*
 * pgcolumnar_tuple_update
 *		Update is delete-plus-insert (spec 9): mark the old row deleted in the
 *		delete vector and append the new tuple as a fresh row with a new row number.
 *		The new row's item pointer is published on the slot and index
 *		maintenance is requested, so the new row gets fresh index entries. The
 *		old row's index entries remain but are filtered on fetch because the old
 *		row is now marked deleted (spec 6, 9).
 */
static TM_Result
pgcolumnar_tuple_update(COLUMNAR_TUPLE_UPDATE_ARGS)
{
	uint64		oldRowNumber = PgColumnarItemPointerToRowNumber(otid);
	PgColumnarWriteState *writeState;
	uint64		rowNumber;
	TM_Result	conflict;
	bool		keyUpdate;
	uint8		markKind;
	TransactionId *holders = NULL;
	int			nholders = 0;
	bool		published;
	bool		holders4d = true;
	bool		hasUnique;
	bool		dead;
	TransactionId gone;

	pgcolumnar_flush_if_buffered(rel, oldRowNumber);

	/*
	 * issue #5: serialize on the row identity before marking the old row
	 * deleted, so two transactions updating the same row do not each keep their
	 * own new version. The loser gets a retryable serialization_failure (or
	 * TM_SelfModified for a same-command self-join). lockmode is set for the
	 * non-Ok returns as core expects.
	 */
	if (PgColumnarRowWriteConflict(rel, otid, cid, wait, tmfd, &conflict))
	{
		*lockmode = LockTupleExclusive;
		return conflict;
	}

	/* #2462: a row the crosscheck cannot see is not updated */
	if (pgcolumnar_crosscheck_refuses(rel, otid, crosscheck, tmfd))
	{
		*lockmode = LockTupleExclusive;
		return TM_Updated;
	}

	hasUnique = PgColumnarHasUniqueIndex(rel);
	for (;;)
	{
		bool		bucket = false;
		bool		passed;
		TransactionId carried = InvalidTransactionId;

		/* #2425 E: a row another transaction changed is reported, not marked */
		if (pgcolumnar_write_precheck(rel, otid, XLTW_Update, tmfd, &conflict))
		{
			*lockmode = LockTupleExclusive;
			return conflict;
		}

		/* after the waits, before the write, as heap_update does (#2498) */
		pgcolumnar_serializable_conflict_in(rel, otid);

		/*
		 * #2543: the group's pin, held to commit, before the mark, and before the
		 * row's bucket, because the pin can wait for a rewrite (#2760)
		 */
		PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_PREMARK);	/* a test pauses here */
		pgcolumnar_pin_mark_group(rel, PgColumnarStorageId(rel), oldRowNumber);

		/*
		 * #1421: with a unique index, the new version's unique-key lock and
		 * check come before the flush that serializes the old row, so a loser
		 * waited on the winner's key and failed with 23505. Serialize the old
		 * row first. A writer that committed meanwhile is the row's fate, as
		 * at the precheck (#2471 review, B1).
		 */
		if (hasUnique && !PgColumnarSerializeRowNow(rel, oldRowNumber, &bucket))
		{
			*lockmode = LockTupleExclusive;
			return pgcolumnar_gone_write(PgColumnarStorageId(rel), oldRowNumber, otid,
										 InvalidTransactionId, tmfd);
		}

		/*
		 * #2095, section 4: an UPDATE that changes a key column is a key UPDATE
		 * and tests in AccessExclusive; any other tests in Exclusive, which a
		 * KeyShare holder does not block. The mark records which, so a
		 * KeyShare locker that comes later does not wait for a non-key UPDATE
		 * either (K2).
		 *
		 * A non-key UPDATE carries KeyShare holders to the new version through
		 * row_lock_record and row_forward. In the upgrade window the previous
		 * release's catalog has neither, so every UPDATE is a key UPDATE there
		 * and waits for them (#2095 step 4 review, finding 3).
		 */
		keyUpdate = !(PgColumnarRowLockRecordPresent() && PgColumnarRowForwardPresent()) ||
			pgcolumnar_update_changes_key(rel, oldRowNumber, slot);
		*lockmode = keyUpdate ? LockTupleExclusive : LockTupleNoKeyExclusive;
		markKind = keyUpdate ? PGCOLUMNAR_ROW_MARK_UPDATE : PGCOLUMNAR_ROW_MARK_NOKEY;

		PgColumnarMarkRowDeleted(rel, oldRowNumber, cid, markKind);

		/* mark and publish first, then wait for the row's lockers (section 4) */
		published = pgcolumnar_publish_mark(rel, oldRowNumber, markKind, otid,
											XLTW_Update, &holders4d, &dead, &gone,
											&bucket);
		/* the mark stands for the row from here on: hold no bucket (#2760) */
		pgcolumnar_give_bucket_back(rel, oldRowNumber, &bucket);
		if (dead)
		{
			/* #2425 E4: a writer that committed after the precheck */
			PgColumnarUnmarkRowDeleted(rel, oldRowNumber);
			if (published)
				PgColumnarRowMarkWithdraw(PgColumnarStorageId(rel), oldRowNumber);
			*lockmode = LockTupleExclusive;
			return pgcolumnar_gone_write(PgColumnarStorageId(rel), oldRowNumber, otid,
										 gone, tmfd);
		}
		if (!holders4d)
		{
			PgColumnarRowCountFastWrite();	/* step 4d: no tag to test */
			break;
		}
		/* a test pauses here, published but not yet tested (#2461) */
		PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_TEST);
		if (!published)
		{
			/* the mark is in the catalog and cannot be taken back: wait with it */
			PgColumnarRowTagTestWrite(rel, oldRowNumber, *lockmode);
			if (keyUpdate)
				pgcolumnar_wait_carried(rel, PgColumnarStorageId(rel), oldRowNumber,
										snapshot, otid, XLTW_Update);
			break;
		}
		passed = PgColumnarRowTagTestWriteTry(rel, oldRowNumber, *lockmode);

		/*
		 * Section 6: a key UPDATE also waits for the KeyShare holders carried
		 * to this row. A non-key UPDATE carries them to the new version, below,
		 * once it has a row number.
		 */
		if (passed && keyUpdate)
			carried = pgcolumnar_carried_holder(PgColumnarStorageId(rel), oldRowNumber);
		if (passed && !TransactionIdIsValid(carried) &&
			PgColumnarRowMarkStillMine(PgColumnarStorageId(rel), oldRowNumber))
			break;

		/*
		 * #2471 review, B3: a row lock is held, or its holder wrote the row
		 * and took this mark's entry over while this writer waited to test.
		 * Take the mark back, wait for the lock without it, and decide
		 * again: the holder may have written the row.
		 *
		 * #2557: a KeyShare holder carried to this version is waited for the
		 * same way. Heap waits before it sets xmax. A mark left up while this
		 * waits makes the holder's own next lock of the row, or its follow to
		 * this version, wait for this transaction: 40P01.
		 */
		PgColumnarUnmarkRowDeleted(rel, oldRowNumber);
		PgColumnarRowMarkWithdraw(PgColumnarStorageId(rel), oldRowNumber);
		if (!passed)
			PgColumnarRowTagTestWrite(rel, oldRowNumber, *lockmode);
		else if (TransactionIdIsValid(carried))
			XactLockTableWait(carried, rel, otid, XLTW_Update);
	}

	writeState = PgColumnarGetWriteState(rel);
	slot_getallattrs(slot);

	/* the new row version is a fresh insert: serialize the unique keys it changes too */
	PgColumnarLockUniqueKeys(rel, slot, !keyUpdate);	/* issue #5, #2760 */

	(void) GetCurrentTransactionId();	/* as heap_update does: see tuple_insert */
	rowNumber = PgColumnarWriteRowCid(writeState, rel, slot->tts_values,
									slot->tts_isnull, cid);

	/*
	 * A non-key UPDATE (section 6): the forward pointer first, then the
	 * capture. A KeyShare locker takes the old row's tag before it reads the
	 * mark. If its tag came before the capture, the capture finds it. If not,
	 * it reads the mark after the pointer was set and follows it. A mark that
	 * missed the shared table is in the catalog already, without the pointer,
	 * so the buffer is flushed again to put the pointer there too.
	 */
	if (keyUpdate && PgColumnarRowForwardPresent())
	{
		/*
		 * #2425 B: a key UPDATE records its pointer too, as heap sets t_ctid on
		 * every UPDATE, so a READ COMMITTED writer or locker that waited for it
		 * follows it (pgcolumnar_row_fate). It goes in the buffer only, flushed
		 * with the mark before this transaction commits: no reader follows it
		 * sooner, since a key UPDATE blocks every lock mode until it ends. Its
		 * KeyShare holders were waited for above, so there is nothing to
		 * capture, and the follow of K1' still stops at a key UPDATE's mark.
		 */
		PgColumnarMarkRowForward(rel, oldRowNumber, rowNumber);
	}
	else if (!keyUpdate && PgColumnarRowForwardPresent())
	{
		bool		captureNeeded = true;

		/*
		 * Step 4d: the pointer and its row_forward row are written whatever
		 * the count (parity), so a locker that comes later follows them. The
		 * count is read again with the pointer: a locker that raised it since
		 * the publish may hold a tag now, and is captured (NOREREAD).
		 */
		PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_POINTER);
		PgColumnarMarkRowForward(rel, oldRowNumber, rowNumber);
		if (!published ||
			!PgColumnarRowMarkSetForward(PgColumnarStorageId(rel), oldRowNumber,
										 rowNumber, RelationGetRelid(rel),
										 &captureNeeded))
		{
			PgColumnarFlushDeleteVectorForRelation(rel);
			captureNeeded = true;
		}
		if (captureNeeded)
			nholders = pgcolumnar_capture_holders(rel, PgColumnarStorageId(rel),
												  oldRowNumber, snapshot, &holders);
	}

	/* the carried record: the old row's KeyShare holders now guard this one */
	if (nholders > 0)
		PgColumnarRowLockRecordWrite(PgColumnarStorageId(rel), rowNumber,
									 holders, nholders);
	if (holders != NULL)
		pfree(holders);

	/*
	 * The new version is a new row number. Projections store that number as
	 * their join key and skip deleted base numbers via the delete vector, so
	 * DELETE needs no fan-out. UPDATE does: without it the projection still
	 * holds the old number, the delete vector hides that number, and a covering
	 * projection scan (or read_projection) answers as if the row is gone.
	 */
	PgColumnarProjectionFanoutRow(rel, writeState, rowNumber, slot->tts_values,
								slot->tts_isnull);
	PgColumnarWriteStateAfterAppend(writeState);	/* #1403 review */

	/*
	 * #2446: remember which row this new version replaced, for the unique
	 * check's SnapshotSelf fetch of it (PgColumnarUpdateMemoCheckSelf).
	 */
	if (hasUnique)
	{
		uint64		storageId = PgColumnarStorageId(rel);

		PgColumnarUpdateMemoNote(storageId, rowNumber, storageId, oldRowNumber);
	}

	/*
	 * The new row version makes its block not all-visible, exactly as a plain
	 * insert does (gap 28). This half of update-as-delete-plus-insert was the
	 * only write path not clearing the bit, while PgColumnarVMClearForRow's own
	 * contract says it is "called by every write path (insert/delete/update)".
	 * PgColumnarMarkRowDeleted above covers the OLD row; this covers the new one.
	 *
	 * It is a no-op today, and that is the reason to write it rather than a
	 * reason to leave it out. PgColumnarVMSetVisibleForRelation marks only blocks
	 * lying ENTIRELY inside an all-visible run -- `bend = hi / K` with a
	 * `b < bend` loop -- so the partly-filled block at the append frontier is
	 * never marked, and an appended row can only land there or beyond. That
	 * safety is a `<` in another file with nothing pointing at it: marking the
	 * boundary block looks like a tightening, and whoever makes it would turn
	 * this no-op into a stale all-visible bit on a block that just changed, which
	 * an index-only scan reads as permission to skip the fetch.
	 *
	 * Cheap when no bit is set (a short-circuit read), and the insert path
	 * already pays it per row.
	 */
	PgColumnarVMClearForRow(rel, rowNumber);

	PgColumnarRowNumberToItemPointer(rowNumber, &slot->tts_tid);
	slot->tts_tableOid = RelationGetRelid(rel);
	pgcolumnar_slot_note_write(slot);

	/*
	 * Section 6a: heap_update gives the new version the old version's xmax
	 * when a locker remains. Upsert reads xmax <> 0 for an updated row only
	 * because ExecOnConflictUpdate locked it first.
	 */
	if (slot->tts_ops == &PgColumnarSlotOps &&
		PgColumnarRowCountRaisedByMe(RelationGetRelid(rel)) &&
		PgColumnarRowLockHeldByMe(rel, oldRowNumber))
		((PgColumnarSlot *) slot)->xmax = GetCurrentTransactionId();

	*lockmode = LockTupleExclusive;
	*update_indexes = COLUMNAR_TU_ALL;
	return TM_Ok;
}

/*
 * pgcolumnar_store_own_row
 *		Store a row this transaction's current command inserted, which the
 *		caller's snapshot cannot see, for a TM_Invisible answer (B4). Core reads
 *		the slot's xmin next, as heap leaves its tuple there: ON CONFLICT raises
 *		21000 when it is this transaction's. A buffered row is read whatever its
 *		command; a flushed one under the latest snapshot moved one command on,
 *		so that it sees the current command's rows.
 */
static void
pgcolumnar_store_own_row(Relation rel, ItemPointer tid, TupleTableSlot *slot)
{
	uint64		rowNumber = PgColumnarItemPointerToRowNumber(tid);
	bool		found;

	ExecClearTuple(slot);
	found = PgColumnarBufferedRowByNumber(rel, rowNumber, SnapshotAny,
										  slot->tts_values, slot->tts_isnull);
	if (!found)
	{
		PushCopiedSnapshot(GetLatestSnapshot());
		GetActiveSnapshot()->curcid = GetCurrentCommandId(false) + 1;
		found = PgColumnarReadRowByNumber(rel, GetActiveSnapshot(), rowNumber,
										  slot->tts_values, slot->tts_isnull);
		PopActiveSnapshot();
	}
	if (!found)
		elog(ERROR, "columnar: row " UINT64_FORMAT " of this transaction's command is missing",
			 rowNumber);
	ExecStoreVirtualTuple(slot);
	slot->tts_tid = *tid;
	slot->tts_tableOid = RelationGetRelid(rel);
	((PgColumnarSlot *) slot)->xmin = GetCurrentTransactionId();
}

/*
 * pgcolumnar_open_mark
 *		Is row marked by another transaction that is still in progress? Then
 *		*xwait is that transaction and *kind its mark's kind (UNKNOWN for a
 *		flushed mark the catalog stores none for), and *forward the new version
 *		when the shared table has it, 0 when the caller must read the catalog.
 *		The slot is scratch space.
 */
static bool
pgcolumnar_open_mark(Relation rel, uint64 storageId, uint64 row,
					 TransactionId *xwait, uint8 *kind, uint64 *forward)
{
	SnapshotData dirty;
	NativeRowGroupMetadata *rg;

	*xwait = InvalidTransactionId;
	*kind = PGCOLUMNAR_ROW_MARK_UNKNOWN;
	*forward = 0;
	if (PgColumnarRowMarkLookup(storageId, row, xwait, kind, forward) &&
		!TransactionIdIsCurrentTransactionId(*xwait) &&
		TransactionIdIsInProgress(*xwait))
		return true;

	*kind = PGCOLUMNAR_ROW_MARK_UNKNOWN;
	*forward = 0;
	InitDirtySnapshot(dirty);

	/*
	 * Only the marker is asked for, so nothing is decoded. A decode reads the
	 * group's column chunks after the group, and the writer of this version can
	 * roll back between the two (#2722).
	 */
	(void) PgColumnarRowIsLive(rel, &dirty, row);
	*xwait = dirty.xmax;
	if (!TransactionIdIsValid(*xwait) || TransactionIdIsCurrentTransactionId(*xwait))
		return false;
	InitDirtySnapshot(dirty);
	rg = PgColumnarLookupRowGroup(storageId, &dirty, row);
	if (rg != NULL)
		*kind = PgColumnarDeleteVectorRowKind(storageId, rg->groupNumber,
											  row - rg->firstRowNumber, &dirty);
	return true;
}

typedef struct FollowTaken
{
	uint64		row;
	uint8		fresh;
} FollowTaken;

/*
 * pgcolumnar_follow_release
 *		SKIP LOCKED: a skipped row must not stay locked, so the tags (and any
 *		newly acquired escalation gates) the follow took fresh on later versions
 *		go too (#2095 step 4 recheck, finding 2; #2474 review). Any other result
 *		keeps them, to the end of the transaction.
 */
static void
pgcolumnar_follow_release(Relation rel, const FollowTaken *taken, int ntaken,
						  LockTupleMode mode, TM_Result r)
{
	int			i;

	if (r != TM_WouldBlock)
		return;
	for (i = 0; i < ntaken; i++)
		PgColumnarRowTagRelease(rel, taken[i].row, mode, taken[i].fresh);
}

/*
 * pgcolumnar_follow_forward
 *		A KeyShare locker that skipped the wait for an open non-key UPDATE of
 *		row (K2) locks the new version too, and on along the pointers while each
 *		version is open to another non-key UPDATE (section 6), as heap's
 *		heap_lock_updated_tuple does. forward is the pointer the shared table
 *		gave, or 0 to read the catalog under a dirty snapshot. The tags are held
 *		to the end of the transaction, like the first.
 *
 *		A version that another open transaction deleted, key-updated or moved
 *		blocks the lock, as on heap (#2095 step 4 review, finding 2). Wait for
 *		that writer under the caller's wait policy. If it aborted, the version
 *		is live and the lock stands. If it committed, the row is gone: a
 *		DELETE is TM_Deleted, anything else TM_Updated. Under READ COMMITTED
 *		with FIND_LAST_VERSION a key UPDATE sets *restart to the version it
 *		replaced, and the caller follows its pointer (#2425 B), as
 *		heapam_tuple_lock follows t_ctid after heap_lock_tuple's TM_Updated.
 *		*restart is 0 otherwise. Then *handPins holds the group pins this call
 *		took on the versions it passed, *nHandPins of them, for the caller to
 *		give back once it has read *restart's fate (#2515).
 */
/*
 * pgcolumnar_version_in_place
 *		Step 5 review B2: after the follow pins a version, is it still where the
 *		pin says? A rewrite moves only committed rows. So while the version's
 *		writer has not committed, no rewrite has moved it, and the pin keeps one
 *		off it from now on. Once the writer has committed, the latest snapshot
 *		must show the version in a group; no group means a rewrite retired it
 *		before the pin. The writer's status is read first, so a writer that
 *		commits during the lookup is not taken for a retired version. An unknown
 *		writer counts as in place, as before this check.
 */
static bool
pgcolumnar_version_in_place(Relation rel, uint64 storageId, uint64 rowNumber,
							TransactionId writer)
{
	NativeRowGroupMetadata *rg;

	/*
	 * D1: a writer still in the procarray is in place, though the clog may
	 * already say it committed. Between the two, as while its COMMIT waits for
	 * a synchronous standby, the latest snapshot cannot see its version yet.
	 * Heap's HeapTupleSatisfies* ask in this order. This also answers for our
	 * own transaction, so no buffered version needs a test of its own (N1).
	 */
	if (!TransactionIdIsValid(writer) || TransactionIdIsInProgress(writer) ||
		!TransactionIdDidCommit(writer))
		return true;
	PushActiveSnapshot(GetLatestSnapshot());
	rg = PgColumnarLookupRowGroup(storageId,
								  PgColumnarCatalogSnapshot(GetActiveSnapshot()),
								  rowNumber);
	PopActiveSnapshot();
	return rg != NULL;
}

/*
 * pgcolumnar_gone_result
 *		A row lock found the row not live at the latest snapshot (section 1). The
 *		shared table gave the kind of a mark still unflushed when we found it; a
 *		flushed one's kind is in its delete_vector row, read at the latest
 *		snapshot (section 7). A DELETE is TM_Deleted. An UPDATE is TM_Updated:
 *		under READ COMMITTED, with FIND_LAST_VERSION, the caller follows it
 *		instead (#2425), so this sees it only without the flag. No kind at all
 *		means no delete marks the row: an online rewrite retired its group, and
 *		the row's fate is read from row_forward (#2425 M).
 */
static TM_Result
pgcolumnar_gone_result(uint64 storageId, uint64 rowNumber, uint8 kind,
					   uint8 flags, TM_FailureData *tmfd)
{
	uint64		next = 0;

	/* #2425 M: a retired group's row has its fate in row_forward */
	if (kind == PGCOLUMNAR_ROW_MARK_UNKNOWN)
		kind = pgcolumnar_row_fate(storageId, rowNumber, kind, &next);
	if (kind == PGCOLUMNAR_ROW_MARK_DELETE)
		return TM_Deleted;
	if (kind == PGCOLUMNAR_ROW_MARK_MOVE)
	{
		/* heap's own text, as heapam_tuple_lock raises it (B2) */
		if ((flags & TUPLE_LOCK_FLAG_FIND_LAST_VERSION) != 0)
			ereport(ERROR,
					(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("tuple to be locked was already moved to another partition due to concurrent update")));
		ItemPointerSetMovedPartitions(&tmfd->ctid);
		return TM_Updated;
	}
	if ((flags & TUPLE_LOCK_FLAG_FIND_LAST_VERSION) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
				 errmsg("columnar: could not serialize access due to concurrent update or delete of the same row")));
	if (next != 0)
		PgColumnarRowNumberToItemPointer(next, &tmfd->ctid);	/* as heap's t_ctid */
	return TM_Updated;
}

/*
 * pgcolumnar_follow_live
 *		Step 5 review D2: a version the follow reached with no open writer must
 *		still be live at the latest snapshot, as the first row is. Before the
 *		follow tagged it, a committed DELETE or key UPDATE may have removed it;
 *		heap's heap_lock_updated_tuple_rec returns TM_Updated for that. Three
 *		writers answer without the read, in heap's order:
 *		- one still in the procarray: the version is in place, though the
 *		  latest snapshot cannot see it yet (D1);
 *		- one that aborted, whole or to a savepoint: the chain ends at the
 *		  version before, which the follow already holds (DEF-1);
 *		and a committed non-key UPDATE of this version sets *onward, so the
 *		follow moves on to the version after it and locks that (DEF-2).
 *		Under FIND_LAST_VERSION any other committed change but a DELETE or a
 *		move sets *restart to this version and gives TM_Updated: the caller
 *		follows it as the first row's is followed (#2425 B, a key UPDATE).
 */
static TM_Result
pgcolumnar_follow_live(Relation rel, uint64 storageId, uint64 rowNumber,
					   TransactionId writer, uint8 flags, TM_FailureData *tmfd,
					   bool *onward, uint64 *onwardNext, uint64 *restart)
{
	bool		live;
	uint8		kind = PGCOLUMNAR_ROW_MARK_UNKNOWN;
	NativeRowGroupMetadata *rg;

	*onward = false;
	*onwardNext = 0;
	if (TransactionIdIsValid(writer) && TransactionIdIsInProgress(writer))
		return TM_Ok;
	if (TransactionIdIsValid(writer) && !TransactionIdDidCommit(writer))
		return TM_Ok;
	PushActiveSnapshot(GetLatestSnapshot());
	live = PgColumnarRowIsLive(rel, GetActiveSnapshot(), rowNumber);
	if (!live)
	{
		rg = PgColumnarLookupRowGroup(storageId, GetActiveSnapshot(), rowNumber);
		if (rg != NULL)
			kind = PgColumnarDeleteVectorRowKind(storageId, rg->groupNumber,
												 rowNumber - rg->firstRowNumber,
												 GetActiveSnapshot());
	}
	PopActiveSnapshot();
	if (live)
		return TM_Ok;
	if (kind == PGCOLUMNAR_ROW_MARK_NOKEY)
	{
		*onward = true;
		return TM_Ok;
	}

	/*
	 * #2523: no mark here, so a committed online rewrite retired this
	 * version's group. Without FIND_LAST_VERSION, as at REPEATABLE READ, the
	 * move is not a change to the row, and a non-key UPDATE before it is
	 * DEF-2's: the follow keeps this version's tag and goes on to *onwardNext,
	 * where the version's fate points. Under the flag the caller follows it
	 * from *restart, below.
	 */
	if (kind == PGCOLUMNAR_ROW_MARK_UNKNOWN &&
		(flags & TUPLE_LOCK_FLAG_FIND_LAST_VERSION) == 0)
	{
		uint64		next;
		uint8		fate = pgcolumnar_row_fate(storageId, rowNumber, kind, &next);

		if ((fate == PGCOLUMNAR_ROW_MARK_REWRITTEN ||
			 fate == PGCOLUMNAR_ROW_MARK_NOKEY) && next != 0)
		{
			*onward = true;
			*onwardNext = next;
			return TM_Ok;
		}
	}
	if ((flags & TUPLE_LOCK_FLAG_FIND_LAST_VERSION) != 0 &&
		kind != PGCOLUMNAR_ROW_MARK_DELETE && kind != PGCOLUMNAR_ROW_MARK_MOVE)
	{
		*restart = rowNumber;
		return TM_Updated;
	}
	return pgcolumnar_gone_result(storageId, rowNumber, kind, flags, tmfd);
}

static TM_Result
pgcolumnar_follow_forward(Relation rel, uint64 storageId, uint64 row,
						  uint64 forward, TransactionId writer, LockTupleMode mode,
						  LockWaitPolicy wait_policy, uint8 flags,
						  TM_FailureData *tmfd, TupleTableSlot *slot,
						  uint64 *restart, PgColumnarPinTaken **handPins,
						  int *nHandPins)
{
	int			hops;
	FollowTaken *taken = NULL;	/* rows whose tag/gates this call took fresh */
	int			ntaken = 0;
	int			maxtaken = 0;
	PgColumnarPinTaken *pins = NULL;	/* each pin acquisition this call made */
	int			npins = 0;
	int			maxpins = 0;
	TM_Result	result;

	*restart = 0;
	*handPins = NULL;
	*nHandPins = 0;
	for (hops = 0; hops < 100000; hops++)
	{
		TM_Result	r;
		uint8		fresh;
		bool		pinHeld;
		TransactionId xwait;
		uint8		kind;

		if (forward == 0)
		{
			SnapshotData dirty;
			PgColumnarRowForwardFate fate;

			/* a test pauses here, before the catalog read (step 4 recheck, finding 3) */
			PgColumnarRowLockHold();
			InitDirtySnapshot(dirty);
			if (PgColumnarRowForwardFind(storageId, row, &dirty, &fate))
				forward = fate.updateNext;
		}
		if (forward == 0)
		{
			result = TM_Ok;
			goto done;
		}

		r = PgColumnarRowTagLock(rel, forward, mode, wait_policy, &fresh);
		if (r != TM_Ok)
		{
			pgcolumnar_follow_release(rel, taken, ntaken, mode, r);
			result = r;
			goto done;
		}

		/*
		 * step 5: each version's group is pinned as the first row's is. A wait
		 * for the pin gives back this version's fresh tag and takes it again
		 * (#2461), so it joins the list only once the pin is held.
		 */
		if (npins == maxpins)
		{
			maxpins = Max(8, maxpins * 2);
			pins = pins == NULL ? palloc(sizeof(PgColumnarPinTaken) * maxpins)
				: repalloc(pins, sizeof(PgColumnarPinTaken) * maxpins);
		}
		r = PgColumnarRowGroupPinTaken(rel, forward, mode, wait_policy, &fresh,
									   &pins[npins]);
		pinHeld = pins[npins].held;
		if (pinHeld)
			npins++;
		if (fresh != 0)
		{
			if (ntaken == maxtaken)
			{
				maxtaken = Max(8, maxtaken * 2);
				taken = taken == NULL ? palloc(sizeof(FollowTaken) * maxtaken)
					: repalloc(taken, sizeof(FollowTaken) * maxtaken);
			}
			taken[ntaken].row = forward;
			taken[ntaken].fresh = fresh;
			ntaken++;
		}
		if (r != TM_Ok)
		{
			pgcolumnar_follow_release(rel, taken, ntaken, mode, r);
			result = r;
			goto done;
		}

		/* step 5 review B2: then checked, as the first row is (D2) */
		if (!pgcolumnar_version_in_place(rel, storageId, forward, writer))
		{
			uint64		moved = 0;

			/*
			 * #2522: an online rewrite moved the version before the pin. The
			 * follow goes on to the row the rewrite's map names, as the first
			 * row's lock does (#2425 M): it is the same version, so heap's
			 * chain walk would lock it in place. What this call took on the
			 * retired row number goes now, its tag and its pin (a storage pin,
			 * as no group holds that number), as heap holds nothing on a
			 * version it does not lock. writer stays: it wrote the moved row's
			 * contents too. #2523: at REPEATABLE READ too, with no
			 * FIND_LAST_VERSION, as a move is not a change to the row and heap
			 * grants this lock (#2550 review).
			 *
			 * #2553: a committed non-key UPDATE replaced the version before the
			 * rewrite retired its group, so its fate is NOKEY with the UPDATE's
			 * pointer. That is DEF-2's case with the group gone: heap's chain
			 * walk goes on to the newer version and locks it, at either level
			 * (a KeyShare lock behind a committed non-key UPDATE is granted at
			 * REPEATABLE READ too, #2526). The retired number's tag and pin go
			 * as for a move. writer stays here too: the check above found it
			 * committed, as the UPDATE's own writer is, so the next version is
			 * read at the latest snapshot either way, and its own rewrite, if
			 * any, is still caught here. InvalidTransactionId would skip that.
			 */
			uint8		fate = pgcolumnar_row_fate(storageId, forward,
												   PGCOLUMNAR_ROW_MARK_UNKNOWN,
												   &moved);

			if ((fate == PGCOLUMNAR_ROW_MARK_REWRITTEN ||
				 fate == PGCOLUMNAR_ROW_MARK_NOKEY) && moved != 0)
			{
				if (pinHeld)
					PgColumnarRowGroupPinGiveBack(&pins[--npins]);
				if (ntaken > 0 && taken[ntaken - 1].row == forward)
				{
					ntaken--;
					PgColumnarRowTagRelease(rel, forward, mode,
											taken[ntaken].fresh);
				}
				forward = moved;
				continue;
			}
			if ((flags & TUPLE_LOCK_FLAG_FIND_LAST_VERSION) != 0)
				ereport(ERROR,
						(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
						 errmsg("columnar: could not serialize access due to concurrent update or delete of the same row")));
			result = TM_Updated;
			goto done;
		}

		row = forward;
reread:
		if (!pgcolumnar_open_mark(rel, storageId, row, &xwait, &kind, &forward))
		{
			bool		onward;
			uint64		onwardNext;

			result = pgcolumnar_follow_live(rel, storageId, row, writer, flags,
											tmfd, &onward, &onwardNext, restart);
			if (*restart != 0)
				goto handback;
			if (!onward)
				goto done;

			/*
			 * DEF-2: the catalog read at the loop's top finds this version's
			 * forward pointer. Its writer committed, so the next version's
			 * check reads it at the latest snapshot rather than asking it. A
			 * version an online rewrite moved goes on to the row it moved to
			 * (#2523).
			 */
			writer = InvalidTransactionId;
			forward = onwardNext;
			continue;
		}
		if (kind == PGCOLUMNAR_ROW_MARK_NOKEY)
		{
			writer = xwait;		/* the next version's writer (B2) */
			continue;
		}

		/* a delete, key update or move by an open writer: wait for it */
		tmfd->xmax = xwait;
		if (wait_policy == LockWaitBlock)
		{
			bool		releaseTag = ((fresh & PGCOLUMNAR_ROW_FRESH_TAG) != 0);

			/*
			 * #2461: the writer tests this version's tag after it publishes its
			 * mark, so wait holding no tag of it taken fresh in this call, then
			 * take it again. The earlier versions' tags stay. One that carries
			 * an open non-key mark makes its writer wait for the updater in the
			 * publish, or fail, before the tag test. Since DEF-2 one can carry
			 * a committed non-key mark instead. Then a writer whose snapshot
			 * still sees it passes the publish, waits on this tag until this
			 * wait ends, and only then fails with 40001. Heap fails it at once
			 * (measured, review N2: the "documented:" arm in row_lock_pin).
			 */
			if (releaseTag)
			{
				Assert(ntaken > 0 && taken[ntaken - 1].row == row);
				ntaken--;
				PgColumnarRowTagRelease(rel, row, mode, PGCOLUMNAR_ROW_FRESH_TAG);
			}
			XactLockTableWait(xwait, rel, NULL, XLTW_None);
			if (releaseTag)
			{
				/* a test lets a writer mark and pass its test here (#2471) */
				PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_RETAKE);
				(void) PgColumnarRowTagLock(rel, row, mode, LockWaitBlock, &fresh);
				if (fresh != 0)
				{
					taken[ntaken].row = row;
					taken[ntaken].fresh = fresh;
					ntaken++;
				}
			}

			/*
			 * It aborted: another writer may have marked the version while
			 * this held no tag of it, so read the marks again. One that marked
			 * it, passed its tag test and committed meanwhile shows no open
			 * mark; pgcolumnar_follow_live (D2) then decides: the version is
			 * gone, or a non-key UPDATE moved it on and the follow continues
			 * (DEF-2).
			 */
			if (!TransactionIdDidCommit(xwait))
				goto reread;
		}
#if PG_VERSION_NUM >= 180000
		else if (!ConditionalXactLockTableWait(xwait,
											   wait_policy == LockWaitError &&
											   log_lock_failures))
#else
		else if (!ConditionalXactLockTableWait(xwait))
#endif
		{
			if (wait_policy == LockWaitError)
				ereport(ERROR,
						(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
						 errmsg("could not obtain lock on row in relation \"%s\"",
								RelationGetRelationName(rel))));
			pgcolumnar_follow_release(rel, taken, ntaken, mode, TM_WouldBlock);
			result = TM_WouldBlock;
			goto done;
		}
		if (!TransactionIdDidCommit(xwait))
		{
			result = TM_Ok;		/* it aborted: this version is live */
			goto done;
		}
		if (kind == PGCOLUMNAR_ROW_MARK_DELETE)
		{
			result = TM_Deleted;
			goto done;
		}
		if (kind == PGCOLUMNAR_ROW_MARK_MOVE)
		{
			if ((flags & TUPLE_LOCK_FLAG_FIND_LAST_VERSION) != 0)
				ereport(ERROR,
						(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
						 errmsg("tuple to be locked was already moved to another partition due to concurrent update")));
			ItemPointerSetMovedPartitions(&tmfd->ctid);
			result = TM_Updated;
			goto done;
		}
		if ((flags & TUPLE_LOCK_FLAG_FIND_LAST_VERSION) != 0)
		{
			/* #2425 B: a key UPDATE, which the caller follows */
			*restart = row;
			result = TM_Updated;
			goto handback;
		}
		result = TM_Updated;
		goto done;
	}

	/* nit 8: never grant past a chain this long */
	ereport(ERROR,
			(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
			 errmsg("columnar: row lock chain of relation \"%s\" is longer than %d versions",
					RelationGetRelationName(rel), hops)));
	result = TM_Ok;				/* keep the compiler quiet */
	goto done;

handback:

	/*
	 * #2425 B: the chain goes on past a committed key UPDATE, and the caller
	 * follows it from *restart. The versions this call passed are dead, so
	 * it holds nothing on them, as heap's chain walk holds nothing on the
	 * versions it fails on: their tags go now, and their group pins (#2515)
	 * go to the caller, which gives them back after it reads *restart's
	 * fate, as it gives back the first row's.
	 */
	{
		int			i;

		for (i = 0; i < ntaken; i++)
			PgColumnarRowTagRelease(rel, taken[i].row, mode, taken[i].fresh);
		*handPins = pins;
		*nHandPins = npins;
		pins = NULL;
	}

done:

	/*
	 * #2520: a version found deleted ends the chain, and the lock holds
	 * nothing on the versions it passed, as heap's chain walk holds nothing
	 * when it fails on one: their fresh tags and their group pins go now.
	 */
	if (result == TM_Deleted)
	{
		int			i;

		for (i = 0; i < ntaken; i++)
			PgColumnarRowTagRelease(rel, taken[i].row, mode, taken[i].fresh);
		for (i = 0; i < npins; i++)
			PgColumnarRowGroupPinGiveBack(&pins[i]);
	}

	/* step 4 approval, nit 1: every return frees the list of fresh tags */
	if (taken != NULL)
		pfree(taken);
	if (pins != NULL)
		pfree(pins);
	return result;
}

/*
 * PgColumnarTupleLockLive
 *		#2095 step 1 (design/ISSUE_2095_ROW_LOCKING.md, section 10): lock a row
 *		no transaction has marked. Take its tag (PgColumnarRowTagLock), then
 *		read it at the latest snapshot, so a row deleted or updated by a
 *		committed transaction is not returned as if it were live.
 *
 *		A row with a mark is refused with 0A000, as every row lock was before:
 *		its results (TM_Updated, TM_Deleted, TM_SelfModified, TM_Invisible)
 *		come with the shared table of marks, in step 2. Until then a mark
 *		another backend has not flushed is not seen here at all.
 */
/*
 * pgcolumnar_own_mark
 *		Did this transaction mark the row deleted, buffered or flushed? Then
 *		*cid is the command that did (step 6 item 3).
 */
static bool
pgcolumnar_own_mark(Relation rel, uint64 storageId, uint64 rowNumber, CommandId *cid)
{
	return PgColumnarDeleteVectorBufferedMarkCid(rel, rowNumber, cid) ||
		PgColumnarCidMarkCid(storageId, rowNumber, cid);
}

/*
 * pgcolumnar_deleted_give_back
 *		#2520: a lock that finds its version deleted returns TM_Deleted and
 *		holds nothing on it, as heap holds no tuple lock on a row it finds
 *		deleted. So it gives back the tag it took fresh on the version and the
 *		group pin it took, as the follow gives back a dead version's (#2425),
 *		and any pins a hand-back passed it (#2515).
 */
static TM_Result
pgcolumnar_deleted_give_back(Relation rel, uint64 rowNumber, LockTupleMode mode,
							 uint8 fresh, PgColumnarPinTaken *pinTaken,
							 PgColumnarPinTaken **handPins, int *nHandPins)
{
	if (fresh != 0)
		PgColumnarRowTagRelease(rel, rowNumber, mode, fresh);
	PgColumnarRowGroupPinGiveBack(pinTaken);
	if (*handPins != NULL)
	{
		int			i;

		for (i = 0; i < *nHandPins; i++)
			PgColumnarRowGroupPinGiveBack(&(*handPins)[i]);
		pfree(*handPins);
		*handPins = NULL;
		*nHandPins = 0;
	}
	return TM_Deleted;
}

/*
 * pgcolumnar_no_flushed_mark
 *		True when no other open transaction has a flushed mark on the row, told
 *		from the row group's lock (class 101) and not from the catalog (#2712).
 *		A row lock needs only that from its dirty read, which cost two index scans
 *		a row.
 *
 *		- A flush takes the group's lock before it writes its marks and holds it
 *		  to the end of its transaction. An online rewrite takes the same lock
 *		  before it retires the group.
 *		- A mark not flushed yet is in the shared table, which the caller reads
 *		  first. The flush writes the catalog, under the lock, before it takes the
 *		  entry out, so a mark is always in one of the two.
 *		- A commit is visible before its locks go. So a writer that let go of the
 *		  lock is seen by the caller's read under the latest snapshot.
 *
 *		Two paths retire a group without the lock. Compaction and VACUUM do so only
 *		when its rows are all dead to every snapshot, and no locker comes to such a
 *		row. pgcolumnar.expire retires live rows, but it holds the storage pin and
 *		the group's pin to its commit. So the caller must take its own pin before
 *		it asks this.
 *
 *		When this transaction holds the lock itself, it reads as not busy. That is
 *		right: no other transaction can then have an open mark in the group, and
 *		the caller has looked for this transaction's own (pgcolumnar_own_mark).
 *		Nothing is kept: another row of the group asks again. False means only that
 *		the caller must read the catalog.
 */
static bool
pgcolumnar_no_flushed_mark(uint64 storageId, uint64 rowNumber)
{
	NativeRowGroupMetadata *rg;

	PushActiveSnapshot(GetLatestSnapshot());
	rg = PgColumnarLookupRowGroup(storageId,
								  PgColumnarCatalogSnapshot(GetActiveSnapshot()),
								  rowNumber);
	PopActiveSnapshot();
	return rg != NULL && !PgColumnarChunkGroupBusy(storageId, rg->groupNumber);
}

static TM_Result
PgColumnarTupleLockLive(Relation rel, ItemPointer tid, Snapshot snapshot,
						TupleTableSlot *slot, LockTupleMode mode,
						LockWaitPolicy wait_policy, uint8 flags,
						TM_FailureData *tmfd, Snapshot *latest)
{
	uint64		rowNumber;
	uint64		storageId = PgColumnarStorageId(rel);
	uint8		kind;
	TM_Result	result;
	uint8		fresh;
	bool		live;
	bool		follow;
	TransactionId followWriter;	/* B2 */
	uint64		forward;
	CommandId	markCid;
	PgColumnarPinTaken pinTaken;
	int			hops = 0;
	uint64		deadRow;		/* the version the follow goes on from */
	uint64		restart;
	PgColumnarPinTaken *handPins = NULL;	/* a hand-back's pins, #2515 */
	int			nHandPins = 0;

	ItemPointerCopy(tid, &tmfd->ctid);
	tmfd->xmax = InvalidTransactionId;
	tmfd->cmax = InvalidCommandId;
	tmfd->traversed = false;

	/* without the shared table a locker would miss open writers (item 2) */
	if (!PgColumnarRowMarkAvailable())
		COLUMNAR_UNSUPPORTED("row locking without pgcolumnar in shared_preload_libraries");

	/*
	 * #2425 C: under TUPLE_LOCK_FLAG_FIND_LAST_VERSION a version another
	 * transaction replaced is followed to its next version, which is locked
	 * here from the top, as heapam_tuple_lock follows t_ctid.
	 */
next_version:
	rowNumber = PgColumnarItemPointerToRowNumber(tid);
	kind = PGCOLUMNAR_ROW_MARK_UNKNOWN;
	follow = false;
	followWriter = InvalidTransactionId;
	forward = 0;

	/*
	 * Step 6 item 3: a row this transaction changed is TM_SelfModified, with
	 * cmax the command that changed it, as heap_lock_tuple gives. A BEFORE ROW
	 * trigger's GetTupleForTrigger skips the row when that is the current
	 * command (a self-join reaching it twice) and raises 27000 otherwise.
	 */
	if (pgcolumnar_own_mark(rel, storageId, rowNumber, &markCid))
	{
		tmfd->xmax = GetCurrentTransactionId();
		tmfd->cmax = markCid;
		return TM_SelfModified;
	}

	/*
	 * A locker takes an xid, as heap_lock_tuple does, so a writer that carries
	 * this lock to a new version can record whom to wait for (section 6).
	 */
	(void) GetCurrentTransactionId();

	/* a test pauses here, before the tag (#2520) */
	PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_PRETAG);
	result = PgColumnarRowTagLock(rel, rowNumber, mode, wait_policy, &fresh);
	if (result != TM_Ok)
		return result;

	/*
	 * step 5: pin the row's group before the reads below (D2). A wait for the
	 * pin gives back the tag taken fresh and takes it again (#2461).
	 */
	result = PgColumnarRowGroupPinTaken(rel, rowNumber, mode, wait_policy, &fresh,
										&pinTaken);
	if (result != TM_Ok)
	{
		/* SKIP LOCKED: a skipped row must not stay locked */
		if (fresh != 0)
			PgColumnarRowTagRelease(rel, rowNumber, mode, fresh);
		return result;
	}

	/*
	 * The marks, read after the tag (section 5): the shared table, then the
	 * catalog under a dirty snapshot, whose fetch reports the transaction still
	 * deleting this row (#2390). The flush writes the catalog before it removes
	 * the entries, so this order misses nothing. Wait for an open writer, then
	 * look again: it may have aborted.
	 */
	for (;;)
	{
		TransactionId xwait = InvalidTransactionId;
		uint8		k = PGCOLUMNAR_ROW_MARK_UNKNOWN;

		forward = 0;
		if (PgColumnarRowMarkLookup(storageId, rowNumber, &xwait, &k, &forward) &&
			!TransactionIdIsCurrentTransactionId(xwait) &&
			!TransactionIdIsInProgress(xwait))
			xwait = InvalidTransactionId;	/* a writer that died: absent */

		if (!TransactionIdIsValid(xwait))
		{
			SnapshotData dirty;

			k = PGCOLUMNAR_ROW_MARK_UNKNOWN;
			forward = 0;
			if (pgcolumnar_no_flushed_mark(storageId, rowNumber))
				break;			/* no open writer: the usual case (#2712) */
			InitDirtySnapshot(dirty);
			(void) PgColumnarRowIsLive(rel, &dirty, rowNumber);	/* the marker only (#2722) */
			xwait = dirty.xmax;

			/*
			 * A flushed mark's kind, for a KeyShare locker only (K2): its own
			 * catalog row is the one the dirty snapshot shows marking the row.
			 */
			if (TransactionIdIsValid(xwait) && mode == LockTupleKeyShare)
			{
				NativeRowGroupMetadata *rg;

				InitDirtySnapshot(dirty);
				rg = PgColumnarLookupRowGroup(storageId, &dirty, rowNumber);
				if (rg != NULL)
					k = PgColumnarDeleteVectorRowKind(storageId, rg->groupNumber,
													  rowNumber - rg->firstRowNumber,
													  &dirty);
			}
		}
		if (!TransactionIdIsValid(xwait))
			break;
		if (TransactionIdIsCurrentTransactionId(xwait))
		{
			/* a mark the checks above missed: no command id is known */
			if (fresh != 0)
				PgColumnarRowTagRelease(rel, rowNumber, mode, fresh);
			tmfd->xmax = xwait;
			if (!pgcolumnar_own_mark(rel, storageId, rowNumber, &tmfd->cmax))
				tmfd->cmax = InvalidCommandId;
			return TM_SelfModified;
		}

		/*
		 * K2 (section 5): an open UPDATE that changed no key column does not
		 * block FOR KEY SHARE, as on heap. The row is still live to the latest
		 * snapshot, so the lock is granted below.
		 */
		if (mode == LockTupleKeyShare && k == PGCOLUMNAR_ROW_MARK_NOKEY)
		{
			follow = true;	/* and lock the new version below (section 6) */
			followWriter = xwait;
			break;
		}

		kind = k;
		tmfd->xmax = xwait;
		if (wait_policy == LockWaitBlock)
		{
			bool		releaseTag = ((fresh & PGCOLUMNAR_ROW_FRESH_TAG) != 0);

			/*
			 * #2461: the writer tests the tag after it publishes its mark. Wait
			 * holding no tag taken fresh in this call, or the writer waits on
			 * it while this waits on the writer: 40P01, where heap has none.
			 * Then take it again; the loop reads the marks again after it.
			 */
			if (releaseTag)
				PgColumnarRowTagRelease(rel, rowNumber, mode, PGCOLUMNAR_ROW_FRESH_TAG);
			XactLockTableWait(xwait, rel, tid, XLTW_Lock);
			if (releaseTag)
				(void) PgColumnarRowTagLock(rel, rowNumber, mode, LockWaitBlock,
											&fresh);
		}
#if PG_VERSION_NUM >= 180000
		else if (!ConditionalXactLockTableWait(xwait,
											   wait_policy == LockWaitError &&
											   log_lock_failures))
#else
		else if (!ConditionalXactLockTableWait(xwait))
#endif
		{
			if (wait_policy == LockWaitError)
				ereport(ERROR,
						(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
						 errmsg("could not obtain lock on row in relation \"%s\"",
								RelationGetRelationName(rel))));
			/* SKIP LOCKED: a skipped row must not stay locked */
			if (fresh != 0)
				PgColumnarRowTagRelease(rel, rowNumber, mode, fresh);
			return TM_WouldBlock;
		}

		/*
		 * #2461 (STALEKIND): the kind belongs to a writer that committed. One
		 * that aborted leaves none, or a row an online rewrite moved since
		 * would be taken for deleted by it, and skipped.
		 */
		if (!TransactionIdDidCommit(xwait))
			kind = PGCOLUMNAR_ROW_MARK_UNKNOWN;
	}

	/*
	 * Still live at the latest snapshot, pushed active as a catalog scan
	 * requires. It decodes nothing: the slot is filled from the caller's
	 * snapshot, which the executor keeps registered, because the slot keeps a
	 * pointer to the snapshot that filled it. The latest snapshot is kept for a
	 * row that the caller's does not see (#2719).
	 */
	if (*latest != NULL)
		UnregisterSnapshot(*latest);	/* from the version before this one */
	*latest = RegisterSnapshot(GetLatestSnapshot());
	PushActiveSnapshot(*latest);
	live = PgColumnarReadRowByNumberCols(rel, GetActiveSnapshot(), rowNumber,
										 slot->tts_values, slot->tts_isnull, NULL);
	PopActiveSnapshot();

	/*
	 * A row this transaction still buffers has no group yet, so the read above
	 * misses it. It is live: this transaction would have marked it, and a mark
	 * was refused above. An AFTER ROW trigger's upsert of a row its own
	 * statement inserted reaches this.
	 */
	if (!live)
		live = PgColumnarBufferedRowByNumber(rel, rowNumber, snapshot,
											 slot->tts_values, slot->tts_isnull);

	/*
	 * A row this transaction inserted under a command the caller's snapshot
	 * cannot see, still buffered or flushed: heap's TM_Invisible (B4). An
	 * upsert that meets its own command's row turns that into 21000; any other
	 * answer sends it round its retry loop for ever.
	 */
	if (!live &&
		(PgColumnarRowIsBuffered(rel, rowNumber) ||
		 PgColumnarCidRowHidden(storageId, rowNumber, snapshot)))
	{
		pgcolumnar_store_own_row(rel, tid, slot);
		return TM_Invisible;
	}

	/*
	 * A writer committed after the caller's snapshot (section 1). Under
	 * FIND_LAST_VERSION (#2425 C) the row's fate decides: a DELETE is
	 * TM_Deleted, a move to another partition heap's 40001, and a user's
	 * UPDATE is followed to its new version, giving back the tag and the pin
	 * this call took on the dead one, as heap holds nothing on it. So is a
	 * row an online rewrite moved, through its map (#2425 M). A version with
	 * no known next one is 40001 here, never TM_Updated, which the executor
	 * cannot take from this lock. A key UPDATE has a pointer since #2425 B. Without the flag the kind decides, as
	 * pgcolumnar_gone_result says.
	 */
	if (!live && (flags & TUPLE_LOCK_FLAG_FIND_LAST_VERSION) != 0)
	{
		deadRow = rowNumber;
		goto follow_chain;
	}

	/*
	 * #2526: at REPEATABLE READ and SERIALIZABLE a FOR KEY SHARE, as a foreign
	 * key check takes, of a row a committed UPDATE that changed no key column
	 * replaced. The two do not conflict, so heap_lock_tuple locks the version
	 * the caller's snapshot sees and returns it, and carries the lock to the
	 * newer versions (heap_lock_updated_tuple), so a later DELETE or key
	 * UPDATE of them waits for this transaction. Do the same: keep the tag and
	 * pin on this version, follow to the new one as for an open non-key UPDATE
	 * (K2), and fill the slot from the caller's snapshot below. A key UPDATE,
	 * a DELETE, a move or a stronger mode still fails.
	 *
	 * #2523: a row a committed online rewrite (compact_rewrite, recluster,
	 * merge_small_groups) moved is followed the same way, through the
	 * rewrite's map to the row it moved to. A move is not a change to the row,
	 * and heap's control, a non-key UPDATE of it, gives this result.
	 */
	if (!live && mode == LockTupleKeyShare)
	{
		uint64		next;
		uint8		fate = pgcolumnar_row_fate(storageId, rowNumber, kind, &next);

		if ((fate == PGCOLUMNAR_ROW_MARK_NOKEY ||
			 fate == PGCOLUMNAR_ROW_MARK_REWRITTEN) && next != 0)
		{
			live = true;
			follow = true;
			forward = next;
			followWriter = InvalidTransactionId;	/* committed */
		}
	}
	if (!live)
	{
		result = pgcolumnar_gone_result(storageId, rowNumber, kind, flags, tmfd);
		if (result == TM_Deleted)	/* #2520 */
			return pgcolumnar_deleted_give_back(rel, rowNumber, mode, fresh,
												&pinTaken, &handPins,
												&nHandPins);
		return result;
	}

	if (follow)
	{
		result = pgcolumnar_follow_forward(rel, storageId, rowNumber, forward,
										   followWriter, mode, wait_policy,
										   flags, tmfd, slot, &restart,
										   &handPins, &nHandPins);

		/*
		 * #2425 B: a later version's committed key UPDATE. The lock goes on
		 * from the version it replaced, as heapam_tuple_lock follows t_ctid
		 * when heap_lock_tuple's chain walk gives TM_Updated, and this call
		 * holds nothing on the row it started from.
		 */
		if (restart != 0)
		{
			deadRow = restart;
			goto follow_chain;
		}
		/*
		 * #2520: a later version the follow found deleted. The follow gave
		 * back what it took on the versions it passed; this gives back the
		 * first row's.
		 */
		if (result == TM_Deleted)
			return pgcolumnar_deleted_give_back(rel, rowNumber, mode, fresh,
												&pinTaken, &handPins,
												&nHandPins);
		if (result != TM_Ok)
		{
			/* SKIP LOCKED: a skipped row must not stay locked */
			if (result == TM_WouldBlock && fresh != 0)
				PgColumnarRowTagRelease(rel, rowNumber, mode, fresh);
			return result;
		}
	}

	/*
	 * Step 6 item 1: the row is live at the latest snapshot and locked, but the
	 * caller's snapshot may predate it. ON CONFLICT DO UPDATE locks the
	 * conflicting row with flags 0 after waiting for its writer, so the row is
	 * that writer's new version. Heap returns it whatever the snapshot, so fill
	 * the slot at the snapshot that found the row live above. A newer one may
	 * not see it: a FOR KEY SHARE lock lets an UPDATE that changes no key column
	 * commit in between (#2719). The fetch decodes every column, so the slot
	 * keeps only its scan note, which then names the caller's snapshot: this one
	 * is given back when the lock returns. At REPEATABLE READ the caller's own
	 * visibility check still finds the row invisible to its snapshot (40001).
	 */
	PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_LIVE);	/* a test pauses here */
	if (!pgcolumnar_tuple_fetch_row_version(rel, tid, snapshot, slot))
	{
		bool		found;

		PushActiveSnapshot(*latest);
		found = pgcolumnar_tuple_fetch_row_version(rel, tid, *latest, slot);
		PopActiveSnapshot();
		if (!found)
			COLUMNAR_UNSUPPORTED("row locking of a row this snapshot cannot see");
		PgColumnarSlotNoteScan(slot, rel, snapshot);
	}

	return TM_Ok;

	/* #2425 C: follow deadRow's fate, under FIND_LAST_VERSION only */
follow_chain:
	{
		uint64		next;
		uint8		fate = pgcolumnar_row_fate(storageId, deadRow,
											   deadRow == rowNumber ? kind
											   : PGCOLUMNAR_ROW_MARK_UNKNOWN,
											   &next);

		/* #2520: nothing stays on a deleted version, as on heap */
		if (fate == PGCOLUMNAR_ROW_MARK_DELETE)
			return pgcolumnar_deleted_give_back(rel, rowNumber, mode, fresh,
												&pinTaken, &handPins,
												&nHandPins);
		if (fate == PGCOLUMNAR_ROW_MARK_MOVE)
			ereport(ERROR,
					(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("tuple to be locked was already moved to another partition due to concurrent update")));
		if (next == 0)
			ereport(ERROR,
					(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("columnar: could not serialize access due to concurrent update or delete of the same row")));

		if (fresh != 0)
			PgColumnarRowTagRelease(rel, rowNumber, mode, fresh);
		PgColumnarRowGroupPinGiveBack(&pinTaken);
		if (handPins != NULL)
		{
			int			i;

			/* #2515: and the pins a hand-back took on the versions it passed */
			for (i = 0; i < nHandPins; i++)
				PgColumnarRowGroupPinGiveBack(&handPins[i]);
			pfree(handPins);
			handPins = NULL;
			nHandPins = 0;
		}

		/* nit 8: never grant past a chain this long */
		if (++hops >= 100000)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("columnar: row lock chain of relation \"%s\" is longer than %d versions",
							RelationGetRelationName(rel), hops)));
		PgColumnarRowNumberToItemPointer(next, tid);
		ItemPointerCopy(tid, &tmfd->ctid);
		tmfd->traversed = true;
		goto next_version;
	}
}

static TM_Result
pgcolumnar_tuple_lock(Relation rel, ItemPointer tid, Snapshot snapshot,
					TupleTableSlot *slot, CommandId cid, LockTupleMode mode,
					LockWaitPolicy wait_policy, uint8 flags,
					TM_FailureData *tmfd)
{
	/*
	 * A logical replication apply worker locks each row it updates or deletes
	 * (FindReplTupleInLocalRel, LockTupleExclusive, flags 0), and retries on
	 * TM_Updated and TM_Deleted (should_refetch_tuple). Until row locks (#2095)
	 * this refused it (#435).
	 */
	ItemPointerData own = *tid;
	Snapshot	latest = NULL;	/* the one that found the row live (#2719) */
	TM_Result	result;

	result = PgColumnarTupleLockLive(rel, &own, snapshot, slot, mode,
									 wait_policy, flags, tmfd, &latest);
	if (latest != NULL)
		UnregisterSnapshot(latest);
	*tid = own;
	return result;
}

/*
 * pgcolumnar_relation_copy_data
 *		ALTER TABLE ... SET TABLESPACE (#2102): copy the relation's storage to a
 *		new file, as heapam_relation_copy_data does.
 *
 *		A byte copy is enough because nothing columnar names the file. The
 *		storage id is in the metapage, which is copied with the rest of the main
 *		fork, and every catalog row is keyed by that id or by the relation's oid.
 *		A projection has a storage id of its own but writes its pages into this
 *		relation's main fork, so it moves with it. So the storage id is kept,
 *		unlike relation_set_new_filelocator, which starts empty storage under a
 *		new one, and no catalog row changes.
 *
 *		The shared buffers are flushed first because the copy reads the file.
 *		RelationCopyStorage WAL-logs every page with log_newpage when the
 *		relation is permanent and WAL is needed, and syncs the file otherwise.
 *		The old file is unlinked at commit, the new one at abort.
 *
 *		Rows still buffered in this backend's write state are not flushed here:
 *		they are written at their next flush through the relation as it is then,
 *		which is the new file after the move and the old one after a rollback.
 *		Every fork that exists is copied, as heap does, though columnar writes
 *		only the main fork.
 */
static void
pgcolumnar_relation_copy_data(Relation rel, const RelFileLocator *newrlocator)
{
	SMgrRelation dstrel;
	ForkNumber	forkNum;

	FlushRelationBuffers(rel);

	dstrel = PgColumnarRelationCreateStorage(*newrlocator, rel->rd_rel->relpersistence);

	RelationCopyStorage(RelationGetSmgr(rel), dstrel, MAIN_FORKNUM,
						rel->rd_rel->relpersistence);

	for (forkNum = MAIN_FORKNUM + 1; forkNum <= MAX_FORKNUM; forkNum++)
	{
		if (smgrexists(RelationGetSmgr(rel), forkNum))
		{
			smgrcreate(dstrel, forkNum, false);
			if (RelationIsPermanent(rel) ||
				(rel->rd_rel->relpersistence == RELPERSISTENCE_UNLOGGED &&
				 forkNum == INIT_FORKNUM))
				log_smgrcreate(newrlocator, forkNum);
			RelationCopyStorage(RelationGetSmgr(rel), dstrel, forkNum,
								rel->rd_rel->relpersistence);
		}
	}

	RelationDropStorage(rel);
	smgrclose(dstrel);
}

static void
pgcolumnar_relation_copy_for_cluster(COLUMNAR_COPY_FOR_CLUSTER_ARGS)
{
	/*
	 * CLUSTER and VACUUM FULL on 15 through 19, and REPACK on 19 (#2103). This
	 * raised "not supported yet" until then, so vacuumdb --full and clusterdb
	 * stopped at the first columnar table. See PgColumnarCopyForCluster.
	 *
	 * use_sort is not consulted: a btree order is always rebuilt by a sort.
	 * OldestXmin is not either, because no deleted row is kept for an older
	 * snapshot; the rewrite xid in the new metapage refuses such a snapshot.
	 */
#if PG_VERSION_NUM >= 190000
	/* set only for REPACK (CONCURRENTLY), which core allows on heap alone */
	if (snapshot != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar: REPACK (CONCURRENTLY) is not supported")));
#endif

	PgColumnarCopyForCluster(OldTable, NewTable, OldIndex, num_tuples,
							 tups_vacuumed);
	*tups_recently_dead = 0;
	*xid_cutoff = InvalidTransactionId;
	*multi_cutoff = InvalidMultiXactId;
}

/*
 * pgcolumnar_index_build_range_scan
 *		Scan every live row of the columnar table and hand it to the index
 *		build callback, so CREATE INDEX (btree or hash) works over a columnar
 *		table (spec 9). Deleted rows (delete vector) are skipped by the reader, so
 *		they are not indexed. Each row's synthetic item pointer (spec 6) is the
 *		TID recorded in the index.
 *
 *		Only a full-table build is supported: a partial block range would have
 *		no meaning for synthetic item pointers, and concurrent validation uses a
 *		separate callback. Pending writes are flushed first so buffered rows are
 *		included in the build.
 */
static double
pgcolumnar_index_build_range_scan(Relation table_rel, Relation index_rel,
								struct IndexInfo *index_info, bool allow_sync,
								bool anyvisible, bool progress,
								BlockNumber start_blockno, BlockNumber numblocks,
								IndexBuildCallback callback, void *callback_state,
								TableScanDesc scan)
{
	SnapshotData deadHorizon;
	Snapshot	deadHorizonReg;
	Snapshot	readSnapshot;
	PgColumnarReadState *readState;
	bool		ownReadState;
	Bitmapset  *projected;
	int			nProjected = 0;
	EState	   *estate;
	ExprContext *econtext;
	ExprState  *predicate;
	TupleTableSlot *slot;
	Datum		indexValues[INDEX_MAX_KEYS];
	bool		indexNulls[INDEX_MAX_KEYS];
	double		reltuples = 0;
	bool		alive;
	uint64		rowNumber;

	if (start_blockno != 0 || numblocks != InvalidBlockNumber)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar: partial-range index build is not supported")));

	/* persist buffered rows and delete marks so the build sees them (spec 9) */
	PgColumnarFlushWriteStateForRelation(RelationGetRelid(table_rel));
	PgColumnarFlushDeleteVectorForRelation(table_rel);

	estate = CreateExecutorState();
	econtext = GetPerTupleExprContext(estate);
	slot = table_slot_create(table_rel, NULL);
	econtext->ecxt_scantuple = slot;

	/* a partial index only indexes rows satisfying its predicate */
	predicate = ExecPrepareQual(index_info->ii_Predicate, estate);

	/*
	 * Obtain the reader. A parallel index build passes the TableScanDesc it
	 * opened with table_beginscan_parallel; that scan already holds a reader
	 * bound to the shared parallel scan, whose per-group claim (see
	 * pgcolumnar_next_group_index) hands each participant distinct row groups.
	 * We must read through that reader, not a private one: a private full-table
	 * reader in every participant would index every row once per participant,
	 * producing duplicate (key, TID) entries. When no scan is supplied (a serial
	 * build), open a private reader under an MVCC snapshot: the active snapshot
	 * when one is set (planning/DDL always has one), otherwise the transaction
	 * snapshot. The reader advances the command id internally for
	 * read-your-writes.
	 */
	/*
	 * Project. The columns this build needs are all in our own arguments and we
	 * were throwing them away, so a one-column index on a wide table decoded
	 * every column (#413).
	 *
	 * Three sources, and missing any of them reads unset slot values:
	 *   ii_IndexAttrNumbers  the key columns
	 *   ii_Expressions       an expression index references more
	 *   ii_Predicate         a partial index evaluates against more
	 *
	 * PgColumnarProjectionFromAttnos returns NULL for "every column", which
	 * covers a whole-row or system-column reference, and is what the custom scan
	 * already does with the same escapes.
	 *
	 * Computed before the branch because BOTH readers need it. Every
	 * participant in a parallel build computes the same set from the same
	 * IndexInfo, so they agree without having to communicate.
	 */
	{
		Bitmapset  *needed = NULL;
		int			i;

		for (i = 0; i < index_info->ii_NumIndexAttrs; i++)
		{
			AttrNumber	attno = index_info->ii_IndexAttrNumbers[i];

			/* 0 marks an expression column; Vars come from ii_Expressions */
			if (attno != 0)
				needed = bms_add_member(needed,
										attno - FirstLowInvalidHeapAttributeNumber);
		}
		pull_varattnos((Node *) index_info->ii_Expressions, 1, &needed);
		pull_varattnos((Node *) index_info->ii_Predicate, 1, &needed);

		/*
		 * nProjected is a required out-parameter, not the number we report.
		 * The DEBUG1 line below reads the count off the reader instead; see
		 * the comment there for why.
		 */
		projected = PgColumnarProjectionFromAttnos(needed,
												 RelationGetDescr(table_rel)->natts,
												 &nProjected);
	}

	if (scan != NULL)
	{
		/*
		 * An index build always wants the relation's current shape: it is
		 * indexing what the table is now, not what an in-flight rewrite is
		 * converting away from.
		 */
		readState = pgcolumnar_scan_read_state((PgColumnarScanDesc) scan,
											 RelationGetDescr(table_rel));

		/*
		 * This reader was opened through the table-AM scan interface, which has
		 * nowhere to carry a projection, so it would decode every column. We
		 * know better here, so narrow it before the first read.
		 *
		 * This branch is not hypothetical and it is not the rare case: with
		 * parallel maintenance workers available, EVERY participant including
		 * the leader arrives here, and the serial branch below never runs. Fix
		 * only the serial branch and a parallel build stays unprojected.
		 */
		PgColumnarReadSetProjection(readState, projected);
		ownReadState = false;
		readSnapshot = scan->rs_snapshot;
	}
	else
	{
		/*
		 * Registered, as heapam_index_build_range_scan registers its own. A
		 * reader's catalog scans assert the snapshot is registered or active
		 * (PG 18+). With no active snapshot, as when an ON COMMIT DELETE ROWS
		 * table's indexes are rebuilt at pre-commit (#2496), the transaction
		 * snapshot is neither, and an assert build died there.
		 */
		if (ActiveSnapshotSet())
			readSnapshot = RegisterSnapshot(GetActiveSnapshot());
		else
			readSnapshot = RegisterSnapshot(GetTransactionSnapshot());

		readState = PgColumnarBeginRead(table_rel, readSnapshot, NULL,
									  projected, 0, NULL);
		ownReadState = true;
	}

	/* deleted rows too, flagged, so the build can index them as not alive (#1341) */
	PgColumnarReadSetEmitDeleted(readState, true);

	/*
	 * BUT NOT A ROW DEAD TO EVERY TRANSACTION (#1407). The horizon sees exactly the
	 * transactions committed before every running snapshot began, so a row deleted
	 * under it is one no snapshot can see, and heap's build skips the like. With
	 * every deleted row indexed, REINDEX -- documented as what reclaims stale
	 * entries -- reclaimed none: 9 rows in 10 deleted, and the rebuilt index kept
	 * its size where heap's shrank to a tenth. curcid 0 keeps this transaction's
	 * own writes out of it; a row it deleted is not dead to all anyway.
	 */
	/*
	 * EXCEPT IN A CONCURRENT BUILD, WHERE THE HORIZON IS THE BUILD'S OWN SNAPSHOT
	 * (#2379). heapam_index_build_range_scan computes OldestXmin only when
	 * !ii_Concurrent; a concurrent build reads under an MVCC snapshot and indexes
	 * exactly the rows that snapshot sees, every one as alive. A transaction whose
	 * snapshot is older and still sees a row deleted before the build's never uses
	 * the new index: core waits for every such snapshot (WaitForOlderSnapshots)
	 * before the index is marked valid or swapped in, and validate adds the rows
	 * written after the build's snapshot. With the dead-to-all horizon instead, one
	 * idle REPEATABLE READ session anywhere kept every deleted row's entry, so
	 * REINDEX CONCURRENTLY reclaimed nothing on a busy server, where heap's shrank
	 * to a tenth. The horizon is the snapshot the reader reads under, the parallel
	 * scan's in a parallel build, so a row deleted under the one is deleted under
	 * the other and none is emitted as not alive.
	 */
	if (index_info->ii_Concurrent)
	{
		Assert(IsMVCCSnapshot(readSnapshot));
		deadHorizonReg = RegisterSnapshot(readSnapshot);
	}
	else
	{
		memset(&deadHorizon, 0, sizeof(deadHorizon));
		deadHorizon.snapshot_type = SNAPSHOT_MVCC;
		deadHorizon.xmin = GetOldestNonRemovableTransactionId(table_rel);
		deadHorizon.xmax = deadHorizon.xmin;
		deadHorizon.curcid = FirstCommandId;
		/* registered: a visibility check asserts it (PG 18+), and the copy outlives this frame */
		deadHorizonReg = RegisterSnapshot(&deadHorizon);
	}
	PgColumnarReadSetDeadHorizon(readState, deadHorizonReg);

	/*
	 * Say which branch ran and how wide the reader it produced will actually
	 * read, so a test can assert the projection NARROWED rather than infer it
	 * from a stopwatch. A fix that silently did nothing would pass every
	 * correctness check, and a wall-clock check on a quiet machine, which is
	 * the failure mode this projection is being added to avoid.
	 *
	 * The count comes from the READER, not from nProjected. Reporting what we
	 * computed would keep printing "1 of 20" if the parallel branch stopped
	 * applying it, and the assertion guarding that branch would pass while the
	 * build read every column. Reporting what the reader will decode cannot.
	 *
	 * DEBUG1, so it costs nothing at the default log level.
	 */
	elog(DEBUG1,
		 "columnar: %s index build on \"%s\" projecting %d of %d columns",
		 scan != NULL ? "parallel" : "serial",
		 RelationGetRelationName(index_rel),
		 PgColumnarReadProjectedCount(readState),
		 RelationGetDescr(table_rel)->natts);

	while (true)
	{
		CHECK_FOR_INTERRUPTS();

		ExecClearTuple(slot);
		if (!PgColumnarReadNextRow(readState, slot->tts_values, slot->tts_isnull,
								 &rowNumber))
			break;
		ExecStoreVirtualTuple(slot);
		alive = !PgColumnarReadLastRowDeleted(readState);

		if (alive)
			reltuples += 1;

		MemoryContextReset(econtext->ecxt_per_tuple_memory);

		if (predicate != NULL && !ExecQual(predicate, econtext))
			continue;

		FormIndexDatum(index_info, slot, estate, indexValues, indexNulls);

		PgColumnarRowNumberToItemPointer(rowNumber, &slot->tts_tid);

		/*
		 * A DELETED ROW IS INDEXED TOO, AS NOT ALIVE (#1341). The build reads
		 * under a current snapshot, but a transaction whose snapshot began before
		 * the delete still sees the row, and may use this index. Leaving the row
		 * out made that transaction's index scan miss a row it can see. Measured
		 * before this change: REPEATABLE READ, then a committed DELETE of row
		 * 4242, then CREATE INDEX; the old snapshot's index lookup of 4242 found
		 * 0 rows, where its scan of the table found 1. Heap indexes a
		 * recently-dead tuple the same way, as not alive, so a unique index does
		 * not count it as a duplicate. The fetch still filters by each caller's
		 * snapshot, so a new snapshot does not see the row by this entry.
		 */
		callback(index_rel, &slot->tts_tid, indexValues, indexNulls, alive,
				 callback_state);
	}

	if (ownReadState)
	{
		PgColumnarEndRead(readState);
		UnregisterSnapshot(readSnapshot);
	}
	ExecDropSingleTupleTableSlot(slot);
	FreeExecutorState(estate);

	/*
	 * The table AM contract makes index_build_range_scan the owner of a scan the
	 * caller supplied: it must end it, exactly as heapam_index_build_range_scan
	 * calls table_endscan on the passed scan whether or not it created the scan
	 * itself. pgcolumnar_scan_begin took a relation reference (and, for a worker,
	 * a registered snapshot) and created the reader used above; table_endscan
	 * runs pgcolumnar_scan_end, which ends that reader and releases the reference.
	 * Omitting this leaked one relation reference per build participant, which
	 * surfaced at commit as "resource was not closed: relation".
	 */
	if (scan != NULL)
		table_endscan(scan);
	UnregisterSnapshot(deadHorizonReg);

	return reltuples;
}

/*
 * pgcolumnar_index_validate_scan
 *		The third phase of CREATE INDEX CONCURRENTLY and REINDEX CONCURRENTLY
 *		(#2099): insert into the index every row visible to core's reference
 *		snapshot whose TID the index lacks. Those are the rows written after the
 *		build's snapshot by transactions that did not yet know the index was
 *		ready. Core keeps every lock and every wait; validate_index hands us the
 *		index's TIDs in state->tuplesort, sorted.
 *
 *		Heap merges that sorted set with one scan in block order. A columnar scan
 *		promises no row-number order: row numbers are reserved per writer at
 *		insert, and the writers' groups are flushed in whatever order they
 *		commit. So this runs in two passes, both bounded by
 *		maintenance_work_mem:
 *
 *		  1. read the table under the snapshot, deleted rows not emitted, and
 *		     sort each visible row's synthetic TID into a second tuplesort;
 *		  2. merge the two sorted sets, and for each visible TID the index lacks,
 *		     fetch the row under the same snapshot and insert it.
 *
 *		The fetch, like the reader, applies delete marks and the cid registry
 *		for the snapshot (#2247, #2267). An UPDATE is a delete and an insert, so
 *		the new row has its own TID and there are no HOT chains to resolve. This
 *		backend writes nothing to the table itself: both commands refuse a
 *		transaction block.
 *
 *		A unique index is checked as heap checks it, with UNIQUE_CHECK_YES, after
 *		waiting out any inserter that holds the key's lock (see
 *		PgColumnarWaitUniqueKey): its row may still be in its private buffer,
 *		where the check cannot see it.
 */
/*
 * Wait pgcolumnar.validate_hold_ms, interruptibly, reporting wait event
 * Extension. Zero (the default) is a no-op.
 */
static void
pgcolumnar_validate_hold(void)
{
	long		remaining = (long) pgcolumnar_validate_hold_ms;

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

static void
pgcolumnar_index_validate_scan(Relation table_rel, Relation index_rel,
							 struct IndexInfo *index_info, Snapshot snapshot,
							 struct ValidateIndexState *state)
{
	TupleDesc	tupdesc = RelationGetDescr(table_rel);
	Tuplesortstate *visible;
	PgColumnarReadState *readState;
	Bitmapset  *needed = NULL;
	Bitmapset  *projected;
	int			nProjected = 0;
	Datum	   *values;
	bool	   *nulls;
	uint64		rowNumber;
	struct IndexFetchTableData *fetch;
	TupleTableSlot *slot;
	EState	   *estate;
	ExprContext *econtext;
	ExprState  *predicate;
	Datum		indexValues[INDEX_MAX_KEYS];
	bool		indexNulls[INDEX_MAX_KEYS];
	Datum		tsval;
	bool		tsnull;
	bool		indexDone = false;
	bool		haveIndexTid = false;
	int64		indexTid = 0;
	int			i;

	/* nothing of ours is buffered (no transaction block), but be exact */
	PgColumnarFlushWriteStateForRelation(RelationGetRelid(table_rel));
	PgColumnarFlushDeleteVectorForRelation(table_rel);

	/*
	 * Pass 2 inserts into the index, a unique one too, and the btree calls our
	 * fetch under its leaf lock (#2447).
	 */
	PgColumnarLockIndexFetchCatalogs();

	/*
	 * Pass 1. Project to the index's own columns, as the build does (#413): the
	 * reader needs at least one column, and these are the ones it may have
	 * decoded already.
	 */
	for (i = 0; i < index_info->ii_NumIndexAttrs; i++)
	{
		AttrNumber	attno = index_info->ii_IndexAttrNumbers[i];

		if (attno != 0)
			needed = bms_add_member(needed,
									attno - FirstLowInvalidHeapAttributeNumber);
	}
	pull_varattnos((Node *) index_info->ii_Expressions, 1, &needed);
	pull_varattnos((Node *) index_info->ii_Predicate, 1, &needed);
	projected = PgColumnarProjectionFromAttnos(needed, tupdesc->natts,
											   &nProjected);

	visible = tuplesort_begin_datum(INT8OID, Int8LessOperator, InvalidOid, false,
									maintenance_work_mem, NULL, TUPLESORT_NONE);
	values = palloc(sizeof(Datum) * Max(tupdesc->natts, 1));
	nulls = palloc(sizeof(bool) * Max(tupdesc->natts, 1));

	readState = PgColumnarBeginRead(table_rel, snapshot, NULL, projected, 0, NULL);

	/*
	 * A developer pause (pgcolumnar.validate_hold_ms): the reference snapshot is
	 * taken and the scan has begun, but no row group has been read, so a test
	 * can commit a delete in between. The reader applies each group's delete
	 * vector as of the snapshot when it reaches the group, so a row whose delete
	 * the snapshot does not see is still emitted and still indexed: it stays
	 * visible to the snapshot, and to every older one.
	 */
	pgcolumnar_validate_hold();

	while (PgColumnarReadNextRow(readState, values, nulls, &rowNumber))
	{
		ItemPointerData tid;

		CHECK_FOR_INTERRUPTS();

		PgColumnarRowNumberToItemPointer(rowNumber, &tid);
		tuplesort_putdatum(visible, Int64GetDatum(itemptr_encode(&tid)), false);
		state->htups += 1;
	}
	PgColumnarEndRead(readState);
	tuplesort_performsort(visible);

	/* Pass 2: merge, fetch and insert what the index lacks. */
	fetch = COLUMNAR_TABLE_INDEX_FETCH_BEGIN(table_rel);
	slot = table_slot_create(table_rel, NULL);
	estate = CreateExecutorState();
	econtext = GetPerTupleExprContext(estate);
	econtext->ecxt_scantuple = slot;
	predicate = ExecPrepareQual(index_info->ii_Predicate, estate);

	while (COLUMNAR_TUPLESORT_GETDATUM(visible, &tsval, &tsnull))
	{
		int64		visibleTid = DatumGetInt64(tsval);
		ItemPointerData tid;
		bool		call_again = false;
		bool		all_dead = false;

		CHECK_FOR_INTERRUPTS();

		while (!indexDone && (!haveIndexTid || indexTid < visibleTid))
		{
			Datum		ival;
			bool		inull;

			if (COLUMNAR_TUPLESORT_GETDATUM(state->tuplesort, &ival, &inull))
			{
				indexTid = DatumGetInt64(ival);
				haveIndexTid = true;
			}
			else
				indexDone = true;
		}
		if (haveIndexTid && !indexDone && indexTid == visibleTid)
			continue;

		itemptr_decode(&tid, visibleTid);
		MemoryContextReset(econtext->ecxt_per_tuple_memory);

		/*
		 * The same snapshot that just showed the row must show it again. Not
		 * finding it would leave the index without a visible row, so fail the
		 * build (leaving the index invalid, as core does) rather than skip it.
		 */
		if (!table_index_fetch_tuple(fetch, &tid, snapshot, slot, &call_again,
									 &all_dead))
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg_internal("columnar: row " UINT64_FORMAT " of \"%s\" is visible to the scan but not to the fetch",
									 PgColumnarItemPointerToRowNumber(&tid),
									 RelationGetRelationName(table_rel))));

		if (predicate != NULL && !ExecQual(predicate, econtext))
			continue;

		FormIndexDatum(index_info, slot, estate, indexValues, indexNulls);

		if (index_info->ii_Unique)
			PgColumnarWaitUniqueKey(table_rel, RelationGetRelid(index_rel), slot);

		index_insert(index_rel, indexValues, indexNulls, &tid, table_rel,
					 index_info->ii_Unique ? UNIQUE_CHECK_YES : UNIQUE_CHECK_NO,
					 false, index_info);
		state->tups_inserted += 1;
	}

	tuplesort_end(visible);
	table_index_fetch_end(fetch);
	ExecDropSingleTupleTableSlot(slot);
	FreeExecutorState(estate);
	pfree(values);
	pfree(nulls);

	/* these may have been pointing to the now-gone estate */
	index_info->ii_ExpressionsState = NIL;
	index_info->ii_PredicateState = NULL;
}

static void
pgcolumnar_sample_free(PgColumnarScanDesc scan)
{
	if (scan->sampleState == NULL)
		return;
	PgColumnarEndRead(scan->sampleState->rs);
	MemoryContextDelete(scan->sampleState->cx);
	scan->sampleState = NULL;
}

static int
pgcolumnar_sample_group_cmp(const void *a, const void *b)
{
	const PgColumnarSampleGroup *x = (const PgColumnarSampleGroup *) a;
	const PgColumnarSampleGroup *y = (const PgColumnarSampleGroup *) b;

	return (x->first < y->first) ? -1 : (x->first > y->first) ? 1 : 0;
}

/*
 * pgcolumnar_sample_state
 *		The sampling state, built on the first block: the reader, its row groups
 *		by first row, and the runs of blocks they reach.
 */
static PgColumnarSampleState *
pgcolumnar_sample_state(PgColumnarScanDesc scan)
{
	PgColumnarSampleState *st = scan->sampleState;
	Relation	rel = scan->rs_base.rs_rd;
	const uint64 k = COLUMNAR_VALID_ITEMPOINTER_OFFSETS;
	MemoryContext oldContext;
	List	   *groupList;
	ListCell   *lc;
	uint64		total = 0;
	int			i;

	if (st != NULL)
		return st;

	st = MemoryContextAllocZero(scan->scanContext, sizeof(PgColumnarSampleState));
	st->cx = AllocSetContextCreate(scan->scanContext, "columnar sample",
								   ALLOCSET_DEFAULT_SIZES);
	oldContext = MemoryContextSwitchTo(st->cx);
	st->blockCx = AllocSetContextCreate(st->cx, "columnar sample block",
										ALLOCSET_DEFAULT_SIZES);
	st->pendingCx = AllocSetContextCreate(st->cx, "columnar sample held row",
										  ALLOCSET_SMALL_SIZES);
	st->tupdesc = RelationGetDescr(rel);
	st->natts = st->tupdesc->natts;

	/* the reader a sequential scan builds, over the same storage and snapshot */
	st->rs = PgColumnarBeginReadWithStorage(rel, scan->rs_base.rs_snapshot,
											PgColumnarStorageId(rel), st->tupdesc,
											NULL, NULL, 0, NULL);
	groupList = PgColumnarReadGroupList(st->rs);

	st->groups = palloc(sizeof(PgColumnarSampleGroup) * Max(list_length(groupList), 1));
	i = 0;
	foreach(lc, groupList)
	{
		NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);
		int			listIndex = foreach_current_index(lc);

		if (rg->rowCount == 0)
			continue;
		st->groups[i].first = rg->firstRowNumber;
		st->groups[i].count = rg->rowCount;
		st->groups[i].listIndex = listIndex;
		i++;
	}
	st->ngroups = i;
	if (st->ngroups > 1)
		qsort(st->groups, st->ngroups, sizeof(PgColumnarSampleGroup),
			  pgcolumnar_sample_group_cmp);

	/*
	 * Runs of consecutive blocks the groups reach. A block that two adjacent
	 * groups share belongs to one run. Groups never share a row number -- a row
	 * number is a row's identity -- but nothing here depends on it: groups that
	 * did would only set overlapping, and every block would then look at every
	 * group.
	 */
	st->runs = palloc(sizeof(PgColumnarSampleRun) * Max(st->ngroups, 1));
	st->nruns = 0;
	for (i = 0; i < st->ngroups; i++)
	{
		uint64		first = st->groups[i].first;
		uint64		last = first + st->groups[i].count - 1;
		uint64		bfirst = first / k;
		uint64		blast = last / k;

		if (i > 0 && first <= st->groups[i - 1].first + st->groups[i - 1].count - 1)
			st->overlapping = true;
		if (st->nruns > 0)
		{
			PgColumnarSampleRun *r = &st->runs[st->nruns - 1];
			uint64		rlast = r->firstBlock + r->nblocks - 1;

			if (bfirst <= rlast + 1)
			{
				if (blast > rlast)
					r->nblocks = blast - r->firstBlock + 1;
				continue;
			}
		}
		st->runs[st->nruns].firstBlock = bfirst;
		st->runs[st->nruns].nblocks = blast - bfirst + 1;
		st->nruns++;
	}
	for (i = 0; i < st->nruns; i++)
	{
		st->runs[i].before = total;
		total += st->runs[i].nblocks;
	}
	/* a block number holds 32 bits, and no more blocks than that exist */
	st->nblocks = (BlockNumber) Min(total, (uint64) MaxBlockNumber);

	st->present = palloc0(sizeof(bool) * k);
	st->values = palloc(sizeof(Datum) * k * Max(st->natts, 1));
	st->nulls = palloc(sizeof(bool) * k * Max(st->natts, 1));
	st->pendingValues = palloc(sizeof(Datum) * Max(st->natts, 1));
	st->pendingNulls = palloc(sizeof(bool) * Max(st->natts, 1));
	st->rowValues = palloc(sizeof(Datum) * Max(st->natts, 1));
	st->rowNulls = palloc(sizeof(bool) * Max(st->natts, 1));
	st->rsGroup = -1;
	MemoryContextSwitchTo(oldContext);

	scan->sampleState = st;
	return st;
}

/* copy a row the reader produced, whose values live in its per-row context */
static void
pgcolumnar_sample_copy_row(PgColumnarSampleState *st, MemoryContext cx,
						   const Datum *srcValues, const bool *srcNulls,
						   Datum *values, bool *nulls)
{
	MemoryContext oldContext = MemoryContextSwitchTo(cx);
	int			a;

	for (a = 0; a < st->natts; a++)
	{
		Form_pg_attribute att = TupleDescAttr(st->tupdesc, a);

		nulls[a] = srcNulls[a];
		values[a] = srcNulls[a] ? (Datum) 0 :
			datumCopy(srcValues[a], att->attbyval, att->attlen);
	}
	MemoryContextSwitchTo(oldContext);
}

/*
 * pgcolumnar_sample_read_range
 *		Gather group gi's visible rows lo .. hi into the current block.
 *
 *		The reader continues where it is when it is already in this group and has
 *		not passed lo; otherwise it starts the group over, which rewinds the
 *		group without reading it again when it is the one loaded. Rows below lo
 *		are passed without being built. A row read past hi is held for the next
 *		range rather than lost, since the reader only goes forward.
 */
static void
pgcolumnar_sample_read_range(PgColumnarSampleState *st, int gi,
							 uint64 lo, uint64 hi)
{
	uint64		blockFirst = (uint64) st->block * COLUMNAR_VALID_ITEMPOINTER_OFFSETS;

	if (st->rsGroup != gi || lo < st->rsPassed)
	{
		PgColumnarReadRestartAtGroup(st->rs, st->groups[gi].listIndex);
		st->rsGroup = gi;
		st->rsPassed = 0;
		st->rsExhausted = false;
		st->rsHavePending = false;
	}

	/* rows below lo are not wanted: pass them without building them */
	if (st->rsHavePending && st->pendingRow < lo)
		st->rsHavePending = false;
	if (!st->rsHavePending && !st->rsExhausted)
		PgColumnarReadSkipTo(st->rs, lo);

	for (;;)
	{
		uint64		row;
		const Datum *values;
		const bool *nulls;
		uint64		slotIndex;

		if (st->rsHavePending)
		{
			row = st->pendingRow;
			values = st->pendingValues;
			nulls = st->pendingNulls;
		}
		else if (st->rsExhausted)
			break;
		else if (!PgColumnarReadNextRow(st->rs, st->rowValues, st->rowNulls, &row))
		{
			st->rsExhausted = true;
			break;
		}
		else
		{
			values = st->rowValues;
			nulls = st->rowNulls;
		}

		if (row < lo)
		{
			st->rsHavePending = false;
			continue;
		}
		if (row > hi)
		{
			if (!st->rsHavePending)
			{
				MemoryContextReset(st->pendingCx);
				pgcolumnar_sample_copy_row(st, st->pendingCx, values, nulls,
										   st->pendingValues, st->pendingNulls);
				st->pendingRow = row;
				st->rsHavePending = true;
			}
			break;
		}

		slotIndex = row - blockFirst;
		pgcolumnar_sample_copy_row(st, st->blockCx, values, nulls,
								   &st->values[slotIndex * st->natts],
								   &st->nulls[slotIndex * st->natts]);
		st->present[slotIndex] = true;
		st->rsHavePending = false;
	}
	st->rsPassed = hi + 1;
}

/*
 * pgcolumnar_sample_load_block
 *		Make blockno the current block: hold the visible rows of every group its
 *		rows fall in.
 */
static void
pgcolumnar_sample_load_block(PgColumnarSampleState *st, BlockNumber blockno)
{
	const uint64 k = COLUMNAR_VALID_ITEMPOINTER_OFFSETS;
	uint64		lo = (uint64) blockno * k;
	uint64		hi = lo + k - 1;
	int			gi = 0;

	MemoryContextReset(st->blockCx);
	memset(st->present, 0, sizeof(bool) * k);
	st->block = blockno;
	st->maxOffset = InvalidOffsetNumber;

	/* the first group that ends at or after lo; groups are by first row */
	if (!st->overlapping)
	{
		int			l = 0;
		int			h = st->ngroups;

		while (l < h)
		{
			int			m = l + (h - l) / 2;

			if (st->groups[m].first + st->groups[m].count - 1 < lo)
				l = m + 1;
			else
				h = m;
		}
		gi = l;
	}

	for (; gi < st->ngroups; gi++)
	{
		PgColumnarSampleGroup *g = &st->groups[gi];
		uint64		glo;
		uint64		ghi;

		if (g->first > hi)
		{
			if (st->overlapping)
				continue;
			break;
		}
		if (g->first + g->count - 1 < lo)
			continue;			/* only when overlapping */
		glo = Max(lo, g->first);
		ghi = Min(hi, g->first + g->count - 1);
		if ((OffsetNumber) (ghi - lo + 1) > st->maxOffset)
			st->maxOffset = (OffsetNumber) (ghi - lo + 1);
		pgcolumnar_sample_read_range(st, gi, glo, ghi);
	}
}

static bool
pgcolumnar_scan_sample_next_block(TableScanDesc scan,
								struct SampleScanState *scanstate)
{
	PgColumnarScanDesc cscan = (PgColumnarScanDesc) scan;
	PgColumnarSampleState *st = pgcolumnar_sample_state(cscan);
	TsmRoutine *tsm = scanstate->tsmroutine;
	BlockNumber dense;
	int			l;
	int			h;

	/* as heap does for an empty relation, before the method is asked anything */
	if (st->nblocks == 0)
		return false;

	if (tsm->NextSampleBlock)
	{
		dense = tsm->NextSampleBlock(scanstate, st->nblocks);
		if (!BlockNumberIsValid(dense) || dense >= st->nblocks)
			return false;
	}
	else
	{
		/* a method that picks tuples only (BERNOULLI) sees every block once */
		if (st->nextDense >= st->nblocks)
			return false;
		dense = st->nextDense++;
	}

	CHECK_FOR_INTERRUPTS();

	/* the run holding the dense block: the last one starting at or before it */
	l = 0;
	h = st->nruns - 1;
	while (l < h)
	{
		int			m = l + (h - l + 1) / 2;

		if (st->runs[m].before <= dense)
			l = m;
		else
			h = m - 1;
	}
	pgcolumnar_sample_load_block(st, (BlockNumber) (st->runs[l].firstBlock +
													(dense - st->runs[l].before)));
	return true;
}

static bool
pgcolumnar_scan_sample_next_tuple(TableScanDesc scan,
								struct SampleScanState *scanstate,
								TupleTableSlot *slot)
{
	PgColumnarScanDesc cscan = (PgColumnarScanDesc) scan;
	PgColumnarSampleState *st = cscan->sampleState;
	TsmRoutine *tsm = scanstate->tsmroutine;

	Assert(st != NULL);
	for (;;)
	{
		OffsetNumber off;
		uint64		i;

		CHECK_FOR_INTERRUPTS();

		off = tsm->NextSampleTuple(scanstate, st->block, st->maxOffset);
		if (!OffsetNumberIsValid(off))
		{
			ExecClearTuple(slot);
			return false;
		}
		if (off > st->maxOffset || !st->present[off - 1])
			continue;

		/*
		 * The values stay in the block's context until the next block, so the
		 * slot can point at them, as heap's slot points into its pinned page.
		 */
		ExecClearTuple(slot);
		i = (uint64) (off - 1) * st->natts;
		memcpy(slot->tts_values, &st->values[i], sizeof(Datum) * st->natts);
		memcpy(slot->tts_isnull, &st->nulls[i], sizeof(bool) * st->natts);
		ExecStoreVirtualTuple(slot);
		ItemPointerSet(&slot->tts_tid, st->block, off);
		slot->tts_tableOid = RelationGetRelid(scan->rs_rd);
		PgColumnarSlotNoteScan(slot, scan->rs_rd, scan->rs_snapshot);
		return true;
	}
}

/* -------------------------------------------------------------------------
 * bitmap heap scans (#2108)
 *
 * A TID bitmap names blocks, and a block of a columnar table is the run of 291
 * row numbers PgColumnarRowNumberToItemPointer maps to it: row r is offset
 * r % 291 + 1 of block r / 291. So a bitmap's block is a slice of one row
 * group, or of two where a group boundary falls inside it, and each of its
 * rows is fetched exactly as an index scan fetches a row:
 *
 *   - visibility first, without decoding anything, through PgColumnarRowIsLive,
 *     which applies the scan's snapshot, the delete vector and the registry of
 *     which command wrote a row (#2247); then a deferred slot, which decodes
 *     the columns the executor asks for when it asks (#157, #2057);
 *   - a row still in this transaction's write buffer is read from there.
 *
 * Decoding is per group, not per row: the deferred decode goes through the
 * statement's fetch cache, which keeps a group's decoded columns for every
 * later fetch in that group, and a bitmap hands the rows over in row-number
 * order, so a group is decoded once while the scan is in it.
 *
 * An exact block returns the live rows among its listed offsets. A lossy block
 * stands for every row of the block: all 291 are tried, the live ones returned,
 * and the executor rechecks each against the original conditions, which is how
 * heap treats a lossy page.
 *
 * PG 15 to 17 have two callbacks: the executor iterates the bitmap and hands
 * each block to scan_bitmap_next_block, then calls scan_bitmap_next_tuple for
 * its rows. PG 18 moved the iteration into the access method: one callback,
 * reading the iterator the executor leaves in the scan descriptor, and
 * counting exact and lossy blocks for EXPLAIN ANALYZE itself. Every callback
 * a major declares is set, or none: a NULL one is a null function-pointer call
 * in the executor, not an error.
 * ------------------------------------------------------------------------- */

/*
 * pgcolumnar_bitmap_begin_block
 *		Make block `block` the current one: its candidate rows -- every row of
 *		the block when lossy, else the rows at the listed offsets -- and which
 *		of them the scan's snapshot sees, settled for the whole block at once.
 */
static void
pgcolumnar_bitmap_begin_block(PgColumnarScanDesc scan, BlockNumber block,
							  bool lossy, const OffsetNumber *offsets,
							  int noffsets)
{
	Relation	rel = scan->rs_base.rs_rd;
	uint64		base = (uint64) block * COLUMNAR_VALID_ITEMPOINTER_OFFSETS;
	int			n = 0;
	int			i;

	/* refuses a snapshot older than a whole-table rewrite (#2298), once */
	if (scan->bmStorageId == 0)
	{
		/*
		 * A serializable read locks the relation, as a scan does (#2733). Before
		 * the first block's marks are read, and once: the lock lasts longer than
		 * the scan. A bitmap without blocks read only the index, which locks
		 * its own pages.
		 */
		PredicateLockRelation(rel, scan->rs_base.rs_snapshot);
		scan->bmStorageId = PgColumnarStorageIdForSnapshot(rel,
														   scan->rs_base.rs_snapshot);
		scan->bmMarks.parent = scan->scanContext;
	}

	if (lossy)
	{
		for (i = 0; i < (int) COLUMNAR_VALID_ITEMPOINTER_OFFSETS; i++)
			if (base + i >= COLUMNAR_FIRST_ROW_NUMBER)
				scan->bmRows[n++] = base + i;
	}
	else
	{
		for (i = 0; i < noffsets; i++)
		{
			OffsetNumber off = offsets[i];

			/* an offset no columnar item pointer has (#2058) */
			if (off < FirstOffsetNumber ||
				off > COLUMNAR_VALID_ITEMPOINTER_OFFSETS ||
				base + (off - FirstOffsetNumber) < COLUMNAR_FIRST_ROW_NUMBER)
				continue;
			scan->bmRows[n++] = base + (off - FirstOffsetNumber);
		}
	}

	/*
	 * A block without rows costs nothing more (#2717). BRIN hands over every range
	 * without a summary, and a table emptied in place many times has only such
	 * blocks before its first row group.
	 */
	if (n > 0 && PgColumnarRowsInGap(rel, scan->bmStorageId, scan->bmRows[0],
									 scan->bmRows[n - 1], &scan->bmMarks))
		n = 0;
	else
		PgColumnarRowsLive(rel, scan->rs_base.rs_snapshot, scan->bmStorageId,
						   scan->bmRows, n, scan->bmLive, &scan->bmMarks);
	scan->bmCount = n;
	scan->bmNext = 0;
	scan->bmHaveBlock = true;
}

/*
 * pgcolumnar_bitmap_next_in_block
 *		The next row of the current block the snapshot sees, or false when the
 *		block has no more. A live row goes into the slot deferred, its
 *		visibility marked settled; a row the catalog does not hold may still be
 *		in this transaction's write buffer, read from there as an index fetch
 *		reads it.
 */
static bool
pgcolumnar_bitmap_next_in_block(PgColumnarScanDesc scan, TupleTableSlot *slot)
{
	Relation	rel = scan->rs_base.rs_rd;
	Snapshot	snapshot = scan->rs_base.rs_snapshot;

	while (scan->bmNext < scan->bmCount)
	{
		int			i = scan->bmNext++;
		uint64		rowNumber = scan->bmRows[i];

		if (scan->bmLive[i])
		{
			PgColumnarSlotStoreDeferred(slot, rel, snapshot, rowNumber);
			((PgColumnarSlot *) slot)->settledStorageId = scan->bmStorageId;
		}
		else
		{
			ExecClearTuple(slot);
			if (!PgColumnarBufferedRowByNumber(rel, rowNumber, snapshot,
											   slot->tts_values, slot->tts_isnull))
				continue;
			ExecStoreVirtualTuple(slot);
			pgcolumnar_slot_note_buffered(slot, rel, rowNumber);
		}

		PgColumnarRowNumberToItemPointer(rowNumber, &slot->tts_tid);
		slot->tts_tableOid = RelationGetRelid(rel);
		PgColumnarSlotNoteScan(slot, rel, snapshot);
		pgstat_count_heap_fetch(rel);
		return true;
	}

	ExecClearTuple(slot);
	return false;
}

#if PG_VERSION_NUM < 180000
static bool
pgcolumnar_scan_bitmap_next_block(TableScanDesc sscan,
								  struct TBMIterateResult *tbmres)
{
	PgColumnarScanDesc scan = (PgColumnarScanDesc) sscan;

	pgcolumnar_bitmap_begin_block(scan, tbmres->blockno, tbmres->ntuples < 0,
								  tbmres->offsets, Max(tbmres->ntuples, 0));
	return scan->bmCount > 0;
}

static bool
pgcolumnar_scan_bitmap_next_tuple(TableScanDesc sscan,
								  struct TBMIterateResult *tbmres,
								  TupleTableSlot *slot)
{
	PgColumnarScanDesc scan = (PgColumnarScanDesc) sscan;

	if (!scan->bmHaveBlock)
		return false;
	return pgcolumnar_bitmap_next_in_block(scan, slot);
}
#else
static bool
pgcolumnar_scan_bitmap_next_tuple(TableScanDesc sscan, TupleTableSlot *slot,
								  bool *recheck, uint64 *lossy_pages,
								  uint64 *exact_pages)
{
	PgColumnarScanDesc scan = (PgColumnarScanDesc) sscan;

	for (;;)
	{
		TBMIterateResult tbmres;
		OffsetNumber offsets[TBM_MAX_TUPLES_PER_PAGE];
		int			noffsets = 0;

		CHECK_FOR_INTERRUPTS();

		if (scan->bmHaveBlock)
		{
			*recheck = scan->bmRecheck;
			if (pgcolumnar_bitmap_next_in_block(scan, slot))
				return true;
			scan->bmHaveBlock = false;
		}

		if (scan->bmDone || tbm_exhausted(&sscan->st.rs_tbmiterator) ||
			!tbm_iterate(&sscan->st.rs_tbmiterator, &tbmres))
		{
			scan->bmDone = true;
			ExecClearTuple(slot);
			return false;
		}

		if (!tbmres.lossy)
			noffsets = tbm_extract_page_tuple(&tbmres, offsets,
											  TBM_MAX_TUPLES_PER_PAGE);
		scan->bmRecheck = tbmres.recheck;
		pgcolumnar_bitmap_begin_block(scan, tbmres.blockno, tbmres.lossy,
									  offsets, noffsets);

		/* counted as heap counts them: every block the bitmap hands over */
		if (tbmres.lossy)
			(*lossy_pages)++;
		else
			(*exact_pages)++;
	}
}
#endif

/* -------------------------------------------------------------------------
 * the routine
 * ------------------------------------------------------------------------- */

static const TableAmRoutine pgcolumnar_am_methods = {
	.type = T_TableAmRoutine,

	.slot_callbacks = pgcolumnar_slot_callbacks,

	.scan_begin = pgcolumnar_scan_begin,
	.scan_end = pgcolumnar_scan_end,
	.scan_rescan = pgcolumnar_scan_rescan,
	.scan_set_tidrange = pgcolumnar_scan_set_tidrange,
	.scan_getnextslot_tidrange = pgcolumnar_scan_getnextslot_tidrange,
	.scan_getnextslot = pgcolumnar_scan_getnextslot,

	.parallelscan_estimate = pgcolumnar_parallelscan_estimate,
	.parallelscan_initialize = pgcolumnar_parallelscan_initialize,
	.parallelscan_reinitialize = pgcolumnar_parallelscan_reinitialize,

	.index_fetch_begin = pgcolumnar_index_fetch_begin,
	.index_fetch_reset = pgcolumnar_index_fetch_reset,
	.index_fetch_end = pgcolumnar_index_fetch_end,
	.index_fetch_tuple = pgcolumnar_index_fetch_tuple,

	.tuple_fetch_row_version = pgcolumnar_tuple_fetch_row_version,
	.tuple_tid_valid = pgcolumnar_tuple_tid_valid,
	.tuple_get_latest_tid = pgcolumnar_tuple_get_latest_tid,
	.tuple_satisfies_snapshot = pgcolumnar_tuple_satisfies_snapshot,
#if PG_VERSION_NUM < 140000
	.COLUMNAR_AM_INDEX_DELETE_FIELD = pgcolumnar_compute_xid_horizon_for_tuples,
#else
	.COLUMNAR_AM_INDEX_DELETE_FIELD = pgcolumnar_index_delete_tuples,
#endif

	.tuple_insert = pgcolumnar_tuple_insert,
	.tuple_insert_speculative = pgcolumnar_tuple_insert_speculative,
	.tuple_complete_speculative = pgcolumnar_tuple_complete_speculative,
	.multi_insert = pgcolumnar_multi_insert,
	.tuple_delete = pgcolumnar_tuple_delete,
	.tuple_update = pgcolumnar_tuple_update,
	.tuple_lock = pgcolumnar_tuple_lock,
	.finish_bulk_insert = pgcolumnar_finish_bulk_insert,

	.COLUMNAR_AM_SET_NEW_FILE_FIELD = pgcolumnar_relation_set_new_filelocator,
	.relation_nontransactional_truncate = pgcolumnar_relation_nontransactional_truncate,
	.relation_copy_data = pgcolumnar_relation_copy_data,
	.relation_copy_for_cluster = pgcolumnar_relation_copy_for_cluster,
	.relation_vacuum = pgcolumnar_relation_vacuum,
	.scan_analyze_next_block = pgcolumnar_scan_analyze_next_block,
	.scan_analyze_next_tuple = pgcolumnar_scan_analyze_next_tuple,
	.index_build_range_scan = pgcolumnar_index_build_range_scan,
	.index_validate_scan = pgcolumnar_index_validate_scan,

	.relation_size = pgcolumnar_relation_size,
	.relation_needs_toast_table = pgcolumnar_relation_needs_toast_table,

	.relation_estimate_size = pgcolumnar_relation_estimate_size,

	/*
	 * Bitmap heap scans (#2108), every callback the major declares: 15 to 17
	 * have scan_bitmap_next_block and scan_bitmap_next_tuple, 18 removed the
	 * former in the read-stream rework and changed the latter. Setting only
	 * some of them would be a null function-pointer call in the executor, not
	 * an error, because table_scan_bitmap_* call through the pointer. With
	 * them set, the planner builds bitmap paths, so GIN and BRIN indexes and
	 * BitmapOr/BitmapAnd become usable.
	 */
#if PG_VERSION_NUM < 180000
	.scan_bitmap_next_block = pgcolumnar_scan_bitmap_next_block,
#endif
	.scan_bitmap_next_tuple = pgcolumnar_scan_bitmap_next_tuple,

	.scan_sample_next_block = pgcolumnar_scan_sample_next_block,
	.scan_sample_next_tuple = pgcolumnar_scan_sample_next_tuple,
};

Datum
pgcolumnar_handler(PG_FUNCTION_ARGS)
{
	PG_RETURN_POINTER(&pgcolumnar_am_methods);
}

/* -------------------------------------------------------------------------
 * transaction callback: flush pending writes at pre-commit
 * ------------------------------------------------------------------------- */

static void
pgcolumnar_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_PREPARE:
			/*
			 * #1304 option 5: a prepared transaction's extent rows are written
			 * here, where catalog writes are still allowed, so its groups are
			 * flushed here first. The PREPARE arm below then finds nothing.
			 */
			PgColumnarFlushAllPendingWrites();
			PgColumnarFlushAllDeleteVectors();
			PgColumnarExtentPreCommit();
			break;
		case XACT_EVENT_PRE_COMMIT:
		case XACT_EVENT_PARALLEL_PRE_COMMIT:
		case XACT_EVENT_PREPARE:
			PgColumnarFlushAllPendingWrites();
			PgColumnarFlushAllDeleteVectors();
			/* after the flush, which is what gives the extent its last groups */
			if (event == XACT_EVENT_PRE_COMMIT)
				PgColumnarExtentPreCommit();
			else
				PgColumnarExtentAtXactEnd();

			/*
			 * PREPARE frees TopTransactionContext and never reaches the
			 * COMMIT/ABORT arms below, so the pending write states and delete
			 * vectors -- children of that context, now flushed -- must be let go
			 * of here. Without this the session's next transaction walked the
			 * freed lists at its PRE_COMMIT, and a COMMIT PREPARED in the same
			 * session died of SIGSEGV (#1323).
			 */
			if (event == XACT_EVENT_PREPARE)
			{
				PgColumnarDiscardAllPendingWrites();
				PgColumnarDiscardAllDeleteVectors();
				PgColumnarCidRegistryReset();
				PgColumnarDvOwnForget();
				/* the prepared writes may still roll back: keep none (#2595) */
				PgColumnarReleaseFetchCache();
			}

			/*
			 * PREPARE deletes TopTransactionContext without ever reaching the
			 * COMMIT/ABORT arms below, so a memo slot populated outside any
			 * executor lifecycle (a fetch during a utility command has no
			 * executor-end reset) would keep a dangling context pointer into
			 * the next transaction. Descriptors only; the contexts are still
			 * live here and fall with the transaction's memory.
			 */
			PgColumnarGroupMemoReset(false);
			PgColumnarSelfMemoReset(false);
			/* PREPARE frees TopTransactionContext without the COMMIT arm below */
			if (event == XACT_EVENT_PREPARE)
				PgColumnarUpdateMemoXactEnd();
			break;
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_PARALLEL_ABORT:
			PgColumnarDiscardAllPendingWrites();
			PgColumnarDiscardAllDeleteVectors();
			PgColumnarCidRegistryReset();
			PgColumnarDvOwnForget();

			/*
			 * The fetch cache's entries outlive the transaction (#2595): a
			 * commit keeps what fits, an abort keeps nothing. See
			 * PgColumnarKeepFetchCache.
			 */
			if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_PARALLEL_COMMIT)
				PgColumnarKeepFetchCache();
			else
				PgColumnarReleaseFetchCache();
			PgColumnarExtentAtXactEnd();
			PgColumnarRewriteTurnstileAtXactEnd();
			/*
			 * Descriptors only: the memo contexts are TopTransactionContext
			 * children, still live at callback time but taken by the
			 * transaction's memory teardown right after.
			 */
			PgColumnarGroupMemoReset(false);
			PgColumnarSelfMemoReset(false);
			PgColumnarUpdateMemoXactEnd();
			break;
		default:
			break;
	}
}

/* -------------------------------------------------------------------------
 * subtransaction callback: discard or promote pending work of a savepoint
 * ------------------------------------------------------------------------- */

static void
pgcolumnar_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
						  SubTransactionId parentSubid, void *arg)
{
	switch (event)
	{
		case SUBXACT_EVENT_ABORT_SUB:
			PgColumnarWriteStateDiscardSubXact(mySubid);
			PgColumnarDeleteVectorDiscardSubXact(mySubid);
			PgColumnarCidRegistryDiscardSubXact(mySubid);
			PgColumnarDvOwnForget();
			/*
			 * The fetch cache is kept (#2595 review): a rolled-back savepoint
			 * hands none of its storage ids or group numbers out again, so a kept
			 * group still names the bytes it decoded. An outer scan that calls a
			 * function catching one error per row keeps its group, as on main.
			 */

			/*
			 * The abort flips the xmin verdict on any group the savepoint
			 * flushed, with no change in snapshot content or command id --
			 * the two things the group-list memo keys on -- so a memo built
			 * while the subxact was live would keep serving the aborted
			 * group's rows. The per-fetch catalog read this memo replaced
			 * re-judged xmin every time; the reset restores that. (#709)
			 */
			PgColumnarGroupMemoReset(true);

			/*
			 * The aborted subtransaction's catalog rows stop being visible to
			 * SnapshotSelf with no write, so the SnapshotSelf memo is stale
			 * (#2168).
			 */
			PgColumnarSelfMemoInvalidate();

			/* a partition move's delete was rolled back with it (#2446) */
			PgColumnarUpdateMemoSubXactAbort(mySubid);
			break;
		case SUBXACT_EVENT_COMMIT_SUB:
			PgColumnarWriteStatePromoteSubXact(mySubid, parentSubid);
			PgColumnarDeleteVectorPromoteSubXact(mySubid, parentSubid);
			PgColumnarCidRegistryPromoteSubXact(mySubid, parentSubid);
			break;
		default:
			break;
	}
}

/* -------------------------------------------------------------------------
 * index fetch: tell each index scan's slot which columns it reads (#2057)
 * ------------------------------------------------------------------------- */

/*
 * pgcolumnar_narrow_index_scan
 *		Record in the scan slot of one index scan on a columnar table the
 *		columns that scan can read, so a fetch decodes those and not every
 *		column before the last of them.
 *
 *		Skipping a column is only safe if nothing reads it, and a column left
 *		out reads as null rather than raising, so this must be complete. It is
 *		complete by construction, from three facts:
 *
 *		- With a projection, the scan slot never leaves the node. ExecScan
 *		  hands its parent the projection's result slot, so every reader of the
 *		  scan slot is one of the node's own expressions. Without a projection
 *		  the parent reads the scan slot itself, by position, and nothing here
 *		  can see what it reads: those scans are left alone.
 *		- The node evaluates against the scan slot exactly four expressions:
 *		  its target list (the projection), its filter, the original index
 *		  conditions (a lossy index's recheck) and the original ORDER BY
 *		  operators (a reordering scan). Their Vars are the set.
 *		- A whole-row Var reads every column through slot_getallattrs, which
 *		  arrives here as a prefix like any other: such a scan is left alone.
 *
 *		Everything that takes the row whole -- materialise, copy, form a tuple,
 *		the reorder queue -- goes through pgcolumnar_slot_force_full, which
 *		decodes every column whatever is recorded here.
 *
 *		A plan tree this never sees is unchanged: an EvalPlanQual recheck tree
 *		is built without ExecutorStart, and its slots keep decoding prefixes.
 */
static void
pgcolumnar_narrow_index_scan(IndexScanState *node)
{
	IndexScan  *plan = (IndexScan *) node->ss.ps.plan;
	TupleTableSlot *slot = node->ss.ss_ScanTupleSlot;
	Index		scanrelid = plan->scan.scanrelid;
	PgColumnarSlot *cslot;
	Bitmapset  *attrs = NULL;
	Bitmapset  *wanted = NULL;
	MemoryContext oldContext;
	int			x = -1;

	if (slot == NULL || slot->tts_ops != &PgColumnarSlotOps)
		return;
	if (node->ss.ps.ps_ProjInfo == NULL)
		return;

	oldContext = MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);
	pull_varattnos((Node *) plan->scan.plan.targetlist, scanrelid, &attrs);
	pull_varattnos((Node *) plan->scan.plan.qual, scanrelid, &attrs);
	pull_varattnos((Node *) plan->indexqualorig, scanrelid, &attrs);
	pull_varattnos((Node *) plan->indexorderbyorig, scanrelid, &attrs);

	while ((x = bms_next_member(attrs, x)) >= 0)
	{
		AttrNumber	att = x + FirstLowInvalidHeapAttributeNumber;

		if (att == InvalidAttrNumber)
		{
			/* a whole-row reference: decode prefixes, as before */
			bms_free(wanted);
			bms_free(attrs);
			MemoryContextSwitchTo(oldContext);
			return;
		}
		/* system columns come from the slot's header, not from a decode */
		if (att > 0)
			wanted = bms_add_member(wanted, att - 1);
	}
	bms_free(attrs);
	MemoryContextSwitchTo(oldContext);

	cslot = (PgColumnarSlot *) slot;
	cslot->wanted = wanted;		/* may be empty: then nothing is read */
	cslot->narrowed = true;
}

/*
 * pgcolumnar_narrow_bitmap_scan
 *		The same for a bitmap heap scan (#2108), whose rows are fetched through
 *		the same deferred slot. The argument above holds unchanged; the node
 *		evaluates three expressions against its scan slot: its target list,
 *		its filter, and the original index conditions it rechecks a lossy
 *		block's rows against (bitmapqualorig).
 */
static void
pgcolumnar_narrow_bitmap_scan(BitmapHeapScanState *node)
{
	BitmapHeapScan *plan = (BitmapHeapScan *) node->ss.ps.plan;
	TupleTableSlot *slot = node->ss.ss_ScanTupleSlot;
	Index		scanrelid = plan->scan.scanrelid;
	PgColumnarSlot *cslot;
	Bitmapset  *attrs = NULL;
	Bitmapset  *wanted = NULL;
	MemoryContext oldContext;
	int			x = -1;

	if (slot == NULL || slot->tts_ops != &PgColumnarSlotOps)
		return;
	if (node->ss.ps.ps_ProjInfo == NULL)
		return;

	oldContext = MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);
	pull_varattnos((Node *) plan->scan.plan.targetlist, scanrelid, &attrs);
	pull_varattnos((Node *) plan->scan.plan.qual, scanrelid, &attrs);
	pull_varattnos((Node *) plan->bitmapqualorig, scanrelid, &attrs);

	while ((x = bms_next_member(attrs, x)) >= 0)
	{
		AttrNumber	att = x + FirstLowInvalidHeapAttributeNumber;

		if (att == InvalidAttrNumber)
		{
			bms_free(wanted);
			bms_free(attrs);
			MemoryContextSwitchTo(oldContext);
			return;
		}
		if (att > 0)
			wanted = bms_add_member(wanted, att - 1);
	}
	bms_free(attrs);
	MemoryContextSwitchTo(oldContext);

	cslot = (PgColumnarSlot *) slot;
	cslot->wanted = wanted;
	cslot->narrowed = true;
}

static bool
pgcolumnar_narrow_index_scans(PlanState *ps, void *context)
{
	if (ps == NULL)
		return false;
	if (IsA(ps, IndexScanState))
		pgcolumnar_narrow_index_scan((IndexScanState *) ps);
	else if (IsA(ps, BitmapHeapScanState))
		pgcolumnar_narrow_bitmap_scan((BitmapHeapScanState *) ps);
	return planstate_tree_walker(ps, pgcolumnar_narrow_index_scans, context);
}

/* -------------------------------------------------------------------------
 * bitmap scans at executor start (#2108)
 * ------------------------------------------------------------------------- */

/*
 * pgcolumnar_brin_getbitmap
 *		bringetbitmap, with the table's block count taken from its row numbers
 *		(see pgcolumnar_relation_size). BRIN asks RelationGetNumberOfBlocks of
 *		the table once, to bound its walk over the block ranges, and that is
 *		the only question it asks of the table's size.
 */
static int64
pgcolumnar_brin_getbitmap(IndexScanDesc scan, TIDBitmap *tbm)
{
	Oid			heapOid = scan->indexRelation->rd_index->indrelid;
	Oid			saved = pgcolumnar_brin_scan_relid;
	int64		n;

	if (!pgcolumnar_relation_is_columnar(heapOid))
		return bringetbitmap(scan, tbm);

	pgcolumnar_brin_scan_relid = heapOid;
	PG_TRY();
	{
		n = bringetbitmap(scan, tbm);
	}
	PG_FINALLY();
	{
		pgcolumnar_brin_scan_relid = saved;
	}
	PG_END_TRY();

	return n;
}

/*
 * pgcolumnar_route_brin_index
 *		Route a BRIN index on a columnar table to pgcolumnar_brin_getbitmap.
 *
 *		The relcache entry's rd_indam is pointed at a copy of BRIN's routine,
 *		allocated in the entry's own rd_indexcxt, so this changes that one
 *		index in this backend and nothing else. A relcache rebuild brings back
 *		BRIN's own routine, which is why this runs when every plan starts:
 *		each BitmapIndexScan node of a starting plan is routed before any of
 *		them runs, and the index stays open, so not rebuilt, until the plan
 *		ends. A parallel worker starts its plan through the same hook.
 */
static void
pgcolumnar_route_brin_index(Relation indexRel)
{
	IndexAmRoutine *routine;

	if (indexRel == NULL || indexRel->rd_indam == NULL ||
		indexRel->rd_index == NULL)
		return;
	if (indexRel->rd_indam->amgetbitmap != bringetbitmap)
		return;
	if (!pgcolumnar_relation_is_columnar(indexRel->rd_index->indrelid))
		return;

	/*
	 * A copy, never the struct itself: from PG 19 rd_indam points at BRIN's
	 * own const routine, shared by every BRIN index.
	 */
	routine = MemoryContextAlloc(indexRel->rd_indexcxt, sizeof(IndexAmRoutine));
	memcpy(routine, indexRel->rd_indam, sizeof(IndexAmRoutine));
	routine->amgetbitmap = pgcolumnar_brin_getbitmap;
	indexRel->rd_indam = routine;
}

static bool
pgcolumnar_prepare_bitmap_scans(PlanState *ps, void *context)
{
	if (ps == NULL)
		return false;
	if (IsA(ps, BitmapIndexScanState))
		pgcolumnar_route_brin_index(((BitmapIndexScanState *) ps)->biss_RelationDesc);
#if PG_VERSION_NUM < 180000
	else if (IsA(ps, BitmapHeapScanState))
	{
		BitmapHeapScanState *node = (BitmapHeapScanState *) ps;
		Relation	rel = node->ss.ss_currentRelation;

		/*
		 * No prefetching through 17. The executor prefetches the blocks the
		 * bitmap names with PrefetchBuffer, as if they were pages of the
		 * file, and a columnar block is not: past the first segment's 131,072
		 * blocks (38,141,952 row numbers) mdprefetch opens a segment that does
		 * not exist and raises an error. Prefetching the file's pages at those
		 * numbers would be wasted I/O anyway. Read before the first row, and
		 * the same in every parallel worker, which runs this hook too.
		 */
		if (rel != NULL && pgcolumnar_relation_is_columnar(RelationGetRelid(rel)))
			node->prefetch_maximum = 0;
	}
#endif
	return planstate_tree_walker(ps, pgcolumnar_prepare_bitmap_scans, context);
}

/*
 * PgColumnarWriteKeptMarks
 *		Write the marks that earlier UPDATEs and DELETEs of the transaction kept
 *		(#2760). Everything that may look for them in the catalog, or work on a
 *		table's rows, calls this when it starts: each statement that does not keep
 *		marks and each utility command, also inside another statement, and each
 *		function of ours that PL/pgSQL can call without a statement.
 *
 *		The snapshot of the caller is older than that write. So it gets the new
 *		command id, or what it reads of the catalog, such as pgcolumnar.stats, would
 *		miss the marks. Not when a statement around this one uses the same snapshot,
 *		as with a STABLE function: that one would then see its own changes.
 */
void
PgColumnarWriteKeptMarks(void)
{
	Snapshot	snapshot;

	if (!PgColumnarFlushKeptDeleteVectors(InvalidOid))
		return;
	/* a rewrite that the statement calls writes the same catalog rows */
	CommandCounterIncrement();
	if (!ActiveSnapshotSet())
		return;
	snapshot = GetActiveSnapshot();
	if (snapshot->snapshot_type == SNAPSHOT_MVCC && snapshot->copied &&
		(pgcolumnar_exec_depth == 0 ||
		 (snapshot->active_count <= 1 && snapshot->regd_count <= 1)))
		snapshot->curcid = GetCurrentCommandId(false);
}

/* is this range table entry a table that the statement changes? */
static bool
pgcolumnar_is_result_relation(PlannedStmt *stmt, int rti)
{
#if PG_VERSION_NUM >= 190000
	return bms_is_member(rti, stmt->resultRelationRelids);
#else
	return list_member_int(stmt->resultRelations, rti);
#endif
}

/*
 * Can the statement run code that is not its own? That code may read the catalog,
 * as pgcolumnar.stats does, or rewrite a table. The planner lists each function that
 * is not built in, and each domain, in invalItems. A foreign key's trigger is
 * internal and only reads rows.
 *
 * It cannot tell for a CHECK constraint, an index expression and others. Code that runs
 * there writes the marks itself when it starts something (PgColumnarWriteKeptMarks).
 * This is for a STABLE function in the statement: it shares the statement's snapshot,
 * which can move on only before the statement starts.
 */
static bool
pgcolumnar_runs_other_code(PlannedStmt *stmt)
{
	ListCell   *lc;
	int			rti = 0;

	if (stmt->invalItems != NIL)
		return true;
	foreach(lc, stmt->rtable)
	{
		RangeTblEntry *rte = (RangeTblEntry *) lfirst(lc);
		Relation	rel;
		bool		found = false;

		rti++;
		/* the root of a partitioned target too: it has the triggers all share */
		if (rte->rtekind != RTE_RELATION ||
			!(pgcolumnar_is_result_relation(stmt, rti) ||
			  rte->relkind == RELKIND_PARTITIONED_TABLE))
			continue;
		rel = RelationIdGetRelation(rte->relid);	/* the statement has locked it */
		if (!RelationIsValid(rel))
			return true;
		for (int i = 0; rel->trigdesc != NULL && i < rel->trigdesc->numtriggers; i++)
			found |= !rel->trigdesc->triggers[i].tgisinternal;
		RelationClose(rel);
		if (found)
			return true;
	}
	return false;
}

/*
 * May delete marks wait in memory across this statement's start and end? (#2760)
 * Not in a function or a DO block: a rewrite that it calls next would skip the
 * row groups it has just deleted from. Nor when the statement itself can run such
 * code. A statement with a modifying WITH query has more than one writer, and is
 * left as it was.
 */
static bool
pgcolumnar_keeps_marks(QueryDesc *queryDesc)
{
	return pgcolumnar_exec_depth == 0 &&
		(queryDesc->operation == CMD_UPDATE || queryDesc->operation == CMD_DELETE) &&
		!queryDesc->plannedstmt->hasModifyingCTE &&
		!pgcolumnar_runs_other_code(queryDesc->plannedstmt);
}

/* -------------------------------------------------------------------------
 * executor start hook: flush delete marks before a statement reads (#2169)
 *
 * An index-only scan trusts a block's all-visible bit and returns the index
 * entry without asking the table AM, so a row this backend marked deleted but
 * has not flushed is invisible to it once a concurrent VACUUM has set the bit
 * again. VACUUM cannot see such marks: they are only in this backend's memory.
 * The mark cleared the bit (PgColumnarMarkRowDeleted), and the flush clears it
 * again after writing the delete_vector row (#2059), but a VACUUM may set it
 * between the two. A statement nested in the writer then counted rows its own
 * statement had deleted: an AFTER trigger, which fires before the writer's
 * ExecutorEnd flush, or a function the writer calls.
 *
 * So, before a statement starts, flush this backend's marks for every relation
 * it names, as a sequential scan's scan_begin does for its relation. The target
 * of an UPDATE or DELETE that keeps its marks is the exception (#2760). From then
 * on a VACUUM sees them under its dirty snapshot and leaves the blocks clear,
 * and the flush's own clear removes any bit it set meanwhile. Every other read
 * asks the table AM row by row, and the AM consults the unflushed buffer, so
 * for them this only moves a flush earlier. The index fetch callback cannot
 * flush instead: the unique check calls it with an index buffer locked.
 *
 * Parallel mode starts later, in ExecutorRun, so the flush's catalog writes
 * are allowed here. A relation this backend holds no marks for costs one walk
 * of the (usually empty) buffer list.
 * ------------------------------------------------------------------------- */
static void
pgcolumnar_executor_start(QueryDesc *queryDesc, int eflags)
{
	ListCell   *lc;
	bool		keeps;
	int			rti = 0;

	/* a top-level statement: its UPDATEs start a new memo set (#2446) */
	if (pgcolumnar_exec_depth == 0)
		PgColumnarUpdateMemoStatementStart();

	/*
	 * Marks that an earlier UPDATE or DELETE kept (pgcolumnar_executor_end) stay
	 * only for another one. Anything else starts with every mark in the catalog.
	 */
	keeps = pgcolumnar_keeps_marks(queryDesc);
	if (!keeps)
		PgColumnarWriteKeptMarks();

	/*
	 * An entry that is not a table has no marks, whatever its relid. A statement
	 * that keeps its marks reads its target row by row, never by an index-only
	 * scan. So the flush is for the other entries, also one of the same table.
	 */
	foreach(lc, queryDesc->plannedstmt->rtable)
	{
		rti++;
		if (!(keeps && pgcolumnar_is_result_relation(queryDesc->plannedstmt, rti)))
			PgColumnarFlushDeleteVectorForRelid(((RangeTblEntry *) lfirst(lc))->relid);
	}

	/*
	 * A plan that may run in parallel workers (#2247, review of #2269):
	 * write every buffer of its tables first, so the registry is complete
	 * and nothing the workers could need stays in this backend's memory,
	 * then publish one copy of the registry for the workers of this query.
	 * Both happen before standard_ExecutorStart enters parallel mode, which
	 * forbids the catalog writes of a flush. A parallel query writes
	 * nothing, so the registry does not change until it ends, and this one
	 * copy serves all of its Gathers, rescans included. pgcolumnar_executor_end
	 * detaches it.
	 */
	if (queryDesc->plannedstmt->parallelModeNeeded)
	{
		foreach(lc, queryDesc->plannedstmt->rtable)
		{
			RangeTblEntry *rte = (RangeTblEntry *) lfirst(lc);

			if (rte->rtekind == RTE_RELATION && OidIsValid(rte->relid))
				PgColumnarFlushWriteStateForRelation(rte->relid);
		}
		PgColumnarCidRegistryPublish(queryDesc, queryDesc->snapshot);
	}

	if (prev_executor_start_hook)
		prev_executor_start_hook(queryDesc, eflags);
	else
		standard_ExecutorStart(queryDesc, eflags);

	/*
	 * #2057: once the plan state exists. The walker reaches subplans and init
	 * plans through the nodes that own them. A scan it does not reach is left
	 * as it was, decoding prefixes, which is slower and never wrong.
	 */
	if (pgcolumnar_enable_column_projection && queryDesc->planstate != NULL)
		pgcolumnar_narrow_index_scans(queryDesc->planstate, NULL);

	/* #2108: BRIN on a columnar table, and no executor prefetch through 17 */
	if (queryDesc->planstate != NULL)
		pgcolumnar_prepare_bitmap_scans(queryDesc->planstate, NULL);
}

/* -------------------------------------------------------------------------
 * executor end hook: flush pending writes at statement end
 *
 * INSERT/UPDATE/DELETE do not call finish_bulk_insert, so flush here at the
 * end of each executed statement. Flushing while the writing statement's
 * subtransaction is still current is what makes savepoint rollback correct:
 * a buffer written before a savepoint is persisted (and attributed) under the
 * outer subtransaction, so it survives a later ROLLBACK TO, while a buffer
 * written after the savepoint is attributed to the inner subtransaction and
 * is correctly discarded on its rollback (spec 9).
 * ------------------------------------------------------------------------- */

#if PG_VERSION_NUM >= 180000
static void
pgcolumnar_executor_run(QueryDesc *queryDesc, ScanDirection direction, uint64 count)
#else
static void
pgcolumnar_executor_run(QueryDesc *queryDesc, ScanDirection direction, uint64 count,
						bool execute_once)
#endif
{
	pgcolumnar_exec_depth++;
	PG_TRY();
	{
#if PG_VERSION_NUM >= 180000
		if (prev_executor_run_hook)
			prev_executor_run_hook(queryDesc, direction, count);
		else
			standard_ExecutorRun(queryDesc, direction, count);
#else
		if (prev_executor_run_hook)
			prev_executor_run_hook(queryDesc, direction, count, execute_once);
		else
			standard_ExecutorRun(queryDesc, direction, count, execute_once);
#endif
	}
	PG_FINALLY();
	{
		pgcolumnar_exec_depth--;
	}
	PG_END_TRY();
}

static void
pgcolumnar_executor_finish(QueryDesc *queryDesc)
{
	pgcolumnar_exec_depth++;
	PG_TRY();
	{
		if (prev_executor_finish_hook)
			prev_executor_finish_hook(queryDesc);
		else
			standard_ExecutorFinish(queryDesc);
	}
	PG_FINALLY();
	{
		pgcolumnar_exec_depth--;
	}
	PG_END_TRY();
}

static void
pgcolumnar_executor_end(QueryDesc *queryDesc)
{
	if (prev_executor_end_hook)
		prev_executor_end_hook(queryDesc);
	else
		standard_ExecutorEnd(queryDesc);

	/* its workers have finished: detach this query's registry copy (#2247) */
	PgColumnarCidRegistryUnpublish(queryDesc);

	/* A top-level statement ended: its object-store pins end with it. */
	if (pgcolumnar_exec_depth == 0)
		PgColumnarObjStoreStatementEnd();

	/*
	 * ONLY THIS SUBTRANSACTION'S BUFFERS (#1341). A statement ending inside a
	 * plpgsql EXCEPTION block runs here while the block's subtransaction is
	 * current; flushing the enclosing statement's buffers now would attribute
	 * them to the block, and its rollback would lose them. They are flushed when
	 * their own statement ends, back in their own subtransaction.
	 */
	PgColumnarFlushPendingWritesOfSubXact(GetCurrentSubTransactionId());

	/*
	 * A flush takes the lock of each row group it writes, and keeps it to commit.
	 * Transactions that update rows of the same groups in a different order then
	 * deadlock (#2760). So a top-level UPDATE or DELETE in a transaction block
	 * leaves its marks here for the next statement, or for the commit. Outside a
	 * block the commit follows at once, so there is nothing to gain.
	 */
	if (pgcolumnar_keeps_marks(queryDesc) && IsTransactionBlock() &&
		PgColumnarDeleteVectorsAreFew())
		PgColumnarKeepDeleteVectors();
	else
		PgColumnarFlushDeleteVectorsOfSubXact(GetCurrentSubTransactionId());

	/*
	 * The end of a top-level statement keeps what fits under
	 * pgcolumnar.fetch_cache_keep for the next statement and deletes the rest
	 * now, not at transaction end (#2595). Deleting nothing here, as an early
	 * version did, left a whole decoded column per statement allocated until
	 * the transaction ended once #2179 held a column past the cap. A nested
	 * statement (SPI) leaves the cache to the statement around it; see
	 * PgColumnarReleaseFetchCache.
	 */
	if (pgcolumnar_exec_depth == 0)
		PgColumnarKeepFetchCache();
	/* same statement scope for the group-list memo; its contexts are live */
	PgColumnarGroupMemoReset(true);
}

/* -------------------------------------------------------------------------
 * object access hook: clean up metadata when a columnar table is dropped
 * ------------------------------------------------------------------------- */

/*
 * pgcolumnar_reject_drop_projected_column
 *		Keep DROP COLUMN from leaving a projection pointed at a dropped attribute.
 *
 * Projection definitions are extension metadata, not pg_depend objects, so core
 * cannot discover this dependency. Without this check DROP succeeds, the
 * projection retains the old attnum, and its next sorted write asks typcache for
 * the dropped pg_attribute's type OID zero. Dropping a stored column that is not
 * a sort key is quieter but still wrong: the projection subsequently reads
 * empty. Refuse either shape at the DDL boundary until projections can
 * participate in DROP ... CASCADE.
 */
static void
pgcolumnar_reject_drop_projected_column(AlterTableStmt *stmt)
{
	Oid			relid;
	List	   *relations;
	ListCell   *cmdCell;
	bool		hasDrop = false;

	foreach(cmdCell, stmt->cmds)
	{
		AlterTableCmd *cmd = (AlterTableCmd *) lfirst(cmdCell);

		if (cmd->subtype == AT_DropColumn)
		{
			hasDrop = true;
			break;
		}
	}
	if (!hasDrop)
		return;

	/*
	 * Check ownership before taking our lock or reading projection metadata.
	 * standard_ProcessUtility has not run yet, so without this ordering a caller
	 * with no rights on the table can distinguish projected from unprojected
	 * columns by SQLSTATE and retain a ShareUpdateExclusiveLock until transaction
	 * end.
	 */
	relid = RangeVarGetRelid(stmt->relation, NoLock, true);
	if (!OidIsValid(relid))
		return;
	PgColumnarRequireTableOwnerByOid(relid);

	/*
	 * add_projection() takes ShareLock, which conflicts with our
	 * ShareUpdateExclusiveLock. Retain this lock while core upgrades to
	 * AccessExclusiveLock for the ALTER, so a projection cannot be added between
	 * this check and DROP. Recheck ownership after locking because ALTER OWNER
	 * could have raced the unlocked check above.
	 */
	relid = RangeVarGetRelid(stmt->relation, ShareUpdateExclusiveLock, true);
	if (!OidIsValid(relid))
		return;
	PgColumnarRequireTableOwnerByOid(relid);

	if (stmt->relation->inh)
		relations = find_all_inheritors(relid, ShareUpdateExclusiveLock, NULL);
	else
		relations = list_make1_oid(relid);

	foreach(cmdCell, stmt->cmds)
	{
		AlterTableCmd *cmd = (AlterTableCmd *) lfirst(cmdCell);
		ListCell   *relCell;

		if (cmd->subtype != AT_DropColumn || cmd->name == NULL)
			continue;

		foreach(relCell, relations)
		{
			Oid			kid = lfirst_oid(relCell);
			AttrNumber	attnum;
			Relation	rel;
			uint64		storageId;
			List	   *projections;
			ListCell   *projectionCell;

			if (get_rel_relkind(kid) != RELKIND_RELATION ||
				!PgColumnarIsColumnarRelation(kid))
				continue;

			attnum = get_attnum(kid, cmd->name);
			if (attnum == InvalidAttrNumber)
				continue;			/* DROP IF EXISTS of a missing column */

			rel = table_open(kid, NoLock);
			storageId = PgColumnarStorageId(rel);
			projections = PgColumnarListProjections(storageId);

			foreach(projectionCell, projections)
			{
				PgColumnarProjection *projection =
					(PgColumnarProjection *) lfirst(projectionCell);
				int			i;

				if (projection->projectionId == 0)
					continue;

				/*
				 * add_projection() requires every sort-key column to appear in
				 * columns, so this one loop covers both stored-only columns and
				 * the sort keys whose dropped type would break the writer.
				 */
				for (i = 0; i < projection->columnsLen; i++)
				{
					if (projection->columns[i] != attnum)
						continue;

					ereport(ERROR,
							(errcode(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
							 errmsg("cannot drop column \"%s\" because projection \"%s\" depends on it",
									cmd->name, projection->name),
							 errdetail("Projection \"%s\" on table \"%s\" stores this column.",
									   projection->name,
									   RelationGetRelationName(rel)),
							 errhint("Drop the projection with pgcolumnar.drop_projection() before dropping the column.")));
				}
			}

			/*
			 * Keep the lock until transaction end; standard_ProcessUtility will
			 * upgrade it for ALTER TABLE after this hook returns.
			 */
			table_close(rel, NoLock);
		}
	}

	list_free(relations);
}

/*
 * A COLLATION CHANGE THAT REWRITES NOTHING (#1327).
 *
 * ALTER COLUMN ... TYPE text COLLATE <other> keeps the relfilenode when the type
 * is unchanged, so no new zone maps are written, and the old ones hold minima
 * and maxima under the old collation. The reader compares them under the new
 * one, and pruned rows the new collation orders differently: @jdatcmd measured
 * min|max B|m where heap said a|m, and WHERE s < 'B' returning nothing.
 *
 * Before the statement, each columnar relation it could alter -- the named one
 * and every inheritor, which is how an ALTER on a partitioned parent reaches a
 * columnar partition -- has its relfilenode and its columns' collations
 * recorded from the syscache. Opening the relations here would take a lock the
 * ALTER then upgrades. After the statement, a relation with the same
 * relfilenode was not rewritten, and any column whose collation differs has its
 * ordering forgotten (PgColumnarForgetColumnOrdering). A rewritten relation
 * wrote new zone maps under the new collation and needs nothing.
 *
 * A TYPE CHANGE THAT REWRITES NOTHING orders differently too (#1341 item 19).
 * int4 to oid is binary-coercible, so PostgreSQL relabels the column and keeps
 * the relfilenode, and oid orders unsigned: -5 is 4294967291. The zone maps, the
 * extent and a projection's zone maps held int4's bounds, and WHERE c > 3000000000
 * pruned every group heap answered from. So each column's type is recorded beside
 * its collation, and a change in either forgets the ordering. A table sorted on
 * such a column (vacuum_sorted, #751) is in the old order too: its claim to the
 * planner names the key by column, not by type, so the recorded kind is cleared,
 * which the planner already reads as "order unknown" and refuses.
 *
 * A TYPED table's column changes through its type (#2466): ALTER TYPE ... ALTER
 * ATTRIBUTE ... CASCADE arrives as an AlterTableStmt whose objtype is OBJECT_TYPE
 * and whose relation is the composite type. Its typed tables are found by
 * pg_class.reloftype, as the RENAME ATTRIBUTE hook finds them (#2177), and their
 * partitions and inheritors are walked as above.
 */
typedef struct PgColumnarCollationsBefore
{
	Oid			relid;
	Oid			relfilenode;
	int			natts;
	Oid		   *collations;		/* by attnum - 1 */
	Oid		   *types;			/* by attnum - 1: atttypid (#1341 item 19) */
} PgColumnarCollationsBefore;

static void
pgcolumnar_attcollation_and_type(Oid relid, AttrNumber attnum, Oid *coll, Oid *type)
{
	HeapTuple	tp = SearchSysCache2(ATTNUM, ObjectIdGetDatum(relid), Int16GetDatum(attnum));

	*coll = InvalidOid;
	*type = InvalidOid;
	if (HeapTupleIsValid(tp))
	{
		*coll = ((Form_pg_attribute) GETSTRUCT(tp))->attcollation;
		*type = ((Form_pg_attribute) GETSTRUCT(tp))->atttypid;
		ReleaseSysCache(tp);
	}
}

/*
 * pgcolumnar_typed_tables
 *		The tables whose row type is typeOid (pg_class.reloftype), found as
 *		PostgreSQL's own find_typed_table_dependencies finds them: pg_class has
 *		no index on reloftype. The rename that calls this already holds
 *		AccessExclusiveLock on each of them. pgcolumnar_collations_before
 *		calls it before ALTER TYPE ... ALTER ATTRIBUTE runs and takes no lock
 *		on them, as it takes none on a named table (#2466).
 */
static List *
pgcolumnar_typed_tables(Oid typeOid)
{
	Relation	classRel;
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	List	   *result = NIL;

	if (!OidIsValid(typeOid))
		return NIL;
	classRel = table_open(RelationRelationId, AccessShareLock);
	ScanKeyInit(&key[0], Anum_pg_class_reloftype, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(typeOid));
	scan = systable_beginscan(classRel, InvalidOid, false, NULL, 1, key);
	while (HeapTupleIsValid(tuple = systable_getnext(scan)))
		result = lappend_oid(result, ((Form_pg_class) GETSTRUCT(tuple))->oid);
	systable_endscan(scan);
	table_close(classRel, AccessShareLock);
	return result;
}

static List *
pgcolumnar_collations_before(AlterTableStmt *stmt)
{
	List	   *out = NIL;
	List	   *rels;
	ListCell   *lc;
	bool		changesType = false;
	Oid			relid;

	foreach(lc, stmt->cmds)
		if (((AlterTableCmd *) lfirst(lc))->subtype == AT_AlterColumnType)
			changesType = true;
	if (!changesType || stmt->relation == NULL)
		return NIL;
	relid = RangeVarGetRelid(stmt->relation, NoLock, true);
	if (!OidIsValid(relid))
		return NIL;
	if (stmt->objtype == OBJECT_TYPE)
	{
		/*
		 * ALTER TYPE ... ALTER ATTRIBUTE ... CASCADE (#2466): the relation
		 * named is the composite type, and the columns changed are those of
		 * every table of that type, and of their partitions and inheritance
		 * children, to which the change recurses. A typed table is no
		 * inheritor of its type, so walking the type's inheritors recorded
		 * nothing, and a typed table kept int4's or the old collation's
		 * bounds. PostgreSQL refuses ALTER TABLE ... ALTER COLUMN TYPE on a
		 * typed table, so this is the only way its column changes type.
		 */
		List	   *typed;

		if (get_rel_relkind(relid) != RELKIND_COMPOSITE_TYPE)
			return NIL;
		typed = pgcolumnar_typed_tables(get_rel_type_id(relid));
		rels = NIL;
		foreach(lc, typed)
			rels = list_concat_unique_oid(rels,
										  find_all_inheritors(lfirst_oid(lc), NoLock, NULL));
		list_free(typed);
	}
	else
		rels = find_all_inheritors(relid, NoLock, NULL);
	foreach(lc, rels)
	{
		Oid			r = lfirst_oid(lc);
		HeapTuple	tp;
		Form_pg_class cls;
		PgColumnarCollationsBefore *b;
		int			a;

		if (!PgColumnarIsColumnarRelation(r))
			continue;
		tp = SearchSysCache1(RELOID, ObjectIdGetDatum(r));
		if (!HeapTupleIsValid(tp))
			continue;
		cls = (Form_pg_class) GETSTRUCT(tp);
		b = palloc0(sizeof(PgColumnarCollationsBefore));
		b->relid = r;
		b->relfilenode = cls->relfilenode;
		b->natts = cls->relnatts;
		ReleaseSysCache(tp);
		b->collations = palloc0(sizeof(Oid) * Max(b->natts, 1));
		b->types = palloc0(sizeof(Oid) * Max(b->natts, 1));
		for (a = 1; a <= b->natts; a++)
			pgcolumnar_attcollation_and_type(r, a, &b->collations[a - 1], &b->types[a - 1]);
		out = lappend(out, b);
	}
	return out;
}

/*
 * A table sorted on a column whose type changed in place is in the old type's
 * order (#1341 item 19). The run and key stay; the kind is cleared, so the
 * planner's sorted pathkeys (pgcolumnar_sorted_pathkeys, condition 1) refuse it.
 */
static void
pgcolumnar_forget_sorted_claim(uint64 storageId, const char *column)
{
	int64		first;
	int64		last;
	List	   *names;
	char	   *kind;
	ListCell   *lc;

	PgColumnarGetSortedInfo(storageId, &first, &last, &names, &kind);
	if (kind == NULL)
		return;
	foreach(lc, names)
		if (strcmp((char *) lfirst(lc), column) == 0)
		{
			PgColumnarSetSortedExtent(storageId, first, last, names, NULL);
			return;
		}
}

static void
pgcolumnar_forget_changed_collations(List *before)
{
	ListCell   *lc;

	foreach(lc, before)
	{
		PgColumnarCollationsBefore *b = (PgColumnarCollationsBefore *) lfirst(lc);
		HeapTuple	tp;
		Oid			relfilenode;
		Relation	rel;
		uint64		storageId;
		int			a;

		tp = SearchSysCache1(RELOID, ObjectIdGetDatum(b->relid));
		if (!HeapTupleIsValid(tp))
			continue;
		relfilenode = ((Form_pg_class) GETSTRUCT(tp))->relfilenode;
		ReleaseSysCache(tp);
		if (relfilenode != b->relfilenode || !PgColumnarIsColumnarRelation(b->relid))
			continue;			/* rewritten: its zone maps are new */
		rel = relation_open(b->relid, AccessShareLock);
		storageId = PgColumnarStorageId(rel);
		for (a = 1; a <= Min(b->natts, RelationGetDescr(rel)->natts); a++)
		{
			Form_pg_attribute att = TupleDescAttr(RelationGetDescr(rel), a - 1);

			ListCell   *pc;

			if (att->attisdropped ||
				(att->attcollation == b->collations[a - 1] &&
				 att->atttypid == b->types[a - 1]))
				continue;
			PgColumnarForgetColumnOrdering(storageId, a - 1);
			if (att->atttypid != b->types[a - 1])
				pgcolumnar_forget_sorted_claim(storageId, NameStr(att->attname));

			/*
			 * A projection stores the column in its own storage, with zone maps
			 * of its own, laid out [rownumber, projcol1..projcolK]: the column at
			 * position j of the projection's list is column index j + 1.
			 */
			foreach(pc, PgColumnarListProjections(storageId))
			{
				PgColumnarProjection *proj = (PgColumnarProjection *) lfirst(pc);
				int			j;

				if (proj->projectionId == 0)
					continue;
				for (j = 0; j < proj->columnsLen; j++)
					if (proj->columns[j] == a)
						PgColumnarForgetColumnOrdering(proj->projStorageId, j + 1);
			}
		}
		relation_close(rel, AccessShareLock);
	}
}

/*
 * pgcolumnar_follow_column_rename
 *		Carry a column rename on relid through pgcolumnar's name-keyed
 *		catalogs, for relid and every descendant: the ordering mark (#778),
 *		the declared sort_by, sketch_columns and ttl_column (#2070), and the
 *		projection declarations. Called after the rename has executed, from
 *		ALTER TABLE ... RENAME COLUMN and, for each typed table, from ALTER
 *		TYPE ... RENAME ATTRIBUTE (#2177).
 *
 * Every INHERITANCE CHILD and PARTITION too, not just the
 * relation named in the statement. A column rename cascades to
 * descendants, which are separate relations with their own
 * storage and their own marks, and PostgreSQL REFUSES
 * "ALTER TABLE child RENAME COLUMN" with "cannot rename
 * inherited column" -- so for a columnar partition the parent is
 * the only route, and a hook that looked only at the named
 * relation would never fire for it at all.
 *
 * Not gated on the named relation being columnar, deliberately:
 * a partitioned parent is not itself a columnar relation, and
 * testing it here would close the door before the columnar
 * children are reached. The per-descendant test below is the
 * one that decides.
 *
 * And the walk cannot be too WIDE, which is the natural worry
 * about it -- moving a mark for a descendant whose column never
 * changed. PostgreSQL refuses both halves of that. A child
 * alone is refused with "cannot rename inherited column", and
 * the parent alone is refused too: ALTER TABLE ONLY p RENAME
 * COLUMN gives "inherited column must be renamed in child
 * tables too". So every rename that reaches this hook has
 * already cascaded to the whole hierarchy, and walking it
 * unconditionally is CORRECT rather than merely safe.
 *
 * That is the argument to keep. Without it the walk reads as
 * over-broad and invites a later condition that reintroduces
 * the bug (OffgridwithJD, #779 review).
 *
 * The rename already holds the locks it needs on the whole
 * hierarchy, so NoLock here takes no new lock and cannot race.
 */
static void
pgcolumnar_follow_column_rename(Oid relid, const char *oldName, const char *newName)
{
	List	   *kin = find_all_inheritors(relid, NoLock, NULL);
	ListCell   *lc;

	foreach(lc, kin)
	{
		Oid			kid = lfirst_oid(lc);

		/*
		 * A pgcolumnar partitioned parent has no mark and no projections, but
		 * its defaults name columns too (#2115), and a new partition copies
		 * them.
		 */
		if (get_rel_relkind(kid) == RELKIND_PARTITIONED_TABLE &&
			OidIsValid(PgColumnarAmOid()) && get_rel_relam(kid) == PgColumnarAmOid())
		{
			PgColumnarRenameDeclaredSortByColumn(kid, oldName, newName);
			continue;
		}

		if (!PgColumnarIsColumnarRelation(kid))
			continue;

		{
			Relation	rel = relation_open(kid, NoLock);

			PgColumnarRenameSortKeyColumn(PgColumnarStorageId(rel),
										  oldName, newName);
			relation_close(rel, NoLock);
		}

		/*
		 * And the DECLARED key, which vacuum_sorted(t) resolves when called
		 * with no columns. Maintaining the mark without this would make the
		 * two catalogs name different columns, so the same call with the same
		 * declared intent would silently rewrite on a different physical key.
		 */
		PgColumnarRenameDeclaredSortByColumn(kid, oldName, newName);
		PgColumnarRenameProjectionDeclarationColumn(kid, oldName, newName);
	}
	list_free(kin);
}

/*
 * A publication cannot carry a pgcolumnar table's changes (#2106).
 *
 * Logical decoding emits no change for a pgcolumnar table: its data reaches WAL
 * as full-page images, which carry no tuple structure (#754, docs/limitations.md,
 * test/logical_decoding_source.sh). PostgreSQL nevertheless admits the table to a
 * publication, and the subscriber's initial COPY makes it look replicated. Every
 * later INSERT, UPDATE and DELETE is then missing on the subscriber, and neither
 * side logs anything. Core refuses an unlogged table for the same kind of reason.
 *
 * How the table got in decides refuse or warn:
 *
 *   - NAMED, in FOR TABLE, ADD TABLE or SET TABLE: refused, before the statement
 *     runs. That covers the partitions of a named partitioned table, and the
 *     inheritance children of a parent named without ONLY, because core publishes
 *     those as well. The user asked for exactly this, and it cannot work.
 *   - COVERED, by FOR ALL TABLES or TABLES IN SCHEMA: a WARNING after the
 *     statement, naming what it brought in. Refusing would make FOR ALL TABLES
 *     unusable in any database that holds one pgcolumnar table, and before PG 19
 *     core has no way to leave a table out of it.
 *
 * "Brought in" is measured, not inferred from the parse tree: the publication's
 * membership is read before and after the statement through
 * pg_get_publication_tables, which is core's own answer, so PG 19's EXCEPT and
 * publish_via_partition_root are honoured without re-implementing them, and
 * re-adding a schema the publication already covers warns about nothing.
 *
 * Skipped under binary upgrade: pg_upgrade replays a publication that an older
 * version admitted, and refusing it there would fail the whole upgrade.
 *
 * Known gaps, stated in docs/limitations.md and pinned in
 * test/publication_guard.sh: a pgcolumnar table created after a FOR ALL TABLES or
 * TABLES IN SCHEMA publication exists, and a published table converted with SET
 * ACCESS METHOD, enter the publication with no notice.
 */
#define PGC_PUBLICATION_HINT \
	"Use physical replication for pgcolumnar tables, or capture their changes " \
	"into a heap table with a row trigger and publish that table."

/* names listed in a coverage warning before the rest are only counted */
#define PGC_PUBLICATION_NAMES_SHOWN 20

static void
pgcolumnar_reject_publishing_columnar(List *pubobjects)
{
	ListCell   *lc;

	if (IsBinaryUpgrade)
		return;

	foreach(lc, pubobjects)
	{
		PublicationObjSpec *obj = lfirst_node(PublicationObjSpec, lc);
		RangeVar   *rv;
		Oid			relid;
		List	   *kin;
		ListCell   *lc2;

		/* the parser has already resolved CONTINUATION entries to a type */
		if (obj->pubobjtype != PUBLICATIONOBJ_TABLE || obj->pubtable == NULL ||
			obj->pubtable->relation == NULL)
			continue;
		rv = obj->pubtable->relation;

		/* a missing relation is core's to report */
		relid = RangeVarGetRelid(rv, NoLock, true);
		if (!OidIsValid(relid))
			continue;

		/*
		 * Core publishes every partition of a partitioned table, ONLY or not,
		 * and every inheritance child of a parent named without ONLY. Reading
		 * pg_inherits takes no lock of its own; core locks them all next.
		 */
		if (get_rel_relkind(relid) == RELKIND_PARTITIONED_TABLE || rv->inh)
			kin = find_all_inheritors(relid, NoLock, NULL);
		else
			kin = list_make1_oid(relid);

		foreach(lc2, kin)
		{
			Oid			kid = lfirst_oid(lc2);

			/*
			 * Permanent ordinary tables only: core refuses a materialized view,
			 * an unlogged and a temporary table itself, with its own message.
			 */
			if (get_rel_relkind(kid) != RELKIND_RELATION ||
				get_rel_persistence(kid) != RELPERSISTENCE_PERMANENT ||
				!PgColumnarIsColumnarRelation(kid))
				continue;

			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("cannot add relation \"%s\" to publication",
							get_rel_name(relid)),
					 errdetail("Relation \"%s\" is a pgcolumnar table. Logical decoding "
							   "emits no change for a pgcolumnar table, so a subscriber "
							   "would receive its initial copy and no later change.",
							   get_rel_name(kid)),
					 errhint(PGC_PUBLICATION_HINT)));
		}
		list_free(kin);
	}
}

/*
 * The publication's members that matter here, as SQL: every pgcolumnar table it
 * publishes (kind 'c', partitions of a published root included) and every table
 * of the pgcolumnar catalog (kind 'k'). Catalog-qualified throughout, so a
 * search_path cannot redirect it.
 */
static char *
pgcolumnar_publication_members_sql(const char *pubname)
{
	return psprintf("SELECT c.oid, c.oid::pg_catalog.regclass::pg_catalog.text AS name, "
					"       CASE WHEN c.relam = %u THEN 'c' ELSE 'k' END AS kind "
					"FROM pg_catalog.pg_publication p "
					"CROSS JOIN LATERAL pg_catalog.pg_get_publication_tables(p.pubname::pg_catalog.text) g "
					"CROSS JOIN LATERAL (SELECT g.relid UNION "
					"                    SELECT t.relid FROM pg_catalog.pg_partition_tree(g.relid) t "
					"                    WHERE t.isleaf) x(relid) "
					"JOIN pg_catalog.pg_class c ON c.oid = x.relid "
					"WHERE p.pubname = %s AND c.relkind = 'r' AND "
					"      (c.relam = %u OR c.relnamespace = "
					"       (SELECT n.oid FROM pg_catalog.pg_namespace n WHERE n.nspname = 'pgcolumnar'))",
					PgColumnarAmOid(), quote_literal_cstr(pubname), PgColumnarAmOid());
}

/* -> the members above as an oid[] literal, "{}" when there are none */
static char *
pgcolumnar_publication_members(const char *pubname)
{
	MemoryContext callerCxt = CurrentMemoryContext;
	char	   *result = "{}";
	int			nest;

	if (IsBinaryUpgrade || !OidIsValid(PgColumnarAmOid()))
		return result;

	nest = pgcolumnar_pin_search_path();
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "pgcolumnar: SPI_connect failed");
	if (SPI_execute(psprintf("SELECT pg_catalog.array_agg(m.oid)::pg_catalog.text FROM (%s) m",
							 pgcolumnar_publication_members_sql(pubname)),
					false, 1) == SPI_OK_SELECT && SPI_processed == 1)
	{
		char	   *v = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);

		if (v != NULL)
			result = MemoryContextStrdup(callerCxt, v);
	}
	SPI_finish();
	AtEOXact_GUC(true, nest);
	return result;
}

/* warn about the pgcolumnar tables the statement brought into the publication */
static void
pgcolumnar_warn_publication_coverage(const char *pubname, const char *before)
{
	uint64		i;
	int			nest;

	if (IsBinaryUpgrade || !OidIsValid(PgColumnarAmOid()))
		return;

	nest = pgcolumnar_pin_search_path();
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "pgcolumnar: SPI_connect failed");
	if (SPI_execute(psprintf("SELECT z.kind, pg_catalog.count(*), "
							 "       pg_catalog.string_agg(z.name, ', ' ORDER BY z.name) "
							 "         FILTER (WHERE z.rn <= %d) "
							 "FROM (SELECT m.*, pg_catalog.row_number() OVER "
							 "        (PARTITION BY m.kind ORDER BY m.name) AS rn "
							 "      FROM (%s) m WHERE NOT (m.oid = ANY (%s::pg_catalog.oid[]))) z "
							 "GROUP BY z.kind ORDER BY z.kind",
							 PGC_PUBLICATION_NAMES_SHOWN,
							 pgcolumnar_publication_members_sql(pubname),
							 quote_literal_cstr(before)),
					false, 0) != SPI_OK_SELECT)
		elog(ERROR, "pgcolumnar: reading the members of publication \"%s\" failed", pubname);

	for (i = 0; i < SPI_processed; i++)
	{
		HeapTuple	tup = SPI_tuptable->vals[i];
		TupleDesc	desc = SPI_tuptable->tupdesc;
		char	   *kind = SPI_getvalue(tup, desc, 1);
		long		n = strtol(SPI_getvalue(tup, desc, 2), NULL, 10);
		char	   *names = SPI_getvalue(tup, desc, 3);

		if (strcmp(kind, "c") == 0)
		{
			char	   *more = n > PGC_PUBLICATION_NAMES_SHOWN
				? psprintf(", and %ld more", n - PGC_PUBLICATION_NAMES_SHOWN) : "";

			ereport(WARNING,
					(errmsg("publication \"%s\" covers pgcolumnar tables, whose changes "
							"logical decoding does not emit", pubname),
					 errdetail("Covered: %s%s. A subscriber receives their initial copy "
							   "and no later change.", names, more),
					 errhint(PGC_PUBLICATION_HINT)));
		}
		else
			ereport(WARNING,
					(errmsg("publication \"%s\" covers the %ld tables of the pgcolumnar catalog",
							pubname, n),
					 errdetail("They hold pgcolumnar's internal metadata, so a subscriber "
							   "receives internal records rather than rows of any table."),
					 errhint("To leave them out, list the published tables explicitly or "
							 "with FOR TABLES IN SCHEMA.")));
	}
	SPI_finish();
	AtEOXact_GUC(true, nest);
}

static void
pgcolumnar_process_utility(PlannedStmt *pstmt, const char *queryString,
						 bool readOnlyTree, ProcessUtilityContext context,
						 ParamListInfo params, QueryEnvironment *queryEnv,
						 DestReceiver *dest, QueryCompletion *qc)
{
	Node	   *parsetree = pstmt->utilityStmt;
	List	   *collationsBefore = NIL;
	const char *pubName = NULL;
	char	   *pubBefore = NULL;
	PgColumnarOptionsWork *optWork;
	bool		optSkip = false;

	/*
	 * Outside a live transaction, straight through (#2358). In an aborted
	 * transaction block PostgreSQL still runs the statements that end it --
	 * COMMIT, END, ROLLBACK, ABORT, PREPARE TRANSACTION and ROLLBACK TO
	 * SAVEPOINT -- and only those, with IsTransactionState() false. pgcolumnar
	 * has nothing to do for any of them, and everything below may read the
	 * catalog: PgColumnarOptionsBefore looked the access method up first thing,
	 * which on an assert build aborted the backend (relcache's
	 * Assert(IsTransactionState())) and restarted the cluster, whenever the
	 * cached oid was empty -- in a database without the extension, after a
	 * DROP EXTENSION earlier in the block, or after another session changed
	 * pg_am while the block was open.
	 */
	if (!IsTransactionState())
	{
		if (prev_process_utility_hook)
			prev_process_utility_hook(pstmt, queryString, readOnlyTree, context,
									  params, queryEnv, dest, qc);
		else
			standard_ProcessUtility(pstmt, queryString, readOnlyTree, context,
									params, queryEnv, dest, qc);
		return;
	}

	/*
	 * Start from empty, but only for the OUTERMOST statement: a statement that
	 * ERRORED between recording and draining must not leave a relid for the next
	 * one, while a NESTED statement must not discard what its caller is holding.
	 */
	if (pgcolumnar_utility_depth == 0)
		pgcolumnar_forget_rewritten();
	pgcolumnar_utility_depth++;

	/*
	 * pgcolumnar's storage options in CREATE TABLE ... WITH and ALTER TABLE ...
	 * SET/RESET (#2115). Core would refuse the names, so they are taken out of
	 * a COPY of the statement here and stored through set_options after it; see
	 * columnar_reloptions.c. The copy is fresh, so core may scribble on it.
	 */
	{
		Node	   *stripped = parsetree;

		optWork = PgColumnarOptionsBefore(&stripped, &optSkip);
		if (stripped != parsetree)
		{
			PlannedStmt *copy = makeNode(PlannedStmt);

			memcpy(copy, pstmt, sizeof(PlannedStmt));
			copy->utilityStmt = stripped;
			pstmt = copy;
			parsetree = stripped;
			readOnlyTree = false;
		}
	}

	/* read-only inspection, so readOnlyTree needs no copy of the tree */
	if (parsetree != NULL && IsA(parsetree, AlterTableStmt))
	{
		AlterTableStmt *stmt = (AlterTableStmt *) parsetree;

		pgcolumnar_reject_drop_projected_column(stmt);
		collationsBefore = pgcolumnar_collations_before(stmt);
	}

	/*
	 * #2106: a named pgcolumnar table is refused before the statement runs, and
	 * the membership is read now so the warning below names only what the
	 * statement brought in. A DROP brings nothing in.
	 */
	if (parsetree != NULL && IsA(parsetree, CreatePublicationStmt))
	{
		CreatePublicationStmt *stmt = (CreatePublicationStmt *) parsetree;

		pgcolumnar_reject_publishing_columnar(stmt->pubobjects);
		pubName = stmt->pubname;
		pubBefore = "{}";
	}
	else if (parsetree != NULL && IsA(parsetree, AlterPublicationStmt) &&
			 ((AlterPublicationStmt *) parsetree)->action != AP_DropObjects)
	{
		AlterPublicationStmt *stmt = (AlterPublicationStmt *) parsetree;

		pgcolumnar_reject_publishing_columnar(stmt->pubobjects);
		pubName = stmt->pubname;
		pubBefore = pgcolumnar_publication_members(pubName);
	}

	PG_TRY();
	{
		/* an ALTER TABLE whose every subcommand was a pgcolumnar option */
		if (optSkip)
			;
		else if (prev_process_utility_hook)
			prev_process_utility_hook(pstmt, queryString, readOnlyTree, context,
									  params, queryEnv, dest, qc);
		else
			standard_ProcessUtility(pstmt, queryString, readOnlyTree, context,
									params, queryEnv, dest, qc);
		PgColumnarOptionsAfter(optWork);
	}
	PG_CATCH();
	{
		PgColumnarOptionsAbort(optWork);
		pgcolumnar_utility_depth--;
		PG_RE_THROW();
	}
	PG_END_TRY();

	/* #2106: after the statement, so a publication that errored warns about nothing */
	if (pubName != NULL)
		pgcolumnar_warn_publication_coverage(pubName, pubBefore);

	/* #1327: after the statement, so a change that errored leaves nothing */
	pgcolumnar_forget_changed_collations(collationsBefore);

	/*
	 * A rewrite loses this relation's declared projections, so re-record them
	 * (#876, #887).
	 *
	 * AFTER the statement, for the same reason the rename block below runs there:
	 * the rewrite has committed to the catalog by this point, the new storage id
	 * is readable, and a statement that ERRORED has left nothing to repair.
	 *
	 * Here rather than in pgcolumnar_relation_set_new_filelocator, which is where
	 * #887 proposed it. Measured on 18.4 with that callback logging its own
	 * relid: TRUNCATE reaches it as the user's relation with the fork attached
	 * and both projection rows in scope, but a rewriting ALTER TABLE reaches it
	 * as the TRANSIENT relation make_new_heap builds -- pg_temp_<oid>, no
	 * columnar fork -- so the rewrite branch is not taken and the old storage id
	 * and projection list are never in scope. The callback can serve one of the
	 * two shapes and not the other.
	 *
	 * Every relation the statement could have rewritten, and their descendants.
	 * A TRUNCATE names any number of relations and rewrites all of them
	 * (measured), and a type change on a PARTITIONED parent rewrites each
	 * columnar partition while the parent named in the statement is not itself a
	 * columnar relation (measured: the child loses its projection). Both shapes
	 * are arms in test/projection_rewrite.sh. find_all_inheritors for the same
	 * reason the rename block walks it; the statement already holds
	 * AccessExclusiveLock on the hierarchy, so NoLock takes nothing new.
	 */
	if (parsetree != NULL &&
		(IsA(parsetree, AlterTableStmt) || IsA(parsetree, TruncateStmt) ||
		 IsA(parsetree, RefreshMatViewStmt) || IsA(parsetree, CreateTableAsStmt)))
	{
		List	   *targets = NIL;
		ListCell   *lc;

		/*
		 * Everything the callback saw rewritten. This is the set that catches a
		 * TRUNCATE ... CASCADE, whose extra tables the statement never names.
		 */
		foreach(lc, pgcolumnar_rewritten_relids)
			targets = lappend_oid(targets, lfirst_oid(lc));

		/*
		 * TRUNCATE needs nothing from the statement itself.
		 *
		 * It reaches the table-AM callback for every relation it rewrites,
		 * including the ones it never names -- a CASCADE, and every partition of a
		 * named parent -- so the recorded list already holds them. Walking the
		 * statement's own relation list on top of that was measured to add nothing:
		 * instrumented across the 80 checks in test/projection_rewrite.sh it fired
		 * twice, both times for a NON-columnar parent in a cascade arm, where the
		 * repair is a no-op. Deleting it left all 80 green (@jdatcmd, #892 review).
		 *
		 * A rewriting ALTER is the opposite case, and the reason this branch exists
		 * at all: it reaches the callback as the TRANSIENT relation make_new_heap
		 * builds, so nothing is recorded for the user's relation and the statement's
		 * own name is the only route to it.
		 */
		if (!IsA(parsetree, TruncateStmt))
		{
			RangeVar   *rv;
			Oid			relid;

			/*
			 * Dispatch on the node type rather than casting to AlterTableStmt for
			 * both. The two structs happen to place `relation` at the same offset
			 * -- measured as 8 on PG 15 through 19, because NodeTag is 4 bytes and
			 * RefreshMatViewStmt's two bools fit in its tail padding -- so a single
			 * cast reads the right field today. It does so by coincidence of
			 * layout, not by any rule, and one added field in either struct turns
			 * it into a wrong pointer with no diagnostic.
			 */
			if (IsA(parsetree, CreateTableAsStmt))
			{
				/*
				 * CREATE MATERIALIZED VIEW ... WITH DATA (#1275). It builds a
				 * transient, fills it and swaps, exactly as a rewriting ALTER
				 * does, so the storage row is written with the transient's OID
				 * and the swap leaves it naming a relation that no longer
				 * exists. Measured: the row named a dropped 16527 while the
				 * matview was 16523, and a lookup by the live relation found
				 * nothing until the first REFRESH repaired it through the
				 * RefreshMatViewStmt arm above.
				 *
				 * ITS OWN ARM RATHER THAN THE CAST BELOW, for the reason the
				 * comment above already gives about the other two: they share a
				 * field offset by coincidence of layout, and this node does not
				 * share it at all -- its relation is reached through
				 * ->into->rel.
				 *
				 * MATVIEWS ONLY, AND A CONTROL SAYS SO. `CREATE TABLE ... AS
				 * ... USING pgcolumnar` is the same parse node and does NOT have
				 * the defect -- measured, its storage row points at itself,
				 * because it fills the relation it created instead of swapping
				 * a transient in. test/rewrite_storage_oid.sh asserts that as a
				 * premise, so the day it stops being true this narrowing is
				 * refused rather than silently wrong.
				 *
				 * THE SET IS CLOSED AT TWO VALUES, so this partitions the node
				 * type rather than guessing at it. parsenodes.h annotates
				 * CreateTableAsStmt.objtype as OBJECT_TABLE or OBJECT_MATVIEW,
				 * and nothing else -- read on the 15, 17 and 19 headers rather
				 * than on one, since this ships across the matrix. SELECT INTO
				 * is OBJECT_TABLE, so it is the control's case and not a third
				 * one. Reported by @jdatcmd.
				 *
				 * NoLock, AND FOR A CREATE THE REASON IS NOT THE ONE STATED
				 * ABOVE. That comment says the statement already holds
				 * AccessExclusiveLock ON THE HIERARCHY, which was written for
				 * TRUNCATE and for a type change -- statements that operate on
				 * relations existing before they began. A CREATE has no
				 * hierarchy and no pre-existing relation: the lock is held
				 * because the creating transaction holds AccessExclusiveLock on
				 * a relation it has just made, and this block runs after
				 * standard_ProcessUtility, so the create has completed. Same
				 * conclusion, different derivation, and the next reader would
				 * otherwise inherit the stated reason rather than the true one.
				 *
				 * pgcolumnar_rewritten_relids is EMPTY here (measured), so the
				 * recorded-list route the TRUNCATE path uses is not available
				 * and the statement's own name is the only handle.
				 */
				CreateTableAsStmt *cts = (CreateTableAsStmt *) parsetree;

				rv = (cts->objtype == OBJECT_MATVIEW && cts->into)
					? cts->into->rel : NULL;
			}
			else if (IsA(parsetree, RefreshMatViewStmt))
				rv = ((RefreshMatViewStmt *) parsetree)->relation;
			else
				rv = ((AlterTableStmt *) parsetree)->relation;

			relid = rv ? RangeVarGetRelid(rv, NoLock, true) : InvalidOid;

			if (OidIsValid(relid) && !list_member_oid(targets, relid))
				targets = lappend_oid(targets, relid);
		}

		foreach(lc, targets)
		{
			List	   *kin = find_all_inheritors(lfirst_oid(lc), NoLock, NULL);
			ListCell   *lc2;

			foreach(lc2, kin)
			{
				PgColumnarRetargetStorageRelation(lfirst_oid(lc2));
				PgColumnarRerecordProjectionsAfterRewrite(lfirst_oid(lc2));
			}
			list_free(kin);
		}

		/*
		 * Forget only what was repaired here. Emptying the list would discard a
		 * relid an OUTER statement recorded and has not drained yet, which is the
		 * same defect as clearing on entry from a nested call.
		 */
		foreach(lc, targets)
			pgcolumnar_rewritten_relids =
				list_delete_oid(pgcolumnar_rewritten_relids, lfirst_oid(lc));
		list_free(targets);
	}

	pgcolumnar_utility_depth--;

	/*
	 * A column rename must be carried through the ordering mark (#778). The
	 * mark records its sort key as column NAMES and both ordering self-gates
	 * compare those against the current attname, so a rename that moves a name
	 * onto another column makes a gate skip work it must do. See
	 * PgColumnarRenameSortKeyColumn.
	 *
	 * AFTER the statement, deliberately: a rename that errors, or that names a
	 * column or relation which does not exist, must leave the mark alone. By
	 * this point the rename has committed to the catalog and holds
	 * AccessExclusiveLock on the relation, so the lookup below cannot race and
	 * needs no lock of its own.
	 */
	if (parsetree != NULL && IsA(parsetree, RenameStmt))
	{
		RenameStmt *rs = (RenameStmt *) parsetree;

		if (rs->renameType == OBJECT_COLUMN && rs->relation != NULL &&
			rs->subname != NULL && rs->newname != NULL)
		{
			Oid			relid = RangeVarGetRelid(rs->relation, NoLock, true);

			if (OidIsValid(relid))
				pgcolumnar_follow_column_rename(relid, rs->subname, rs->newname);
		}

		/*
		 * A TYPED table's column is renamed through its type (#2177):
		 * PostgreSQL refuses ALTER TABLE ... RENAME COLUMN on a typed table
		 * (42809), and ALTER TYPE ... RENAME ATTRIBUTE ... CASCADE renames the
		 * column in every table of that type instead. It arrives here as
		 * OBJECT_ATTRIBUTE, naming the composite type. Without this branch
		 * the mark, sort_by, sketch_columns and ttl_column all kept the old
		 * name, and expire() later cut on whichever column took it.
		 *
		 * The typed tables are found as PostgreSQL finds them, by
		 * pg_class.reloftype. Their partitions and inheritors are walked by
		 * pgcolumnar_follow_column_rename, because the rename recurses into
		 * them as well (renameatt_internal, recurse = true). Without CASCADE
		 * the statement fails before reaching here when a typed table exists.
		 */
		if (rs->renameType == OBJECT_ATTRIBUTE && rs->relation != NULL &&
			rs->subname != NULL && rs->newname != NULL)
		{
			Oid			typrel = RangeVarGetRelid(rs->relation, NoLock, true);

			if (OidIsValid(typrel) &&
				get_rel_relkind(typrel) == RELKIND_COMPOSITE_TYPE)
			{
				List	   *typed = pgcolumnar_typed_tables(get_rel_type_id(typrel));
				ListCell   *lc;

				foreach(lc, typed)
					pgcolumnar_follow_column_rename(lfirst_oid(lc), rs->subname,
													rs->newname);
				list_free(typed);
			}
		}
	}
}

/* COMMIT, ROLLBACK or PREPARE TRANSACTION, and not a savepoint command */
static bool
pgcolumnar_ends_transaction(Node *stmt)
{
	TransactionStmtKind kind;

	if (!IsA(stmt, TransactionStmt))
		return false;
	kind = castNode(TransactionStmt, stmt)->kind;
	return kind == TRANS_STMT_COMMIT || kind == TRANS_STMT_ROLLBACK ||
		kind == TRANS_STMT_PREPARE;
}

/*
 * The installed ProcessUtility hook: pgcolumnar_process_utility, counted in
 * pgcolumnar_exec_depth (#1907 second review). A utility statement runs its
 * queries, such as CREATE TABLE AS or the statements of a DO block, one level
 * down, so their ExecutorEnd does not end the top-level statement. When a
 * top-level utility statement returns, its object-store pins end with it.
 */
static void
pgcolumnar_process_utility_counted(PlannedStmt *pstmt, const char *queryString,
								   bool readOnlyTree, ProcessUtilityContext context,
								   ParamListInfo params, QueryEnvironment *queryEnv,
								   DestReceiver *dest, QueryCompletion *qc)
{
	/*
	 * A utility command finds every mark that an UPDATE or DELETE kept in the
	 * catalog (#2760). A commit and a prepare write them in the pre-commit
	 * callback, and a rollback has no use for them.
	 */
	if (!IsAbortedTransactionBlockState() &&
		!pgcolumnar_ends_transaction(pstmt->utilityStmt))
		PgColumnarWriteKeptMarks();

	pgcolumnar_exec_depth++;
	PG_TRY();
	{
		pgcolumnar_process_utility(pstmt, queryString, readOnlyTree, context,
								   params, queryEnv, dest, qc);
	}
	PG_FINALLY();
	{
		pgcolumnar_exec_depth--;
	}
	PG_END_TRY();

	/*
	 * A top-level utility statement ended. Fetches its queries made, such as
	 * a DO block's, ended one level down and left the fetch cache to it.
	 */
	if (pgcolumnar_exec_depth == 0)
	{
		PgColumnarObjStoreStatementEnd();
		PgColumnarKeepFetchCache();
	}
}

/*
 * pgcolumnar_forget_dropped_rollup
 *		Delete the catalog rows of a dropped view if it was a rollup (#1376). Gated
 *		as the options cleanup below is: the hook fires in every database, including
 *		one without the extension, and DROP EXTENSION drops the extension's own views
 *		while the catalogs themselves are going.
 */
static void
pgcolumnar_forget_dropped_rollup(Oid viewOid)
{
	Oid			columnarNsp = get_namespace_oid(COLUMNAR_SCHEMA_NAME, true);
	Oid			rollupOid = OidIsValid(columnarNsp) ?
		get_relname_relid("rollup", columnarNsp) : InvalidOid;
	Oid			extOid = get_extension_oid("pgcolumnar", true);

	if (!OidIsValid(rollupOid))
		return;
	if (OidIsValid(extOid) &&
		getExtensionOfObject(RelationRelationId, viewOid) == extOid)
		return;
	PgColumnarForgetRollup(viewOid);
}

/*
 * pgcolumnar_rollup_record_dependencies
 *		AFTER INSERT OR UPDATE trigger on pgcolumnar.rollup (#1376). The catalog
 *		holds the view, its partials table and the source as bare OIDs, so nothing
 *		stopped DROP TABLE of the source, after which the rollup could never be
 *		refreshed again (or, with the OID reused, folded another table's rows), and
 *		DROP VIEW left the partials and the catalog rows behind. It records:
 *		  - the view on the source, NORMAL, as a view over the source would have:
 *		    DROP TABLE of the source is refused, and CASCADE takes the rollup;
 *		  - the partials on the view, AUTO: dropping the view takes its partials.
 *		The view's own rule already depends on the partials, which is why this is
 *		not an INTERNAL dependency: that would make DROP TABLE of the partials
 *		redirect to the view instead of refusing.
 *
 *		A trigger rather than a call in create_rollup, so a restore that writes the
 *		catalog rows back records the dependencies again (#1377). The caller must
 *		hold SELECT on the source, as creating a view over it would require.
 */
PG_FUNCTION_INFO_V1(pgcolumnar_rollup_record_dependencies);

Datum
pgcolumnar_rollup_record_dependencies(PG_FUNCTION_ARGS)
{
	TriggerData *trigdata = (TriggerData *) fcinfo->context;
	HeapTuple	tuple;
	TupleDesc	desc;
	bool		isnull;
	Oid			view;
	Oid			partials;
	Oid			source;
	ObjectAddress viewAddr;
	ObjectAddress partialsAddr;
	ObjectAddress sourceAddr;

	if (!CALLED_AS_TRIGGER(fcinfo) ||
		!TRIGGER_FIRED_AFTER(trigdata->tg_event) ||
		!TRIGGER_FIRED_FOR_ROW(trigdata->tg_event))
		elog(ERROR, "pgcolumnar_rollup_record_dependencies: not called as an AFTER ROW trigger");

	desc = RelationGetDescr(trigdata->tg_relation);

	/*
	 * NOTHING CHANGES WHAT A ROW NAMES ONCE IT IS WRITTEN (#1406 review). No
	 * function issues such an UPDATE, and re-recording would have to remove the
	 * old row's dependencies too; a no-op SET of the same values is let through.
	 */
	if (TRIGGER_FIRED_BY_UPDATE(trigdata->tg_event))
	{
		int			att;

		for (att = 1; att <= 3; att++)
		{
			bool		oldnull;
			bool		newnull;
			Oid			before = DatumGetObjectId(heap_getattr(trigdata->tg_trigtuple, att,
															   desc, &oldnull));
			Oid			after = DatumGetObjectId(heap_getattr(trigdata->tg_newtuple, att,
															  desc, &newnull));

			if (before != after)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("a rollup's view, partials and source cannot be changed")));
		}
		return PointerGetDatum(NULL);
	}

	tuple = trigdata->tg_trigtuple;
	view = DatumGetObjectId(heap_getattr(tuple, 1, desc, &isnull));
	partials = DatumGetObjectId(heap_getattr(tuple, 2, desc, &isnull));
	source = DatumGetObjectId(heap_getattr(tuple, 3, desc, &isnull));

	/*
	 * THE WRITER MUST OWN WHAT IT TIES TOGETHER (#1406 review). A drop deletes
	 * AUTO dependents with no ownership check, so a row naming another role's
	 * table as its partials would hand that table to the writer's DROP VIEW. The
	 * catalog's row-level security asks only that the writer own the view.
	 */
	if (get_rel_relkind(view) != RELKIND_VIEW)
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("a rollup must be a view")));
	if (get_rel_relkind(partials) != RELKIND_RELATION)
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("a rollup's partials must be a table")));
	if (!COLUMNAR_TABLE_OWNERCHECK(view))
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_VIEW, get_rel_name(view));
	if (!COLUMNAR_TABLE_OWNERCHECK(partials))
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE, get_rel_name(partials));
	if (pg_class_aclcheck(source, GetUserId(), ACL_SELECT) != ACLCHECK_OK)
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("permission denied for table %s", get_rel_name(source))));

	ObjectAddressSet(viewAddr, RelationRelationId, view);
	ObjectAddressSet(partialsAddr, RelationRelationId, partials);
	ObjectAddressSet(sourceAddr, RelationRelationId, source);

	recordDependencyOn(&viewAddr, &sourceAddr, DEPENDENCY_NORMAL);
	recordDependencyOn(&partialsAddr, &viewAddr, DEPENDENCY_AUTO);

	return PointerGetDatum(NULL);
}

static void
pgcolumnar_object_access(ObjectAccessType access, Oid classId, Oid objectId,
					   int subId, void *arg)
{
	if (prev_object_access_hook)
		prev_object_access_hook(access, classId, objectId, subId, arg);

	/* the relation a CREATE TABLE ... WITH (...) made (#2115) */
	if (access == OAT_POST_CREATE && classId == RelationRelationId && subId == 0)
		PgColumnarNoteCreatedRelation(objectId);

	/*
	 * A dropped column frees its name, so the ordering mark must stop naming
	 * it (#2069), and so must the declared retention (#2070). See
	 * PgColumnarForgetSortKeyColumn and PgColumnarForgetRetentionColumn. The object-access hook
	 * sees every column drop: ALTER TABLE ... DROP COLUMN, its recursion into
	 * inheritance children and partitions, and a drop that cascades from
	 * another object. The column still has its name here, because the hook
	 * runs before the deletion, and the drop already holds AccessExclusiveLock
	 * on the relation.
	 */
	if (access == OAT_DROP && classId == RelationRelationId && subId > 0)
	{
		char		relkind = get_rel_relkind(objectId);
		char	   *attname;

		/*
		 * A pgcolumnar partitioned parent holds no storage, but may hold
		 * defaults for its new partitions (#2115), and their ttl_column is a
		 * name like any other: the drop must not leave it for a partition
		 * created later to inherit.
		 */
		if (relkind == RELKIND_PARTITIONED_TABLE &&
			OidIsValid(PgColumnarAmOid()) && get_rel_relam(objectId) == PgColumnarAmOid())
		{
			attname = get_attname(objectId, (AttrNumber) subId, true);
			if (attname != NULL)
				PgColumnarForgetRetentionColumn(objectId, attname);
			return;
		}

		if ((relkind != RELKIND_RELATION && relkind != RELKIND_MATVIEW) ||
			!PgColumnarIsColumnarRelation(objectId))
			return;
		attname = get_attname(objectId, (AttrNumber) subId, true);
		if (attname != NULL)
		{
			Relation	rel = relation_open(objectId, NoLock);

			PgColumnarForgetSortKeyColumn(PgColumnarStorageId(rel), attname);

			/*
			 * A projection stores the column by attnum and declares it by
			 * name, and neither may outlive it (#2240). ALTER TABLE ... DROP
			 * COLUMN never gets here with a projected column: it refuses
			 * first. Every other route is a cascade, and takes the projection
			 * with it. See PgColumnarDropProjectionsOnColumn.
			 */
			PgColumnarDropProjectionsOnColumn(rel, (AttrNumber) subId, attname);
			relation_close(rel, NoLock);

			/*
			 * The declared retention names its column the same way, and a
			 * stale ttl_column is worse than a stale mark: once another time
			 * column takes the name, expire() cuts on it (#2070). See
			 * PgColumnarForgetRetentionColumn.
			 */
			PgColumnarForgetRetentionColumn(objectId, attname);
		}
		return;
	}

	if (access == OAT_DROP && classId == RelationRelationId && subId == 0)
	{
		Relation	rel;

		/*
		 * A dropped rollup view takes its catalog rows with it (#1376). Its
		 * partials table goes by the auto dependency the rollup catalog's trigger
		 * records; these rows have no dependency of their own to go by.
		 */
		if (get_rel_relkind(objectId) == RELKIND_VIEW)
		{
			pgcolumnar_forget_dropped_rollup(objectId);
			return;
		}

		/*
		 * Ordinary tables AND materialized views. A columnar matview has
		 * storage of its own, so it can carry an options row -- and until
		 * #1265 this early return meant that row outlived the relation, keyed
		 * to a dead oid that nothing could reach and nothing would clear.
		 * Measured on all five majors: a matview left 1 row behind, an
		 * ordinary columnar table in the same run left 0.
		 *
		 * This is deliberately a two-name test rather than
		 * RELKIND_HAS_STORAGE. That macro also admits indexes, sequences and
		 * toast relations, none of which can carry pgcolumnar options or
		 * storage, and widening to them would be a claim this change has not
		 * measured.
		 *
		 * And a PARTITIONED table (#2115). It has no storage, but a pgcolumnar
		 * parent may hold an options row: the defaults its new partitions
		 * take. Its relcache entry has no table AM (rd_tableam is set only for
		 * relkinds with one), so the storage branch below passes it by and
		 * only the options cleanup runs -- for any partitioned table, whatever
		 * its access method now is, for the reason that cleanup gives about SET
		 * ACCESS METHOD.
		 */
		{
			char		relkind = get_rel_relkind(objectId);

			/*
			 * A load into a partitioned table records its fingerprint on that
			 * table (#2318). The partitioned table goes on to the options
			 * cleanup below, which forgets that fingerprint along with its
			 * options row (#2115), under the same catalog gating.
			 */
			if (relkind != RELKIND_RELATION && relkind != RELKIND_MATVIEW &&
				relkind != RELKIND_PARTITIONED_TABLE)
				return;
		}

		/* DROP already holds AccessExclusiveLock on the relation */
		rel = relation_open(objectId, NoLock);

		/*
		 * Another backend's temp table (#2497): an orphan a crash left, which
		 * autovacuum or the next owner of its temp namespace drops, or a live
		 * session's table a superuser drops. Its pages live in that backend's
		 * local buffers, and PostgreSQL refuses to read them here, so the
		 * metapage cannot name the storage id. pgcolumnar.storage can, by
		 * relation_oid: it names the base storage and each projection's, and
		 * a rewrite repoints it before its statement ends. Raising instead
		 * failed the drop, and an orphan then stopped autovacuum for the whole
		 * database. A temp table is never unlogged, so there is no reset
		 * storage to forget.
		 */
		if (rel->rd_tableam == &pgcolumnar_am_methods && RELATION_IS_OTHER_TEMP(rel))
		{
			ListCell   *lc;

			foreach(lc, PgColumnarStorageIdsOfRelation(objectId))
				pgcolumnar_delete_storage_tree(*(uint64 *) lfirst(lc));
		}
		else if (rel->rd_tableam == &pgcolumnar_am_methods)
		{
			PgColumnarMetapage meta;
			uint64		storageId;

			PgColumnarReadMetapage(rel, &meta);
			storageId = meta.storageId;

			/* an unlogged table reset by a crash: see the TRUNCATE path (#2105) */
			if (meta.unloggedReset)
				pgcolumnar_forget_unlogged_storage(objectId, storageId);

			/*
			 * A projection keeps its own storage, so dropping the table has to
			 * drop that too. Deleting only the base storage left the
			 * projection's row groups, chunks, zone maps and bloom filters
			 * behind with no relation to reach them from: metadata for a table
			 * that no longer exists, accumulating one projection's worth per
			 * drop. This is the same loop pgcolumnar_vacuum.c runs when it
			 * rewrites into fresh storage.
			 */
			pgcolumnar_delete_storage_tree(storageId);
		}

		/*
		 * Options and projection declarations are keyed by relid, not storage
		 * id. SET ACCESS METHOD heap rewrites the table onto heap storage and
		 * already drops the storage-id catalogs, but it leaves these rows.
		 * DROP then no longer sees a columnar AM, so a hook gated on the AM
		 * skipped them: config_dump emitted a bare oid, and
		 * rebuild_projections() aborted on the orphan declaration (#304's
		 * shape, reached through AM conversion rather than a plain DROP).
		 *
		 * Skip the extension's own catalog tables. DROP EXTENSION drops those
		 * as ordinary relations, and opening options or projection_declaration
		 * while they are themselves being dropped would fail.
		 */
		{
			Oid			columnarNsp = get_namespace_oid(COLUMNAR_SCHEMA_NAME, true);
			Oid			optionsOid = OidIsValid(columnarNsp) ?
				get_relname_relid("options", columnarNsp) : InvalidOid;
			Oid			extOid = get_extension_oid("pgcolumnar", true);

			/*
			 * This hook is armed in EVERY database of the cluster, because the
			 * library is preloaded rather than loaded by CREATE EXTENSION. So it
			 * fires in a database where the extension was never installed and in
			 * one where it has been dropped. PgColumnarDeleteOptions opens the
			 * catalog through get_namespace_oid(..., false), which ERRORs there,
			 * and an ERROR raised in an object-access hook aborts the DROP that
			 * called it. That is not confined to DROP TABLE: every REWRITE drops
			 * a transient pg_temp_<oid> through this hook, so VACUUM FULL,
			 * CLUSTER, ALTER TABLE ... ALTER COLUMN TYPE and CREATE MATERIALIZED
			 * VIEW take the same path.
			 *
			 * Gate on the OPTIONS TABLE resolving, not on the schema. DROP
			 * EXTENSION leaves the schema behind and takes its tables, so a
			 * schema test passes in exactly the case where the catalogs have
			 * gone -- which is why the two failures read differently ("schema
			 * pgcolumnar does not exist" where it was never installed,
			 * "columnar metadata table pgcolumnar.options does not exist"
			 * afterwards).
			 *
			 * Skip the extension's OWN MEMBERS rather than everything in its
			 * schema. DROP EXTENSION drops those as ordinary relations, and
			 * opening options while options is itself being dropped would fail.
			 * A user table that merely lives in the pgcolumnar schema is not a
			 * member, so it is still cleaned up -- which the schema test got
			 * wrong, leaking a row per such table.
			 */
			if (OidIsValid(optionsOid) &&
				(!OidIsValid(extOid) ||
				 getExtensionOfObject(RelationRelationId, objectId) != extOid))
			{
				PgColumnarDeleteOptions(objectId);
				PgColumnarDeleteProjectionDeclarationsForRel(objectId);
				/* and the files parallel_copy loaded into it (#2318) */
				PgColumnarForgetLoadFingerprints(objectId);
			}
		}

		relation_close(rel, NoLock);
	}
}

/* -------------------------------------------------------------------------
 * planner hook: forbid index-only scans on columnar tables
 *
 * A columnar table has no visibility map, so an index-only scan cannot decide
 * visibility from the map and is not supported (spec 9). An ordinary index scan
 * is fine because it fetches each row through index_fetch_tuple, which applies
 * the delete vector. We forbid index-only scans by clearing each candidate index's
 * per-column "can return" flags for a columnar table, before the planner builds
 * any path; the planner then builds a plain index scan instead of an index-only
 * scan for the same index.
 *
 * The clearing must happen after get_relation_info() has populated the base
 * relation's indexlist. Through PG18 that is get_relation_info_hook; PG19
 * removed it and added build_simple_rel_hook, which fires at the same point
 * (right after get_relation_info in build_simple_rel) for exactly this kind of
 * editorializing on the index list. Both routes yield an identical plan.
 * ------------------------------------------------------------------------- */

/* PgColumnarAmOid() is invalidated when pg_am changes (#2176) */
static bool
pgcolumnar_relation_is_columnar(Oid relid)
{
	Oid			amOid = PgColumnarAmOid();

	return OidIsValid(amOid) && get_rel_relam(relid) == amOid;
}

/* GUC: when on, allow the planner to build index-only-scan paths for columnar
 * tables, served by the VM fork (gap 28). Default on: the phase-5 MVCC,
 * concurrency, and crash-recovery suites prove the all-visible protocol (the
 * horizon accounts for open snapshots and every write clears the bit, both
 * WAL-logged), and a not-all-visible block always falls back to the
 * snapshot-checked fetch, so results are correct regardless. */
bool		pgcolumnar_enable_index_only_scan = true;

/* clear the "can return" flags of every index on a columnar relation */
static void
pgcolumnar_forbid_index_only_scan(Oid relid, RelOptInfo *rel)
{
	ListCell   *lc;

	/* when index-only scans are enabled, leave the index canreturn flags intact
	 * so the planner may choose an IOS; the VM fork (set by lazy vacuum) drives
	 * whether the executor skips the fetch, and a not-all-visible block still
	 * falls back to pgcolumnar_index_fetch_tuple, so results are always correct. */
	if (pgcolumnar_enable_index_only_scan)
		return;

	if (!OidIsValid(relid) || !pgcolumnar_relation_is_columnar(relid))
		return;

	foreach(lc, rel->indexlist)
	{
		IndexOptInfo *index = (IndexOptInfo *) lfirst(lc);
		int			i;

		if (index->canreturn == NULL)
			continue;

		for (i = 0; i < index->ncolumns; i++)
			index->canreturn[i] = false;
	}
}

#if PG_VERSION_NUM >= 190000
static void
pgcolumnar_build_simple_rel(PlannerInfo *root, RelOptInfo *rel,
						  RangeTblEntry *rte)
{
	if (prev_build_simple_rel_hook)
		prev_build_simple_rel_hook(root, rel, rte);

	if (rte->rtekind == RTE_RELATION)
		pgcolumnar_forbid_index_only_scan(rte->relid, rel);
}
#else
static void
pgcolumnar_get_relation_info(PlannerInfo *root, Oid relationObjectId,
						   bool inhparent, RelOptInfo *rel)
{
	if (prev_get_relation_info_hook)
		prev_get_relation_info_hook(root, relationObjectId, inhparent, rel);

	pgcolumnar_forbid_index_only_scan(relationObjectId, rel);
}
#endif

/* -------------------------------------------------------------------------
 * module init
 * ------------------------------------------------------------------------- */

/* pgcolumnar.rollup_pause (#1294): read by refresh_rollup through current_setting */
static bool pgcolumnar_rollup_pause = false;

/* pgcolumnar.tier_fault_after (#1295): read by tier_partition through current_setting */
static char *pgcolumnar_tier_fault_after = NULL;

static bool
pgcolumnar_check_tier_fault_after(char **newval, void **extra, GucSource source)
{
	static const char *const steps[] = {"", "export", "detach", "drop", "create", "attach", "pause"};

	for (int i = 0; i < lengthof(steps); i++)
		if (strcmp(*newval, steps[i]) == 0)
			return true;
	GUC_check_errdetail("Valid values are export, detach, drop, create, attach, pause, or empty.");
	return false;
}


/*
 * One HOST:PORT, where HOST is letters, digits, '.' and '-' and PORT is 1 to
 * 65535 written in digits; *end is set past it. Used only by the check hook
 * below.
 */
static bool
columnar_parse_hostport(const char *s, const char **end)
{
	const char *p = s;
	long		port = 0;
	int			ndig = 0;

	while ((*p >= 'a' && *p <= 'z') || (*p >= 'A' && *p <= 'Z') ||
		   (*p >= '0' && *p <= '9') || *p == '.' || *p == '-')
		p++;
	if (p == s || *p != ':')
		return false;
	p++;
	while (*p >= '0' && *p <= '9' && ndig < 6)
	{
		port = port * 10 + (*p - '0');
		p++;
		ndig++;
	}
	if (ndig == 0 || port < 1 || port > 65535)
		return false;
	*end = p;
	return true;
}

/*
 * pgcolumnar.objstore_debug_connect_to (#2123): empty, or exactly one
 * HOST:PORT=ADDR:PORT. Anything else -- a list, a missing port, a space, a
 * port out of range -- is refused, so a typo cannot quietly leave a test
 * talking to the real host.
 */
static bool
columnar_check_debug_connect_to(char **newval, void **extra, GucSource source)
{
	const char *p = *newval;

	if (p == NULL || p[0] == '\0')
		return true;
	if (!columnar_parse_hostport(p, &p) || *p != '=')
	{
		GUC_check_errdetail("The value must be one HOST:PORT=ADDR:PORT.");
		return false;
	}
	p++;
	if (!columnar_parse_hostport(p, &p) || *p != '\0')
	{
		GUC_check_errdetail("The value must be one HOST:PORT=ADDR:PORT.");
		return false;
	}
	return true;
}

void
_PG_init(void)
{
	/*
	 * Virtual slot behaviour, except that a copied heap tuple keeps the slot's
	 * item pointer. See the comment on pgcolumnar_slot_copy_heap_tuple.
	 */
	PgColumnarSlotOps = TTSOpsVirtual;
	PgColumnarSlotOps.base_slot_size = sizeof(PgColumnarSlot);
	PgColumnarSlotOps.copy_heap_tuple = pgcolumnar_slot_copy_heap_tuple;
	PgColumnarSlotOps.init = pgcolumnar_slot_init;
	PgColumnarSlotOps.getsomeattrs = pgcolumnar_slot_getsomeattrs;
	PgColumnarSlotOps.clear = pgcolumnar_slot_clear;
	PgColumnarSlotOps.release = pgcolumnar_slot_release;
	PgColumnarSlotOps.materialize = pgcolumnar_slot_materialize;
	PgColumnarSlotOps.copyslot = pgcolumnar_slot_copyslot;
	PgColumnarSlotOps.copy_minimal_tuple = pgcolumnar_slot_copy_minimal_tuple;
	PgColumnarSlotOps.getsysattr = pgcolumnar_slot_getsysattr;
#if PG_VERSION_NUM >= 170000
	PgColumnarSlotOps.is_current_xact_tuple = pgcolumnar_slot_is_current_xact_tuple;
#endif

	DefineCustomIntVariable("pgcolumnar.stripe_row_limit",
							"Maximum number of rows per stripe.",
							NULL,
							&pgcolumnar_stripe_row_limit,
							150000,
							1000, INT_MAX,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.chunk_group_row_limit",
							"Maximum number of rows per chunk group.",
							NULL,
							&pgcolumnar_chunk_group_row_limit,
							10000,
							100, INT_MAX,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.fetch_cache_keep",
							"Decoded row groups a backend keeps past the statement "
							"that decoded them.",
							"A lookup by key decodes a whole column chunk for each "
							"column it reads. This much of what was decoded is kept "
							"for the statements after it, past a commit too, so the "
							"next lookup in the same row group decodes nothing. An "
							"abort keeps none. 0 keeps nothing past the statement, "
							"which is the behaviour before this setting existed.",
							&pgcolumnar_fetch_cache_keep,
							4096,
							0, MAX_KILOBYTES,
							PGC_USERSET,
							GUC_UNIT_KB,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.fsst_verdict_reuse",
							"Row groups that may reuse a column's FSST keep/drop verdict.",
							"Deciding whether an FSST symbol table pays for itself costs a "
							"whole-corpus encode plus a compression pass, and the answer "
							"cannot be sampled, so it is asked once per column per row "
							"group. For a column whose data does not change character that "
							"re-derives a constant. 0 asks every time, which is the "
							"behaviour before this setting existed.",
							&pgcolumnar_fsst_verdict_reuse,
							16,
							0, INT_MAX,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.encoding_sample_rows",
							"Rows sampled to choose a chunk's value encoding.",
							"Candidate encodings are estimated on a windowed sample "
							"of this many values, and only the best two are applied "
							"to the whole vector. 0 applies every candidate to the "
							"whole vector, which is what earlier versions did. A "
							"value below 128 is treated as 0, because a sample that "
							"small cannot rank candidates: every candidate's fixed "
							"header would exceed the sample itself.",
							&pgcolumnar_encoding_sample_rows,
							2048,
							0, INT_MAX,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	DefineCustomEnumVariable("pgcolumnar.compression",
							 "Default compression codec for new chunks.",
							 NULL,
							 &pgcolumnar_compression,
							 COLUMNAR_COMPRESSION_ZSTD,
							 pgcolumnar_compression_options,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.compression_level",
							"Compression level for the zstd codec.",
							NULL,
							&pgcolumnar_compression_level,
							3,
							1, 22,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.fsst_min_gain_percent",
							"Minimum compressed size reduction, in percent, for FSST "
							"string encoding to be kept for a column chunk.",
							"Building FSST codes for every vector is a dominant cost of "
							"a text or varlena load (issue #155). At 0 FSST is kept on "
							"any compressed win, however small; a higher value keeps it "
							"only when it saves at least that percentage after the block "
							"codec has run, trading a bounded size regression on "
							"marginal chunks for skipping their per-vector FSST encode. "
							"The default of 5 costs about 2 percent stored size on the "
							"shapes where FSST barely wins, such as high-entropy text, "
							"and saves roughly a third of their load time; where FSST "
							"wins clearly it changes nothing. Set to 0 to keep FSST on "
							"any win at all.",
							&pgcolumnar_fsst_min_gain_percent,
							5,
							0, 99,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.qual_skipvec_min_payload_cols",
							"Minimum projected non-qual columns for per-vector decode "
							"gating of an unprunable qual to run (#595).",
							"Gating (#452 phase 2) evaluates an unprunable qual per "
							"1024-row vector so a no-match vector skips its payload "
							"decode. That only spares the projected columns that are "
							"not the qual's own -- a wide SELECT * has many, a count or "
							"single-column aggregate almost none. Below this many, the "
							"per-vector evaluation cannot pay for itself, so gating is "
							"skipped; the benchmark shows it wins the wide projection "
							"(ClickBench q24) and regresses the narrow aggregates. Set "
							"to 0 to disable the width gate and always gate.",
							&pgcolumnar_qual_skipvec_min_payload_cols,
							20,
							0, 100000,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_qual_pushdown",
							 "Push scan qualifiers down for chunk-group skipping.",
							 NULL,
							 &pgcolumnar_enable_qual_pushdown,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	/*
	 * #1132. An encoding is chosen on pre-codec bytes but the chunk is stored
	 * post-codec, so the writer compares the encoded region against the raw one,
	 * both compressed, and keeps the smaller. Off restores the pre-#1132
	 * behaviour of trusting the pre-codec choice.
	 *
	 * It exists because the suites that test the ENCODERS need them to actually
	 * run: a fixture chosen to exercise frame-of-reference packing is not
	 * necessarily one where packing beats the codec, and those suites assert
	 * that the packer ran (encode_invariants.sh:139). Separating the two lets
	 * each be tested for what it is -- the encoders here, the selection policy
	 * in encode_post_codec.sh.
	 */
	DefineCustomBoolVariable("pgcolumnar.enable_post_codec_encoding_choice",
							 "Keep an encoding only when it is smaller after block compression.",
							 NULL,
							 &pgcolumnar_enable_post_codec_encoding_choice,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	/*
	 * Dev control for #393: off maps every page read 1:1 onto a ranged request
	 * so the request-count suite can measure both arms in one run. Nothing
	 * else should turn it off; the buffered path is the supported one.
	 */
	DefineCustomBoolVariable("pgcolumnar.objstore_buffered",
							 "Coalesce remote Parquet reads to one request per column chunk.",
							 NULL,
							 &pgcolumnar_objstore_buffered,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	/*
	 * Pin each remote read to one version of the object (#1805, #1866). Read
	 * by the object-store module via GetConfigOption when it opens an object.
	 * Off sends no If-Match and no versionId, for a server whose ETag changes
	 * from one request to the next for the same bytes.
	 */
	DefineCustomBoolVariable("pgcolumnar.objstore_pin_reads",
							 "Pin each remote read to the version of the object it opened.",
							 "On, every ranged GET sends the ETag from the opening HEAD as If-Match, "
							 "and the version id when the store sends one. Off sends neither, so a "
							 "read of an object overwritten mid-read can mix the two versions.",
							 &pgcolumnar_objstore_pin_reads,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_late_materialization",
							 "Evaluate the scan qualifier before building the columns it does not read.",
							 "A row the qualifier rejects has its remaining projected columns "
							 "stepped over rather than built, so decode cost scales with rows "
							 "emitted rather than rows scanned (#452). Off restores the single "
							 "pass, and is the A/B oracle the late-materialization test uses.",
							 &pgcolumnar_enable_late_materialization,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_column_projection",
							 "Read only the columns a query references.",
							 "When off, every column of each visited row group is "
							 "read and decoded, as before the projection was honored. "
							 "Provided as an escape hatch and as the A/B oracle the "
							 "projection tests compare against.",
							 &pgcolumnar_enable_column_projection,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_custom_scan",
							 "Use the columnar custom scan path for columnar tables.",
							 NULL,
							 &pgcolumnar_enable_custom_scan,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_vectorization",
							 "Use the vectorized aggregate fast path.",
							 NULL,
							 &pgcolumnar_enable_vectorization,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_group_vectorization",
							 "Use the vectorized aggregate fast path for GROUP BY queries.",
							 "Taken only when an upper bound on the group count (the "
							 "row count, or the time buckets) is within "
							 "pgcolumnar.groupagg_max_groups; otherwise the ordinary "
							 "plan runs.",
							 &pgcolumnar_enable_group_vectorization,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_ungrouped_vector_agg",
							 "Use the vectorized aggregate fast path for ungrouped "
							 "aggregates with a filter or sum/avg over "
							 "int8/float/numeric.",
							 NULL,
							 &pgcolumnar_enable_ungrouped_vector_agg,
							 false,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_parallel_vector_agg",
							 "Make the ungrouped vectorized batch fold parallel-aware: "
							 "each worker folds distinct row groups and emits a partial "
							 "aggregate a core Finalize combines.",
							 NULL,
							 &pgcolumnar_enable_parallel_vector_agg,
							 false,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.groupagg_max_groups",
							"Cap on the group count the grouped vectorized aggregate "
							"holds in its table at once.",
							"Enforced at execution against the real number of groups. "
							"At the cap the node empties its table and carries on, "
							"so the query still answers: when every aggregate has a "
							"partial state it hands its groups to a core Finalize, "
							"and otherwise it sorts them aside and merges each "
							"group's runs at the end. The planner takes the grouped "
							"path only when an upper bound on the group count is "
							"within it, so the cap is reached only when it fell, or "
							"the table grew, after planning.",
							&pgcolumnar_groupagg_max_groups,
							1000000, 1, INT_MAX,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_bloom_filter",
							 "Skip chunk groups on equality using per-chunk bloom filters.",
							 NULL,
							 &pgcolumnar_enable_bloom_filter,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.reclaim_coalesce",
							 "Split oversized freed ranges on reuse and coalesce "
							 "adjacent freed ranges, so compaction reclaims space "
							 "under fragmentation. Off reverts to whole-range reuse.",
							 NULL,
							 &pgcolumnar_reclaim_coalesce,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.index_min_blocks",
							"Heap pages at or above which a keyed scan of a "
							"pgcolumnar metadata catalog probes that catalog's "
							"index instead of reading it sequentially. Below a "
							"few pages the sequential read is cheaper. 0 always "
							"probes; a very large value never does.",
							NULL,
							&pgcolumnar_index_min_blocks,
							3,
							0, INT_MAX,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_end_truncation",
							 "Allow pgcolumnar.truncate() to physically return "
							 "trailing reclaimed blocks to the OS. Off (the default) "
							 "makes truncate() a no-op.",
							 NULL,
							 &pgcolumnar_enable_end_truncation,
							 false,
							 PGC_SUSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_read_stream",
							 "Prefetch block reads with the read stream API (PostgreSQL 17+).",
							 NULL,
							 &pgcolumnar_enable_read_stream,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_index_only_scan",
							 "Allow index-only scans on columnar tables, served by the "
							 "visibility-map fork (gap 28). On by default; set off to force "
							 "a plain index scan.",
							 NULL,
							 &pgcolumnar_enable_index_only_scan,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_join_runtime_filter",
							 "Enable serial hash-join runtime filtering for direct columnar scans.",
							 NULL,
							 &pgcolumnar_enable_join_runtime_filter,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_projection_scan",
							 "Let the planner scan a covering projection instead of the "
							 "base table when one serves the query better (gap 26).",
							 NULL,
							 &pgcolumnar_enable_projection_scan,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_sorted_pathkeys",
							 "Let the columnar scan advertise the order a sorted rewrite "
							 "left the rows in, so ORDER BY on that key needs no Sort (#751).",
							 "Only a lexicographic run recorded by pgcolumnar.vacuum_sorted "
							 "and covering every row group is advertised. Off restores the "
							 "behaviour of always planning a Sort.",
							 &pgcolumnar_enable_sorted_pathkeys,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_index_fetch_penalty",
							 "Add the cost of the row-group decodes a columnar index "
							 "scan's per-row heap fetches force (#355).",
							 "A columnar heap fetch decodes the whole row group the row "
							 "lives in, so an unclustered ordered index scan can cost far "
							 "more than core's per-page estimate. Off restores the "
							 "unpenalized planner behaviour.",
							 &pgcolumnar_enable_index_fetch_penalty,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.bulk_parallel_writer",
							 "Internal. Set by pgcolumnar.parallel_copy loader workers "
							 "so they skip the storage-row creation lock when the row "
							 "already exists committed, allowing concurrent atomic writers "
							 "to one table (#300). Safe even if set by hand: the skip fires "
							 "only when the storage row is already committed, which is exactly "
							 "when the creation lock guards nothing, so an ordinary write still "
							 "behaves correctly. Off by default leaves the write path unchanged.",
							 NULL,
							 &pgcolumnar_bulk_parallel_writer,
							 false,
							 PGC_USERSET,
							 GUC_NOT_IN_SAMPLE,
							 NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.parallel_copy_open_hold_ms",
							"Dev/test: every pgcolumnar.parallel_copy loader but the "
							"first waits this many ms before it opens the target (#2187).",
							"Lets a test queue a lock request between the first "
							"loader's lock on the target and the others'.",
							&pgcolumnar_parallel_copy_open_hold_ms,
							0, 0, 600000,
							PGC_SUSET,
							GUC_UNIT_MS | GUC_NOT_IN_SAMPLE,
							NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.parallel_flush",
							 "Dispatch the per-column stripe flush across background "
							 "workers (#445).",
							 "Off by default, and stays that way (#445 slice 4 measured "
							 "it). When on, a stripe flush of two or more columns fans "
							 "the per-column encode/compress work out to a pool of "
							 "background workers, degrading to serial in-backend "
							 "completion for any column a worker does not finish, so the "
							 "stored bytes are byte-identical to the serial path either "
							 "way. It is a targeted opt-in, not a general win: it helps a "
							 "single large flush of many cheap (numeric) columns -- a "
							 "wide bulk load -- by up to ~14%, and it REGRESSES the common "
							 "cases, because it copies the buffered data through shared "
							 "memory: small or frequent flushes (a low stripe_row_limit, "
							 "or per-row commits) pay the fixed worker-spawn cost (3.6x "
							 "slower measured), and text-heavy or very large flushes pay "
							 "an O(bytes) serialization cost that outweighs the parallel "
							 "saving. Turn it on only for a wide-numeric bulk load, off "
							 "otherwise.",
							 &pgcolumnar_parallel_flush,
							 false,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_unique_insert_lock",
							 "Serialize concurrent inserts of the same unique key.",
							 "Takes a transaction-scoped advisory lock per unique "
							 "index key so overlapping same-key inserts conflict "
							 "correctly (issue #5). Turning it off restores the "
							 "prior racy behavior.",
							 &pgcolumnar_enable_unique_lock,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	/*
	 * The endpoint allow-list (#393, owner decision 2026-08-13): empty (the
	 * default) refuses every remote endpoint, so pg_read_server_files is not
	 * an SSRF primitive out of the box. SUSET is load-bearing: a USERSET list
	 * would let any role widen its own allow-list, which is the privilege the
	 * list exists to withhold. The objstore module enforces it at connect
	 * time via GetConfigOption; link-local ranges are refused there
	 * unconditionally, list or no list.
	 */
	/*
	 * A developer pause for pgcolumnar.refresh_rollup (#1294): with it on, the
	 * refresh sleeps two seconds inside its one statement, after its snapshot
	 * is taken, so a test can commit rows in that window and show they are
	 * folded by the next refresh, once. Superuser-only and off by default.
	 */
	DefineCustomBoolVariable("pgcolumnar.rollup_pause",
							 "Developer pause: hold refresh_rollup open inside its statement.",
							 NULL,
							 &pgcolumnar_rollup_pause,
							 false,
							 PGC_SUSET,
							 GUC_NOT_IN_SAMPLE,
							 NULL, NULL, NULL);

	/*
	 * A developer fault for pgcolumnar.tier_partition (#1295): the step named
	 * here raises an ERROR right after it runs, so the tests can show that a
	 * failure at every step leaves the rows exactly once. Superuser-only and
	 * empty by default; any value but a step name is refused when set, so a typo
	 * cannot leave a test believing it injected a fault it did not.
	 */
	DefineCustomStringVariable("pgcolumnar.tier_fault_after",
							   "Developer fault: raise an error after this tier_partition step.",
							   "One of export, detach, drop, create, attach; pause sleeps two seconds after export; empty for none.",
							   &pgcolumnar_tier_fault_after,
							   "",
							   PGC_SUSET,
							   GUC_NOT_IN_SAMPLE,
							   pgcolumnar_check_tier_fault_after, NULL, NULL);

	DefineCustomStringVariable("pgcolumnar.objstore_allowed_endpoints",
							   "Remote endpoints the object-store module may connect to.",
							   "Comma-separated host or host:port entries; empty refuses all remote access.",
							   &pgcolumnar_objstore_allowed_endpoints,
							   "",
							   PGC_SUSET,
							   GUC_LIST_INPUT,
							   NULL, NULL, NULL);

	/*
	 * An Iceberg REST catalog's metadata-location names the file a REST scan
	 * reads (#2435). A remote location is held to the endpoint allow-list
	 * above; a local one (file:// or no scheme) would let the catalog choose
	 * any server file the caller may read. So a REST scan refuses a local
	 * metadata-location unless this is on: a catalog serving local tables is a
	 * test setup. Superuser only, like the allow-list.
	 */
	DefineCustomBoolVariable("pgcolumnar.iceberg_rest_allow_local_metadata",
							 "Lets an Iceberg REST catalog name a local metadata file.",
							 "Off refuses a file:// or schemeless metadata-location from a REST catalog.",
							 &pgcolumnar_iceberg_rest_allow_local_metadata,
							 false,
							 PGC_SUSET,
							 0,
							 NULL, NULL, NULL);

	/*
	 * S3 addressing style (#621), read by the object-store module via
	 * GetConfigOption, which returns the option's name. "path" (the default)
	 * sends s3://bucket/key to endpoint/bucket/key; "virtual" sends it to
	 * bucket.endpoint/key, which is what AWS now prefers. An enum, so SET
	 * refuses any other value (#2091): as a free-form string it accepted a typo
	 * such as 'virtaul' and quietly addressed path-style.
	 */
	/*
	 * Developer option for tests (#2123), like curl's --connect-to: dial
	 * ADDR:PORT when the endpoint is exactly HOST:PORT, changing nothing else
	 * (allow-list, Host, SNI, certificate name and SigV4 scope still use HOST).
	 * Superuser only, hidden from SHOW ALL, empty by default.
	 */
	DefineCustomStringVariable("pgcolumnar.objstore_debug_connect_to",
							   "Developer option: dial ADDR:PORT for endpoint HOST:PORT.",
							   "One HOST:PORT=ADDR:PORT, matched exactly. For tests only.",
							   &pgcolumnar_objstore_debug_connect_to,
							   "",
							   PGC_SUSET,
							   GUC_NO_SHOW_ALL | GUC_NOT_IN_SAMPLE,
							   columnar_check_debug_connect_to, NULL, NULL);

	DefineCustomEnumVariable("pgcolumnar.objstore_s3_addressing",
							 "S3 request addressing style: 'path' or 'virtual'.",
							 "Virtual-host puts the bucket in the hostname (bucket.endpoint); path keeps it as the first path segment.",
							 &pgcolumnar_objstore_s3_addressing,
							 COLUMNAR_S3_ADDRESSING_PATH,
							 pgcolumnar_s3_addressing_options,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	/*
	 * Dev fault injection for the export sink (#394): fail the sink, as
	 * ENOSPC would, once the export has written this many bytes. Exists so
	 * the export failure paths (error, no partial file at the final name, no
	 * temp debris) are testable deterministically; the suite chooses values
	 * that land inside write_record_batch, the helper the 13-site census
	 * missed.
	 */
	/*
	 * Multipart part size for remote export (#394). Default 0 means the
	 * module's built-in 8 MiB; a small value forces the multipart path on a
	 * small fixture. Read by the objstore module via GetConfigOption; defined
	 * here because the module loads after configuration parsing.
	 *
	 * The maximum is 512 MiB (#1812). The module stages one part in one
	 * allocation, which PostgreSQL caps at 1 GiB, so a larger part could never
	 * be staged and every export over 1 GiB failed. S3 allows parts up to
	 * 5 GiB, but 512 MiB leaves the allocation room to grow.
	 */
	DefineCustomIntVariable("pgcolumnar.objstore_part_size",
							"Multipart part size in bytes for remote export (0 = module default 8 MiB).",
							NULL,
							&pgcolumnar_objstore_part_size,
							0,
							0, 512 * 1024 * 1024,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	/*
	 * Byte cap for one Parquet row group or Arrow record batch on export
	 * (#1811). See PGC_EXPORT_GROUP_BYTES_MAX in columnar_sink.h. Lowering it
	 * bounds the memory an export holds, and lets a small table show the cut.
	 */
	DefineCustomIntVariable("pgcolumnar.export_group_bytes",
							"Most bytes an export buffers for one Parquet row group or Arrow record batch.",
							"The writer starts a new group before a row that would pass it.",
							&pgcolumnar_export_group_bytes,
							PGC_EXPORT_GROUP_BYTES_MAX,
							1024, PGC_EXPORT_GROUP_BYTES_MAX,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	/*
	 * The JSON budget for Iceberg metadata, a Puffin footer and a REST catalog's
	 * replies (#2434). See PgColumnarIcebergParseJson. Superuser-only: the
	 * limit bounds the memory a table's writer or a catalog, neither of them
	 * trusted, can make this backend spend building the document. The range
	 * is 1000 to INT_MAX: INT_MAX lifts the budget, since a metadata file or
	 * REST reply under its 64 MiB cap holds fewer than 34 million values.
	 */
	DefineCustomIntVariable("pgcolumnar.iceberg_json_max_values",
							"Most JSON values an Iceberg metadata file, Puffin footer or REST catalog reply may hold.",
							"A larger document is refused with 54000 before it is built. "
							"Each unexpired snapshot adds about 21 values.",
							&pgcolumnar_iceberg_json_max_values,
							PGC_ICE_JSON_MAX_VALUES_DEFAULT,
							1000, INT_MAX,
							PGC_SUSET,
							0,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.iceberg_json_max_containers",
							"Most JSON objects and arrays an Iceberg metadata file, Puffin footer or REST catalog reply may hold.",
							"A larger document is refused with 54000 before it is built. "
							"Each unexpired snapshot adds about 3 objects and arrays.",
							&pgcolumnar_iceberg_json_max_containers,
							PGC_ICE_JSON_MAX_CONTAINERS_DEFAULT,
							1000, INT_MAX,
							PGC_SUSET,
							0,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.sink_fail_after",
							"Fail export writes after this many bytes (dev fault injection).",
							"-1 disables. The failure takes the same path a full disk takes.",
							&pgcolumnar_sink_fail_after,
							-1,
							-1, INT_MAX,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.unique_lock_buckets",
							"Advisory-lock buckets per unique index for same-key "
							"insert serialization.",
							"A transaction holds at most the larger of this and "
							"row_lock_buckets of them over all unique indexes; "
							"past that it takes one lock per further unique "
							"index instead (#2377), so a bulk INSERT over many "
							"partitions cannot exhaust the lock table. Equal keys always "
							"share a bucket; unrelated keys may share one, which "
							"only over-serializes. Fixed at server start because "
							"the bucket is part of the advisory lock tag: two "
							"backends inserting the same key must compute the "
							"same bucket, which they only do when they agree on "
							"this value.",
							&pgcolumnar_unique_lock_buckets,
							128,
							1, 1048576,
							PGC_POSTMASTER,
							0,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.unique_lock_hold_ms",
							"Dev/test: wait this many ms between the lock a "
							"unique-key insert holds and the one it probes.",
							NULL,
							&pgcolumnar_unique_lock_hold_ms,
							0, 0, 600000,
							PGC_SUSET,
							GUC_UNIT_MS | GUC_NOT_IN_SAMPLE,
							NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.enable_row_update_lock",
							 "Serialize concurrent UPDATE/DELETE of the same "
							 "columnar row so the losing writer gets a retryable "
							 "serialization_failure instead of duplicating the "
							 "row and losing an update (issue #5).",
							 "On by default. Off restores the prior behavior, "
							 "where two transactions updating the same row can "
							 "each keep their own version.",
							 &pgcolumnar_enable_row_update_lock,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.row_lock_buckets",
							"Advisory-lock buckets per storage for same-row "
							"UPDATE/DELETE serialization.",
							"A writer holds a bucket only until its mark of the "
							"row is published (#2760). Also bounds the row locks "
							"and row-group pins one transaction holds. The same "
							"row always hashes to "
							"the same bucket; unrelated rows may share one, which "
							"only over-serializes. Fixed at server start because "
							"the bucket is part of the advisory lock tag: two "
							"backends racing the same row must compute the same "
							"bucket, which they only do when they agree on this "
							"value.",
							&pgcolumnar_row_lock_buckets,
							1024,
							1, 1048576,
							PGC_POSTMASTER,
							0,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.row_lock_hold_ms",
							"Dev/test: pause this many ms at the row-lock "
							"test points: inside a same-row UPDATE probe, "
							"after a writer's capture, and before a locker "
							"reads a forward pointer from the catalog.",
							NULL,
							&pgcolumnar_row_lock_hold_ms,
							0, 0, 600000,
							PGC_SUSET,
							GUC_UNIT_MS | GUC_NOT_IN_SAMPLE,
							NULL, NULL, NULL);

	DefineCustomEnumVariable("pgcolumnar.row_lock_count_hold",
							 "Dev/test: the step 4d, step 5, #2461 or gate point that pauses for row_lock_hold_ms.",
							 "publish: a writer before its publish hold. pointer: a writer between publish and its forward pointer. locker: a locker after its tag, before it reads the marks. pin: a locker after its tag, before it pins the row's group. test: a DELETE or UPDATE after it publishes its mark, before it tests the row's tag. gate: a DELETE or UPDATE while it holds the gate in its tag test. rewritten: a row lock or a write, once it read that an online rewrite moved its row and before it goes on to the moved row. retake: a row lock that followed the row, after its wait for a writer and before it takes the version's tag again. refused: a DELETE or UPDATE whose publish another writer's mark refused, before it looks that mark up. premark: a DELETE or UPDATE after its check found the row live, before it pins the row's group to mark it. pretag: a row lock before it takes the row's tag. capture: a non-key UPDATE reading the old row's tag holders, before its first read and between its reads. live: a row lock, once it holds the lock and found the row live, before it reads the row's columns.",
							 &pgcolumnar_row_lock_count_hold,
							 PGCOLUMNAR_COUNT_HOLD_NONE,
							 pgcolumnar_count_hold_options,
							 PGC_SUSET,
							 GUC_NOT_IN_SAMPLE,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.autovacuum",
							 "Run the pgColumnar maintenance daemon (compact_rewrite / recluster, and expire when pgcolumnar.autovacuum_expire is on).",
							 "Off by default. When on it runs ONLY the online ShareUpdateExclusiveLock "
							 "verbs, and yields (like autovacuum) to any statement needing a stronger lock.",
							 &pgcolumnar_autovacuum,
							 false,
							 PGC_SIGHUP,
							 0,
							 NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.autovacuum_naptime",
							"Seconds the maintenance launcher sleeps between sweeps.",
							NULL,
							&pgcolumnar_autovacuum_naptime,
							60, 1, 86400,
							PGC_SIGHUP,
							GUC_UNIT_S,
							NULL, NULL, NULL);

	DefineCustomRealVariable("pgcolumnar.autovacuum_compact_threshold",
							 "Deleted fraction at or above which the daemon compact_rewrites a table.",
							 NULL,
							 &pgcolumnar_autovacuum_compact_threshold,
							 0.2, 0.0, 1.0,
							 PGC_SIGHUP,
							 0,
							 NULL, NULL, NULL);

	DefineCustomRealVariable("pgcolumnar.autovacuum_recluster_threshold",
							 "Appended fraction at or above which the daemon reclusters a table.",
							 NULL,
							 &pgcolumnar_autovacuum_recluster_threshold,
							 0.05, 0.0, 1.0,
							 PGC_SIGHUP,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("pgcolumnar.autovacuum_expire",
							 "Let the maintenance daemon run pgcolumnar.expire on tables that declare a retention.",
							 "Off by default, because expire deletes rows: turning the daemon on does not "
							 "by itself apply any retention. Has no effect while pgcolumnar.autovacuum is off.",
							 &pgcolumnar_autovacuum_expire,
							 false,
							 PGC_SIGHUP,
							 0,
							 NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.maintenance_hold_ms",
							"Dev/test: hold ShareUpdateExclusiveLock this many ms inside a "
							"maintenance verb, interruptibly.",
							"0 disables. Exists so the autovacuum-yield behaviour is testable "
							"deterministically: the verb waits with the lock held, so a session "
							"needing a stronger lock can observe the daemon cancel. recluster "
							"also waits, after fixing its work set, so a test can write inside it.",
							&pgcolumnar_maintenance_hold_ms,
							0, 0, 600000,
							PGC_USERSET,
							GUC_UNIT_MS,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.rewrite_lock_timeout",
							"How long recluster and compact_rewrite try to lock their row "
							"groups before they stop with an error.",
							"The rewrite waits for each busy lock alone and starts over, so it "
							"never closes a deadlock with a writer, but a steady stream of writers can "
							"keep it waiting. After this time it stops with SQLSTATE 55P03 and "
							"changes nothing. 0 waits without limit.",
							&pgcolumnar_rewrite_lock_timeout,
							10000, 0, INT_MAX,
							PGC_USERSET,
							GUC_UNIT_MS,
							NULL, NULL, NULL);

	/*
	 * A developer pause for lazy VACUUM (#2059): PgColumnarVMSetVisibleForRelation
	 * waits this long after it first computes the all-visible blocks and before
	 * it sets them, so a test can commit a delete in that window and show the
	 * set judges the group again under its lock (#2268). Superuser-only and off
	 * by default.
	 */
	DefineCustomIntVariable("pgcolumnar.vm_set_hold_ms",
							"Dev/test: wait this many ms in lazy VACUUM between computing "
							"the all-visible blocks and setting them.",
							NULL,
							&pgcolumnar_vm_set_hold_ms,
							0, 0, 600000,
							PGC_SUSET,
							GUC_UNIT_MS | GUC_NOT_IN_SAMPLE,
							NULL, NULL, NULL);

	/*
	 * A developer pause for the row-group flush (#2266): it waits this long after
	 * the group's column_chunk, zone_map, bloom and sketch rows and before its
	 * row_group row, so a test can run a reader in that window. Superuser-only
	 * and off by default.
	 */
	DefineCustomIntVariable("pgcolumnar.merge_hold_ms",
							"Dev/test: wait this many ms in merge_small_groups after it "
							"chooses its runs and before it locks the first one.",
							NULL,
							&pgcolumnar_merge_hold_ms,
							0, 0, 600000,
							PGC_SUSET,
							GUC_UNIT_MS | GUC_NOT_IN_SAMPLE,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.flush_hold_ms",
							"Dev/test: wait this many ms in a row-group flush before "
							"its row_group catalog row is inserted.",
							NULL,
							&pgcolumnar_flush_hold_ms,
							0, 0, 600000,
							PGC_SUSET,
							GUC_UNIT_MS | GUC_NOT_IN_SAMPLE,
							NULL, NULL, NULL);

	/*
	 * A test setting for the row size limit (#2178): a row's values may take at
	 * most PGC_WRITE_ROW_BYTES_MAX bytes, and reaching both sides of it costs a
	 * row of 1 GB. Above 0 it replaces the limit with this many bytes. Its range
	 * stops at the limit, so it can lower the limit but never raise it.
	 * Superuser-only and off by default.
	 */
	DefineCustomIntVariable("pgcolumnar.row_bytes_limit_test",
							"Dev/test: refuse a row whose values take more than this many "
							"bytes uncompressed, in place of the built-in limit.",
							"0 uses the built-in limit. A value in a column whose zone map "
							"keeps a minimum and a maximum may take half as many bytes.",
							&pgcolumnar_row_bytes_limit_test,
							0, 0, (int) PGC_WRITE_ROW_BYTES_MAX,
							PGC_SUSET,
							GUC_NOT_IN_SAMPLE,
							NULL, NULL, NULL);

	/*
	 * The second developer pause for lazy VACUUM (#2268): before
	 * PgColumnarVMSetVisibleForRelation gives back each row group it locked to
	 * set its blocks, it waits this long, reporting wait event Timeout/PgSleep
	 * rather than vm_set_hold_ms's Extension. A test can then read the VM, run
	 * an index-only scan and try a delete while VACUUM holds the group.
	 * Superuser-only and off by default.
	 */
	DefineCustomIntVariable("pgcolumnar.vm_set_release_hold_ms",
							"Dev/test: wait this many ms in lazy VACUUM after setting a row "
							"group's all-visible blocks and before releasing the group.",
							NULL,
							&pgcolumnar_vm_set_release_hold_ms,
							0, 0, 600000,
							PGC_SUSET,
							GUC_UNIT_MS | GUC_NOT_IN_SAMPLE,
							NULL, NULL, NULL);

	/*
	 * A developer pause for a delete flush (#2268): after the flush takes its
	 * chunk-group locks and before it writes any delete_vector row, it waits
	 * this long, so a test can run a lazy VACUUM that meets a group whose
	 * lock is held and whose delete is not in the catalog yet. Superuser-only
	 * and off by default.
	 */
	/*
	 * A developer pause for a concurrent index build's validate pass (#2099):
	 * after the reference snapshot is taken and the table scan has begun, and
	 * before it reads the first row group, it waits this long, so a test can
	 * commit a delete the snapshot does not see. Superuser-only and off by
	 * default.
	 */
	DefineCustomIntVariable("pgcolumnar.validate_hold_ms",
							"Dev/test: wait this many ms in a concurrent index build's "
							"validate pass before it reads the first row group.",
							NULL,
							&pgcolumnar_validate_hold_ms,
							0, 0, 600000,
							PGC_SUSET,
							GUC_UNIT_MS | GUC_NOT_IN_SAMPLE,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.delete_flush_hold_ms",
							"Dev/test: wait this many ms in a delete flush after taking "
							"its chunk-group locks and before writing its delete_vector rows.",
							NULL,
							&pgcolumnar_delete_flush_hold_ms,
							0, 0, 600000,
							PGC_SUSET,
							GUC_UNIT_MS | GUC_NOT_IN_SAMPLE,
							NULL, NULL, NULL);

	pgcolumnar_prev_planner_hook = planner_hook;
	planner_hook = pgcolumnar_planner;

	/* the shared table of unflushed row marks, and its setting (#2095) */
	PgColumnarRowMarkInit();

	MarkGUCPrefixReserved("pgcolumnar");

	/*
	 * The maintenance daemon launcher (#415). Registered only under
	 * shared_preload_libraries, which pgColumnar already requires; a server
	 * without preload simply loses the daemon.
	 */
	if (process_shared_preload_libraries_in_progress)
	{
		PgColumnarAutovacuumRegister();
		/* the slots a parallel leader publishes its own-write registry in (#2247) */
		PgColumnarCidRegistryShmemRegister();
		PgColumnarDeadHorizonShmemRegister();
	}

	RegisterXactCallback(pgcolumnar_xact_callback, NULL);
	RegisterSubXactCallback(pgcolumnar_subxact_callback, NULL);

	prev_object_access_hook = object_access_hook;
	object_access_hook = pgcolumnar_object_access;

	prev_process_utility_hook = ProcessUtility_hook;
	ProcessUtility_hook = pgcolumnar_process_utility_counted;

	prev_executor_start_hook = ExecutorStart_hook;
	ExecutorStart_hook = pgcolumnar_executor_start;

	prev_executor_end_hook = ExecutorEnd_hook;
	ExecutorEnd_hook = pgcolumnar_executor_end;

	prev_executor_run_hook = ExecutorRun_hook;
	ExecutorRun_hook = pgcolumnar_executor_run;

	prev_executor_finish_hook = ExecutorFinish_hook;
	ExecutorFinish_hook = pgcolumnar_executor_finish;

	/*
	 * Forbid index-only scans on columnar tables. PG19 replaced
	 * get_relation_info_hook with build_simple_rel_hook; both fire right after
	 * get_relation_info has built the base relation's index list.
	 */
#if PG_VERSION_NUM >= 190000
	prev_build_simple_rel_hook = build_simple_rel_hook;
	build_simple_rel_hook = pgcolumnar_build_simple_rel;
#else
	prev_get_relation_info_hook = get_relation_info_hook;
	get_relation_info_hook = pgcolumnar_get_relation_info;
#endif

	/* register the custom scan provider and install the pathlist hook */
	PgColumnarCustomScanInit();
	PgColumnarRuntimeFilterInit();

	/* install the vectorized-aggregate upper-path hook (spec 9) */
	PgColumnarVectorInit();

	/* register the unique-index cache invalidation callback (issue #5) */
	PgColumnarUniqueInit();

	/* drop the cached access method oid whenever pg_am changes (#2176) */
	PgColumnarAmOidCacheInit();
}
