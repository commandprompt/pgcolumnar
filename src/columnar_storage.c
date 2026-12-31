/*-------------------------------------------------------------------------
 *
 * pgcolumnar_storage.c
 *		Physical storage layer for pgColumnar: metapage, the logical-to-
 *		physical byte mapping, and the append-only reservation model.
 *
 * Implements spec sections 2, 2.1, 2.2, 3, and 6. All storage lives in the
 * relation's main fork using standard PostgreSQL pages, so the buffer
 * manager, WAL, and checksums apply.
 *
 *-------------------------------------------------------------------------
 */
#include "columnar.h"
#include "columnar_storage.h"
#include "fmgr.h"
#include "columnar_compat.h"
#include "access/nbtxlog.h"
#include "access/rmgr.h"
#include "access/xlog.h"
#include "access/xloginsert.h"
#include "access/xlogrecord.h"
#include "catalog/storage.h"
#include "catalog/storage_xlog.h"
#include "common/int.h"
#include "miscadmin.h"
#include "port/atomics.h"
#include "storage/bufmgr.h"
#include "storage/ipc.h"
#include "storage/lmgr.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "storage/shmem.h"
#include "storage/smgr.h"
#include "access/table.h"
#include "access/transam.h"
#include "access/xact.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"

#if PG_VERSION_NUM >= 170000
#include "storage/read_stream.h"
#endif

/*
 * COLUMNAR_METAPAGE_BLOCKNO, COLUMNAR_EMPTY_BLOCKNO and the derived
 * COLUMNAR_INITIALIZED_NBLOCKS are in columnar_storage.h: the metapage struct
 * lives right after the page header on block 0, and columnar_tableam.c needs
 * the block count to recognise an already-initialised fork.
 */
#define PgColumnarMetapagePointer(page) ((PgColumnarMetapage *) PageGetContents(page))

/*
 * Stream/prefetch the block reads in PgColumnarReadLogicalData via the read
 * stream API (PostgreSQL 17+), which lets the PostgreSQL 18 asynchronous I/O
 * subsystem read ahead. On by default; off falls back to synchronous ReadBuffer.
 * On PostgreSQL 16 and earlier the streaming path is compiled out and this GUC
 * has no effect.
 */
bool		pgcolumnar_enable_read_stream = true;

#if PG_VERSION_NUM >= 170000
/* contiguous ascending block range for the read stream callback */
typedef struct PgColumnarBlockRange
{
	BlockNumber next;
	BlockNumber last;
}			PgColumnarBlockRange;

static BlockNumber
pgcolumnar_read_stream_next(ReadStream *stream, void *private_data,
						  void *per_buffer_data)
{
	PgColumnarBlockRange *range = (PgColumnarBlockRange *) private_data;

	if (range->next > range->last)
		return InvalidBlockNumber;
	return range->next++;
}
#endif

/*
 * write_new_metapage
 *		Write block 0 (the metapage) and block 1 (reserved, empty) of a fresh
 *		fork, with a WAL full-page image of each when needsWAL, and sync it,
 *		because the new storage does not pass through shared buffers here.
 */
static void
write_new_metapage(SMgrRelation srel, ForkNumber forkNum, uint64 storageId,
				   bool unloggedReset, bool needsWAL)
{
	Page		page = PgColumnarAllocPage();
	PgColumnarMetapage *meta;

	/* block 0: metapage */
	PageInit(page, BLCKSZ, 0);
	meta = PgColumnarMetapagePointer(page);
	meta->versionMajor = COLUMNAR_VERSION_MAJOR;
	meta->versionMinor = COLUMNAR_VERSION_MINOR;
	meta->storageId = storageId;
	meta->reservedStripeId = 1;
	meta->reservedRowNumber = COLUMNAR_FIRST_ROW_NUMBER;
	meta->reservedOffset = COLUMNAR_FIRST_LOGICAL_OFFSET;
	meta->unloggedReset = unloggedReset;
	((PageHeader) page)->pd_lower =
		((char *) meta - (char *) page) + sizeof(PgColumnarMetapage);

	if (needsWAL)
		log_newpage(&COLUMNAR_SMGR_LOCATOR(srel), forkNum,
					COLUMNAR_METAPAGE_BLOCKNO, page, true);
	PageSetChecksumInplace(page, COLUMNAR_METAPAGE_BLOCKNO);
	smgrextend(srel, forkNum, COLUMNAR_METAPAGE_BLOCKNO, page, true);

	/* block 1: reserved, empty */
	PageInit(page, BLCKSZ, 0);
	if (needsWAL)
		log_newpage(&COLUMNAR_SMGR_LOCATOR(srel), forkNum,
					COLUMNAR_EMPTY_BLOCKNO, page, true);
	PageSetChecksumInplace(page, COLUMNAR_EMPTY_BLOCKNO);
	smgrextend(srel, forkNum, COLUMNAR_EMPTY_BLOCKNO, page, true);

	smgrimmedsync(srel, forkNum);

	pfree(page);
}

/*
 * PgColumnarWriteNewMetapage
 *		Initialize a freshly created relation's main fork: block 0 holds the
 *		metapage with the initial reserved values from spec 3, block 1 is
 *		reserved and left empty. WAL-logged only for a permanent relation.
 */
void
PgColumnarWriteNewMetapage(const RelFileLocator *newrlocator,
						 SMgrRelation srel, char persistence,
						 uint64 storageId)
{
	write_new_metapage(srel, MAIN_FORKNUM, storageId, false,
					   persistence == RELPERSISTENCE_PERMANENT);
}

/*
 * PgColumnarWriteInitForkMetapage (#2105)
 *		Write an unlogged relation's init fork: the same two blocks as a new
 *		main fork, but naming NO storage id (0) and with unloggedReset set.
 *
 * Crash recovery replaces an unlogged relation's main fork with a copy of its
 * init fork (ResetUnloggedRelations). The catalog rows keyed by the storage id
 * the main fork named are ordinary logged heap rows, so they survive that, and
 * they point at data that is gone. A reset metapage names storage id 0, which
 * no catalog row is ever keyed by (the sequence starts at 10000000000, and the
 * catalog writers refuse 0), so the reset table reads empty with no other step.
 * The flag tells the first writer to move the table to a fresh storage id
 * before it writes anything: PgColumnarPrepareUnloggedWrite.
 *
 * Always WAL-logged, like any init fork, whatever the relation's persistence:
 * recovery has to be able to rebuild it.
 */
void
PgColumnarWriteInitForkMetapage(SMgrRelation srel)
{
	write_new_metapage(srel, INIT_FORKNUM, 0, true, true);
}

/*
 * PgColumnarSetUnloggedStorage (#2105)
 *		Point a reset unlogged relation's metapage at storageId, keeping or
 *		clearing unloggedReset. Only the two fields change; the reserved
 *		high-water marks stay as the writers left them.
 *
 * Not WAL-logged: the relation is unlogged, so its main fork is not, and a
 * crash replaces this page with the init fork's anyway. RelationNeedsWAL is
 * still asked, so a mistaken call on a permanent relation stays crash-safe.
 */
void
PgColumnarSetUnloggedStorage(Relation rel, uint64 storageId, bool unloggedReset)
{
	Buffer		buffer;
	Page		page;
	PgColumnarMetapage *meta;

	buffer = ReadBuffer(rel, COLUMNAR_METAPAGE_BLOCKNO);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	page = BufferGetPage(buffer);
	meta = PgColumnarMetapagePointer(page);

	START_CRIT_SECTION();
	meta->storageId = storageId;
	meta->unloggedReset = unloggedReset;
	MarkBufferDirty(buffer);
	if (RelationNeedsWAL(rel))
	{
		XLogRecPtr	recptr = log_newpage_buffer(buffer, true);

		PageSetLSN(page, recptr);
	}
	END_CRIT_SECTION();

	UnlockReleaseBuffer(buffer);
}

/*
 * PgColumnarReadMetapage
 *		Read the metapage of an existing relation into *meta.
 */
void
PgColumnarReadMetapage(Relation rel, PgColumnarMetapage *meta)
{
	Buffer		buffer;
	Page		page;

	buffer = ReadBuffer(rel, COLUMNAR_METAPAGE_BLOCKNO);
	LockBuffer(buffer, BUFFER_LOCK_SHARE);
	page = BufferGetPage(buffer);
	memcpy(meta, PgColumnarMetapagePointer(page), sizeof(PgColumnarMetapage));
	UnlockReleaseBuffer(buffer);

	if (meta->versionMajor != COLUMNAR_VERSION_MAJOR)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("unsupported columnar format version %u.%u",
						meta->versionMajor, meta->versionMinor)));
}

/*
 * PgColumnarStorageId
 *		The storage id the relation's metapage names.
 *
 * THE CACHE (#2518). Reading the metapage goes through the buffer manager,
 * and a DELETE asked for the storage id several times a row: a 500k-row
 * DELETE spent about a fifth of its time here. So each backend keeps the
 * answer in rd_amcache, with the relation's physical id it was read under.
 *
 * The storage id changes only with the relation's file: a rewrite, TRUNCATE
 * or a new file of any kind writes a new metapage into a new file. Every such
 * change sends a relcache invalidation, which frees rd_amcache before this
 * backend next opens the relation. That invalidation is what keeps the entry
 * right, and test/storage_id_cache.sh tests it. A TRUNCATE rolled back to a
 * savepoint gives the old file back, and its invalidation clears the entry too.
 *
 * The physical id kept in the entry is a backstop, not the mechanism. It
 * covers a change of file this backend makes itself, if anything reads the
 * storage id before the backend processes that change's invalidation. No
 * test reaches that window: a mutant without the comparison passes every arm
 * (TESTS.md section 462, NOLOC).
 *
 * The one change in place: crash recovery resets an unlogged relation to its
 * init fork, which names no storage, and the first writer then moves it to a
 * fresh one (PgColumnarSetUnloggedStorage) in the same file. So an unlogged
 * relation is never cached, nor any metapage still marked for that move.
 */
typedef struct PgColumnarStorageIdCache
{
	RelFileLocator locator;		/* the file the metapage was read from */
	uint64		storageId;
}			PgColumnarStorageIdCache;

uint64
PgColumnarStorageId(Relation rel)
{
	PgColumnarStorageIdCache *cache = (PgColumnarStorageIdCache *) rel->rd_amcache;
	PgColumnarMetapage meta;

	if (cache != NULL &&
		COLUMNAR_LOCATOR_EQUALS(cache->locator, COLUMNAR_REL_LOCATOR(rel)))
		return cache->storageId;

	PgColumnarReadMetapage(rel, &meta);
	if (rel->rd_rel->relpersistence != RELPERSISTENCE_UNLOGGED &&
		!meta.unloggedReset)
	{
		if (cache == NULL)
		{
			cache = MemoryContextAlloc(CacheMemoryContext,
									   sizeof(PgColumnarStorageIdCache));
			rel->rd_amcache = cache;
		}
		cache->locator = COLUMNAR_REL_LOCATOR(rel);
		cache->storageId = meta.storageId;
	}
	return meta.storageId;
}

/*
 * A snapshot xmin as a FullTransactionId. A live snapshot's xmin is at most
 * 2^31 transactions behind the next xid, so it is in the next xid's epoch, or
 * the one before when it is numerically above the next xid's low 32 bits.
 */
static FullTransactionId
pgcolumnar_widen_snapshot_xmin(TransactionId xmin)
{
	FullTransactionId next = ReadNextFullTransactionId();
	uint32		epoch = EpochFromFullTransactionId(next);

	if (xmin > XidFromFullTransactionId(next) && epoch > 0)
		epoch--;
	return FullTransactionIdFromEpochAndXid(epoch, xmin);
}

/*
 * PgColumnarStorageIdForSnapshot (#2298)
 *		The storage id, for a read under `snapshot`. Refuses the read when the
 *		snapshot cannot see the whole-table rewrite that wrote this storage.
 *
 * pgcolumnar.vacuum, vacuum_sorted, cluster and cluster_hilbert copy the live
 * rows into a new relfilenode, in row groups the rewriting transaction owns,
 * and the old relfilenode is dropped at commit. A snapshot taken before that
 * commit finds the new relfilenode through pg_class, which is read with a
 * fresh catalog snapshot, but none of its row groups: it would count 0 rows,
 * and the rows it should see are gone. Heap's VACUUM FULL copies each tuple's
 * xmin and xmax, so the old snapshot keeps its view. A row group has one xmin
 * for all its rows (see refuse_rewrite_past_snapshot), so a rewrite cannot do
 * that, and the reader raises a serialization failure instead. A retry takes
 * a new snapshot, which sees the rewrite.
 *
 * Only a plain MVCC snapshot is judged. SnapshotAny, SnapshotDirty and
 * SnapshotSelf see every committed group anyway, and a historic snapshot's xip
 * lists committed transactions rather than running ones. The rewriting
 * transaction itself always reads its own storage.
 *
 * The full xid is checked against the snapshot's xmin first. A storage
 * rewritten more than 2^31 transactions ago would otherwise compare as in the
 * future, and XidInMVCCSnapshot would look its xid up in pg_subtrans, which no
 * longer holds it. Any rewrite older than the snapshot's xmin is visible to it.
 */
uint64
PgColumnarStorageIdForSnapshot(Relation rel, Snapshot snapshot)
{
	PgColumnarMetapage meta;
	FullTransactionId rewriter;
	TransactionId xid;

	PgColumnarReadMetapage(rel, &meta);

	if (snapshot == NULL || snapshot->snapshot_type != SNAPSHOT_MVCC)
		return meta.storageId;

	rewriter = FullTransactionIdFromU64(meta.rewriteFullXid);
	if (!FullTransactionIdIsNormal(rewriter))
		return meta.storageId;

	xid = XidFromFullTransactionId(rewriter);
	if (TransactionIdIsCurrentTransactionId(xid))
		return meta.storageId;
	if (FullTransactionIdPrecedes(rewriter,
								  pgcolumnar_widen_snapshot_xmin(snapshot->xmin)))
		return meta.storageId;
	if (!XidInMVCCSnapshot(xid, snapshot))
		return meta.storageId;

	ereport(ERROR,
			(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
			 errmsg("could not read table \"%s\": it was rewritten after this transaction's snapshot",
					RelationGetRelationName(rel)),
			 errdetail("VACUUM FULL, CLUSTER and REPACK, like pgcolumnar.vacuum, vacuum_sorted, cluster and cluster_hilbert, write the table into new storage, and this snapshot cannot see the rows in it."),
			 errhint("Retry the transaction.")));
	return meta.storageId;		/* keep the compiler quiet */
}

/*
 * THE NEWEST HORIZON THAT A DEAD ROW WAS JUDGED AT (#2645). An index entry is
 * marked when its row is dead to every transaction, and nbtree, hash and GiST
 * remove marked entries later, in any backend. The removal's WAL record names the
 * newest transaction a standby query must have seen to do without them. The marks
 * do not say who deleted the rows, and the horizon at the removal is no
 * substitute: horizons go back, as when a standby's feedback starts again, and
 * the deleter can then be newer. Asking the catalog is not safe either, because
 * the caller holds the index page locked. So every backend first raises this value
 * to the horizon it judges by, and a removal logs it: every deleter precedes it.
 *
 * A mark on disk can be older than the server's start, or come from the primary
 * of a promoted standby. So the value starts at the newest transaction id given
 * out by then. A value of 0 means that nobody has asked yet.
 */
static pg_atomic_uint64 *deadHorizon = NULL;
static shmem_request_hook_type prev_dead_request_hook = NULL;
static shmem_startup_hook_type prev_dead_startup_hook = NULL;

static void
dead_horizon_shmem_request(void)
{
	if (prev_dead_request_hook)
		prev_dead_request_hook();
	RequestAddinShmemSpace(sizeof(pg_atomic_uint64));
}

static void
dead_horizon_shmem_startup(void)
{
	bool		found;

	if (prev_dead_startup_hook)
		prev_dead_startup_hook();
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	deadHorizon = ShmemInitStruct("pgcolumnar dead horizon", sizeof(pg_atomic_uint64), &found);
	if (!found)
		pg_atomic_init_u64(deadHorizon, 0);
	LWLockRelease(AddinShmemInitLock);
}

/* _PG_init, under shared_preload_libraries */
void
PgColumnarDeadHorizonShmemRegister(void)
{
	prev_dead_request_hook = shmem_request_hook;
	shmem_request_hook = dead_horizon_shmem_request;
	prev_dead_startup_hook = shmem_startup_hook;
	shmem_startup_hook = dead_horizon_shmem_startup;
}

/* the value, after its first setting; not during recovery */
static uint64
dead_horizon_read(void)
{
	uint64		have = pg_atomic_read_u64(deadHorizon);

	if (have == 0)
	{
		FullTransactionId newest = ReadNextFullTransactionId();

		FullTransactionIdRetreat(&newest);
		if (pg_atomic_compare_exchange_u64(deadHorizon, &have, U64FromFullTransactionId(newest)))
			have = U64FromFullTransactionId(newest);
	}
	return have;
}

/* rows deleted by transactions before `horizon` are about to be called dead */
void
PgColumnarNoteDeadHorizon(TransactionId horizon)
{
	FullTransactionId newest = pgcolumnar_widen_snapshot_xmin(horizon);
	uint64		want;
	uint64		have;

	if (deadHorizon == NULL)
		return;					/* PgColumnarNewestDeadHorizon covers it */
	FullTransactionIdRetreat(&newest);
	want = U64FromFullTransactionId(newest);
	have = dead_horizon_read();
	while (have < want && !pg_atomic_compare_exchange_u64(deadHorizon, &have, want))
		;
}

/*
 * The newest transaction that can have deleted a row whose index entry is marked.
 * Invalid when that is so long ago that every snapshot has seen it: the 32-bit
 * number would then look like one from the future.
 */
TransactionId
PgColumnarNewestDeadHorizon(void)
{
	FullTransactionId next = ReadNextFullTransactionId();
	uint64		have;

	if (deadHorizon == NULL)
	{
		FullTransactionIdRetreat(&next);
		return XidFromFullTransactionId(next);
	}
	have = dead_horizon_read();
	if (U64FromFullTransactionId(next) - have > (uint64) (MaxTransactionId / 2))
		return InvalidTransactionId;
	return XidFromFullTransactionId(FullTransactionIdFromU64(have));
}

/*
 * What a session knows of row numbers that no row group holds (#2658).
 *
 * An index can hold an entry for such a number: the row was rolled back, or its
 * group was removed, or its writer still runs with the row in its buffer.
 *
 * A writer has a transaction id before it reserves row numbers, and numbers are
 * handed out in ascending order. So when a session sees number n in an index,
 * the writer of every number up to n has an id below the next one to be given
 * out. Once the horizon has reached that id, they have all ended. The limit is a
 * number seen in an index, and not the metapage's next row number: a writer gives
 * back the numbers it reserved and did not use (PgColumnarGiveBackRowNumbers), and
 * a later transaction reserves them again.
 *
 * A session keeps one settled limit for a table, one that waits for the horizon,
 * and one that collects higher numbers meanwhile. If the waiting limit took them
 * in, its transaction id would move too, and on a busy table it would never be
 * reached. The horizon can go back, so the settled limit keeps its id as well.
 *
 * A number up to the settled limit that no group holds is gone for good, because
 * no writer is left that could add its group. The groups are read once and their
 * ranges kept, so the next such number needs no catalog read. An index cannot
 * always drop the entry: a posting list is marked only when all its rows are dead.
 *
 * The table's file is in the key, because DROP EXTENSION and CREATE EXTENSION start
 * the storage ids again and a new table can get the id of a dropped one (#2595).
 */
typedef struct RowLimit
{
	uint64		rowNumber;		/* 0: none */
	FullTransactionId xid;		/* every writer up to there precedes it */
} RowLimit;

typedef struct RowRange
{
	uint64		first;
	uint64		end;			/* the number after the last */
} RowRange;

typedef struct GoneRows
{
	uint64		storageId;		/* 0: free */
	RelFileLocator locator;		/* the table's file */
	RowLimit	settled;
	RowLimit	waiting;
	RowLimit	later;
	uint64		knownTo;		/* the settled limit when held was read; 0: not read */
	FullTransactionId readAt;	/* and the horizon */
	RowRange   *held;			/* what the groups hold, ascending and disjoint */
	int			nheld;
} GoneRows;

/* a longer list is not kept: 16 MB, for a million row groups with gaps between them */
#define GONE_ROWS_MAX_RANGES	(16 * 1024 * 1024 / (int) sizeof(RowRange))

static GoneRows goneRows[16];

static GoneRows *
gone_rows_find(Relation rel)
{
	uint64		storageId = PgColumnarStorageId(rel);
	int			i;

	for (i = 0; i < lengthof(goneRows); i++)
		if (goneRows[i].storageId == storageId &&
			COLUMNAR_LOCATOR_EQUALS(goneRows[i].locator, COLUMNAR_REL_LOCATOR(rel)))
			return &goneRows[i];
	return NULL;
}

static void
gone_rows_reset(GoneRows *g)
{
	if (g->held != NULL)
		pfree(g->held);
	memset(g, 0, sizeof(*g));
}

/* does one of the ranges hold the number? */
static bool
row_ranges_hold(const RowRange *r, int n, uint64 rowNumber)
{
	int			lo = 0;
	int			hi = n;

	while (lo < hi)				/* the first range that ends after rowNumber */
	{
		int			mid = lo + (hi - lo) / 2;

		if (r[mid].end <= rowNumber)
			lo = mid + 1;
		else
			hi = mid;
	}
	return lo < n && r[lo].first <= rowNumber;
}

static int
row_range_cmp(const void *a, const void *b)
{
	uint64		fa = ((const RowRange *) a)->first;
	uint64		fb = ((const RowRange *) b)->first;

	return fa < fb ? -1 : fa > fb ? 1 : 0;
}

/*
 * PgColumnarRowKnownGone
 *		Has this session already proved that the row is gone for every snapshot?
 */
bool
PgColumnarRowKnownGone(Relation rel, uint64 rowNumber)
{
	GoneRows   *g = gone_rows_find(rel);

	return g != NULL && rowNumber <= g->knownTo &&
		!row_ranges_hold(g->held, g->nheld, rowNumber);
}

/*
 * PgColumnarRowGone
 *		Is the row, whose number the caller found in an index, gone for every
 *		snapshot? False also means "not known yet". `horizon` is a snapshot at the
 *		oldest xmin that can read the table.
 *
 * The groups come from the full list, as the horizon sees it and as it is now:
 * PgColumnarFindRowGroup finds no group when it has no hint, which proves nothing.
 * The caller's memory context takes the lists.
 */
bool
PgColumnarRowGone(Relation rel, uint64 rowNumber, Snapshot horizon)
{
	static int	nextGoneRows = 0;
	uint64		storageId = PgColumnarStorageId(rel);
	FullTransactionId reached = pgcolumnar_widen_snapshot_xmin(horizon->xmin);
	FullTransactionId next = ReadNextFullTransactionId();
	GoneRows   *g = gone_rows_find(rel);
	List	   *lists[2];
	RowRange   *r;
	int			n = 0;
	int			kept = 0;
	int			i;
	ListCell   *lc;

	if (g == NULL)
	{
		g = &goneRows[nextGoneRows];
		nextGoneRows = (nextGoneRows + 1) % lengthof(goneRows);
		gone_rows_reset(g);
		g->storageId = storageId;
		g->locator = COLUMNAR_REL_LOCATOR(rel);
	}
	while (g->waiting.rowNumber > 0 &&
		   FullTransactionIdPrecedesOrEquals(g->waiting.xid, reached))
	{
		g->settled = g->waiting;
		g->waiting = g->later;
		g->later.rowNumber = 0;
	}
	if (rowNumber > g->settled.rowNumber)
	{
		if (g->waiting.rowNumber == 0 ||
			FullTransactionIdEquals(g->waiting.xid, next))
		{
			g->waiting.rowNumber = Max(g->waiting.rowNumber, rowNumber);
			g->waiting.xid = next;
		}
		else if (rowNumber > g->waiting.rowNumber)
		{
			g->later.rowNumber = Max(g->later.rowNumber, rowNumber);
			g->later.xid = next;
		}
		return false;
	}
	if (!FullTransactionIdPrecedesOrEquals(g->settled.xid, reached))
		return false;
	/* the lists are read again only at a new horizon or for a higher limit */
	if (g->knownTo == g->settled.rowNumber && FullTransactionIdEquals(g->readAt, reached))
		return !row_ranges_hold(g->held, g->nheld, rowNumber);

	lists[0] = PgColumnarReadRowGroupList(storageId, horizon);
	lists[1] = PgColumnarReadRowGroupList(storageId, SnapshotSelf);
	r = MemoryContextAllocHuge(CurrentMemoryContext, sizeof(RowRange) *
							   Max(list_length(lists[0]) + list_length(lists[1]), 1));
	for (i = 0; i < lengthof(lists); i++)
		foreach(lc, lists[i])
		{
			NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);

			r[n].first = rg->firstRowNumber;
			r[n++].end = rg->firstRowNumber + rg->rowCount;
		}
	qsort(r, n, sizeof(RowRange), row_range_cmp);
	for (i = 0; i < n; i++)		/* join those that touch or overlap */
	{
		if (kept > 0 && r[i].first <= r[kept - 1].end)
			r[kept - 1].end = Max(r[kept - 1].end, r[i].end);
		else
			r[kept++] = r[i];
	}

	g->knownTo = 0;
	g->nheld = 0;
	if (g->held != NULL)
		pfree(g->held);
	g->held = NULL;
	if (kept <= GONE_ROWS_MAX_RANGES)
	{
		g->held = MemoryContextAlloc(TopMemoryContext, sizeof(RowRange) * Max(kept, 1));
		memcpy(g->held, r, sizeof(RowRange) * kept);
		g->nheld = kept;
		g->readAt = reached;
		g->knownTo = g->settled.rowNumber;
	}
	return !row_ranges_hold(r, kept, rowNumber);
}

/*
 * PgColumnarForgetGoneRows
 *		The storage was emptied in place, and its row numbers may start again
 *		(PgColumnarResetMetapage): a limit would cover rows of transactions that have
 *		not begun yet. Only the transaction that made the storage does this, so no
 *		other session knows it.
 */
void
PgColumnarForgetGoneRows(Relation rel)
{
	GoneRows   *g = gone_rows_find(rel);

	if (g != NULL)
		gone_rows_reset(g);
}

/* the refusal of PgColumnarStorageIdForSnapshot, for a caller that has the id */
void
PgColumnarCheckRewriteSnapshot(Relation rel, Snapshot snapshot)
{
	(void) PgColumnarStorageIdForSnapshot(rel, snapshot);
}

/*
 * PgColumnarSetRewriteXid (#2298)
 *		Stamp the current transaction into the metapage of a storage a
 *		whole-table rewrite just created, so that a snapshot that cannot see
 *		this transaction refuses to read it (PgColumnarStorageIdForSnapshot).
 *		The top-level xid, so a rewrite run in a subtransaction is judged by
 *		the commit that makes it visible. WAL-logged as the other metapage
 *		updates are.
 */
void
PgColumnarSetRewriteXid(Relation rel)
{
	FullTransactionId fxid = GetTopFullTransactionId();
	Buffer		buffer;
	Page		page;
	PgColumnarMetapage *meta;

	buffer = ReadBuffer(rel, COLUMNAR_METAPAGE_BLOCKNO);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	page = BufferGetPage(buffer);
	meta = PgColumnarMetapagePointer(page);

	START_CRIT_SECTION();
	meta->rewriteFullXid = U64FromFullTransactionId(fxid);
	MarkBufferDirty(buffer);
	if (RelationNeedsWAL(rel))
	{
		XLogRecPtr	recptr = log_newpage_buffer(buffer, true);

		PageSetLSN(page, recptr);
	}
	END_CRIT_SECTION();

	UnlockReleaseBuffer(buffer);
}

/*
 * PgColumnarGiveBackRowNumbers
 *		Hand back the unused tail of a reservation that ended early (#2180).
 *		reservationEnd is one past the reservation's last row number, and
 *		usedEnd one past the last row number the writer handed out. If no other
 *		reservation has been made since, the metapage's next row number moves
 *		back from reservationEnd to usedEnd, rounded up to the next block of
 *		COLUMNAR_VALID_ITEMPOINTER_OFFSETS row numbers.
 *
 *		The numbers given back were never handed out as item pointers, so no
 *		index can hold one, and the metapage write need not be undone if the
 *		writer's transaction aborts. The next reservation starts in a block that
 *		held no row. That is defence in depth, not what keeps a new row out of
 *		an all-visible block today: VACUUM sets a block's bit only when every
 *		row number in it belongs to a run of all-visible row groups
 *		(columnar_visibilitymap.c), so a block with a free row number is never
 *		all-visible, and a reservation starts at a free row number. The rounding
 *		keeps that true if VACUUM ever marks a partly filled block, since the
 *		online rewrites do not clear the blocks their new rows land in.
 *
 *		"No one reserved since" is reservedRowNumber == reservationEnd. Another
 *		writer can bring it back to exactly reservationEnd only by giving back a
 *		reservation that handed out nothing, so the test cannot be fooled into
 *		giving back numbers someone holds (ABA).
 */
void
PgColumnarGiveBackRowNumbers(Relation rel, uint64 reservationEnd, uint64 usedEnd)
{
	Buffer		buffer;
	Page		page;
	PgColumnarMetapage *meta;
	uint64		block = COLUMNAR_VALID_ITEMPOINTER_OFFSETS;
	uint64		newEnd = ((usedEnd + block - 1) / block) * block;

	if (newEnd >= reservationEnd)
		return;

	buffer = ReadBuffer(rel, COLUMNAR_METAPAGE_BLOCKNO);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	page = BufferGetPage(buffer);
	meta = PgColumnarMetapagePointer(page);

	if (meta->reservedRowNumber != reservationEnd)
	{
		UnlockReleaseBuffer(buffer);
		return;
	}

	meta->reservedRowNumber = newEnd;

	START_CRIT_SECTION();
	MarkBufferDirty(buffer);
	if (RelationNeedsWAL(rel))
	{
		XLogRecPtr	recptr = log_newpage_buffer(buffer, true);

		PageSetLSN(page, recptr);
	}
	END_CRIT_SECTION();

	UnlockReleaseBuffer(buffer);
}

/*
 * PgColumnarReserveRowNumbers
 *		Reserve a stripe id and a contiguous run of "rowCount" row numbers by
 *		advancing the metapage's reservedStripeId and reservedRowNumber marks
 *		(spec 2.2, 6). Returns the reserved stripe id and the first row number
 *		of the run.
 *
 *		This is done when a writer begins buffering a stripe, so that every
 *		row gets its final, stable row number (and therefore its item pointer)
 *		at insert time. That is what lets an index carry a correct TID for a
 *		freshly inserted row (spec 6, 9). The byte offset is reserved
 *		separately, at flush, once the stripe's size is known
 *		(PgColumnarReserveOffset). Row numbers not used by a short stripe are
 *		simply left as a gap; row numbers need only be unique and stable.
 *
 *		Serialized by the exclusive lock on the metapage buffer; no relation
 *		extension lock is needed here because no data pages are extended.
 *
 *		Refuses a run that would reach COLUMNAR_ROW_NUMBER_LIMIT (#2073): a row
 *		number past it would wrap its item pointer's block number, and an index
 *		would then point at the wrong row. The refusal comes before the
 *		metapage changes, so a refused writer uses up nothing.
 */
void
PgColumnarReserveRowNumbers(Relation rel, uint64 rowCount,
						  uint64 *stripeId, uint64 *firstRowNumber)
{
	Buffer		buffer;
	Page		page;
	PgColumnarMetapage *meta;
	uint64		end;

	/* a reader takes a writer to have an id by now: PgColumnarRowGone */
	(void) GetTopTransactionId();

	buffer = ReadBuffer(rel, COLUMNAR_METAPAGE_BLOCKNO);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	page = BufferGetPage(buffer);
	meta = PgColumnarMetapagePointer(page);

	/*
	 * One comparison of where the run would end. It also refuses a table
	 * whose metapage an older version already advanced past the limit, since
	 * that run ends past the limit too. There is no separate clause for that
	 * case, so no test has to reach it. The addition cannot overflow for any
	 * metapage a writer produced, but a corrupt one could hold any value.
	 */
	if (pg_add_u64_overflow(meta->reservedRowNumber, rowCount, &end) ||
		end > COLUMNAR_ROW_NUMBER_LIMIT)
	{
		uint64		next = meta->reservedRowNumber;

		UnlockReleaseBuffer(buffer);
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("columnar table \"%s\" has run out of row numbers",
						RelationGetRelationName(rel)),
				 errdetail("The writer needs row numbers " UINT64_FORMAT " to "
						   UINT64_FORMAT ", but the largest row number an item "
						   "pointer can address is " UINT64_FORMAT ".",
						   next, next + rowCount - 1,
						   COLUMNAR_ROW_NUMBER_LIMIT - 1),
				 errhint("Each transaction that writes reserves stripe_row_limit "
						 "row numbers. Run pgcolumnar.vacuum on the table to "
						 "renumber its rows.")));
	}

	*stripeId = meta->reservedStripeId;
	*firstRowNumber = meta->reservedRowNumber;

	meta->reservedStripeId += 1;
	meta->reservedRowNumber += rowCount;

	START_CRIT_SECTION();
	MarkBufferDirty(buffer);
	if (RelationNeedsWAL(rel))
	{
		XLogRecPtr	recptr = log_newpage_buffer(buffer, true);

		PageSetLSN(page, recptr);
	}
	END_CRIT_SECTION();

	UnlockReleaseBuffer(buffer);
}

/*
 * PgColumnarReserveOffset
 *		Reserve a page-aligned logical byte range of "dataLength" bytes for a
 *		stripe's data and return its file offset (spec 2.1, 2.2). New
 *		reservations start on a fresh page.
 *
 *		The caller must already hold the relation extension lock and must
 *		write the reserved data immediately (via PgColumnarWriteLogicalData)
 *		before releasing it, so that reservation is serialized and the P_NEW
 *		extends match the reserved blocks.
 */
void
PgColumnarReserveOffset(Relation rel, uint64 dataLength, uint64 *fileOffset)
{
	Buffer		buffer;
	Page		page;
	PgColumnarMetapage *meta;
	uint64		alignedOffset;

	buffer = ReadBuffer(rel, COLUMNAR_METAPAGE_BLOCKNO);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	page = BufferGetPage(buffer);
	meta = PgColumnarMetapagePointer(page);

	/* align the start of this reservation up to a page boundary */
	alignedOffset = ((meta->reservedOffset + COLUMNAR_BYTES_PER_PAGE - 1) /
					 COLUMNAR_BYTES_PER_PAGE) * COLUMNAR_BYTES_PER_PAGE;

	*fileOffset = alignedOffset;
	meta->reservedOffset = alignedOffset + dataLength;

	START_CRIT_SECTION();
	MarkBufferDirty(buffer);
	if (RelationNeedsWAL(rel))
	{
		XLogRecPtr	recptr = log_newpage_buffer(buffer, true);

		PageSetLSN(page, recptr);
	}
	END_CRIT_SECTION();

	UnlockReleaseBuffer(buffer);
}

/*
 * PgColumnarAdvanceReservedOffset
 *		Increase the metapage highwater by addBytes without writing any data,
 *		leaving a gap between the physical EOF and the new highwater. This is a
 *		test hook for the gap-tolerant write path (it deliberately produces the
 *		"highwater ahead of EOF" state that an aborted end-truncation leaves).
 *		Increase-only, so it can never make the highwater overlap live data.
 */
void
PgColumnarAdvanceReservedOffset(Relation rel, uint64 addBytes)
{
	Buffer		buffer;
	Page		page;
	PgColumnarMetapage *meta;

	buffer = ReadBuffer(rel, COLUMNAR_METAPAGE_BLOCKNO);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	page = BufferGetPage(buffer);
	meta = PgColumnarMetapagePointer(page);

	meta->reservedOffset += addBytes;

	START_CRIT_SECTION();
	MarkBufferDirty(buffer);
	if (RelationNeedsWAL(rel))
	{
		XLogRecPtr	recptr = log_newpage_buffer(buffer, true);

		PageSetLSN(page, recptr);
	}
	END_CRIT_SECTION();

	UnlockReleaseBuffer(buffer);
}

/*
 * PgColumnarDebugSetMetapageVersion
 *		Test-only: overwrite the metapage's stored physical format version. Reads
 *		go through PgColumnarReadMetapage, which rejects a version it does not
 *		understand; this lets a test plant a bad version and confirm that guard
 *		fires cleanly. Reachable only via the SQL binding the format suite
 *		creates, never from the shipped catalog.
 */
void
PgColumnarDebugSetMetapageVersion(Relation rel, uint32 versionMajor, uint32 versionMinor)
{
	Buffer		buffer;
	Page		page;
	PgColumnarMetapage *meta;

	buffer = ReadBuffer(rel, COLUMNAR_METAPAGE_BLOCKNO);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	page = BufferGetPage(buffer);
	meta = PgColumnarMetapagePointer(page);

	meta->versionMajor = versionMajor;
	meta->versionMinor = versionMinor;

	START_CRIT_SECTION();
	MarkBufferDirty(buffer);
	if (RelationNeedsWAL(rel))
	{
		XLogRecPtr	recptr = log_newpage_buffer(buffer, true);

		PageSetLSN(page, recptr);
	}
	END_CRIT_SECTION();

	UnlockReleaseBuffer(buffer);
}

/*
 * PgColumnarSetReservedOffset
 *		Lower the metapage highwater to newOffset (physical end-truncation). The
 *		caller has computed newOffset as the end of all live data and holds an
 *		exclusive lock on the relation, so no reservation can race. Future
 *		reservations then reuse the reclaimed low space instead of appending past
 *		the (now truncated) EOF. It is an error to raise the highwater here.
 */
void
PgColumnarSetReservedOffset(Relation rel, uint64 newOffset)
{
	Buffer		buffer;
	Page		page;
	PgColumnarMetapage *meta;

	buffer = ReadBuffer(rel, COLUMNAR_METAPAGE_BLOCKNO);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	page = BufferGetPage(buffer);
	meta = PgColumnarMetapagePointer(page);

	Assert(newOffset <= meta->reservedOffset);
	meta->reservedOffset = newOffset;

	START_CRIT_SECTION();
	MarkBufferDirty(buffer);
	if (RelationNeedsWAL(rel))
	{
		XLogRecPtr	recptr = log_newpage_buffer(buffer, true);

		PageSetLSN(page, recptr);
	}
	END_CRIT_SECTION();

	UnlockReleaseBuffer(buffer);
}

/*
 * PgColumnarTruncateMainFork
 *		Physically truncate the relation's MAIN fork to newnblocks, returning the
 *		trailing blocks to the OS (physical end-truncation). Scoped to the main
 *		fork only: the visibility-map fork is indexed by row-number-derived blocks,
 *		independent of data blocks, so it must NOT be truncated here. WAL-logs an
 *		xl_smgr_truncate for the main fork (flag SMGR_TRUNCATE_HEAP) and flushes it
 *		before the physical op so recovery and standbys truncate identically;
 *		smgrtruncate drops the removed blocks' buffers itself. The caller must hold
 *		AccessExclusiveLock so no backend holds or dirties a buffer in the removed
 *		range.
 */
void
PgColumnarTruncateMainFork(Relation rel, BlockNumber newnblocks)
{
	SMgrRelation srel = RelationGetSmgr(rel);
	ForkNumber	fork = MAIN_FORKNUM;
	BlockNumber oldnblocks = smgrnblocks(srel, MAIN_FORKNUM);
	bool		needs_wal = RelationNeedsWAL(rel);

	if (newnblocks >= oldnblocks)
		return;

	/* pending-sync bookkeeping for wal_level=minimal, as RelationTruncate does */
	RelationPreTruncate(rel);

	/*
	 * Mirror RelationTruncate's crash-safety envelope: hold off checkpoint
	 * completion across the WAL record and the physical truncate, inside a
	 * critical section, so a checkpoint cannot complete in the window (which,
	 * combined with a crash, could otherwise leave block state that breaks
	 * replay). The truncation is WAL-flushed before it is performed so recovery
	 * and standbys truncate identically.
	 */
	if (needs_wal)
	{
		Assert((MyProc->delayChkptFlags & DELAY_CHKPT_COMPLETE) == 0);
		MyProc->delayChkptFlags |= DELAY_CHKPT_COMPLETE;
	}

	START_CRIT_SECTION();

	if (needs_wal)
	{
		xl_smgr_truncate xlrec;
		XLogRecPtr	lsn;

		xlrec.blkno = newnblocks;
		COLUMNAR_XLREC_SET_LOCATOR(xlrec, srel);
		xlrec.flags = SMGR_TRUNCATE_HEAP;	/* main fork only; VM fork untouched */

		XLogBeginInsert();
		XLogRegisterData((char *) &xlrec, sizeof(xlrec));
		lsn = XLogInsert(RM_SMGR_ID, XLOG_SMGR_TRUNCATE | XLR_SPECIAL_REL_UPDATE);
		XLogFlush(lsn);
	}

	COLUMNAR_SMGRTRUNCATE(srel, &fork, 1, &oldnblocks, &newnblocks);

	if (needs_wal)
		MyProc->delayChkptFlags &= ~DELAY_CHKPT_COMPLETE;

	END_CRIT_SECTION();
}

/*
 * PgColumnarLogReuseConflict
 *		WAL-log a snapshot-conflict horizon before a freed byte range of rel is
 *		written again (#2440): before a rewrite reuses it, and before end
 *		truncation drops it so that the next append lands there. freedXid is the
 *		transaction that freed the range, the newest one when there are several.
 *
 *		Reuse waits only for the PRIMARY's horizon. A standby snapshot whose xmin
 *		is at or before freedXid still sees the retired group's catalog row and
 *		would read whatever bytes now occupy its range: other rows, or a decode
 *		error. Recovery cancels such snapshots only on a record that carries a
 *		horizon, as heap's prune records do, and this extension has no resource
 *		manager of its own. So it borrows core's XLOG_BTREE_REUSE_PAGE, whose
 *		redo is, in every supported major, only
 *
 *			if (InHotStandby)
 *				ResolveRecoveryConflictWithSnapshotFullXid(horizon, ..., locator);
 *
 *		It touches no page and registers no block, so nothing that walks block
 *		references sees it, logical decoding skips it, and a standby replays it
 *		with core's redo whether or not it has this module loaded. Redo uses only
 *		the locator's database; block is informational (pg_waldump).
 *
 *		The horizon is freedXid itself: a snapshot with xmin == freedXid still
 *		sees the freeing transaction as running, so it must be cancelled too, and
 *		ResolveRecoveryConflictWithSnapshot cancels every xmin at or before it.
 *		free_space stores it as a full xid (#2445), as btree's safexid is, so it
 *		goes into the record as it is and nothing is widened. 0, 1 and 2 are
 *		frozen ranges, which no snapshot can still see: nothing is logged.
 */
void
PgColumnarLogReuseConflict(Relation rel, FullTransactionId freedXid, BlockNumber block)
{
	xl_btree_reuse_page xlrec;

	if (FullTransactionIdPrecedes(freedXid, FirstNormalFullTransactionId) ||
		!XLogStandbyInfoActive() || !RelationNeedsWAL(rel))
		return;

	memset(&xlrec, 0, sizeof(xlrec));
#if PG_VERSION_NUM >= 160000
	xlrec.locator = COLUMNAR_SMGR_LOCATOR(RelationGetSmgr(rel));
	xlrec.block = block;
	xlrec.snapshotConflictHorizon = freedXid;
	xlrec.isCatalogRel = false;
#else
	xlrec.node = COLUMNAR_SMGR_LOCATOR(RelationGetSmgr(rel));
	xlrec.block = block;
	xlrec.latestRemovedFullXid = freedXid;
#endif

	XLogBeginInsert();
	XLogRegisterData((char *) &xlrec, SizeOfBtreeReusePage);
	XLogInsert(RM_BTREE_ID, XLOG_BTREE_REUSE_PAGE);
}

/*
 * PgColumnarWriteLogicalData
 *		Write a contiguous logical byte range starting at a page-aligned
 *		logical offset, splitting it across the physical pages it maps to
 *		(spec 2.1). Blocks past the current end of the relation are extended;
 *		blocks below it are reused freed ranges (Phase F reclaim) and written in
 *		place. Reuse is only ever handed out for ranges no snapshot on the primary
 *		can still read (oldest-xmin gated), and the caller has already WAL-logged
 *		the range's conflict horizon for standby snapshots (PgColumnarLogReuseConflict),
 *		so overwriting the old contents is safe.
 *
 *		The target block may be strictly BEYOND the current EOF (a gap) when the
 *		metapage highwater is ahead of the physical file -- this is the state left
 *		by an aborted or crash-interrupted end-truncation (the file was shortened
 *		but the highwater was not, or the shortening's catalog changes rolled back).
 *		Such a gap is filled with empty pages up to the target block, so the state
 *		self-heals: the next write simply re-extends the fork. The caller holds the
 *		relation extension lock, so the P_NEW extensions here are serialized.
 */
void
PgColumnarWriteLogicalData(Relation rel, uint64 logicalOffset,
						 char *data, uint64 length)
{
	uint64		L = logicalOffset;
	uint64		remaining = length;
	char	   *src = data;
	BlockNumber nblocks = RelationGetNumberOfBlocksInFork(rel, MAIN_FORKNUM);

	Assert(logicalOffset % COLUMNAR_BYTES_PER_PAGE == 0);

	while (remaining > 0)
	{
		BlockNumber blockno = (BlockNumber) (L / COLUMNAR_BYTES_PER_PAGE);
		uint32		pageOffset = (uint32) (L % COLUMNAR_BYTES_PER_PAGE);
		uint32		n = (uint32) Min(COLUMNAR_BYTES_PER_PAGE - pageOffset,
									 remaining);
		Buffer		buffer;
		Page		page;
		PageHeader	phdr;

		if (blockno < nblocks)
		{
			/* reused freed range: overwrite the existing block in place */
			buffer = ReadBufferExtended(rel, MAIN_FORKNUM, blockno,
										RBM_NORMAL, NULL);
		}
		else
		{
			/*
			 * Fill any gap between the current EOF and the target block with
			 * empty, WAL-logged pages so a standby extends identically, then the
			 * final P_NEW lands exactly on the target block. In the common append
			 * case (blockno == nblocks) the gap loop does nothing.
			 */
			while (nblocks < blockno)
			{
				Buffer		gap = ReadBufferExtended(rel, MAIN_FORKNUM, P_NEW,
													 RBM_NORMAL, NULL);
				Page		gpage;

				LockBuffer(gap, BUFFER_LOCK_EXCLUSIVE);
				gpage = BufferGetPage(gap);
				PageInit(gpage, BLCKSZ, 0);
				START_CRIT_SECTION();
				MarkBufferDirty(gap);
				if (RelationNeedsWAL(rel))
					PageSetLSN(gpage, log_newpage_buffer(gap, true));
				END_CRIT_SECTION();
				UnlockReleaseBuffer(gap);
				nblocks++;
			}

			/* append: extend the relation by one block onto the target */
			buffer = ReadBufferExtended(rel, MAIN_FORKNUM, P_NEW,
										RBM_NORMAL, NULL);
			if (BufferGetBlockNumber(buffer) != blockno)
				elog(ERROR,
					 "columnar: unexpected block %u while writing stripe at "
					 "logical offset " UINT64_FORMAT " (expected %u)",
					 BufferGetBlockNumber(buffer), logicalOffset, blockno);
			nblocks = blockno + 1;
		}

		LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
		page = BufferGetPage(buffer);
		PageInit(page, BLCKSZ, 0);
		memcpy((char *) page + SizeOfPageHeaderData + pageOffset, src, n);

		phdr = (PageHeader) page;
		phdr->pd_lower = SizeOfPageHeaderData + pageOffset + n;

		START_CRIT_SECTION();
		MarkBufferDirty(buffer);
		if (RelationNeedsWAL(rel))
		{
			XLogRecPtr	recptr = log_newpage_buffer(buffer, true);

			PageSetLSN(page, recptr);
		}
		END_CRIT_SECTION();

		UnlockReleaseBuffer(buffer);

		src += n;
		L += n;
		remaining -= n;
	}
}

/*
 * PgColumnarReadLogicalData
 *		Read a contiguous logical byte range into dest by walking the pages
 *		it maps to (spec 2.1).
 */
void
PgColumnarReadLogicalData(Relation rel, uint64 logicalOffset,
						char *dest, uint64 length)
{
	uint64		L = logicalOffset;
	uint64		remaining = length;
	char	   *dst = dest;

	if (remaining == 0)
		return;

#if PG_VERSION_NUM >= 170000
	if (pgcolumnar_enable_read_stream)
	{
		/*
		 * The blocks map to a contiguous ascending range, so a read stream can
		 * prefetch them (and use asynchronous I/O on PostgreSQL 18+).
		 * read_stream_next_buffer returns the pinned buffers in request order,
		 * so the same L/pageOffset walk drives the copy; the buffers are share-
		 * locked here just as the synchronous path does.
		 */
		PgColumnarBlockRange range;
		ReadStream *stream;

		range.next = (BlockNumber) (L / COLUMNAR_BYTES_PER_PAGE);
		range.last = (BlockNumber) ((L + remaining - 1) / COLUMNAR_BYTES_PER_PAGE);

		stream = read_stream_begin_relation(READ_STREAM_SEQUENTIAL, NULL, rel,
											MAIN_FORKNUM,
											pgcolumnar_read_stream_next, &range, 0);

		while (remaining > 0)
		{
			uint32		pageOffset = (uint32) (L % COLUMNAR_BYTES_PER_PAGE);
			uint32		n = (uint32) Min(COLUMNAR_BYTES_PER_PAGE - pageOffset,
										 remaining);
			Buffer		buffer = read_stream_next_buffer(stream, NULL);
			Page		page;

			/*
			 * The stream must yield exactly one buffer per block in the range.
			 * Guard at run time (not just Assert) so a corrupt offset that
			 * miscomputes the range ends the stream early with a clean error
			 * instead of LockBuffer(InvalidBuffer) dereferencing out of bounds.
			 */
			if (!BufferIsValid(buffer))
			{
				read_stream_end(stream);
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("columnar: read stream ended before the requested range")));
			}
			Assert(BufferGetBlockNumber(buffer) ==
				   (BlockNumber) (L / COLUMNAR_BYTES_PER_PAGE));
			LockBuffer(buffer, BUFFER_LOCK_SHARE);
			page = BufferGetPage(buffer);
			memcpy(dst, (char *) page + SizeOfPageHeaderData + pageOffset, n);
			UnlockReleaseBuffer(buffer);

			dst += n;
			L += n;
			remaining -= n;
		}
		read_stream_end(stream);
		return;
	}
#endif

	while (remaining > 0)
	{
		BlockNumber blockno = (BlockNumber) (L / COLUMNAR_BYTES_PER_PAGE);
		uint32		pageOffset = (uint32) (L % COLUMNAR_BYTES_PER_PAGE);
		uint32		n = (uint32) Min(COLUMNAR_BYTES_PER_PAGE - pageOffset,
									 remaining);
		Buffer		buffer;
		Page		page;

		buffer = ReadBuffer(rel, blockno);
		LockBuffer(buffer, BUFFER_LOCK_SHARE);
		page = BufferGetPage(buffer);
		memcpy(dst, (char *) page + SizeOfPageHeaderData + pageOffset, n);
		UnlockReleaseBuffer(buffer);

		dst += n;
		L += n;
		remaining -= n;
	}
}

/*
 * PgColumnarResetMetapage
 *		The table was emptied in place: its file starts again, and it keeps its
 *		storage id. Used by non-transactional truncate.
 *
 *		The row numbers and the group numbers go on (#2714). An UPDATE reads its old
 *		row again under SnapshotAny, which also sees the catalog rows from before the
 *		truncate. A number that was given out twice would be in two row groups there,
 *		and the UPDATE could read the dead one. At a commit that empties an ON COMMIT
 *		DELETE ROWS table, those rows stay in sight while any session has an older
 *		snapshot.
 *
 *		Past half of the row numbers they start again at 1, or a session that fills
 *		and empties such a table for long enough would run out of them. So the caches
 *		that forget a storage emptied in place still have to. And the fault of #2714
 *		can still occur there, if dead rows with low numbers are still in sight.
 */
void
PgColumnarResetMetapage(Relation rel)
{
	Buffer		buffer;
	Page		page;
	PgColumnarMetapage *meta;

	buffer = ReadBuffer(rel, COLUMNAR_METAPAGE_BLOCKNO);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	page = BufferGetPage(buffer);
	meta = PgColumnarMetapagePointer(page);

	if (meta->reservedRowNumber > COLUMNAR_ROW_NUMBER_LIMIT / 2)
	{
		meta->reservedStripeId = 1;
		meta->reservedRowNumber = COLUMNAR_FIRST_ROW_NUMBER;
	}
	meta->reservedOffset = COLUMNAR_FIRST_LOGICAL_OFFSET;

	START_CRIT_SECTION();
	MarkBufferDirty(buffer);
	if (RelationNeedsWAL(rel))
	{
		XLogRecPtr	recptr = log_newpage_buffer(buffer, true);

		PageSetLSN(page, recptr);
	}
	END_CRIT_SECTION();

	UnlockReleaseBuffer(buffer);
}

/*
 * Row-number <-> item-pointer mapping (spec 6). Row number 0 is invalid.
 *
 * There is deliberately no check against COLUMNAR_ROW_NUMBER_LIMIT here
 * (#2073). The writer refuses to reserve a row number at or past the limit,
 * and pgcolumnar.row_tid refuses one from SQL. A table written before that fix
 * may still hold such rows, and every scan maps them through here; an Assert
 * would abort the backend on a build with assertions, and an error would make
 * the table unreadable. The block number wraps instead, as it always did, so
 * such a table stays readable until pgcolumnar.vacuum renumbers it.
 */
void
PgColumnarRowNumberToItemPointer(uint64 rowNumber, ItemPointer tid)
{
	BlockNumber blockno;
	OffsetNumber offset;

	Assert(rowNumber > 0);
	blockno = (BlockNumber) (rowNumber / COLUMNAR_VALID_ITEMPOINTER_OFFSETS);
	offset = (OffsetNumber) ((rowNumber % COLUMNAR_VALID_ITEMPOINTER_OFFSETS) +
							 FirstOffsetNumber);
	ItemPointerSet(tid, blockno, offset);
}

/*
 * pgcolumnar.row_tid(row_number bigint) -> tid
 *		The item pointer the access method gives a row number, for SQL that
 *		needs a row group's TID range (refresh_rollup, #1294). The mapping lives
 *		here once: restated in SQL as 291 rows a block it held only at the
 *		default block size (#1319 review).
 */
PG_FUNCTION_INFO_V1(pgcolumnar_row_tid);
Datum
pgcolumnar_row_tid(PG_FUNCTION_ARGS)
{
	int64		rowNumber = PG_GETARG_INT64(0);
	ItemPointer tid;

	if (rowNumber < 1)
		ereport(ERROR,
				(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
				 errmsg("row number " INT64_FORMAT " is out of range", rowNumber),
				 errdetail("Row numbers start at 1.")));
	if ((uint64) rowNumber >= COLUMNAR_ROW_NUMBER_LIMIT)
		ereport(ERROR,
				(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
				 errmsg("row number " INT64_FORMAT " is out of range", rowNumber),
				 errdetail("The largest row number an item pointer can address is "
						   UINT64_FORMAT ".", COLUMNAR_ROW_NUMBER_LIMIT - 1)));
	tid = (ItemPointer) palloc(sizeof(ItemPointerData));
	PgColumnarRowNumberToItemPointer((uint64) rowNumber, tid);
	PG_RETURN_POINTER(tid);		/* PG_RETURN_ITEMPOINTER is 16+; tid is by reference */
}

uint64
PgColumnarItemPointerToRowNumber(ItemPointer tid)
{
	BlockNumber blockno = ItemPointerGetBlockNumber(tid);
	OffsetNumber offset = ItemPointerGetOffsetNumber(tid);

	return (uint64) blockno * COLUMNAR_VALID_ITEMPOINTER_OFFSETS +
		(offset - FirstOffsetNumber);
}

/*
 * pgcolumnar.reserve_row_numbers_test(rel regclass, next bigint) -> bigint
 *		TEST HOOK (#2180), superuser only. Move the table's next row number
 *		forward to "next", under the metapage lock and with the WAL a
 *		reservation writes, and return it. The #2073 tests use it to start a
 *		few rows from the end of the row-number space: since #2180 a short
 *		transaction gives back its unused row numbers, so wasting them no longer
 *		reaches the end. Never backward, since a number below the mark may
 *		already be an item pointer; never past COLUMNAR_ROW_NUMBER_LIMIT.
 */
PG_FUNCTION_INFO_V1(pgcolumnar_reserve_row_numbers_test);
Datum
pgcolumnar_reserve_row_numbers_test(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	int64		next = PG_GETARG_INT64(1);
	Relation	rel;
	Buffer		buffer;
	Page		page;
	PgColumnarMetapage *meta;
	uint64		current;
	XLogRecPtr	recptr = InvalidXLogRecPtr;

	if (!superuser())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("pgcolumnar.reserve_row_numbers_test is a test hook and requires superuser")));
	if (!PgColumnarIsColumnarRelation(relid))
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table",
						get_rel_name(relid))));
	if (next < 1 || (uint64) next > COLUMNAR_ROW_NUMBER_LIMIT)
		ereport(ERROR,
				(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
				 errmsg("next row number " INT64_FORMAT " is out of range", next),
				 errdetail("It must be between 1 and " UINT64_FORMAT ".",
						   COLUMNAR_ROW_NUMBER_LIMIT)));

	rel = table_open(relid, ShareUpdateExclusiveLock);
	buffer = ReadBuffer(rel, COLUMNAR_METAPAGE_BLOCKNO);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	page = BufferGetPage(buffer);
	meta = PgColumnarMetapagePointer(page);
	current = meta->reservedRowNumber;

	if ((uint64) next < current)
	{
		UnlockReleaseBuffer(buffer);
		table_close(rel, ShareUpdateExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("next row number " INT64_FORMAT " is below the table's next row number " UINT64_FORMAT,
						next, current),
				 errdetail("The test hook moves the next row number forward only: a number below it may already be an item pointer.")));
	}

	meta->reservedRowNumber = (uint64) next;

	START_CRIT_SECTION();
	MarkBufferDirty(buffer);
	if (RelationNeedsWAL(rel))
	{
		recptr = log_newpage_buffer(buffer, true);
		PageSetLSN(page, recptr);
	}
	END_CRIT_SECTION();

	UnlockReleaseBuffer(buffer);

	/*
	 * The calling transaction usually has no xid, so its commit flushes no WAL,
	 * and a crash right after would lose the move (OffgridwithJD, review of
	 * #2299). Flush it here, so a crash test can rely on it.
	 */
	if (recptr != InvalidXLogRecPtr)
		XLogFlush(recptr);
	table_close(rel, ShareUpdateExclusiveLock);
	PG_RETURN_INT64(next);
}
