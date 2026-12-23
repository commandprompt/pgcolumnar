/*-------------------------------------------------------------------------
 *
 * columnar_row_lock.c
 *		Serialize concurrent writers of the SAME columnar row (issue #5, the
 *		UPDATE facet).
 *
 * A columnar UPDATE is delete-old plus insert-new, and a DELETE marks a bit in
 * the delete vector. Neither takes a lock on the row identity, and
 * pgcolumnar_tuple_lock does not implement row locking, so core never runs
 * EvalPlanQual. Two transactions updating the same row therefore each keep their
 * own new version: the old row is deleted once and both new rows survive, so the
 * row is duplicated and one update is lost. A heap serializes this transparently.
 *
 * The serialization happens at delete-vector FLUSH time, not per row in the
 * table-AM callbacks, so the row-identity locks can be acquired in a single
 * sorted batch. Sorting orders one flush only, though, and a transaction
 * flushes more than once, so a flush takes no bucket it would have to wait for
 * (#2184); the chunk-group locks, taken first, do the waiting.
 *
 * The flow, gated by pgcolumnar.enable_row_update_lock:
 *   1. PgColumnarRowWriteConflict, called by pgcolumnar_tuple_update and
 *      pgcolumnar_tuple_delete BEFORE marking the old row deleted, reports a
 *      same-command self-modify (the row is already in this command's own buffer)
 *      as TM_SelfModified, so a self-join UPDATE ... FROM resolves as it does for
 *      a heap. This runs even with the GUC off; it is a deterministic correctness
 *      fix independent of concurrency.
 *   2. PgColumnarSerializeFlushRows, called from delete_vector_flush_buffer before
 *      the delete-vector upsert and after the flush has taken the chunk-group lock
 *      of every group it marks, sorts the flushed rows by lock key, takes each
 *      one's transaction-scoped advisory lock if it is free (held to commit), then
 *      re-reads the LATEST committed state (GetLatestSnapshot, not the caller
 *      snapshot, which PgColumnarCatalogSnapshot only copies) and raises a
 *      retryable serialization_failure if any of these rows was committed-deleted
 *      by a concurrent transaction. The chunk-group locks wait out the competitor;
 *      the committed re-read decides whether a conflict actually happened. The
 *      flush never waits on a row-identity lock: a transaction flushes more than
 *      once, and two that share buckets deadlocked on them (#2184).
 *
 * THE BOUND (#2371). The buckets are keyed by storage, so a bound per storage let
 * one statement over many partitions hold row_lock_buckets locks in each, and
 * fill the shared lock table: 14 partitions at default settings. A transaction
 * now takes at most row_lock_buckets buckets in all. Past that, its first write
 * in any further storage takes that storage's lock (class 112) in ShareLock, held
 * to commit, and it takes no new bucket there. A bucket matters only as what a
 * same-row probe (PgColumnarSerializeRowNow) waits on, and every probe also waits
 * on the storage lock, so the storage lock covers each row the transaction writes
 * there. See row_lock_past_bound and PgColumnarSerializeRowNow.
 *
 * The price (#2376): a probe waits on that storage lock even for rows the holder
 * never wrote, until the holder commits. If the holder also waits for the probe's
 * transaction, on a bucket it holds, the two deadlock, and one gets 40P01, which
 * is retryable. The holder no longer waits for every open writer of the storage
 * at a unique index, as it did until #2390, so that deadlock is gone. With the
 * bound per storage the probe did not wait.
 * row_lock_table.sh pins this (I8).
 *
 * A conflict is a row whose COMMITTED group still EXISTS and whose bit is set. In
 * the batch, a row whose group is gone (retired by a concurrent rewrite) is left to
 * the flush-time Phase F3b check in PgColumnarUpsertDeleteVector, which runs in the
 * same flush and raises its own "row group was compacted concurrently" error. The
 * per-row probe cannot leave it there: see PgColumnarSerializeRowNow (#2441).
 *
 * The loser gets one retryable serialization_failure at every isolation level,
 * matching a heap at REPEATABLE READ and what columnar already gave at
 * SERIALIZABLE. READ COMMITTED is stricter than a heap: the loser retries rather
 * than re-applying via EvalPlanQual. See docs/limitations.md.
 *
 * Written fresh for pgColumnar. It reuses no upstream source; it derives from the
 * issue #5 design analysis and the public PostgreSQL API. See PROVENANCE.md.
 *
 *-------------------------------------------------------------------------
 */
#include "columnar.h"
#include "columnar_row_mark.h"

#include "access/tableam.h"
#include "access/twophase.h"
#include "access/xact.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "storage/latch.h"
#include "storage/lock.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "storage/sinvaladt.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"

#include "columnar_delete_vector.h"
#include "columnar_row_mark.h"
#include "columnar_write_state.h"

/*
 * GUCs. enable_row_update_lock is USERSET so a session can turn the serialization
 * off. row_lock_buckets is POSTMASTER because the bucket count is part of the
 * advisory lock tag: two backends racing the same row must compute the same
 * bucket, which they only do when they agree on this value (as unique_lock_buckets).
 */
bool		pgcolumnar_enable_row_update_lock = true;
int			pgcolumnar_row_lock_buckets = 1024;
int			pgcolumnar_row_lock_hold_ms = 0;	/* dev/test: #2376 pause inside a probe */
int			pgcolumnar_row_lock_count_hold = PGCOLUMNAR_COUNT_HOLD_NONE;

/*
 * The class-104 buckets this backend's current top transaction was granted
 * (LOCKACQUIRE_OK, so a bucket already held is not counted again), and the
 * transaction they belong to. A new local transaction id starts the count at
 * zero, whichever way the last transaction ended, PREPARE included.
 *
 * A rolled-back subtransaction releases the buckets it took and leaves them
 * counted. That only moves the bound earlier, which is safe: past the bound
 * every write takes the storage lock again (LockAcquire, not a remembered flag),
 * so a storage lock the subtransaction took and released is taken back.
 */
static uint64 rowLockGranted = 0;
static LocalTransactionId rowLockLxid = InvalidLocalTransactionId;

#if PG_VERSION_NUM >= 170000
#define PGC_MY_LXID (MyProc->vxid.lxid)
#else
#define PGC_MY_LXID (MyProc->lxid)
#endif

/*
 * row_lock_granted
 *		This transaction's count of granted buckets, reset at a new transaction.
 */
static uint64 *
row_lock_granted(void)
{
	if (rowLockLxid != PGC_MY_LXID)
	{
		rowLockLxid = PGC_MY_LXID;
		rowLockGranted = 0;
	}
	return &rowLockGranted;
}

/*
 * row_lock_past_bound
 *		Must the row whose bucket is *bucketTag be covered by the storage lock
 *		instead (#2371)? Yes when this transaction has taken all the buckets it
 *		may and does not hold that one already; then it takes storageId's storage
 *		lock, if it does not hold it yet, and the caller takes no new bucket. A
 *		bucket already held covers its row, so it needs no storage lock: a storage
 *		whose rows all hash to held buckets is not locked whole.
 *
 *		The ShareLock may wait, also inside a flush, which otherwise never waits on
 *		a row lock (#2184). It conflicts only with a probe's RowExclusiveLock, which
 *		a probe holds only between its acquire and its release and never while it
 *		waits for anything else, so this wait closes no cycle. A probe queued ahead
 *		of it is a soft edge, which the deadlock detector reorders.
 */
static bool
row_lock_past_bound(uint64 storageId, uint32 numBuckets, const LOCKTAG *bucketTag)
{
	LOCKTAG		tag;

	if (*row_lock_granted() < (uint64) numBuckets)
		return false;
#if PG_VERSION_NUM >= 170000
	if (LockHeldByMe(bucketTag, ExclusiveLock, false))
#else
	if (LockHeldByMe(bucketTag, ExclusiveLock))
#endif
		return false;

	SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, (uint32) storageId, 0,
						 PGCOLUMNAR_LOCKCLASS_ROW_STORAGE);
	(void) LockAcquire(&tag, ShareLock, false /* transaction lock */ ,
					   false /* wait */ );
	return true;
}

/*
 * row_lock_hold
 *		Wait pgcolumnar.row_lock_hold_ms, interruptibly, reporting wait event
 *		Extension, so a test can run another transaction in between and see
 *		that an order matters. It is called between step 1 and step 2 of
 *		PgColumnarSerializeRowNow, and after a non-key UPDATE's capture reads
 *		the row's holders (#2095 step 4 review, finding 4). Zero (the default)
 *		is a no-op.
 */
void
PgColumnarRowLockHold(void)
{
	long		remaining = (long) pgcolumnar_row_lock_hold_ms;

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
 * PgColumnarRowCountHold
 *		Dev/test (#2095 step 4d): pause for pgcolumnar.row_lock_hold_ms at the
 *		point pgcolumnar.row_lock_count_hold names, so a test can run a locker or
 *		a writer inside a window the holder count must close.
 */
void
PgColumnarRowCountHold(int point)
{
	if (pgcolumnar_row_lock_count_hold == point)
		PgColumnarRowLockHold();
}

/*
 * row_identity_lock_key
 *		Mix (storage id, row number) into a 64-bit advisory-lock key, with the
 *		same FNV-1a plus splitmix64 finalizer as delete_vector_chunk_lock_key and
 *		the unique-key hash. A collision only makes two unrelated rows serialize
 *		needlessly; the exact-row committed re-read is what decides a real conflict.
 */
static uint64
row_identity_lock_key(uint64 storageId, uint64 rowNumber)
{
	uint64		h = UINT64CONST(1469598103934665603);	/* FNV-1a offset basis */

	h = (h ^ storageId) * UINT64CONST(1099511628211);
	h = (h ^ rowNumber) * UINT64CONST(1099511628211);

	h ^= h >> 33;
	h *= UINT64CONST(0xff51afd7ed558ccd);
	h ^= h >> 33;
	h *= UINT64CONST(0xc4ceb9fe1a85ec53);
	h ^= h >> 33;

	return h;
}

/*
 * PgColumnarRowWriteConflict
 *		Self-modify guard for pgcolumnar_tuple_update and pgcolumnar_tuple_delete,
 *		run before the write marks the old row deleted. Returns true when the write
 *		must not proceed; then *result is TM_SelfModified and tmfd is filled.
 *		Returns false when the write may proceed. The row-identity locking and the
 *		committed-conflict check happen later, in PgColumnarSerializeFlushRows at
 *		flush time, so they can be taken in one sorted batch.
 */
bool
PgColumnarRowWriteConflict(Relation rel, ItemPointer otid, CommandId cid,
						   bool wait, TM_FailureData *tmfd, TM_Result *result)
{
	uint64		rowNumber = PgColumnarItemPointerToRowNumber(otid);

	(void) wait;

	/*
	 * Same command modifying the same row twice (a self-join UPDATE ... FROM): the
	 * old row is already marked deleted in this command's own buffer. Report it as
	 * self-modified so core resolves it as it does for a heap, rather than writing
	 * a second new version. cmax == the current command id makes core treat it as
	 * already handled by this command. This runs even when the row-lock GUC is off.
	 */
	if (PgColumnarDeleteVectorBufferedDeleted(rel, rowNumber, NULL))
	{
		ItemPointerCopy(otid, &tmfd->ctid);
		tmfd->xmax = GetCurrentTransactionId();
		tmfd->cmax = cid;
		*result = TM_SelfModified;
		return true;
	}

	return false;
}

/*
 * one { lock bucket, row number } pair. Sorted by BUCKET, which is the actual
 * lock resource (SET_LOCKTAG_ADVISORY takes the bucket, not the raw key). Sorting
 * by the raw key would not order the buckets consistently, because bucket =
 * key % numBuckets and modulo is not order-preserving, so two transactions could
 * take the same two buckets in opposite order and deadlock. Ordering by the bucket
 * makes every transaction acquire shared buckets ascending, so no cycle forms.
 */
typedef struct RowLockEntry
{
	uint32		bucket;
	uint64		rowNumber;
} RowLockEntry;

static int
rowlockentry_cmp(const void *a, const void *b)
{
	const RowLockEntry *ra = (const RowLockEntry *) a;
	const RowLockEntry *rb = (const RowLockEntry *) b;

	if (ra->bucket < rb->bucket)
		return -1;
	if (ra->bucket > rb->bucket)
		return 1;
	if (ra->rowNumber < rb->rowNumber)
		return -1;
	if (ra->rowNumber > rb->rowNumber)
		return 1;
	return 0;
}

/* a committed row group plus its merged delete mask, for the batch conflict check */
typedef struct CommittedGroup
{
	uint64		firstRowNumber;
	uint64		rowCount;
	char	   *mask;
	uint32		maskLen;
} CommittedGroup;

/*
 * committed_deleted_in
 *		Is rowNumber deleted in the committed groups array (sorted by
 *		firstRowNumber)? True only when a covering group EXISTS and the bit is set;
 *		a missing group is not a conflict (left to Phase F3b / read-your-writes).
 */
static bool
committed_deleted_in(CommittedGroup *groups, int ngroups, uint64 rowNumber)
{
	int			lo = 0;
	int			hi = ngroups - 1;

	while (lo <= hi)
	{
		int			mid = (lo + hi) / 2;
		CommittedGroup *g = &groups[mid];

		if (rowNumber < g->firstRowNumber)
			hi = mid - 1;
		else if (rowNumber >= g->firstRowNumber + g->rowCount)
			lo = mid + 1;
		else
		{
			uint64		bit = rowNumber - g->firstRowNumber;

			return (g->mask != NULL && (bit >> 3) < g->maskLen &&
					(g->mask[bit >> 3] & (1 << (bit & 7))) != 0);
		}
	}
	return false;				/* no committed group covers it: not our conflict */
}

static int
committedgroup_cmp(const void *a, const void *b)
{
	const CommittedGroup *ga = (const CommittedGroup *) a;
	const CommittedGroup *gb = (const CommittedGroup *) b;

	if (ga->firstRowNumber < gb->firstRowNumber)
		return -1;
	if (ga->firstRowNumber > gb->firstRowNumber)
		return 1;
	return 0;
}

/*
 * PgColumnarSerializeFlushRows
 *		Serialize the rows about to be flushed as deleted (the delete half of every
 *		UPDATE and every DELETE in this flush) against concurrent writers of the
 *		same rows. Take each row's transaction-scoped advisory lock, in sorted
 *		bucket order, where it is free, then raise a retryable
 *		serialization_failure if any of these rows was committed-deleted by
 *		another transaction. Called from delete_vector_flush_buffer before the
 *		delete-vector upsert and after it has taken the chunk-group lock of every
 *		group in the flush, which is what waits out a concurrent writer of these
 *		rows (#2184).
 */
void
PgColumnarSerializeFlushRows(uint64 storageId, const uint64 *rows, int nrows)
{
	MemoryContext tmp;
	MemoryContext old;
	RowLockEntry *ents;
	uint32		numBuckets;
	Snapshot	meta;
	List	   *rgList;
	CommittedGroup *groups;
	int			ngroups;
	int			i;
	ListCell   *lc;
	bool		conflict = false;

	if (!pgcolumnar_enable_row_update_lock || nrows <= 0)
		return;

	tmp = AllocSetContextCreate(CurrentMemoryContext,
								"columnar row serialize",
								ALLOCSET_SMALL_SIZES);
	old = MemoryContextSwitchTo(tmp);

	/*
	 * Compute each row's bucket (the actual lock resource) and sort by it, so the
	 * whole batch, and every other transaction's batch, acquires shared buckets in
	 * the same ascending order.
	 */
	numBuckets = (uint32) Max(1, pgcolumnar_row_lock_buckets);
	ents = (RowLockEntry *) palloc(sizeof(RowLockEntry) * nrows);
	for (i = 0; i < nrows; i++)
	{
		uint64		key = row_identity_lock_key(storageId, rows[i]);

		ents[i].bucket = (uint32) (key % numBuckets);
		ents[i].rowNumber = rows[i];
	}
	qsort(ents, nrows, sizeof(RowLockEntry), rowlockentry_cmp);

	/*
	 * Take each bucket only if it is free, and never wait for one (#2184). A
	 * transaction flushes more than once (a DELETE, then an UPDATE), and each
	 * flush's buckets are held to commit, so sorting orders one batch only. Two
	 * transactions whose rows do not overlap still share buckets, and waiting
	 * here let the second flush of each wait for a bucket the other's first
	 * flush held: deadlock_detected between writers of unrelated rows
	 * (concurrent_diff). Nothing needs this wait: the caller already holds the
	 * chunk-group lock of every row's group, so a writer of these rows has
	 * committed and the read below sees it. A bucket taken here is what an
	 * UPDATE's PgColumnarSerializeRowNow waits on.
	 */
	for (i = 0; i < nrows; i++)
	{
		LOCKTAG		tag;

		/* a repeated bucket is already held; LockAcquire makes it a no-op */
		SET_LOCKTAG_ADVISORY(tag, MyDatabaseId,
							 (uint32) storageId, ents[i].bucket,
							 PGCOLUMNAR_LOCKCLASS_ROW_IDENTITY);

		/*
		 * Past the bound (#2371), the storage lock covers the rest of this batch:
		 * a probe of any of these rows waits on it.
		 */
		if (row_lock_past_bound(storageId, numBuckets, &tag))
			break;

		if (LockAcquire(&tag, ExclusiveLock, false /* transaction lock */ ,
						true /* dontWait */ ) == LOCKACQUIRE_OK)
			(*row_lock_granted())++;
	}

	/*
	 * With the locks held, read the latest committed groups and delete masks once,
	 * then classify every flushed row against them. GetLatestSnapshot (pushed
	 * active, as PG18 asserts for a catalog scan) sees a delete a concurrent
	 * transaction committed after our own snapshot; our own not-yet-flushed deletes
	 * are in the buffer, not this committed view, so they are not self-conflicts.
	 */
	PushActiveSnapshot(GetLatestSnapshot());
	meta = PgColumnarCatalogSnapshot(GetActiveSnapshot());
	rgList = PgColumnarReadRowGroupList(storageId, meta);
	ngroups = list_length(rgList);
	groups = (CommittedGroup *) palloc0(sizeof(CommittedGroup) * Max(ngroups, 1));

	i = 0;
	foreach(lc, rgList)
	{
		NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);
		List	   *maskList = PgColumnarReadDeleteVectorList(storageId,
															  rg->groupNumber,
															  meta);
		uint32		want = (uint32) ((rg->rowCount + 7) / 8);
		ListCell   *mc;

		groups[i].firstRowNumber = rg->firstRowNumber;
		groups[i].rowCount = rg->rowCount;
		foreach(mc, maskList)
		{
			DeleteVectorMetadata *rm = (DeleteVectorMetadata *) lfirst(mc);
			uint32		b;

			if (rm->bitmap == NULL || rm->bitmapLen == 0)
				continue;
			if (groups[i].mask == NULL)
			{
				groups[i].mask = (char *) palloc0(want > 0 ? want : 1);
				groups[i].maskLen = want;
			}
			for (b = 0; b < rm->bitmapLen && b < want; b++)
				groups[i].mask[b] |= rm->bitmap[b];
		}
		i++;
	}
	if (ngroups > 1)
		qsort(groups, ngroups, sizeof(CommittedGroup), committedgroup_cmp);

	for (i = 0; i < nrows; i++)
	{
		if (committed_deleted_in(groups, ngroups, ents[i].rowNumber))
		{
			conflict = true;
			break;
		}
	}

	PopActiveSnapshot();
	MemoryContextSwitchTo(old);
	MemoryContextDelete(tmp);

	if (conflict)
		ereport(ERROR,
				(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
				 errmsg("columnar: could not serialize access due to concurrent update or delete of the same row"),
				 errhint("Retry the transaction.")));
}

/*
 * PgColumnarSerializeRowNow
 *		Serialize one row on its identity NOW, during the UPDATE, rather than at
 *		the flush (#1421). Take the row's bucket lock, waiting for a concurrent
 *		writer of the row to finish, then return false if that writer committed
 *		the row as deleted, for the caller to report the row's fate.
 *
 *		WHY NOT WAIT FOR THE FLUSH. An UPDATE of a table with a unique index takes
 *		the new version's unique-key lock before the flush. When a concurrent
 *		transaction updated the same row, its new version holds that key: the
 *		loser waited on it, and when the winner committed the executor's unique
 *		check raised unique_violation (23505), a duplicate the user never wrote,
 *		before the flush that raises 40001 was reached. docs/limitations.md
 *		promises 40001 and says the serialization "needs no unique index".
 *
 *		Called only for a relation with a unique index, so a table without one
 *		keeps the batched, sorted acquisition at flush. The flush still runs and
 *		re-takes this lock, which the lock manager makes a no-op. Taking locks in
 *		row order during the statement can deadlock two multi-row UPDATEs that
 *		reach shared rows in opposite orders (40P01, also retryable), as heap can.
 *
 *		THE BOUND (#2371). The probe runs in three steps, in this order:
 *		  1. take the row's bucket, waiting: a writer of the row inside its
 *		     bound holds it;
 *		  2. take the storage lock in RowExclusiveLock, waiting, and release it at
 *		     once: a writer past its bound holds it in ShareLock and may have
 *		     written the row without a bucket;
 *		  3. past this transaction's own bound, release the bucket taken in 1,
 *		     since its storage lock, taken first, now covers the row. A bucket
 *		     it held already is not past the bound and is kept.
 *		So once a probe returns, its transaction holds the row's bucket or the
 *		storage lock until it ends, and a later probe of the row waits in step 1
 *		or step 2. Two probes of one row at once are ordered by step 1. Step 2
 *		before step 1 would not do: a probe could pass step 2 before the other
 *		transaction went past its bound, then take the bucket after that one
 *		released it in step 3, and wait for neither. pgcolumnar.row_lock_hold_ms
 *		pauses between steps 1 and 2 so a test can show it (#2376). In the right
 *		order, that other transaction instead waits on the bucket, and the probe
 *		then waits on its storage lock: a deadlock, and one of them gets 40P01.
 *
 *		ONE GROUP, NOT THE LIST. The batch reads every group's committed mask; per
 *		row that would be O(groups). The covering group comes through the fetch
 *		path's memo, and only its delete vector is read.
 *
 *		A GROUP THAT IS GONE (#2441). When no group covers the row in the latest
 *		state, a concurrent rewrite retired its group and committed: the row lives
 *		on at a new number, and that copy holds the old version's unique key. Left
 *		to the flush's Phase F3b check, the unique check of the new version met
 *		that copy first and raised 23505. So it is decided here, before the new
 *		version exists: false, and the caller's pgcolumnar_gone_write finds the
 *		moved row in row_forward (#2425 M), where F3b raised 40001.
 *		It is not a row this transaction wrote: both callers flush a buffered row
 *		first (pgcolumnar_flush_if_buffered), and the advanced curcid shows a
 *		group this transaction flushed, in this command or an earlier one.
 *
 *		NOT AN ERROR, A FATE (#2471 review, B1). Two READ COMMITTED writers of
 *		the row can both pass the precheck (#2425 E) before either publishes:
 *		the second then waits here, on the first's bucket. When the first
 *		commits, the row is deleted, or its group retired by a rewrite that ran
 *		while this writer waited. Heap's writer returns TM_Updated or TM_Deleted
 *		there and the executor follows the chain. So this returns false, and the
 *		caller reports the row's fate (pgcolumnar_gone_write), which is also
 *		40001 at REPEATABLE READ and above, from the executor. Before returning
 *		false it gives back a bucket this call took: it writes nothing that the
 *		bucket would have to cover. True: write the row; *taken says whether
 *		this call took the bucket and still holds it, for a caller that gives
 *		the write up later (PgColumnarSerializeRowGiveBack).
 */
bool
PgColumnarSerializeRowNow(Relation rel, uint64 rowNumber, bool *taken)
{
	uint64		storageId;
	uint32		numBuckets;
	LOCKTAG		tag;
	LOCKTAG		storageTag;
	bool		pastBound;
	Snapshot	meta;
	NativeRowGroupMetadata *rg;
	bool		deleted = false;
	bool		retired;
	MemoryContext tmp;
	MemoryContext old;
	bool		fresh = false;

	*taken = false;
	if (!pgcolumnar_enable_row_update_lock)
		return true;

	storageId = PgColumnarStorageId(rel);
	numBuckets = (uint32) Max(1, pgcolumnar_row_lock_buckets);
	SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, (uint32) storageId,
						 (uint32) (row_identity_lock_key(storageId, rowNumber) % numBuckets),
						 PGCOLUMNAR_LOCKCLASS_ROW_IDENTITY);
	/*
	 * Counted even past the bound, where step 3 releases it again: the count
	 * only says whether this transaction has reached the bound, and past it it
	 * already has, so one more changes nothing. A condition that skipped it
	 * here would be dead code no test could tell from its absence.
	 */
	pastBound = row_lock_past_bound(storageId, numBuckets, &tag);
	if (LockAcquire(&tag, ExclusiveLock, false /* transaction lock */ ,
					false /* wait */ ) == LOCKACQUIRE_OK)
	{
		(*row_lock_granted())++;
		fresh = true;
	}

	PgColumnarRowLockHold();

	SET_LOCKTAG_ADVISORY(storageTag, MyDatabaseId, (uint32) storageId, 0,
						 PGCOLUMNAR_LOCKCLASS_ROW_STORAGE);
	(void) LockAcquire(&storageTag, RowExclusiveLock, false /* transaction lock */ ,
					   false /* wait */ );
	LockRelease(&storageTag, RowExclusiveLock, false);

	if (pastBound)
	{
		LockRelease(&tag, ExclusiveLock, false);
		fresh = false;
	}

	/*
	 * With the lock held, the latest committed state: a delete committed after
	 * this statement's snapshot is visible here. This transaction's own deletes
	 * are in its buffer, not in this committed view, so they are not conflicts.
	 *
	 * The reads go in a context of their own, deleted before returning. This runs
	 * once per updated row, and in the caller's context each call would keep a copy
	 * of the group's delete bitmap until the statement ends: 402 MB for 25,000 rows
	 * of a 50,000-row group (OffgridwithJD, review of #1422).
	 */
	tmp = AllocSetContextCreate(CurrentMemoryContext,
								"pgcolumnar row serialization check",
								ALLOCSET_SMALL_SIZES);
	old = MemoryContextSwitchTo(tmp);
	PushActiveSnapshot(GetLatestSnapshot());
	meta = PgColumnarCatalogSnapshot(GetActiveSnapshot());
	rg = PgColumnarLookupRowGroup(storageId, meta, rowNumber);
	retired = (rg == NULL);
	if (rg != NULL)
	{
		List	   *maskList = PgColumnarReadDeleteVectorList(storageId,
															  rg->groupNumber, meta);
		uint64		bit = rowNumber - rg->firstRowNumber;
		ListCell   *mc;

		foreach(mc, maskList)
		{
			DeleteVectorMetadata *rm = (DeleteVectorMetadata *) lfirst(mc);

			if (rm->bitmap != NULL && (bit >> 3) < rm->bitmapLen &&
				(rm->bitmap[bit >> 3] & (1 << (bit & 7))) != 0)
			{
				deleted = true;
				break;
			}
		}
	}
	PopActiveSnapshot();
	MemoryContextSwitchTo(old);
	MemoryContextDelete(tmp);

	/* a committed change of the row, or a rewrite that moved it: its fate (B1) */
	if (retired || deleted)
	{
		if (fresh)
			PgColumnarSerializeRowGiveBack(rel, rowNumber);
		return false;
	}
	*taken = fresh;
	return true;
}

/*
 * PgColumnarSerializeRowGiveBack
 *		Give back the row's bucket that PgColumnarSerializeRowNow took, for a
 *		writer that then did not write the row (#2471 review, B1 and B3). It
 *		counted against the bound when it was granted, so it is uncounted too.
 */
void
PgColumnarSerializeRowGiveBack(Relation rel, uint64 rowNumber)
{
	uint64		storageId = PgColumnarStorageId(rel);
	uint32		numBuckets = (uint32) Max(1, pgcolumnar_row_lock_buckets);
	LOCKTAG		tag;

	SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, (uint32) storageId,
						 (uint32) (row_identity_lock_key(storageId, rowNumber) % numBuckets),
						 PGCOLUMNAR_LOCKCLASS_ROW_IDENTITY);
	if (LockRelease(&tag, ExclusiveLock, false))
		(*row_lock_granted())--;
}

/* ---------------------------------------------------------------------------
 * Row locks (#2095). design/ISSUE_2095_ROW_LOCKING.md, sections 2 and 3.
 * ---------------------------------------------------------------------------
 */

/*
 * row_tag_mode
 *		Heap's own mapping of the four row-lock modes to lock-manager modes
 *		(tupleLockExtraInfo in heapam.c). The lock manager's conflicts among
 *		these four are heap's 4x4 row-lock matrix.
 */
static LOCKMODE
row_tag_mode(LockTupleMode mode)
{
	switch (mode)
	{
		case LockTupleKeyShare:
			return AccessShareLock;
		case LockTupleShare:
			return RowShareLock;
		case LockTupleNoKeyExclusive:
			return ExclusiveLock;
		case LockTupleExclusive:
			return AccessExclusiveLock;
	}
	elog(ERROR, "columnar: unknown row-lock mode %d", (int) mode);
	return NoLock;				/* keep the compiler quiet */
}

/*
 * THE GATES (#2095 gate review). A storage has five gate locks, all class
 * PGCOLUMNAR_LOCKCLASS_ROW_GATE:
 *
 *	- the escalators' gate, field 3 = 0. Only a transaction past the budget
 *	  takes it, in row_tag_mode of its row-lock mode, to commit. Those four
 *	  modes are heap's 4x4 matrix, so two escalators meet exactly as heap's
 *	  row locks do.
 *	- one mode gate per row-lock mode m, field 3 = 1 + m. An escalator in mode
 *	  m holds mode gate m in ShareLock to commit. A passer, which is a locker
 *	  below the budget or a writer testing its row, takes RowExclusiveLock on
 *	  mode gate m' for each m' that conflicts with its mode, and releases it
 *	  at once. RowExclusiveLock conflicts with ShareLock but not with itself:
 *	  passers never meet each other, and a passer meets each escalator heap's
 *	  matrix says it conflicts with.
 *
 * One gate could not do both: a passer for FOR UPDATE must meet an escalated
 * FOR KEY SHARE, which holds AccessShareLock, and only AccessExclusiveLock
 * conflicts with that, and it conflicts with itself. So passers met each other,
 * and a NOWAIT or SKIP LOCKED passer read another's pass as a row lock.
 *
 * Two rules keep every wait visible to the deadlock detector:
 *
 *	- A passer never waits holding a mode gate. Refused at one, it releases the
 *	  ones it took and waits at that one holding none.
 *	- So a granted RowExclusiveLock on a mode gate is always a passer between
 *	  two of its own steps, which ends without waiting: an escalator holds only
 *	  ShareLock there. An escalator refused by granted holders only tries again
 *	  after a short sleep, and does not enter the gate's queue, where its
 *	  ShareLock would make the lock manager refuse every later NOWAIT or SKIP
 *	  LOCKED passer (lock.c tests the wait queue's mask too). An escalator
 *	  refused by the queue alone, with no conflicting holder, waits in the queue.
 */
#define ROW_GATE_ESCALATORS	0

static void
row_gate_tag(LOCKTAG *tag, uint64 storageId, int gate)
{
	SET_LOCKTAG_ADVISORY(*tag, MyDatabaseId, (uint32) storageId,
						 (uint32) gate, PGCOLUMNAR_LOCKCLASS_ROW_GATE);
}

/* the mode gate of row-lock mode m */
static void
row_mode_gate_tag(LOCKTAG *tag, uint64 storageId, LockTupleMode m)
{
	row_gate_tag(tag, storageId, 1 + (int) m);
}

/* do heap's row locks in modes a and b conflict? */
static bool
row_modes_conflict(LockTupleMode a, LockTupleMode b)
{
	if (a == LockTupleExclusive || b == LockTupleExclusive)
		return true;
	if (a == LockTupleKeyShare || b == LockTupleKeyShare)
		return false;
	/* both are Share or NoKeyExclusive: only Share with Share goes together */
	return !(a == LockTupleShare && b == LockTupleShare);
}

/*
 * row_pass_try
 *		A passer in mode: take RowExclusiveLock on each mode gate that
 *		conflicts with mode, in mode order, without waiting. Returns -1 when it
 *		holds them all. Refused, it releases the ones it took and returns the
 *		mode whose gate refused it.
 */
static int
row_pass_try(uint64 storageId, LockTupleMode mode)
{
	LOCKTAG		tag;
	int			m;
	int			k;

	for (m = LockTupleKeyShare; m <= LockTupleExclusive; m++)
	{
		if (!row_modes_conflict(mode, (LockTupleMode) m))
			continue;
		row_mode_gate_tag(&tag, storageId, (LockTupleMode) m);
		if (LockAcquire(&tag, RowExclusiveLock, false, true) == LOCKACQUIRE_NOT_AVAIL)
		{
			for (k = LockTupleKeyShare; k < m; k++)
			{
				if (!row_modes_conflict(mode, (LockTupleMode) k))
					continue;
				row_mode_gate_tag(&tag, storageId, (LockTupleMode) k);
				LockRelease(&tag, RowExclusiveLock, false);
			}
			return m;
		}
	}
	return -1;
}

/* release what row_pass_try took */
static void
row_pass_release(uint64 storageId, LockTupleMode mode)
{
	LOCKTAG		tag;
	int			m;

	for (m = LockTupleKeyShare; m <= LockTupleExclusive; m++)
	{
		if (!row_modes_conflict(mode, (LockTupleMode) m))
			continue;
		row_mode_gate_tag(&tag, storageId, (LockTupleMode) m);
		LockRelease(&tag, RowExclusiveLock, false);
	}
}

/* wait at mode m's gate holding no other gate, then let it go */
static void
row_pass_wait_one(uint64 storageId, int m)
{
	LOCKTAG		tag;

	row_mode_gate_tag(&tag, storageId, (LockTupleMode) m);
	(void) LockAcquire(&tag, RowExclusiveLock, false, false);
	LockRelease(&tag, RowExclusiveLock, false);
}

/*
 * row_esc_release
 *		Release whichever escalation gates this call newly acquired (#2474 review).
 */
static void
row_esc_release(uint64 storageId, LockTupleMode mode, uint8 fresh)
{
	LOCKTAG		tag;

	if ((fresh & PGCOLUMNAR_ROW_FRESH_MODE_GATE) != 0)
	{
		row_mode_gate_tag(&tag, storageId, mode);
		LockRelease(&tag, ShareLock, false);
	}
	if ((fresh & PGCOLUMNAR_ROW_FRESH_ESC_GATE) != 0)
	{
		row_gate_tag(&tag, storageId, ROW_GATE_ESCALATORS);
		LockRelease(&tag, row_tag_mode(mode), false);
	}
}

/*
 * row_esc_take
 *		Past the budget: hold the escalators' gate in row_tag_mode(mode) and
 *		mode's gate in ShareLock, to commit. Returns false when the caller may
 *		not wait and a conflicting holder is there, or the queue alone refuses.
 *		Records every gate acquisition taken by this call (OK or ALREADY_HELD)
 *		in *escFresh so a SKIP LOCKED caller that later skips the row (on the
 *		base row or while following an update chain) releases every count this
 *		call took, without touching counts held before this call (#2474 review).
 */
static bool
row_esc_take(uint64 storageId, LockTupleMode mode, bool mayWait, uint8 *escFresh)
{
	LOCKMODE	lockmode = row_tag_mode(mode);
	LOCKTAG		escTag;
	LOCKTAG		modeTag;
	LockAcquireResult r;

	*escFresh = 0;

	row_gate_tag(&escTag, storageId, ROW_GATE_ESCALATORS);
	r = LockAcquire(&escTag, lockmode, false, !mayWait);
	if (r == LOCKACQUIRE_NOT_AVAIL)
		return false;
	*escFresh |= PGCOLUMNAR_ROW_FRESH_ESC_GATE;

	row_mode_gate_tag(&modeTag, storageId, mode);
	for (;;)
	{
		int			n = 0;
		VirtualTransactionId *holders;

		r = LockAcquire(&modeTag, ShareLock, false, true);
		if (r != LOCKACQUIRE_NOT_AVAIL)
		{
			*escFresh |= PGCOLUMNAR_ROW_FRESH_MODE_GATE;
			return true;
		}
		holders = GetLockConflicts(&modeTag, ShareLock, &n);
		pfree(holders);
		if (n == 0)
		{
			/* refused by the queue alone: wait in it, where the detector sees */
			if (!mayWait)
			{
				row_esc_release(storageId, mode, *escFresh);
				*escFresh = 0;
				return false;
			}
			(void) LockAcquire(&modeTag, ShareLock, false, false);
			*escFresh |= PGCOLUMNAR_ROW_FRESH_MODE_GATE;
			return true;
		}
		/* passers between their steps: they end without waiting */
		CHECK_FOR_INTERRUPTS();
		pg_usleep(1000L);
	}
}

/*
 * PgColumnarRowLockHeldByMe
 *		Does this transaction hold a row lock on (rel's storage, rowNumber), in
 *		any mode? That is its tag, or the storage's escalators' gate, which a
 *		transaction past the budget holds to commit in place of its tags
 *		(section 6a).
 */
bool
PgColumnarRowLockHeldByMe(Relation rel, uint64 rowNumber)
{
	static const LockTupleMode modes[] = {LockTupleKeyShare, LockTupleShare,
	LockTupleNoKeyExclusive, LockTupleExclusive};
	uint64		storageId = PgColumnarStorageId(rel);
	LOCKTAG		rowTag;
	LOCKTAG		gate;
	int			i;

	SET_LOCKTAG_ADVISORY(rowTag, MyDatabaseId, (uint32) storageId,
						 (uint32) rowNumber, PGCOLUMNAR_LOCKCLASS_ROW_TAG);
	row_gate_tag(&gate, storageId, ROW_GATE_ESCALATORS);
	for (i = 0; i < lengthof(modes); i++)
	{
#if PG_VERSION_NUM >= 170000
		if (LockHeldByMe(&rowTag, row_tag_mode(modes[i]), false) ||
			LockHeldByMe(&gate, row_tag_mode(modes[i]), false))
#else
		if (LockHeldByMe(&rowTag, row_tag_mode(modes[i])) ||
			LockHeldByMe(&gate, row_tag_mode(modes[i])))
#endif
			return true;
	}
	return false;
}

/*
 * row_tag_busy
 *		A row is held in a conflicting mode and the caller may not wait: NOWAIT
 *		raises heap's 55P03, and SKIP LOCKED gets TM_WouldBlock.
 */
static TM_Result
row_tag_busy(Relation rel, LockWaitPolicy waitPolicy)
{
	if (waitPolicy == LockWaitError)
		ereport(ERROR,
				(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
				 errmsg("could not obtain lock on row in relation \"%s\"",
						RelationGetRelationName(rel))));
	return TM_WouldBlock;
}

/*
 * row_tag_try
 *		Take a lock without waiting. Returns false when it is busy. A grant
 *		that is new to this transaction counts against the budget when *count
 *		is set.
 */
static bool
row_tag_try(const LOCKTAG *tag, LOCKMODE lockmode, bool count)
{
	LockAcquireResult r = LockAcquire(tag, lockmode, false /* transaction lock */ ,
									  true /* dontWait */ );

	if (r == LOCKACQUIRE_NOT_AVAIL)
		return false;
	if (count && r == LOCKACQUIRE_OK)
		(*row_lock_granted())++;
	return true;
}

/*
 * row_tag_held_at_least
 *		Does this transaction already hold rowTag in mode or any strictly
 *		stronger row-lock mode (#2474 review)? The four conflict sets are
 *		strictly nested (KeyShare < Share < NoKeyExclusive < Exclusive), so a
 *		stronger tag already blocks every mode that conflicts with mode.
 */
static bool
row_tag_held_at_least(const LOCKTAG *rowTag, LockTupleMode mode)
{
	int			m;

	for (m = (int) mode; m <= (int) LockTupleExclusive; m++)
	{
#if PG_VERSION_NUM >= 170000
		if (LockHeldByMe(rowTag, row_tag_mode((LockTupleMode) m), false))
#else
		if (LockHeldByMe(rowTag, row_tag_mode((LockTupleMode) m)))
#endif
			return true;
	}
	return false;
}

/*
 * PgColumnarRowTagLock
 *		Take the row-lock tag of (rel's storage, rowNumber) in mode, to
 *		transaction end. Returns TM_Ok when it is held and TM_WouldBlock when
 *		SKIP LOCKED found it busy; NOWAIT raises 55P03.
 *
 *		Below the budget (section 3): take the storage's gate in the row's
 *		mode, then the row's tag without waiting. Granted, release the gate.
 *		Busy, release the gate and wait for the tag holding nothing else, then
 *		keep the tag and take the gate without waiting. A free gate means no
 *		escalator holds it, so release it and keep the FIFO place the wait
 *		earned (F). A busy gate means an escalator came first: release the tag,
 *		wait at the gate holding nothing, and start again.
 *
 *		So the gate is held only across a grant that does not wait: one busy
 *		row never stalls the storage (G1) and never closes a cycle (G2). And a
 *		newcomer confirms the gate is free while it holds its tag, which is the
 *		race the gate exists for.
 *
 *		Past the budget the transaction holds the gate in its mode to commit,
 *		and for each further row takes the tag and releases it at once. That
 *		waits for the row's current holders, and newcomers stop at the gate.
 */
TM_Result
PgColumnarRowTagLock(Relation rel, uint64 rowNumber, LockTupleMode mode,
					 LockWaitPolicy waitPolicy, uint8 *fresh)
{
	uint64		storageId = PgColumnarStorageId(rel);
	LOCKMODE	lockmode = row_tag_mode(mode);
	bool		mayWait = (waitPolicy == LockWaitBlock);
	LOCKTAG		rowTag;
	bool		counted;

	SET_LOCKTAG_ADVISORY(rowTag, MyDatabaseId, (uint32) storageId,
						 (uint32) rowNumber, PGCOLUMNAR_LOCKCLASS_ROW_TAG);

	/*
	 * Every wait below is a heavyweight-lock wait, and none may run under an
	 * LWLock (N2). LWLockAcquire holds interrupts, so a held LWLock shows here.
	 */
	Assert(InterruptHoldoffCount == 0);
	*fresh = 0;

	/*
	 * Step 4d: raise the holder count before any tag or gate is taken, so a
	 * writer that reads 0 knows no tag of this relation exists yet, and every
	 * later locker reads the writer's mark (COUNTAFTERREAD).
	 */
	PgColumnarRowCountRaise(RelationGetRelid(rel));

	/*
	 * A tag this transaction already holds in this mode or stronger needs
	 * nothing more. *fresh stays 0 because this call took no new lock count
	 * (not reached by a mutant-catching arm: TM_SelfModified already holds
	 * our own exclusive mark, and releasing a strictly weaker mode on a
	 * stronger held tag is a LockRelease no-op, but returning TAG would
	 * corrupt *row_lock_granted() on a same-mode TM_SelfModified).
	 */
	if (row_tag_held_at_least(&rowTag, mode))
		return TM_Ok;

	if (*row_lock_granted() >= (uint64) pgcolumnar_row_lock_buckets)
	{
		uint8		escFresh = 0;

		/* past the budget: the gates to commit, and a test of the row's tag */
		if (!row_esc_take(storageId, mode, mayWait, &escFresh))
			return row_tag_busy(rel, waitPolicy);

		if (mayWait)
			(void) LockAcquire(&rowTag, lockmode, false, false);
		else if (!row_tag_try(&rowTag, lockmode, false))
		{
			row_esc_release(storageId, mode, escFresh);
			return row_tag_busy(rel, waitPolicy);
		}
		LockRelease(&rowTag, lockmode, false);
		*fresh = escFresh;
		return TM_Ok;
	}

	for (;;)
	{
		int			refused;

		CHECK_FOR_INTERRUPTS();

		/* the mode gates, never waited for while another is held */
		refused = row_pass_try(storageId, mode);
		if (refused >= 0)
		{
			if (!mayWait)
				return row_tag_busy(rel, waitPolicy);
			row_pass_wait_one(storageId, refused);
			continue;
		}

		if (row_tag_try(&rowTag, lockmode, true))
		{
			row_pass_release(storageId, mode);
			*fresh = PGCOLUMNAR_ROW_FRESH_TAG;
			PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_LOCKER);
			return TM_Ok;
		}

		row_pass_release(storageId, mode);
		if (!mayWait)
			return row_tag_busy(rel, waitPolicy);

		/* wait for the row holding nothing, then keep it (F) */
		counted = (LockAcquire(&rowTag, lockmode, false, false) == LOCKACQUIRE_OK);
		if (counted)
			(*row_lock_granted())++;
		refused = row_pass_try(storageId, mode);
		if (refused < 0)
		{
			row_pass_release(storageId, mode);
			*fresh = counted ? PGCOLUMNAR_ROW_FRESH_TAG : 0;
			return TM_Ok;
		}

		/* an escalator holds a gate: give the row back and wait there */
		LockRelease(&rowTag, lockmode, false);
		if (counted)
			(*row_lock_granted())--;
		row_pass_wait_one(storageId, refused);
	}
}

/*
 * PgColumnarRowGroupPin
 *		Step 5 (section 3, step 3; section 7, "Step 5"): after its tag, a locker
 *		pins the row's group in AccessShare to transaction end, so an online
 *		rewrite does not move the row while the lock stands. The rewrite tries
 *		the pin in AccessExclusive and skips a group it cannot have.
 *
 *		Pin first, then check (D2): the caller reads the row at the latest
 *		snapshot only after this returns. A rewrite that committed before the
 *		pin shows the group retired there, so the row is not live and the
 *		caller returns TM_Updated. One still open holds the pin, so this waits
 *		for it, then the read sees the group retired.
 *
 *		A pin new to this transaction counts once against the budget, as a
 *		tag does (R3, N4). Past the budget the storage pin stands for every
 *		group. NOWAIT raises 55P03 and SKIP LOCKED returns TM_WouldBlock when a
 *		rewrite holds the pin.
 *
 *		A ROW WHOSE GROUP THE LATEST SNAPSHOT DOES NOT SHOW (step 5 review, B1).
 *		A follow reaches the new version of an open non-key UPDATE (K2), whose
 *		group is not committed. A dirty snapshot shows it once the writer has
 *		flushed, and that group is pinned. A row the writer still buffers has
 *		no group yet, so the storage pin stands for it: once the writer
 *		commits, no rewrite can move it while this lock stands. A row in this
 *		transaction's own buffer needs no pin. A retired group's row gets the
 *		storage pin too, which is conservative: the first row's read at the
 *		latest snapshot then returns TM_Updated, and a follow's check after its
 *		pin does the same (pgcolumnar_version_in_place, step 5 review B2).
 *
 *		A FRESH TAG IS GIVEN BACK ACROSS A PIN WAIT (#2461). A writer of the row
 *		tests its tag after publishing its mark. If this waited for an open
 *		rewrite while holding the tag it took fresh in this call, that writer
 *		would wait on the tag, and once the rewrite commits the caller would
 *		read the writer's mark and wait on its xid: 40P01, where heap has no
 *		deadlock. So under LockWaitBlock with *fresh set, a busy pin makes this
 *		give back the tag and its place in the budget, wait for the pin, then
 *		take the tag again, which sets *fresh anew. The caller reads the marks
 *		only after this returns, so every grant of the tag is still followed by
 *		a read of them. fresh may be NULL: no tag to give back.
 */
static LockAcquireResult
row_pin_acquire(LOCKTAG *pin, Relation rel, uint64 rowNumber, LockTupleMode mode,
				bool mayWait, uint8 *fresh)
{
	LockAcquireResult r;

	if (!mayWait)
		return LockAcquire(pin, AccessShareLock, false, true);
	if (fresh == NULL || (*fresh & PGCOLUMNAR_ROW_FRESH_TAG) == 0)
		return LockAcquire(pin, AccessShareLock, false, false);

	r = LockAcquire(pin, AccessShareLock, false, true);
	if (r != LOCKACQUIRE_NOT_AVAIL)
		return r;

	/* an open rewrite holds the pin: wait for it holding no fresh tag */
	PgColumnarRowTagRelease(rel, rowNumber, mode, PGCOLUMNAR_ROW_FRESH_TAG);
	r = LockAcquire(pin, AccessShareLock, false, false);
	(void) PgColumnarRowTagLock(rel, rowNumber, mode, LockWaitBlock, fresh);
	return r;
}

TM_Result
PgColumnarRowGroupPin(Relation rel, uint64 rowNumber, LockTupleMode mode,
					  LockWaitPolicy waitPolicy, uint8 *fresh)
{
	return PgColumnarRowGroupPinTaken(rel, rowNumber, mode, waitPolicy, fresh, NULL);
}

/*
 * PgColumnarRowGroupPinTaken
 *		PgColumnarRowGroupPin, and *taken records the one acquisition this call
 *		made, so PgColumnarRowGroupPinGiveBack can undo exactly it (#2425): a
 *		READ COMMITTED lock that follows a row's update chain holds nothing on
 *		the dead versions it passes, as heap holds nothing on them. taken may
 *		be NULL.
 */
TM_Result
PgColumnarRowGroupPinTaken(Relation rel, uint64 rowNumber, LockTupleMode mode,
						   LockWaitPolicy waitPolicy, uint8 *fresh,
						   PgColumnarPinTaken *taken)
{
	uint64		storageId = PgColumnarStorageId(rel);
	bool		mayWait = (waitPolicy == LockWaitBlock);
	LOCKTAG		pin;
	LockAcquireResult r;

	if (taken != NULL)
		taken->held = taken->counted = false;
	PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_PIN);

	if (*row_lock_granted() >= (uint64) pgcolumnar_row_lock_buckets)
	{
		SET_LOCKTAG_ADVISORY(pin, MyDatabaseId, (uint32) storageId, 0,
							 PGCOLUMNAR_LOCKCLASS_STORAGE_PIN);
		r = row_pin_acquire(&pin, rel, rowNumber, mode, mayWait, fresh);
		if (r == LOCKACQUIRE_NOT_AVAIL)
			return row_tag_busy(rel, waitPolicy);
		if (taken != NULL)
		{
			taken->tag = pin;
			taken->held = true;
		}
		return TM_Ok;
	}
	else
	{
		NativeRowGroupMetadata *rg;
		uint64		groupNumber;

		PushActiveSnapshot(GetLatestSnapshot());
		rg = PgColumnarLookupRowGroup(storageId,
									  PgColumnarCatalogSnapshot(GetActiveSnapshot()),
									  rowNumber);
		PopActiveSnapshot();
		if (rg == NULL)
		{
			SnapshotData dirty;

			if (PgColumnarRowIsBuffered(rel, rowNumber))
				return TM_Ok;
			InitDirtySnapshot(dirty);
			rg = PgColumnarLookupRowGroup(storageId, &dirty, rowNumber);
		}
		if (rg == NULL)
		{
			/* no group yet: another writer still buffers the row (B1) */
			SET_LOCKTAG_ADVISORY(pin, MyDatabaseId, (uint32) storageId, 0,
								 PGCOLUMNAR_LOCKCLASS_STORAGE_PIN);
			r = row_pin_acquire(&pin, rel, rowNumber, mode, mayWait, fresh);
			if (r == LOCKACQUIRE_NOT_AVAIL)
				return row_tag_busy(rel, waitPolicy);
			if (taken != NULL)
			{
				taken->tag = pin;
				taken->held = true;
			}
			return TM_Ok;
		}
		groupNumber = rg->groupNumber;

		SET_LOCKTAG_ADVISORY(pin, MyDatabaseId, (uint32) storageId,
							 (uint32) groupNumber, PGCOLUMNAR_LOCKCLASS_GROUP_PIN);
		r = row_pin_acquire(&pin, rel, rowNumber, mode, mayWait, fresh);
		if (r == LOCKACQUIRE_NOT_AVAIL)
			return row_tag_busy(rel, waitPolicy);
		if (r == LOCKACQUIRE_OK)
			(*row_lock_granted())++;
		if (taken != NULL)
		{
			taken->tag = pin;
			taken->held = true;
			taken->counted = (r == LOCKACQUIRE_OK);
		}
		return TM_Ok;
	}
}

/*
 * PgColumnarRowGroupPinGiveBack
 *		Undo the acquisition PgColumnarRowGroupPinTaken recorded. A pin this
 *		transaction held before keeps its earlier holds: LockRelease drops one
 *		local count, the one this call added.
 */
void
PgColumnarRowGroupPinGiveBack(PgColumnarPinTaken *taken)
{
	if (!taken->held)
		return;
	LockRelease(&taken->tag, AccessShareLock, false);
	if (taken->counted)
		(*row_lock_granted())--;
	taken->held = taken->counted = false;
}

/*
 * PgColumnarRowGroupPinPass
 *		A writer's pass through a group's pin (#2425, E2): take it in
 *		AccessShare and give it back at once. It waits out an online rewrite
 *		that holds the pin to its commit, and holds nothing afterwards, so it
 *		never counts against the row-lock budget and never starves a rewrite.
 *		The writer takes the pin to keep only when it marks the row
 *		(PgColumnarRowGroupPinHold, #2543).
 */
void
PgColumnarRowGroupPinPass(uint64 storageId, uint64 groupNumber)
{
	LOCKTAG		pin;

	SET_LOCKTAG_ADVISORY(pin, MyDatabaseId, (uint32) storageId,
						 (uint32) groupNumber, PGCOLUMNAR_LOCKCLASS_GROUP_PIN);
	(void) LockAcquire(&pin, AccessShareLock, false, false);
	LockRelease(&pin, AccessShareLock, false);
}

/*
 * The group pins this backend's current top transaction took as a writer
 * (PgColumnarRowGroupPinHold), and the transaction they belong to. Counted
 * apart from the row-lock budget, which they leave alone.
 */
static uint64 writerPinsGranted = 0;
static LocalTransactionId writerPinsLxid = InvalidLocalTransactionId;

/*
 * PgColumnarRowGroupPinHold
 *		A writer's pin of the group it is about to mark a row in (#2543):
 *		taken in AccessShare just before the mark, and held to transaction end.
 *		It waits out an online rewrite that holds the pin to its commit.
 *
 *		HELD, NOT ONLY PASSED (#2543). The writer passed the pin (E2) and
 *		marked the row in its buffer holding no lock on the group:
 *		the delete lock (class 101) comes only with the flush, at the end of
 *		the statement or later. A rewrite that started in between took the
 *		group's delete lock and its pin, retired the group and committed, and
 *		the flush's Phase F3b check (PgColumnarUpsertDeleteVector) raised 40001
 *		"row group was compacted concurrently", for a lone single-row UPDATE at
 *		READ COMMITTED. Held, the pin makes the rewrite skip the group, as it
 *		skips a group a row lock pins (pin_rewrite_groups).
 *
 *		NO DEADLOCK. Nothing waits for a pin in AccessExclusive: a rewrite and
 *		expire only try theirs (PgColumnarRewriteTryGroupPin), and AccessShare
 *		holders do not conflict with each other. So a held pin adds no edge to
 *		the lock manager's wait-for graph. The wait here is for a rewrite
 *		that holds the pin: within the bound, one that rewrites this group,
 *		which the pass waited for already; past it, the storage pin, which
 *		every rewrite of the table holds to its commit, so the writer then
 *		waits for any open rewrite of the table, even of other groups.
 *
 *		THE BOUND. One pin per group a transaction writes, as the delete locks
 *		it takes at flush. Past row_lock_buckets of them, the storage pin
 *		stands for every further group, as a row lock's does past its budget,
 *		so one statement over many groups does not fill the lock table.
 */
void
PgColumnarRowGroupPinHold(uint64 storageId, uint64 groupNumber)
{
	LOCKTAG		pin;

	if (writerPinsLxid != PGC_MY_LXID)
	{
		writerPinsLxid = PGC_MY_LXID;
		writerPinsGranted = 0;
	}
	if (writerPinsGranted >= (uint64) pgcolumnar_row_lock_buckets)
	{
		SET_LOCKTAG_ADVISORY(pin, MyDatabaseId, (uint32) storageId, 0,
							 PGCOLUMNAR_LOCKCLASS_STORAGE_PIN);
		(void) LockAcquire(&pin, AccessShareLock, false, false);
		return;
	}
	SET_LOCKTAG_ADVISORY(pin, MyDatabaseId, (uint32) storageId,
						 (uint32) groupNumber, PGCOLUMNAR_LOCKCLASS_GROUP_PIN);
	if (LockAcquire(&pin, AccessShareLock, false, false) == LOCKACQUIRE_OK)
		writerPinsGranted++;
}

/*
 * The rewrite's side (section 7, "Step 5"). Each pin is tried, never waited
 * for, in AccessExclusive, and held to commit. The caller tries them only once
 * it holds every group lock, so no wait ever holds a pin (step 5 design
 * review, P1).
 */
bool
PgColumnarRewriteTryStoragePin(uint64 storageId)
{
	LOCKTAG		pin;

	SET_LOCKTAG_ADVISORY(pin, MyDatabaseId, (uint32) storageId, 0,
						 PGCOLUMNAR_LOCKCLASS_STORAGE_PIN);
	return LockAcquire(&pin, AccessExclusiveLock, false, true) != LOCKACQUIRE_NOT_AVAIL;
}

bool
PgColumnarRewriteTryGroupPin(uint64 storageId, uint64 groupNumber)
{
	LOCKTAG		pin;

	SET_LOCKTAG_ADVISORY(pin, MyDatabaseId, (uint32) storageId,
						 (uint32) groupNumber, PGCOLUMNAR_LOCKCLASS_GROUP_PIN);
	if (LockAcquire(&pin, AccessExclusiveLock, false, true) == LOCKACQUIRE_NOT_AVAIL)
		return false;

	/*
	 * Counted once the pin is held, not before the try (#2471 review, B2): a
	 * writer that read the count before this point and found no pin has an
	 * older count in its liveness memo, so its next row misses and waits. A
	 * count taken before the try could be read by a writer whose pin pass then
	 * ran before the pin was granted, and that writer's memo would outlive it.
	 */
	PgColumnarRowMarkNoteRewritePin();
	return true;
}

void
PgColumnarRewriteUnpinGroup(uint64 storageId, uint64 groupNumber)
{
	LOCKTAG		pin;

	SET_LOCKTAG_ADVISORY(pin, MyDatabaseId, (uint32) storageId,
						 (uint32) groupNumber, PGCOLUMNAR_LOCKCLASS_GROUP_PIN);
	LockRelease(&pin, AccessExclusiveLock, false);
}

/*
 * PgColumnarRowTagRelease
 *		Give back whatever PgColumnarRowTagLock newly granted (*fresh): a
 *		below-budget row tag (with its place in the budget) and/or newly taken
 *		escalation gates (#2095, #2474 review). Used when SKIP LOCKED skips a
 *		row or when LockWaitBlock gives back a fresh tag across a wait (#2461).
 */
void
PgColumnarRowTagRelease(Relation rel, uint64 rowNumber, LockTupleMode mode,
						uint8 fresh)
{
	uint64		storageId = PgColumnarStorageId(rel);

	if ((fresh & PGCOLUMNAR_ROW_FRESH_TAG) != 0)
	{
		LOCKTAG		rowTag;

		SET_LOCKTAG_ADVISORY(rowTag, MyDatabaseId, (uint32) storageId,
							 (uint32) rowNumber, PGCOLUMNAR_LOCKCLASS_ROW_TAG);
		if (LockRelease(&rowTag, row_tag_mode(mode), false))
			(*row_lock_granted())--;
	}
	if ((fresh & (PGCOLUMNAR_ROW_FRESH_ESC_GATE | PGCOLUMNAR_ROW_FRESH_MODE_GATE)) != 0)
		row_esc_release(storageId, mode, fresh);
}

/*
 * PgColumnarRowTagTestWrite
 *		A writer's test of a row it has just marked (section 4, D1): take the
 *		storage's gate in the write's mode and release it, then the row's tag
 *		in the same mode and release it. Each waits for the holders that
 *		conflict, and neither counts against the budget, so one large UPDATE
 *		never escalates.
 *
 *		The gate comes first because a row locked past the budget is guarded
 *		only by the gate: its escalator took the row's tag and released it at
 *		once. A writer that tested only the tag would pass an escalated FOR
 *		UPDATE.
 *
 *		The write's mode is the mapping of LockTupleExclusive for a DELETE or a
 *		key UPDATE, and of LockTupleNoKeyExclusive for a non-key UPDATE. Until
 *		key detection (step 4), every UPDATE tests as a key UPDATE.
 */
void
PgColumnarRowTagTestWrite(Relation rel, uint64 rowNumber, LockTupleMode mode)
{
	uint64		storageId = PgColumnarStorageId(rel);
	LOCKMODE	lockmode = row_tag_mode(mode);
	LOCKTAG		rowTag;
	LOCKTAG		gate;
	int			m;

	Assert(InterruptHoldoffCount == 0);

	SET_LOCKTAG_ADVISORY(rowTag, MyDatabaseId, (uint32) storageId,
						 (uint32) rowNumber, PGCOLUMNAR_LOCKCLASS_ROW_TAG);

	/* each conflicting mode gate in turn, holding none while waiting for one */
	for (m = LockTupleKeyShare; m <= LockTupleExclusive; m++)
	{
		if (!row_modes_conflict(mode, (LockTupleMode) m))
			continue;
		row_mode_gate_tag(&gate, storageId, (LockTupleMode) m);
		if (LockAcquire(&gate, RowExclusiveLock, false, false) == LOCKACQUIRE_OK)
		{
			/* test hold: at the gate an escalator in the write's mode takes */
			if (m == (int) mode)
				PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_GATE);
			LockRelease(&gate, RowExclusiveLock, false);
		}
	}
	if (LockAcquire(&rowTag, lockmode, false, false) == LOCKACQUIRE_OK)
		LockRelease(&rowTag, lockmode, false);
}

/*
 * PgColumnarRowTagTestWriteTry
 *		PgColumnarRowTagTestWrite without waiting: false when a gate or the tag
 *		is busy. A writer whose mark is published must not wait for a row lock
 *		with that mark up (#2471 review, B3). The lock's holder may write the
 *		row next: it would meet the mark and wait for this writer, and, on a
 *		table with a unique index, for the bucket this writer took in
 *		PgColumnarSerializeRowNow, while this writer waits for its lock. So a
 *		writer refused here takes its mark and its bucket back, waits with
 *		PgColumnarRowTagTestWrite holding neither, and starts its write again,
 *		as heap's writer waits for a locker before it sets xmax.
 */
static bool
held_any_mode(const LOCKTAG *tag)
{
	LOCKMODE	lm;

	for (lm = 1; lm <= MaxLockMode; lm++)
	{
#if PG_VERSION_NUM >= 170000
		if (LockHeldByMe(tag, lm, false))
#else
		if (LockHeldByMe(tag, lm))
#endif
			return true;
	}
	return false;
}

/*
 * try_test
 *		Take and release tag in lockmode without waiting. Refused, but holding
 *		a lock on tag already, wait instead: through PG 16 the lock manager
 *		refuses a no-wait request that conflicts only with the queue, which a
 *		waiting request would jump (ProcSleep), and the writer would take its
 *		mark back and try again forever. The holder is this transaction, so
 *		that wait is at most a wait behind its own lock's queue, which the
 *		deadlock detector sees.
 */
static LockAcquireResult
try_test(const LOCKTAG *tag, LOCKMODE lockmode)
{
	LockAcquireResult r = LockAcquire(tag, lockmode, false, true);

	if (r == LOCKACQUIRE_NOT_AVAIL && held_any_mode(tag))
		r = LockAcquire(tag, lockmode, false, false);
	return r;
}

bool
PgColumnarRowTagTestWriteTry(Relation rel, uint64 rowNumber, LockTupleMode mode)
{
	uint64		storageId = PgColumnarStorageId(rel);
	LOCKMODE	lockmode = row_tag_mode(mode);
	LOCKTAG		rowTag;
	LOCKTAG		gate;
	int			m;

	SET_LOCKTAG_ADVISORY(rowTag, MyDatabaseId, (uint32) storageId,
						 (uint32) rowNumber, PGCOLUMNAR_LOCKCLASS_ROW_TAG);
	for (m = LockTupleKeyShare; m <= LockTupleExclusive; m++)
	{
		if (!row_modes_conflict(mode, (LockTupleMode) m))
			continue;
		row_mode_gate_tag(&gate, storageId, (LockTupleMode) m);
		switch (try_test(&gate, RowExclusiveLock))
		{
			case LOCKACQUIRE_NOT_AVAIL:
				return false;
			case LOCKACQUIRE_OK:
				if (m == (int) mode)
					PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_GATE);
				LockRelease(&gate, RowExclusiveLock, false);
				break;
			default:
				break;
		}
	}
	switch (try_test(&rowTag, lockmode))
	{
		case LOCKACQUIRE_NOT_AVAIL:
			return false;
		case LOCKACQUIRE_OK:
			LockRelease(&rowTag, lockmode, false);
			break;
		default:
			break;
	}
	return true;
}

/*
 * PgColumnarRowTagHeldAgainst
 *		Does this transaction hold the row's tag in a mode that conflicts with
 *		the write a published mark of kind tests in (#2471 review, B3)? Then the
 *		mark's writer has not passed its test and cannot: a locker reads the
 *		marks after it takes the tag (PgColumnarRowTagLock), so a mark it did
 *		not see came after its tag, and that writer's test meets the tag. The
 *		writer is about to take its mark back (PgColumnarRowTagTestWriteTry),
 *		and a write by the holder must not wait for it. The escalators' gate is
 *		not asked: past the budget a transaction holds it for rows it never
 *		read the marks of.
 */
bool
PgColumnarRowTagHeldAgainst(Relation rel, uint64 rowNumber, uint8 kind)
{
	LockTupleMode wmode = kind == PGCOLUMNAR_ROW_MARK_NOKEY
		? LockTupleNoKeyExclusive : LockTupleExclusive;
	LOCKTAG		rowTag;
	int			m;

	SET_LOCKTAG_ADVISORY(rowTag, MyDatabaseId, (uint32) PgColumnarStorageId(rel),
						 (uint32) rowNumber, PGCOLUMNAR_LOCKCLASS_ROW_TAG);
	for (m = LockTupleKeyShare; m <= LockTupleExclusive; m++)
	{
		if (!row_modes_conflict(wmode, (LockTupleMode) m))
			continue;
#if PG_VERSION_NUM >= 170000
		if (LockHeldByMe(&rowTag, row_tag_mode((LockTupleMode) m), false))
#else
		if (LockHeldByMe(&rowTag, row_tag_mode((LockTupleMode) m)))
#endif
			return true;
	}
	return false;
}

/*
 * row_tag_holder_xids
 *		The top-level xids of the other transactions holding tag in a mode that
 *		conflicts with lockmode, in *xids, palloc'd. Returns how many.
 */
static int
row_tag_holder_xids(const LOCKTAG *tag, LOCKMODE lockmode, TransactionId **xids)
{
	VirtualTransactionId *vxids;
	int			n = 0;
	int			count = 0;
	int			i;

	vxids = GetLockConflicts(tag, lockmode, &n);
	*xids = palloc(sizeof(TransactionId) * Max(n, 1));
	for (i = 0; i < n; i++)
	{
		TransactionId xid = InvalidTransactionId;
		TransactionId xmin;

		bool		more = false;

		if (VirtualTransactionIdIsRecoveredPreparedXact(vxids[i]))
			xid = (TransactionId) vxids[i].localTransactionId;
		else if (TransactionIdIsValid(xid = TwoPhaseGetXidByVirtualXID(vxids[i], &more)))
		{
			/*
			 * A transaction prepared in this server run holds the tag through
			 * a dummy PGPROC that carries a clone of the preparing backend's
			 * vxid. That backend's own PGPROC now has no xid, or another
			 * transaction's (#2095 step 4 review, finding 1). Two prepared
			 * transactions share a vxid only after the backend's local ids
			 * wrap; then the first is recorded and the other is not.
			 */
		}
		else
		{
#if PG_VERSION_NUM >= 170000
			int			nsubxid;
			bool		overflowed;

			ProcNumberGetTransactionIds(vxids[i].procNumber, &xid, &xmin,
										&nsubxid, &overflowed);
#elif PG_VERSION_NUM >= 160000
			int			nsubxid;
			bool		overflowed;

			BackendIdGetTransactionIds(vxids[i].backendId, &xid, &xmin,
									   &nsubxid, &overflowed);
#else
			BackendIdGetTransactionIds(vxids[i].backendId, &xid, &xmin);
#endif
		}
		if (TransactionIdIsValid(xid))
			(*xids)[count++] = xid;
	}
	pfree(vxids);
	return count;
}

/*
 * PgColumnarRowTagHolders
 *		The top-level xids of the transactions holding row rowNumber's tag in
 *		KeyShare, for a non-key UPDATE's carried record (#2095, section 6, D3).
 *		Returns how many, with the xids in *xids, palloc'd. This transaction is
 *		never one of them.
 *
 *		The fast path tries the tag in AccessExclusive without waiting. Granted
 *		means nobody else holds it, and costs no GetLockConflicts, whose array
 *		is sized by MaxBackends. A holder that ends between the two calls drops
 *		out, which is right: it holds nothing to carry.
 *
 *		#2545: the UPDATE tested the tag in Exclusive, but a FOR SHARE or
 *		stronger locker can take it after that test and before this read. It
 *		reads the UPDATE's mark next, gives the tag back and waits for the
 *		UPDATE: it holds no lock the new version keeps, as heap_update keeps
 *		only the lockers that do not conflict with it. Carried, a DELETE of the
 *		new version waited for it while holding the tag its follow waited for:
 *		40P01, where heap has none. So while any holder conflicts with the
 *		UPDATE, wait for it to go: it is a locker or a writer between two of
 *		its own steps. Poll first, as row_esc_take does (#2461), then wait on
 *		the tag in the lock manager (#2552 review). Then a transaction is
 *		carried only if it holds the tag at a read before and at a read after a
 *		check that found no such holder, so in KeyShare at the check, the
 *		stronger mode, if it had one, given back. A KeyShare holder that also
 *		took a stronger mode is still carried.
 */
int
PgColumnarRowTagHolders(Relation rel, uint64 rowNumber, TransactionId **xids)
{
	uint64		storageId = PgColumnarStorageId(rel);
	LOCKTAG		rowTag;
	LockAcquireResult r;
	int			polls = 0;

	*xids = NULL;
	SET_LOCKTAG_ADVISORY(rowTag, MyDatabaseId, (uint32) storageId,
						 (uint32) rowNumber, PGCOLUMNAR_LOCKCLASS_ROW_TAG);

	/* a test pauses here, so a locker can take the tag first (#2545) */
	PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_CAPTURE);
	r = LockAcquire(&rowTag, AccessExclusiveLock, false, true /* dontWait */ );
	if (r != LOCKACQUIRE_NOT_AVAIL)
	{
		if (r == LOCKACQUIRE_OK)
			LockRelease(&rowTag, AccessExclusiveLock, false);
		return 0;
	}

	for (;;)
	{
		TransactionId *before;
		TransactionId *after;
		VirtualTransactionId *strong;
		int			nbefore;
		int			nafter;
		int			nstrong = 0;
		int			count = 0;
		int			i;
		int			j;

		nbefore = row_tag_holder_xids(&rowTag, AccessExclusiveLock, &before);
		/* and here, so a holder read in the first can go before the check */
		PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_CAPTURE);
		strong = GetLockConflicts(&rowTag, row_tag_mode(LockTupleNoKeyExclusive),
								  &nstrong);
		pfree(strong);
		if (nstrong > 0)
		{
			pfree(before);
			CHECK_FOR_INTERRUPTS();

			/*
			 * A holder can block, holding the tag, on a lock queued behind a
			 * session that waits for this transaction: a VACUUM FULL of
			 * pgcolumnar.row_group waits for this statement's AccessShareLock,
			 * and the locker's open of row_group queues behind it. A sleep is
			 * a wait no one sees, and only the lock manager's detector can see
			 * that cycle and move the locker ahead. So after a short poll, wait
			 * on the tag itself in the mode the check tests (#2552 review).
			 */
			if (++polls < 100)
				pg_usleep(1000L);
			else
			{
				LOCKMODE	lm = row_tag_mode(LockTupleNoKeyExclusive);

				(void) LockAcquire(&rowTag, lm, false, false);
				LockRelease(&rowTag, lm, false);
			}
			continue;
		}
		nafter = row_tag_holder_xids(&rowTag, AccessExclusiveLock, &after);
		for (i = 0; i < nbefore; i++)
		{
			for (j = 0; j < nafter; j++)
			{
				if (TransactionIdEquals(before[i], after[j]))
				{
					before[count++] = before[i];
					break;
				}
			}
		}
		pfree(after);
		*xids = before;
		return count;
	}
}

/* -------------------------------------------------------------------------
 * UPDATE memos: an UPDATE racing a still-open rewrite (#2446)
 *
 * The case. A rewrite (compact_rewrite, recluster) has copied row 7 into a group
 * of its own and retired row 7's group, and has not committed. A writer's UPDATE
 * of row 7 reaches the row through its old group, which still exists in the
 * committed state, so the per-row probe (PgColumnarSerializeRowNow) finds nothing.
 * The new version's unique check then meets the rewrite's uncommitted copy of the
 * key and waits for it. When the rewrite commits, the copy is a live duplicate and
 * _bt_check_unique raised 23505, which applications treat as permanent. The flush's
 * Phase F3b check would raise the retryable 40001 "row group was compacted
 * concurrently" for the same statement, but the unique check comes first.
 *
 * The fix. Before it raises 23505, _bt_check_unique asks whether the writer's own
 * new row is still live, with SnapshotSelf (nbtinsert.c, "look to see if the tuple
 * we want to insert is itself now committed dead"). A deferrable unique
 * constraint's recheck (constraint.c, unique_key_recheck) asks the same, first.
 * Both reach the table AM's index fetch. There, for a row this transaction's
 * UPDATE wrote, the old row's group is looked up in the latest committed state;
 * if it is gone, a rewrite retired it and committed, and the fetch raises F3b's
 * 40001 itself. That cannot turn a commit into an error: the old row is one this
 * transaction deleted, and the flush's F3b check raises the same 40001 for a
 * delete in a group that is gone. The writer's flush waits for the rewrite's
 * group lock, so a group that exists when the flush passes stays.
 *
 * The memo. tuple_update records (new storage, new row) -> (old storage, old row).
 * Keyed on the storage, not the relation: a TRUNCATE gives the table a new storage
 * that numbers its rows from 1 again, so a relation key could match an unrelated
 * row later in the transaction. A row moving to another partition is deleted in
 * one storage and inserted in another, so its delete leaves a pending memo of the
 * old row that the next insert of the same command completes with the new one.
 *
 * Why a set and not one memo. A non-deferrable unique index is checked right after
 * each row's tuple_update, but a deferrable one is rechecked once the statement's
 * last row is written (INITIALLY IMMEDIATE), so every row of the statement needs
 * its memo. The set lives in TopTransactionContext and holds at most
 * UPDATE_MEMO_MAX rows; it is emptied when a new top-level statement adds to it.
 * The newest memo is also kept apart, so a non-deferrable check is covered even
 * when the set is full. Past the bound a deferrable recheck answers 23505 as
 * before. The lxid says whether the set's memory is still this transaction's:
 * TopTransactionContext freed it when the last transaction ended.
 *
 * Only the index fetch consults the memos. tuple_satisfies_snapshot, which a
 * foreign key check (ri_triggers.c) calls with SnapshotSelf, does not: that check
 * must not fail for a row whose old group is gone, and the flush fails it anyway.
 *
 * The lookup runs, and the error is raised, with the index leaf locked. An ERROR
 * releases LWLocks at abort, and the message names the relation from the relcache
 * entry only (RelationGetRelationName), so building it reads no catalog. The
 * group lookup reads row_group as the fetch already does at this point.
 * ------------------------------------------------------------------------- */

#define UPDATE_MEMO_MAX 65536

typedef struct UpdateMemoKey
{
	uint64		storageId;		/* the new version's storage */
	uint64		rowNumber;		/* and row number */
} UpdateMemoKey;

typedef struct UpdateMemo
{
	UpdateMemoKey key;
	uint64		oldStorageId;	/* the row the UPDATE deleted */
	uint64		oldRowNumber;
} UpdateMemo;

static HTAB *updateMemos = NULL;
static LocalTransactionId updateMemosLxid = InvalidLocalTransactionId;
static uint64 updateMemosStatement = 0;
static UpdateMemo updateMemoNewest;
static LocalTransactionId updateMemoNewestLxid = InvalidLocalTransactionId;
static uint64 updateMemoStatement = 0;	/* top-level statements begun */

/* a partition move's delete, waiting for its insert */
static LocalTransactionId moveLxid = InvalidLocalTransactionId;
static CommandId moveCid = InvalidCommandId;
static SubTransactionId moveSubid = InvalidSubTransactionId;
static uint64 moveStorageId = 0;
static uint64 moveRowNumber = 0;

/*
 * PgColumnarUpdateMemoStatementStart
 *		A top-level statement begins: the next memo starts a fresh set.
 */
void
PgColumnarUpdateMemoStatementStart(void)
{
	updateMemoStatement++;
}

/*
 * PgColumnarUpdateMemoNote
 *		This transaction's UPDATE wrote (newStorage, newRow) as the new version of
 *		(oldStorage, oldRow). Called only for a table with a unique index.
 */
void
PgColumnarUpdateMemoNote(uint64 newStorageId, uint64 newRowNumber,
						 uint64 oldStorageId, uint64 oldRowNumber)
{
	LocalTransactionId lxid = PGC_MY_LXID;
	UpdateMemo *memo;
	bool		found;

	updateMemoNewest.key.storageId = newStorageId;
	updateMemoNewest.key.rowNumber = newRowNumber;
	updateMemoNewest.oldStorageId = oldStorageId;
	updateMemoNewest.oldRowNumber = oldRowNumber;
	updateMemoNewestLxid = lxid;

	if (updateMemosLxid != lxid)
		updateMemos = NULL;		/* freed with the last transaction's context */
	else if (updateMemos != NULL && updateMemosStatement != updateMemoStatement)
	{
		hash_destroy(updateMemos);
		updateMemos = NULL;
	}
	if (updateMemos == NULL)
	{
		HASHCTL		ctl;

		memset(&ctl, 0, sizeof(ctl));
		ctl.keysize = sizeof(UpdateMemoKey);
		ctl.entrysize = sizeof(UpdateMemo);
		ctl.hcxt = TopTransactionContext;
		updateMemos = hash_create("pgcolumnar UPDATE memos", 64, &ctl,
								  HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
		updateMemosLxid = lxid;
		updateMemosStatement = updateMemoStatement;
	}

	memo = (UpdateMemo *) hash_search(updateMemos, &updateMemoNewest.key,
									  HASH_FIND, NULL);
	if (memo == NULL)
	{
		if (hash_get_num_entries(updateMemos) >= UPDATE_MEMO_MAX)
			return;
		memo = (UpdateMemo *) hash_search(updateMemos, &updateMemoNewest.key,
										  HASH_ENTER, &found);
	}
	memo->oldStorageId = oldStorageId;
	memo->oldRowNumber = oldRowNumber;
}

/*
 * PgColumnarUpdateMemoMoveDelete / PgColumnarUpdateMemoMoveInsert
 *		A row moving to another partition: the delete in the source remembers the
 *		old row, and the next insert of the same command, into the destination,
 *		completes the memo. An insert of another command leaves it pending.
 */
void
PgColumnarUpdateMemoMoveDelete(uint64 oldStorageId, uint64 oldRowNumber,
							   CommandId cid)
{
	moveLxid = PGC_MY_LXID;
	moveCid = cid;
	moveSubid = GetCurrentSubTransactionId();
	moveStorageId = oldStorageId;
	moveRowNumber = oldRowNumber;
}

void
PgColumnarUpdateMemoMoveInsert(Relation rel, uint64 newRowNumber, CommandId cid)
{
	if (moveLxid != PGC_MY_LXID || moveCid != cid)
		return;
	moveLxid = InvalidLocalTransactionId;
	if (PgColumnarHasUniqueIndex(rel))
		PgColumnarUpdateMemoNote(PgColumnarStorageId(rel), newRowNumber,
								 moveStorageId, moveRowNumber);
}

/*
 * PgColumnarUpdateMemoSubXactAbort
 *		Subtransaction mySubid rolled back. If it, or a subtransaction inside it,
 *		did the pending move's delete, that delete is gone, so the move is
 *		forgotten. A subtransaction begun after the delete leaves it pending: a
 *		BEFORE INSERT trigger on the destination runs between the delete and the
 *		insert, and an EXCEPTION block in it rolls back only its own work.
 *		Subtransaction ids only grow, so the delete's is at least mySubid exactly
 *		when it ran inside mySubid. The completed memos need nothing: their new
 *		rows are dead to SnapshotSelf now.
 *
 *		The command id alone already keeps a move whose delete rolled back from
 *		matching: the next statement runs with a new one. This clears it anyway,
 *		so that no stale move outlives its delete.
 */
void
PgColumnarUpdateMemoSubXactAbort(SubTransactionId mySubid)
{
	if (moveSubid >= mySubid)
		moveLxid = InvalidLocalTransactionId;
}

/*
 * PgColumnarUpdateMemoXactEnd
 *		The transaction ends, and TopTransactionContext takes the set with it.
 *		Forget the pointer now: the lxid compare is a second guard only, since a
 *		LocalTransactionId wraps in a long-lived session.
 */
void
PgColumnarUpdateMemoXactEnd(void)
{
	updateMemos = NULL;
	updateMemosLxid = InvalidLocalTransactionId;
	updateMemoNewestLxid = InvalidLocalTransactionId;
	moveLxid = InvalidLocalTransactionId;
}

/*
 * update_memo_find
 *		The old row of the new version (storageId, rowNumber), if this
 *		transaction's UPDATE wrote it.
 */
static bool
update_memo_find(Relation rel, uint64 rowNumber, uint64 *oldStorageId,
				 uint64 *oldRowNumber)
{
	LocalTransactionId lxid = PGC_MY_LXID;
	bool		haveSet = (updateMemos != NULL && updateMemosLxid == lxid);
	UpdateMemoKey key;
	UpdateMemo *memo;

	if (updateMemoNewestLxid != lxid && !haveSet)
		return false;			/* no UPDATE in this transaction: no metapage read */

	key.storageId = PgColumnarStorageId(rel);
	key.rowNumber = rowNumber;
	if (updateMemoNewestLxid == lxid &&
		updateMemoNewest.key.storageId == key.storageId &&
		updateMemoNewest.key.rowNumber == key.rowNumber)
	{
		*oldStorageId = updateMemoNewest.oldStorageId;
		*oldRowNumber = updateMemoNewest.oldRowNumber;
		return true;
	}
	if (!haveSet)
		return false;
	memo = (UpdateMemo *) hash_search(updateMemos, &key, HASH_FIND, NULL);
	if (memo == NULL)
		return false;
	*oldStorageId = memo->oldStorageId;
	*oldRowNumber = memo->oldRowNumber;
	return true;
}

/*
 * PgColumnarUpdateMemoCheckSelf
 *		The index fetch found row rowNumber of rel live under SnapshotSelf. If it
 *		is the new version of a row this transaction's UPDATE deleted, and that
 *		row's group is gone in the latest committed state, raise F3b's 40001.
 */
void
PgColumnarUpdateMemoCheckSelf(Relation rel, uint64 rowNumber)
{
	uint64		oldStorageId;
	uint64		oldRowNumber;
	MemoryContext tmp;
	MemoryContext old;
	Snapshot	meta;
	bool		retired;

	if (!update_memo_find(rel, rowNumber, &oldStorageId, &oldRowNumber))
		return;

	tmp = AllocSetContextCreate(CurrentMemoryContext,
								"pgcolumnar UPDATE memo check",
								ALLOCSET_SMALL_SIZES);
	old = MemoryContextSwitchTo(tmp);
	PushActiveSnapshot(GetLatestSnapshot());
	meta = PgColumnarCatalogSnapshot(GetActiveSnapshot());
	retired = (PgColumnarLookupRowGroup(oldStorageId, meta, oldRowNumber) == NULL);
	PopActiveSnapshot();
	MemoryContextSwitchTo(old);
	MemoryContextDelete(tmp);

	/* the same error the flush's Phase F3b check raises (#2441) */
	if (retired)
		ereport(ERROR,
				(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
				 errmsg("row group was compacted concurrently"),
				 errdetail("A concurrent rewrite of \"%s\" moved the row this statement updated and committed.",
						   RelationGetRelationName(rel)),
				 errhint("Retry the transaction.")));
}
