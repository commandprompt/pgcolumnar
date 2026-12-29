/*-------------------------------------------------------------------------
 *
 * columnar_row_mark.c
 *	  The shared table of unflushed row marks (#2095, section 5).
 *
 * A writer's delete mark sits in its own memory (DeleteVectorBuffer) until the
 * statement ends, so another backend cannot see it. A locker must, or it would
 * lock a row an open UPDATE or DELETE has already changed. So a writer
 * publishes each mark here, keyed by (database, storage id, row number), with
 * the writing subtransaction's xid and the kind of deletion, BEFORE it tests
 * the row's tag. A locker takes the tag first, then reads this table, then the
 * delete-vector catalog under a dirty snapshot. Either the locker's tag came
 * first and the writer's test waits for it, or the writer's mark came first and
 * the locker sees it.
 *
 * The flush writes the catalog row first and removes the entries after, so a
 * reader that misses an entry finds the catalog row. Subtransaction abort and
 * transaction end remove what is left. A backend that died leaves entries
 * whose xid is no longer running: readers ignore them and a full table sweeps
 * them out.
 *
 * The size is pgcolumnar.row_lock_marks, fixed at server start. A writer that
 * finds the table full flushes its own marks of that storage instead
 * (PgColumnarRowMarkPublish returns false), which puts them where the dirty
 * read finds them.
 *
 * Without shared_preload_libraries there is no table, and row locking keeps
 * refusing with 0A000 (item 2) rather than miss marks.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "access/xact.h"
#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "port/atomics.h"
#include "access/twophase.h"
#include "storage/lock.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"
#include "columnar.h"
#include "storage/proc.h"

#if PG_VERSION_NUM >= 170000
#define PGC_MY_LXID (MyProc->vxid.lxid)
#else
#define PGC_MY_LXID (MyProc->lxid)
#endif
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/procarray.h"
#include "storage/shmem.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"

#include "columnar_row_mark.h"

int			pgcolumnar_row_lock_marks = 65536;
int			pgcolumnar_row_lock_count_entries = 1024;

/*
 * The holder count (#2095 step 4d, design section 7). For each relation, how many
 * transactions have taken a row tag or gate lock on it, raised once per transaction
 * before the first one is taken and lowered only at top-level end. It is kept under
 * RowMarks->lock. A writer reads it inside the hold that publishes its mark, on the
 * lock of the mark's partition. A locker raises it before it takes that lock to read
 * the mark (#2597). So a count of 0 there means every later locker will read the mark.
 */
typedef struct RowCountKey
{
	Oid			dbid;
	Oid			relid;
} RowCountKey;

typedef struct RowCountEntry
{
	RowCountKey key;
	int64		count;
} RowCountEntry;

/* a prepared transaction's counts, kept raised until its xid ends */
#define ROW_COUNT_PREPARED_RELS 8
typedef struct RowCountPrepared
{
	TransactionId xid;			/* Invalid: a free slot */
	Oid			dbid;
	bool		all;			/* it raised the overflow count */
	int			nrels;
	Oid			relids[ROW_COUNT_PREPARED_RELS];
} RowCountPrepared;

typedef struct RowMarkKey
{
	Oid			dbid;
	uint32		pad;			/* zeroed: the key is hashed as bytes */
	uint64		storageId;
	uint64		rowNumber;
} RowMarkKey;

typedef struct RowMarkEntry
{
	RowMarkKey	key;
	TransactionId xid;
	uint8		kind;
	uint64		forward;		/* the new version's row number, 0 until set (#2095, 4c) */
} RowMarkEntry;

/*
 * The marks are split into partitions by the hash of their key, each with its own
 * lock, so that writers of different rows do not wait for each other (#2597). A
 * power of two, below MAX_SIMUL_LWLOCKS: the sweep holds them all.
 */
#define ROW_MARK_PARTITIONS 128

/* what every writer writes, on a cache line of its own */
typedef union RowMarkCounter
{
	pg_atomic_uint64 v;
	char		pad[PG_CACHE_LINE_SIZE];
} RowMarkCounter;

typedef struct RowMarkShared
{
	/*
	 * Read for every row a writer writes, and changed seldom. Nothing that
	 * changes per row may share their cache line: each change would take the
	 * line from every other writer.
	 */
	LWLockPadded *partLocks;	/* [ROW_MARK_PARTITIONS]; the marks */
	LWLock	   *lock;			/* the holder count */
	pg_atomic_uint32 mayHold;	/* 0 when no count, overflow or unscanned prepared
								 * transaction can say "holders exist"; written
								 * under lock, read without it */
	pg_atomic_uint64 flushes;	/* flushes that removed entries: see PgColumnarRowMarkFlushed */
	pg_atomic_uint64 rewritePins;	/* group pins rewrites took: see PgColumnarRowMarkNoteRewritePin */
	char		pad[PG_CACHE_LINE_SIZE];

	RowMarkCounter places;		/* taken in the table, in batches: row_mark_take_place */
	RowMarkCounter fastWrites;	/* rows written without the tag test, in batches */
	pg_atomic_uint64 overflows;
	pg_atomic_uint64 lastSweep; /* TimestampTz of the last sweep, 0 for none */
	pg_atomic_uint64 sweeps;	/* for the tests */
	/* the holder count, all under lock (step 4d) */
	int64		countInUse;		/* relations with an entry */
	int64		countOverflow;	/* holders whose entry the table refused */
	bool		recoveredScanned;	/* recovered prepared transactions are counted */
	int			nPrepared;		/* used slots of prepared[] */
	int			maxPrepared;
	RowCountPrepared prepared[FLEXIBLE_ARRAY_MEMBER];
} RowMarkShared;

/* a mark this backend published and has not removed yet */
typedef struct LocalMark
{
	uint64		storageId;
	uint64		rowNumber;
	TransactionId xid;
	SubTransactionId subid;
	uint32		hash;			/* of the entry's key */
} LocalMark;

static RowMarkShared *RowMarks = NULL;
static HTAB *RowMarkTable = NULL;
static HTAB *RowCountTable = NULL;

/* the relations this transaction counted; in TopTransactionContext (LISTSUBCTX) */
static Oid *countedRels = NULL;
static int	nCounted = 0;
static int	maxCounted = 0;
static bool countedOverflow = false;

/*
 * No exit hook lowers the count: a backend that exits inside a transaction
 * aborts it in ShutdownPostgres, and the ABORT callback lowers it then. The
 * COMMIT and ABORT callbacks run after ProcArrayEndTransaction and before the
 * locks are released, so the count drops while the tags are still held but
 * only once the transaction has ended: a writer that reads the count then
 * waits a moment for a lock no longer in force. A before_shmem_exit hook
 * registered here would run while the transaction is still in progress.
 */

static bool row_count_sweep_ended(void);

/* the lock over the marks whose key has this hash */
static inline LWLock *
row_mark_lock(uint32 hash)
{
	return &RowMarks->partLocks[hash % ROW_MARK_PARTITIONS].lock;
}

/*
 * Call before releasing RowMarks->lock after a change to the holder count. No result
 * depends on the last term: a writer scans for recovered prepared transactions
 * before it reads the flag (PgColumnarRowCountBeforeWrite). It keeps the flag true
 * to its comment.
 */
static void
row_count_note_locked(void)
{
	pg_atomic_write_u32(&RowMarks->mayHold,
						RowMarks->countInUse > 0 || RowMarks->countOverflow > 0 ||
						!RowMarks->recoveredScanned);
}

/* the command whose writes last swept the prepared slots */
static LocalTransactionId sweptLxid = InvalidLocalTransactionId;
static CommandId sweptCid = InvalidCommandId;
static shmem_request_hook_type prev_shmem_request_hook = NULL;
static shmem_startup_hook_type prev_shmem_startup_hook = NULL;

static LocalMark *Locals = NULL;
static int	nLocals = 0;
static int	maxLocals = 0;

/* places this backend took in the table and has not used, and its unreported fast writes */
static int	freePlaces = 0;
static uint64 localFastWrites = 0;
static uint64 fastWriteBatch = 1;

/* how often this backend changed a shared counter, for the tests (#2597) */
static uint64 sharedUpdates = 0;

/*
 * How many places to take at once: one per 1024 the table holds, and at most 64, so
 * that a writer touches the shared count seldom and a small table keeps its limit.
 */
static int
row_mark_place_batch(void)
{
	return Max(1, Min(64, pgcolumnar_row_lock_marks / 1024));
}

/* a place in the table for a new entry; false when it is full */
static bool
row_mark_take_place(void)
{
	int			n = row_mark_place_batch();

	if (freePlaces == 0)
	{
		sharedUpdates++;
		if (pg_atomic_fetch_add_u64(&RowMarks->places.v, n) + n >
			(uint64) pgcolumnar_row_lock_marks)
		{
			pg_atomic_fetch_sub_u64(&RowMarks->places.v, n);
			return false;
		}
		freePlaces = n;
	}
	freePlaces--;
	return true;
}

static void
row_mark_report_fast_writes(void)
{
	if (localFastWrites == 0)
		return;
	sharedUpdates++;
	pg_atomic_fetch_add_u64(&RowMarks->fastWrites.v, localFastWrites);
	localFastWrites = 0;
}

/* give back the places this backend holds and does not use, and report its fast writes */
static void
row_mark_report(void)
{
	if (RowMarks == NULL)
		return;
	if (freePlaces > 0)
	{
		sharedUpdates++;
		pg_atomic_fetch_sub_u64(&RowMarks->places.v, freePlaces);
	}
	freePlaces = 0;
	row_mark_report_fast_writes();
	fastWriteBatch = 1;
}

/* room for every prepared transaction twice: ended ones wait for a sweep */
static int
row_count_max_prepared(void)
{
	return 2 * max_prepared_xacts + 1;
}

static Size
row_mark_shared_size(void)
{
	return add_size(offsetof(RowMarkShared, prepared),
					mul_size(sizeof(RowCountPrepared), row_count_max_prepared()));
}

static Size
row_mark_size(void)
{
	Size		sz = MAXALIGN(row_mark_shared_size());

	sz = add_size(sz, hash_estimate_size(pgcolumnar_row_lock_marks,
										 sizeof(RowMarkEntry)));
	return add_size(sz, hash_estimate_size(pgcolumnar_row_lock_count_entries,
											sizeof(RowCountEntry)));
}

static void
row_mark_shmem_request(void)
{
	if (prev_shmem_request_hook)
		prev_shmem_request_hook();
	RequestAddinShmemSpace(row_mark_size());
	RequestNamedLWLockTranche("pgcolumnar row marks", ROW_MARK_PARTITIONS + 1);
}

static void
row_mark_shmem_startup(void)
{
	bool		found;
	HASHCTL		info;

	if (prev_shmem_startup_hook)
		prev_shmem_startup_hook();

	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	RowMarks = ShmemInitStruct("pgcolumnar row marks", row_mark_shared_size(), &found);
	if (!found)
	{
		RowMarks->partLocks = GetNamedLWLockTranche("pgcolumnar row marks");
		RowMarks->lock = &RowMarks->partLocks[ROW_MARK_PARTITIONS].lock;
		pg_atomic_init_u64(&RowMarks->places.v, 0);
		pg_atomic_init_u64(&RowMarks->lastSweep, 0);
		pg_atomic_init_u64(&RowMarks->sweeps, 0);
		pg_atomic_init_u32(&RowMarks->mayHold, 1);	/* not scanned yet */
		pg_atomic_init_u64(&RowMarks->overflows, 0);
		RowMarks->countInUse = 0;
		RowMarks->countOverflow = 0;
		RowMarks->recoveredScanned = false;
		RowMarks->nPrepared = 0;
		RowMarks->maxPrepared = row_count_max_prepared();
		pg_atomic_init_u64(&RowMarks->fastWrites.v, 0);
		pg_atomic_init_u64(&RowMarks->flushes, 0);
		pg_atomic_init_u64(&RowMarks->rewritePins, 0);
		memset(RowMarks->prepared, 0,
			   sizeof(RowCountPrepared) * RowMarks->maxPrepared);
	}
	memset(&info, 0, sizeof(info));
	info.keysize = sizeof(RowMarkKey);
	info.entrysize = sizeof(RowMarkEntry);
	info.num_partitions = ROW_MARK_PARTITIONS;
#if PG_VERSION_NUM >= 190000
	/* 19 takes one size: the table is fixed at its maximum anyway */
	RowMarkTable = ShmemInitHash("pgcolumnar row mark table",
								 pgcolumnar_row_lock_marks,
								 &info, HASH_ELEM | HASH_BLOBS | HASH_PARTITION);
#else
	RowMarkTable = ShmemInitHash("pgcolumnar row mark table",
								 pgcolumnar_row_lock_marks,
								 pgcolumnar_row_lock_marks,
								 &info, HASH_ELEM | HASH_BLOBS | HASH_PARTITION);
#endif
	memset(&info, 0, sizeof(info));
	info.keysize = sizeof(RowCountKey);
	info.entrysize = sizeof(RowCountEntry);
#if PG_VERSION_NUM >= 190000
	RowCountTable = ShmemInitHash("pgcolumnar row holder count",
								  pgcolumnar_row_lock_count_entries,
								  &info, HASH_ELEM | HASH_BLOBS);
#else
	RowCountTable = ShmemInitHash("pgcolumnar row holder count",
								  pgcolumnar_row_lock_count_entries,
								  pgcolumnar_row_lock_count_entries,
								  &info, HASH_ELEM | HASH_BLOBS);
#endif
	LWLockRelease(AddinShmemInitLock);
}

static void
row_mark_key(RowMarkKey *key, uint64 storageId, uint64 rowNumber)
{
	memset(key, 0, sizeof(*key));
	key->dbid = MyDatabaseId;
	key->storageId = storageId;
	key->rowNumber = rowNumber;
}

/* remove one entry if it is still the given transaction's */
static void
row_mark_remove(uint64 storageId, uint64 rowNumber, uint32 hash,
					   TransactionId xid)
{
	RowMarkKey	key;
	RowMarkEntry *e;

	row_mark_key(&key, storageId, rowNumber);
	LWLockAcquire(row_mark_lock(hash), LW_EXCLUSIVE);
	e = (RowMarkEntry *) hash_search_with_hash_value(RowMarkTable, &key, hash,
													 HASH_FIND, NULL);
	if (e != NULL && TransactionIdEquals(e->xid, xid))
	{
		(void) hash_search_with_hash_value(RowMarkTable, &key, hash,
										   HASH_REMOVE, NULL);
		freePlaces++;
	}
	LWLockRelease(row_mark_lock(hash));
}

/*
 * Remove the entries of transactions that are no longer running. A scan of the
 * table needs every partition; the caller holds none. False when it did not run.
 */
static bool
row_mark_sweep(void)
{
	HASH_SEQ_STATUS status;
	RowMarkEntry *e;
	int			i;
	TimestampTz now = GetCurrentTimestamp();
	uint64		last = pg_atomic_read_u64(&RowMarks->lastSweep);

	/*
	 * Only a transaction that ended without its callbacks leaves such an entry, and
	 * the sweep stops every writer. When live writers fill the table, one sweep a
	 * second is enough: a writer that finds no place flushes its own marks.
	 */
	if ((last != 0 && now >= (TimestampTz) last && now < (TimestampTz) last + USECS_PER_SEC) ||
		!pg_atomic_compare_exchange_u64(&RowMarks->lastSweep, &last, (uint64) now))
		return false;

	pg_atomic_fetch_add_u64(&RowMarks->sweeps, 1);
	for (i = 0; i < ROW_MARK_PARTITIONS; i++)
		LWLockAcquire(&RowMarks->partLocks[i].lock, LW_EXCLUSIVE);
	hash_seq_init(&status, RowMarkTable);
	while ((e = (RowMarkEntry *) hash_seq_search(&status)) != NULL)
	{
		if (!TransactionIdIsInProgress(e->xid))
		{
			(void) hash_search(RowMarkTable, &e->key, HASH_REMOVE, NULL);
			pg_atomic_fetch_sub_u64(&RowMarks->places.v, 1);
		}
	}
	for (i = ROW_MARK_PARTITIONS; --i >= 0;)
		LWLockRelease(&RowMarks->partLocks[i].lock);
	return true;
}

/*
 * Remove this backend's entries that match: by storage and subtransaction
 * (the flush), by subtransaction (its abort), or all (transaction end).
 */
static void
row_mark_forget(bool byStorage, uint64 storageId, bool bySubid,
				SubTransactionId subid)
{
	int			i;
	int			kept = 0;

	if (nLocals == 0)
	{
		row_mark_report();
		return;
	}
	for (i = 0; i < nLocals; i++)
	{
		LocalMark  *m = &Locals[i];

		if ((byStorage && m->storageId != storageId) ||
			(bySubid && m->subid != subid))
		{
			Locals[kept++] = *m;
			continue;
		}
		if (RowMarks != NULL)
			row_mark_remove(m->storageId, m->rowNumber, m->hash, m->xid);
	}
	nLocals = kept;
	row_mark_report();
}


/* ---------------------------------------------------------------------------
 * The holder count (#2095 step 4d)
 * ---------------------------------------------------------------------------
 */

static void
row_count_key(RowCountKey *key, Oid dbid, Oid relid)
{
	memset(key, 0, sizeof(*key));
	key->dbid = dbid;
	key->relid = relid;
}

/*
 * May a transaction hold a row tag or gate lock on relid? The caller holds the
 * partition of the mark it publishes, and reads this inside that hold. A locker
 * raises the count, takes its tag, and then reads the mark under the same partition
 * lock. If it read before this hold, its raise is visible here. If it reads after,
 * it finds the mark. So false means that every later locker will read the mark.
 */
static bool
row_count_holders(Oid relid)
{
	RowCountKey key;
	RowCountEntry *e;
	bool		holders;

	if (pg_atomic_read_u32(&RowMarks->mayHold) == 0)
		return false;			/* none on any relation */
	row_count_key(&key, MyDatabaseId, relid);
	LWLockAcquire(RowMarks->lock, LW_SHARED);
	holders = RowMarks->countOverflow > 0 || !RowMarks->recoveredScanned;
	if (!holders)
	{
		e = (RowCountEntry *) hash_search(RowCountTable, &key, HASH_FIND, NULL);
		holders = e != NULL && e->count > 0;
	}
	LWLockRelease(RowMarks->lock);
	return holders;
}

/* lower relid's count by one, removing the entry at 0 (NOREMOVEZERO). Under the lock. */
static void
row_count_lower_locked(Oid dbid, Oid relid)
{
	RowCountKey key;
	RowCountEntry *e;

	row_count_key(&key, dbid, relid);
	e = (RowCountEntry *) hash_search(RowCountTable, &key, HASH_FIND, NULL);
	if (e == NULL)
		return;
	if (--e->count <= 0)
	{
		(void) hash_search(RowCountTable, &key, HASH_REMOVE, NULL);
		RowMarks->countInUse--;
	}
}

static void
row_count_forget_local(void)
{
	countedRels = NULL;			/* TopTransactionContext frees the array */
	nCounted = 0;
	maxCounted = 0;
	countedOverflow = false;
}

/*
 * PgColumnarRowCountRaise
 *		A locker is about to take its first row tag or gate lock on relid in this
 *		transaction. Raise the count first, so that holding a tag always means the
 *		count is raised. If the table is full, raise the overflow count instead,
 *		which every writer reads as "holders exist" (COUNTFULLZERO).
 */
void
PgColumnarRowCountRaise(Oid relid)
{
	RowCountKey key;
	RowCountEntry *e;
	bool		found;
	int			i;

	if (RowMarks == NULL)
		return;
	if (countedOverflow)
		return;					/* the overflow count covers every relation */
	for (i = 0; i < nCounted; i++)
		if (countedRels[i] == relid)
			return;

	if (nCounted == maxCounted)
	{
		int			n = maxCounted == 0 ? 8 : maxCounted * 2;

		countedRels = countedRels == NULL
			? MemoryContextAlloc(TopTransactionContext, sizeof(Oid) * n)
			: repalloc(countedRels, sizeof(Oid) * n);
		maxCounted = n;
	}

	row_count_key(&key, MyDatabaseId, relid);
	LWLockAcquire(RowMarks->lock, LW_EXCLUSIVE);
	e = (RowCountEntry *) hash_search(RowCountTable, &key, HASH_FIND, NULL);
	if (e == NULL && RowMarks->countInUse < pgcolumnar_row_lock_count_entries)
	{
		e = (RowCountEntry *) hash_search(RowCountTable, &key, HASH_ENTER_NULL, &found);
		if (e != NULL)
		{
			e->count = 0;
			RowMarks->countInUse++;
		}
	}
	if (e != NULL)
	{
		e->count++;
		countedRels[nCounted++] = relid;
	}
	else
	{
		RowMarks->countOverflow++;
		countedOverflow = true;
	}
	row_count_note_locked();
	LWLockRelease(RowMarks->lock);
}

/*
 * Top-level COMMIT or ABORT: lower what this transaction raised. The local
 * list is cleared at every transaction end, so it never outlives one; the
 * local transaction id cannot tell, because it is already reset here.
 */
static void
row_count_xact_end(void)
{
	int			i;

	if (RowMarks == NULL || (nCounted == 0 && !countedOverflow))
	{
		row_count_forget_local();
		return;
	}
	LWLockAcquire(RowMarks->lock, LW_EXCLUSIVE);
	for (i = 0; i < nCounted; i++)
		row_count_lower_locked(MyDatabaseId, countedRels[i]);
	if (countedOverflow)
		RowMarks->countOverflow--;
	row_count_note_locked();
	LWLockRelease(RowMarks->lock);
	row_count_forget_local();
}

/*
 * The transaction prepares (PREPDEC). Its counts stay raised: record its xid and
 * relations in a slot, so a sweep can lower them once the xid ends. Past
 * ROW_COUNT_PREPARED_RELS relations, the slot raises the overflow count instead,
 * in the same hold, so no count reads 0 in between.
 */
static void
row_count_prepare(void)
{
	TransactionId xid;
	RowCountPrepared *slot = NULL;
	int			i;

	if (RowMarks == NULL || (nCounted == 0 && !countedOverflow))
	{
		row_count_forget_local();
		return;
	}
	xid = GetTopTransactionId();	/* PrepareTransaction assigned it first */

	/*
	 * Every slot used: sweep the slots of prepared transactions that have
	 * ended, and look again (review 4d, should-fix 3). Only a writer swept
	 * before, so prepared lockers with no writer between them filled the
	 * slots, and the last one's count stayed raised until a restart.
	 */
	LWLockAcquire(RowMarks->lock, LW_SHARED);
	for (i = 0; i < RowMarks->maxPrepared && slot == NULL; i++)
		if (!TransactionIdIsValid(RowMarks->prepared[i].xid))
			slot = &RowMarks->prepared[i];
	LWLockRelease(RowMarks->lock);
	if (slot == NULL && row_count_sweep_ended())
		elog(DEBUG1, "columnar: PREPARE swept the slots of ended prepared transactions");

	slot = NULL;
	LWLockAcquire(RowMarks->lock, LW_EXCLUSIVE);
	for (i = 0; i < RowMarks->maxPrepared && slot == NULL; i++)
		if (!TransactionIdIsValid(RowMarks->prepared[i].xid))
			slot = &RowMarks->prepared[i];
	if (slot == NULL)
	{
		/*
		 * Every slot holds a prepared transaction not swept yet. Keep the counts
		 * raised for good, which only costs the fast path, and say so.
		 */
		row_count_note_locked();
		LWLockRelease(RowMarks->lock);
		ereport(WARNING,
				(errmsg("columnar: no slot to record a prepared transaction's row-lock count"),
				 errdetail("Writers of the tables it locked use the slow path until the server restarts.")));
		row_count_forget_local();
		return;
	}
	slot->xid = xid;
	slot->dbid = MyDatabaseId;
	slot->all = countedOverflow;
	slot->nrels = 0;
	for (i = 0; i < nCounted; i++)
	{
		if (slot->nrels < ROW_COUNT_PREPARED_RELS)
			slot->relids[slot->nrels++] = countedRels[i];
		else
		{
			if (!slot->all)
			{
				RowMarks->countOverflow++;
				slot->all = true;
			}
			row_count_lower_locked(MyDatabaseId, countedRels[i]);
		}
	}
	RowMarks->nPrepared++;
	row_count_note_locked();
	LWLockRelease(RowMarks->lock);
	row_count_forget_local();
}

/* lower the counts of a prepared slot whose xid has ended; under the lock */
static void
row_count_release_slot_locked(RowCountPrepared *slot)
{
	int			i;

	for (i = 0; i < slot->nrels; i++)
		row_count_lower_locked(slot->dbid, slot->relids[i]);
	if (slot->all)
		RowMarks->countOverflow--;
	memset(slot, 0, sizeof(*slot));
	RowMarks->nPrepared--;
}

/*
 * After a restart the prepared transactions hold their row tags again, through
 * lock_twophase_recover, but the count is new. Until one writer has scanned for
 * them, every writer takes the slow path. The scan runs outside the mark lock;
 * each recovered holder gets a slot that raises the overflow count, which stays
 * until its xid ends (NORECOVERSCAN). Two first writers may race: a xid already
 * in a slot is not added twice.
 */
static void
row_count_recovered_scan(void)
{
	LockData   *ld = GetLockStatusData();
	TransactionId *xids = palloc(sizeof(TransactionId) * Max(ld->nelements, 1));
	int			nxids = 0;
	int			i;
	int			j;

	for (i = 0; i < ld->nelements; i++)
	{
		LockInstanceData *li = &ld->locks[i];
		VirtualTransactionId vxid;

		if (li->locktag.locktag_type != LOCKTAG_ADVISORY ||
			(li->locktag.locktag_field4 != PGCOLUMNAR_LOCKCLASS_ROW_TAG &&
			 li->locktag.locktag_field4 != PGCOLUMNAR_LOCKCLASS_ROW_GATE) ||
			li->holdMask == 0 || li->pid != 0)
			continue;
#if PG_VERSION_NUM >= 170000
		vxid = li->vxid;
#else
		vxid.backendId = li->backend;
		vxid.localTransactionId = li->lxid;
#endif
		if (!VirtualTransactionIdIsRecoveredPreparedXact(vxid))
			continue;			/* prepared in this run: counted at PREPARE */
		for (j = 0; j < nxids; j++)
			if (xids[j] == (TransactionId) vxid.localTransactionId)
				break;
		if (j == nxids)
			xids[nxids++] = (TransactionId) vxid.localTransactionId;
	}

	LWLockAcquire(RowMarks->lock, LW_EXCLUSIVE);
	if (!RowMarks->recoveredScanned)
	{
		for (j = 0; j < nxids; j++)
		{
			RowCountPrepared *slot = NULL;
			bool		have = false;

			for (i = 0; i < RowMarks->maxPrepared; i++)
			{
				if (TransactionIdEquals(RowMarks->prepared[i].xid, xids[j]))
					have = true;
				else if (slot == NULL && !TransactionIdIsValid(RowMarks->prepared[i].xid))
					slot = &RowMarks->prepared[i];
			}
			if (have)
				continue;
			RowMarks->countOverflow++;
			if (slot == NULL)
				continue;		/* kept raised for good: only the fast path is lost */
			slot->xid = xids[j];
			slot->dbid = InvalidOid;
			slot->all = true;
			slot->nrels = 0;
			RowMarks->nPrepared++;
		}
		RowMarks->recoveredScanned = true;
	}
	row_count_note_locked();
	LWLockRelease(RowMarks->lock);
	pfree(xids);
}

/*
 * PgColumnarRowCountRaisedByMe
 *		Has this transaction raised relid's count, so that it may hold a row
 *		lock there? A cheap test before a lookup of the lock itself.
 */
bool
PgColumnarRowCountRaisedByMe(Oid relid)
{
	int			i;

	if (countedOverflow)
		return true;
	for (i = 0; i < nCounted; i++)
		if (countedRels[i] == relid)
			return true;
	return false;
}

/*
 * PgColumnarRowCountBeforeWrite
 *		A writer is about to publish a mark. Once per command: count recovered
 *		prepared transactions if no one has yet, and lower the counts of prepared
 *		transactions that have ended.
 */
void
PgColumnarRowCountBeforeWrite(void)
{
	bool		scanned;
	int			nprep;

	if (RowMarks == NULL)
		return;
	if (sweptLxid == PGC_MY_LXID && sweptCid == GetCurrentCommandId(false))
		return;
	sweptLxid = PGC_MY_LXID;
	sweptCid = GetCurrentCommandId(false);

	LWLockAcquire(RowMarks->lock, LW_SHARED);
	scanned = RowMarks->recoveredScanned;
	nprep = RowMarks->nPrepared;
	LWLockRelease(RowMarks->lock);
	if (!scanned)
		row_count_recovered_scan();
	if (nprep > 0)
		(void) row_count_sweep_ended();
}

/*
 * row_count_sweep_ended
 *		Lower the counts of prepared transactions whose xid has ended. Each xid
 *		is tested outside the mark lock (PREPINPROGRESS); only the lowering takes
 *		it, in a short hold. Returns true if it freed a slot.
 */
static bool
row_count_sweep_ended(void)
{
	TransactionId ended[64];
	int			nended = 0;
	int			nfreed = 0;
	int			i;

	{
		TransactionId *xids = palloc(sizeof(TransactionId) * RowMarks->maxPrepared);
		int			n = 0;

		LWLockAcquire(RowMarks->lock, LW_SHARED);
		for (i = 0; i < RowMarks->maxPrepared; i++)
			if (TransactionIdIsValid(RowMarks->prepared[i].xid))
				xids[n++] = RowMarks->prepared[i].xid;
		LWLockRelease(RowMarks->lock);
		for (i = 0; i < n && nended < lengthof(ended); i++)
			if (!TransactionIdIsInProgress(xids[i]))
				ended[nended++] = xids[i];
		pfree(xids);
	}
	if (nended == 0)
		return false;

	LWLockAcquire(RowMarks->lock, LW_EXCLUSIVE);
	for (i = 0; i < RowMarks->maxPrepared; i++)
	{
		int			j;

		for (j = 0; j < nended; j++)
			if (TransactionIdEquals(RowMarks->prepared[i].xid, ended[j]))
			{
				row_count_release_slot_locked(&RowMarks->prepared[i]);
				nfreed++;
				break;
			}
	}
	row_count_note_locked();
	LWLockRelease(RowMarks->lock);
	return nfreed > 0;
}

/*
 * A writer wrote a row without the tag test. The first is reported at once, so that
 * pgcolumnar.row_lock_holder_usage() shows a single write while it is open. Then
 * they go in batches that double, up to 64.
 */
void
PgColumnarRowCountFastWrite(void)
{
	if (RowMarks == NULL || ++localFastWrites < fastWriteBatch)
		return;
	row_mark_report_fast_writes();
	fastWriteBatch = Min(fastWriteBatch * 2, 64);
}

static void
row_mark_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_PARALLEL_ABORT:
			row_mark_forget(false, 0, false, InvalidSubTransactionId);
			row_count_xact_end();
			break;
		case XACT_EVENT_PRE_PREPARE:
			row_count_prepare();
			break;
		case XACT_EVENT_PREPARE:
			row_mark_forget(false, 0, false, InvalidSubTransactionId);
			break;
		default:
			break;
	}
}

static void
row_mark_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
						  SubTransactionId parentSubid, void *arg)
{
	int			i;

	switch (event)
	{
		case SUBXACT_EVENT_ABORT_SUB:
			row_mark_forget(false, 0, true, mySubid);
			break;
		case SUBXACT_EVENT_COMMIT_SUB:
			for (i = 0; i < nLocals; i++)
				if (Locals[i].subid == mySubid)
					Locals[i].subid = parentSubid;
			break;
		default:
			break;
	}
}

/* _PG_init */
void
PgColumnarRowMarkInit(void)
{
	DefineCustomIntVariable("pgcolumnar.row_lock_marks",
							"Entries in the shared table of unflushed row marks.",
							"A writer whose marks do not fit flushes them to the catalog instead.",
							&pgcolumnar_row_lock_marks,
							65536, 1, INT_MAX / 2,
							PGC_POSTMASTER,
							0,
							NULL, NULL, NULL);

	DefineCustomIntVariable("pgcolumnar.row_lock_count_entries",
							"Relations the shared holder count tracks (#2095 step 4d).",
							"Past it, a locker raises one overflow count that sends every writer to the slow path until it ends.",
							&pgcolumnar_row_lock_count_entries,
							1024, 1, INT_MAX / 2,
							PGC_POSTMASTER,
							0,
							NULL, NULL, NULL);

	RegisterXactCallback(row_mark_xact_callback, NULL);
	RegisterSubXactCallback(row_mark_subxact_callback, NULL);

	if (!process_shared_preload_libraries_in_progress)
		return;
	prev_shmem_request_hook = shmem_request_hook;
	shmem_request_hook = row_mark_shmem_request;
	prev_shmem_startup_hook = shmem_startup_hook;
	shmem_startup_hook = row_mark_shmem_startup;
}

bool
PgColumnarRowMarkAvailable(void)
{
	return RowMarks != NULL;
}

/*
 * PgColumnarRowMarkPublish
 *		Publish the current subtransaction's mark of a row. False when the table
 *		is full even after a sweep: the caller then flushes its marks of the
 *		storage and calls PgColumnarRowMarkCountOverflow.
 *
 *		takeover: a writer the caller knows waits behind the caller's own row
 *		lock, still before its tag test (PgColumnarRowTagHeldAgainst). Its entry
 *		becomes the caller's. That writer gives its mark back when its test
 *		fails, and its withdrawal removes only an entry that is still its own
 *		(#2471 review, B3). InvalidTransactionId takes over nothing.
 */
bool
PgColumnarRowMarkPublish(uint64 storageId, uint64 rowNumber, uint8 kind,
						 TransactionId *owner, Oid relid, bool *holders,
						 TransactionId takeover)
{
	TransactionId xid;
	RowMarkKey	key;
	RowMarkEntry *e;
	uint32		hash;
	bool		found;
	bool		swept = false;

	*owner = InvalidTransactionId;
	*holders = true;
	if (RowMarks == NULL)
		return true;

	xid = GetCurrentTransactionId();
	row_mark_key(&key, storageId, rowNumber);
	hash = get_hash_value(RowMarkTable, &key);	/* before the lock */

	/* room first, so a failed append publishes nothing */
	if (nLocals == maxLocals)
	{
		int			n = maxLocals == 0 ? 256 : maxLocals * 2;

		Locals = Locals == NULL
			? MemoryContextAlloc(TopMemoryContext, sizeof(LocalMark) * n)
			: repalloc(Locals, sizeof(LocalMark) * n);
		maxLocals = n;
	}

	PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_PUBLISH);
	for (;;)
	{
		/* a place in the table first, kept for the next row if this one has an entry */
		bool		room = row_mark_take_place();

		LWLockAcquire(row_mark_lock(hash), LW_EXCLUSIVE);
		found = true;
		e = (RowMarkEntry *) hash_search_with_hash_value(RowMarkTable, &key, hash,
														 room ? HASH_ENTER_NULL : HASH_FIND,
														 &found);
		if (room && (e == NULL || found))
			freePlaces++;
		if (e != NULL)
			break;
		LWLockRelease(row_mark_lock(hash));
		if (swept || !row_mark_sweep())
			return false;
		swept = true;
	}
	/* the count, read in the hold that publishes (COUNTBEFOREPUB) */
	*holders = row_count_holders(relid);
	if (!found)
		;						/* a new entry */
	else if (!TransactionIdIsCurrentTransactionId(e->xid) &&
			 !(TransactionIdIsValid(takeover) && TransactionIdEquals(e->xid, takeover)) &&
			 TransactionIdIsInProgress(e->xid))
	{
		/*
		 * Another transaction still writing this row owns the entry (#2095
		 * review, finding 1). Taking it over would let this transaction's
		 * rollback remove it, and a locker would then miss the open writer.
		 * The caller waits on the owner instead, as heap's writer does.
		 */
		*owner = e->xid;
		LWLockRelease(row_mark_lock(hash));
		return false;
	}
	e->xid = xid;
	e->kind = kind;
	e->forward = 0;
	LWLockRelease(row_mark_lock(hash));

	Locals[nLocals].storageId = storageId;
	Locals[nLocals].rowNumber = rowNumber;
	Locals[nLocals].xid = xid;
	Locals[nLocals].hash = hash;
	Locals[nLocals].subid = GetCurrentSubTransactionId();
	nLocals++;
	return true;
}

void
PgColumnarRowMarkCountOverflow(void)
{
	if (RowMarks != NULL)
		pg_atomic_fetch_add_u64(&RowMarks->overflows, 1);
}

/*
 * PgColumnarRowMarkNoteFlush
 *		Advance the flush counter once the flush holds every chunk-group lock
 *		and before it writes any delete_vector row (#2474 review). A writer
 *		that overflowed RowMarkTable never inserted into the shared table, so
 *		counting here invalidates pgcolumnar_wait_flushed_mark's free-group
 *		cache before the catalog row becomes visible.
 */
void
PgColumnarRowMarkNoteFlush(void)
{
	if (RowMarks != NULL)
		pg_atomic_fetch_add_u64(&RowMarks->flushes, 1);
}

/*
 * PgColumnarRowMarkFlushed
 *		The flush of this backend's marks of a storage under a subtransaction
 *		wrote its catalog row: remove those entries.
 */
void
PgColumnarRowMarkFlushed(uint64 storageId, SubTransactionId subid)
{
	/*
	 * Counted again before the entries go, so a writer that then finds no
	 * entry for a row reads a fresh count (the table's LWLock orders the two),
	 * and tests the group's lock again (step 6 review, F1).
	 */
	if (RowMarks != NULL)
		pg_atomic_fetch_add_u64(&RowMarks->flushes, 1);
	row_mark_forget(true, storageId, true, subid);
}

/*
 * PgColumnarRowMarkFlushCount
 *		How many flushes have removed entries since the server started.
 */
uint64
PgColumnarRowMarkFlushCount(void)
{
	return RowMarks != NULL ? pg_atomic_read_u64(&RowMarks->flushes) : 0;
}

/*
 * PgColumnarRowMarkNoteRewritePin
 *		An online rewrite has just taken a group's pin (#2471 review, B2).
 *		Counted with a full barrier (the atomic add) once the pin is held, so a
 *		writer that read the count before it is granted has an older count. pgcolumnar_write_live's
 *		liveness memo keeps the count it read before its pin pass, and answers
 *		from the memo only while the count stands: a rewrite holds its pins to
 *		commit without moving the xact completion count the memo also keys on.
 */
void
PgColumnarRowMarkNoteRewritePin(void)
{
	if (RowMarks != NULL)
		pg_atomic_fetch_add_u64(&RowMarks->rewritePins, 1);
}

/*
 * PgColumnarRowMarkRewritePinCount
 *		How many group pins online rewrites have taken since the server started.
 *		The read barrier keeps the load after the caller's earlier reads (the
 *		latest snapshot, whose ProcArrayLock is a full barrier already); it is a
 *		compiler barrier only on x86. 0 without the shared table: the memo is
 *		then never kept (pgcolumnar_write_live).
 */
uint64
PgColumnarRowMarkRewritePinCount(void)
{
	if (RowMarks == NULL)
		return 0;
	pg_read_barrier();
	return pg_atomic_read_u64(&RowMarks->rewritePins);
}

/*
 * PgColumnarRowMarkLookup
 *		The published mark of a row, if any: its xid, its kind and, for an
 *		UPDATE, the new version's row number once set (0 before). The xid may
 *		have ended; the caller decides.
 */
bool
PgColumnarRowMarkLookup(uint64 storageId, uint64 rowNumber,
						TransactionId *xid, uint8 *kind, uint64 *forward)
{
	RowMarkKey	key;
	RowMarkEntry *e;
	uint32		hash;
	bool		found = false;

	if (RowMarks == NULL)
		return false;
	row_mark_key(&key, storageId, rowNumber);
	hash = get_hash_value(RowMarkTable, &key);	/* before the lock */
	LWLockAcquire(row_mark_lock(hash), LW_SHARED);
	e = (RowMarkEntry *) hash_search_with_hash_value(RowMarkTable, &key, hash,
													 HASH_FIND, NULL);
	if (e != NULL)
	{
		*xid = e->xid;
		*kind = e->kind;
		if (forward != NULL)
			*forward = e->forward;
		found = true;
	}
	LWLockRelease(row_mark_lock(hash));
	return found;
}

/*
 * PgColumnarRowMarkWithdraw
 *		Remove this transaction's published mark of a row, which its writer
 *		took back (#2425, E4: PgColumnarUnmarkRowDeleted). A backend that saw
 *		the entry and waits on this transaction's xid reads the row again when
 *		it wakes: the mark it saw says nothing once it is gone.
 */
void
PgColumnarRowMarkWithdraw(uint64 storageId, uint64 rowNumber)
{
	TransactionId xid = GetCurrentTransactionIdIfAny();
	int			i;

	for (i = nLocals - 1; i >= 0; i--)
	{
		if (Locals[i].storageId != storageId || Locals[i].rowNumber != rowNumber ||
			!TransactionIdEquals(Locals[i].xid, xid))
			continue;
		if (RowMarks != NULL)
		{
			row_mark_remove(storageId, rowNumber, Locals[i].hash, xid);
		}
		Locals[i] = Locals[nLocals - 1];
		nLocals--;
		/* the caller may wait next: leave its places to the others */
		row_mark_report();
		return;
	}
}

/*
 * PgColumnarRowMarkStillMine
 *		Is this transaction's published mark of a row still its own entry? A
 *		row lock's holder that wrote the row took it over while this writer
 *		waited to test the holder's lock (#2471 review, B3). True when there is
 *		no shared table.
 */
bool
PgColumnarRowMarkStillMine(uint64 storageId, uint64 rowNumber)
{
	TransactionId xid;
	uint8		kind;

	if (RowMarks == NULL)
		return true;
	return PgColumnarRowMarkLookup(storageId, rowNumber, &xid, &kind, NULL) &&
		TransactionIdEquals(xid, GetCurrentTransactionIdIfAny());
}

/*
 * PgColumnarRowMarkSetForward
 *		Record the new version of a row this backend's UPDATE marked (#2095,
 *		section 6). Set before the writer captures the old row's tag holders,
 *		under the lock a locker reads with: a locker that reads the mark after
 *		the capture finds the pointer. False when the mark is not published,
 *		because the table was full and the mark went straight to the catalog.
 */
bool
PgColumnarRowMarkSetForward(uint64 storageId, uint64 rowNumber, uint64 forward,
							Oid relid, bool *holders)
{
	RowMarkKey	key;
	RowMarkEntry *e;
	uint32		hash;
	bool		found = false;

	*holders = true;
	if (RowMarks == NULL)
		return false;
	row_mark_key(&key, storageId, rowNumber);
	hash = get_hash_value(RowMarkTable, &key);	/* before the lock */
	LWLockAcquire(row_mark_lock(hash), LW_EXCLUSIVE);
	/* read again with the pointer: a locker that raised since gets captured (NOREREAD) */
	*holders = row_count_holders(relid);
	e = (RowMarkEntry *) hash_search_with_hash_value(RowMarkTable, &key, hash,
													 HASH_FIND, NULL);
	if (e != NULL && TransactionIdEquals(e->xid, GetCurrentTransactionIdIfAny()))
	{
		e->forward = forward;
		found = true;
	}
	LWLockRelease(row_mark_lock(hash));
	return found;
}

PG_FUNCTION_INFO_V1(pgcolumnar_row_lock_holder_usage);

/*
 * pgcolumnar.row_lock_holder_usage(): relations_counted, overflow, fast_writes,
 * prepared_entries (#2095 step 4d)
 */
Datum
pgcolumnar_row_lock_holder_usage(PG_FUNCTION_ARGS)
{
	TupleDesc	tupdesc;
	Datum		values[4];
	bool		nulls[4] = {false, false, false, false};

	if (RowMarks == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("columnar: the shared table of row marks is not loaded"),
				 errhint("Add pgcolumnar to shared_preload_libraries and restart the server.")));
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	LWLockAcquire(RowMarks->lock, LW_SHARED);
	values[0] = Int64GetDatum(RowMarks->countInUse);
	values[1] = Int64GetDatum(RowMarks->countOverflow);
	values[3] = Int64GetDatum((int64) RowMarks->nPrepared);
	LWLockRelease(RowMarks->lock);
	row_mark_report();
	values[2] = Int64GetDatum((int64) pg_atomic_read_u64(&RowMarks->fastWrites.v));

	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}

PG_FUNCTION_INFO_V1(pgcolumnar_row_lock_mark_usage);

/* pgcolumnar.row_lock_mark_usage(): entries_in_use, overflow_flushes */
Datum
pgcolumnar_row_lock_mark_usage(PG_FUNCTION_ARGS)
{
	TupleDesc	tupdesc;
	Datum		values[2];
	bool		nulls[2] = {false, false};

	if (RowMarks == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("columnar: the shared table of row marks is not loaded"),
				 errhint("Add pgcolumnar to shared_preload_libraries and restart the server.")));
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	row_mark_report();
	values[0] = Int64GetDatum((int64) pg_atomic_read_u64(&RowMarks->places.v));
	values[1] = Int64GetDatum((int64) pg_atomic_read_u64(&RowMarks->overflows));

	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}

PG_FUNCTION_INFO_V1(pgcolumnar_debug_row_mark_cost);

/*
 * What a writer's marks cost the others (#2597), for the tests, which bind this
 * themselves: how many different locks cover rows 1 to 1000 of one storage, how often
 * this backend changed a shared counter, how many snapshots it took to test rows for
 * liveness, and how many sweeps the server ran. A timing would show the same and fail
 * on a busy machine.
 */
Datum
pgcolumnar_debug_row_mark_cost(PG_FUNCTION_ARGS)
{
	bool		seen[ROW_MARK_PARTITIONS] = {false};
	int			locks = 0;
	uint64		row;

	if (RowMarks == NULL)
		PG_RETURN_NULL();
	for (row = 1; row <= 1000; row++)
	{
		RowMarkKey	key;
		int			part;

		row_mark_key(&key, 1, row);
		part = (int) ((LWLockPadded *) row_mark_lock(get_hash_value(RowMarkTable, &key)) -
					  RowMarks->partLocks);
		if (!seen[part])
			locks++;
		seen[part] = true;
	}
	PG_RETURN_TEXT_P(cstring_to_text(psprintf("%d|" UINT64_FORMAT "|" UINT64_FORMAT "|" UINT64_FORMAT,
											  locks, sharedUpdates,
											  PgColumnarWriteLiveSnapshots(),
											  pg_atomic_read_u64(&RowMarks->sweeps))));
}
