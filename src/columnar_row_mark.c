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

typedef struct RowMarkShared
{
	LWLock	   *lock;
	int64		inUse;			/* under lock */
	pg_atomic_uint64 overflows;
} RowMarkShared;

/* a mark this backend published and has not removed yet */
typedef struct LocalMark
{
	uint64		storageId;
	uint64		rowNumber;
	TransactionId xid;
	SubTransactionId subid;
} LocalMark;

static RowMarkShared *RowMarks = NULL;
static HTAB *RowMarkTable = NULL;
static shmem_request_hook_type prev_shmem_request_hook = NULL;
static shmem_startup_hook_type prev_shmem_startup_hook = NULL;

static LocalMark *Locals = NULL;
static int	nLocals = 0;
static int	maxLocals = 0;

static Size
row_mark_size(void)
{
	return add_size(MAXALIGN(sizeof(RowMarkShared)),
					hash_estimate_size(pgcolumnar_row_lock_marks,
									   sizeof(RowMarkEntry)));
}

static void
row_mark_shmem_request(void)
{
	if (prev_shmem_request_hook)
		prev_shmem_request_hook();
	RequestAddinShmemSpace(row_mark_size());
	RequestNamedLWLockTranche("pgcolumnar row marks", 1);
}

static void
row_mark_shmem_startup(void)
{
	bool		found;
	HASHCTL		info;

	if (prev_shmem_startup_hook)
		prev_shmem_startup_hook();

	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	RowMarks = ShmemInitStruct("pgcolumnar row marks", sizeof(RowMarkShared), &found);
	if (!found)
	{
		RowMarks->lock = &(GetNamedLWLockTranche("pgcolumnar row marks"))->lock;
		RowMarks->inUse = 0;
		pg_atomic_init_u64(&RowMarks->overflows, 0);
	}
	memset(&info, 0, sizeof(info));
	info.keysize = sizeof(RowMarkKey);
	info.entrysize = sizeof(RowMarkEntry);
#if PG_VERSION_NUM >= 190000
	/* 19 takes one size: the table is fixed at its maximum anyway */
	RowMarkTable = ShmemInitHash("pgcolumnar row mark table",
								 pgcolumnar_row_lock_marks,
								 &info, HASH_ELEM | HASH_BLOBS);
#else
	RowMarkTable = ShmemInitHash("pgcolumnar row mark table",
								 pgcolumnar_row_lock_marks,
								 pgcolumnar_row_lock_marks,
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

/* remove one entry if it is still the given transaction's; under the lock */
static void
row_mark_remove_locked(uint64 storageId, uint64 rowNumber, TransactionId xid)
{
	RowMarkKey	key;
	RowMarkEntry *e;

	row_mark_key(&key, storageId, rowNumber);
	e = (RowMarkEntry *) hash_search(RowMarkTable, &key, HASH_FIND, NULL);
	if (e != NULL && TransactionIdEquals(e->xid, xid))
	{
		(void) hash_search(RowMarkTable, &key, HASH_REMOVE, NULL);
		RowMarks->inUse--;
	}
}

/* remove the entries of transactions that are no longer running; under the lock */
static void
row_mark_sweep_locked(void)
{
	HASH_SEQ_STATUS status;
	RowMarkEntry *e;

	hash_seq_init(&status, RowMarkTable);
	while ((e = (RowMarkEntry *) hash_seq_search(&status)) != NULL)
	{
		if (!TransactionIdIsInProgress(e->xid))
		{
			(void) hash_search(RowMarkTable, &e->key, HASH_REMOVE, NULL);
			RowMarks->inUse--;
		}
	}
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
		return;
	if (RowMarks != NULL)
		LWLockAcquire(RowMarks->lock, LW_EXCLUSIVE);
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
			row_mark_remove_locked(m->storageId, m->rowNumber, m->xid);
	}
	if (RowMarks != NULL)
		LWLockRelease(RowMarks->lock);
	nLocals = kept;
}

static void
row_mark_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PREPARE:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_PARALLEL_ABORT:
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
 */
bool
PgColumnarRowMarkPublish(uint64 storageId, uint64 rowNumber, uint8 kind,
						 TransactionId *owner)
{
	TransactionId xid;
	RowMarkKey	key;
	RowMarkEntry *e;
	bool		found;

	*owner = InvalidTransactionId;
	if (RowMarks == NULL)
		return true;

	xid = GetCurrentTransactionId();
	row_mark_key(&key, storageId, rowNumber);

	/* room first, so a failed append publishes nothing */
	if (nLocals == maxLocals)
	{
		int			n = maxLocals == 0 ? 256 : maxLocals * 2;

		Locals = Locals == NULL
			? MemoryContextAlloc(TopMemoryContext, sizeof(LocalMark) * n)
			: repalloc(Locals, sizeof(LocalMark) * n);
		maxLocals = n;
	}

	LWLockAcquire(RowMarks->lock, LW_EXCLUSIVE);
	e = (RowMarkEntry *) hash_search(RowMarkTable, &key, HASH_FIND, NULL);
	if (e == NULL)
	{
		if (RowMarks->inUse >= pgcolumnar_row_lock_marks)
			row_mark_sweep_locked();
		if (RowMarks->inUse >= pgcolumnar_row_lock_marks)
		{
			LWLockRelease(RowMarks->lock);
			return false;
		}
		e = (RowMarkEntry *) hash_search(RowMarkTable, &key, HASH_ENTER_NULL, &found);
		if (e == NULL)
		{
			LWLockRelease(RowMarks->lock);
			return false;
		}
		RowMarks->inUse++;
	}
	else if (!TransactionIdIsCurrentTransactionId(e->xid) &&
			 TransactionIdIsInProgress(e->xid))
	{
		/*
		 * Another transaction still writing this row owns the entry (#2095
		 * review, finding 1). Taking it over would let this transaction's
		 * rollback remove it, and a locker would then miss the open writer.
		 * The caller waits on the owner instead, as heap's writer does.
		 */
		*owner = e->xid;
		LWLockRelease(RowMarks->lock);
		return false;
	}
	e->xid = xid;
	e->kind = kind;
	e->forward = 0;
	LWLockRelease(RowMarks->lock);

	Locals[nLocals].storageId = storageId;
	Locals[nLocals].rowNumber = rowNumber;
	Locals[nLocals].xid = xid;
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
 * PgColumnarRowMarkFlushed
 *		The flush of this backend's marks of a storage under a subtransaction
 *		wrote its catalog row: remove those entries.
 */
void
PgColumnarRowMarkFlushed(uint64 storageId, SubTransactionId subid)
{
	row_mark_forget(true, storageId, true, subid);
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
	bool		found = false;

	if (RowMarks == NULL)
		return false;
	row_mark_key(&key, storageId, rowNumber);
	LWLockAcquire(RowMarks->lock, LW_SHARED);
	e = (RowMarkEntry *) hash_search(RowMarkTable, &key, HASH_FIND, NULL);
	if (e != NULL)
	{
		*xid = e->xid;
		*kind = e->kind;
		if (forward != NULL)
			*forward = e->forward;
		found = true;
	}
	LWLockRelease(RowMarks->lock);
	return found;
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
PgColumnarRowMarkSetForward(uint64 storageId, uint64 rowNumber, uint64 forward)
{
	RowMarkKey	key;
	RowMarkEntry *e;
	bool		found = false;

	if (RowMarks == NULL)
		return false;
	row_mark_key(&key, storageId, rowNumber);
	LWLockAcquire(RowMarks->lock, LW_EXCLUSIVE);
	e = (RowMarkEntry *) hash_search(RowMarkTable, &key, HASH_FIND, NULL);
	if (e != NULL && TransactionIdEquals(e->xid, GetCurrentTransactionIdIfAny()))
	{
		e->forward = forward;
		found = true;
	}
	LWLockRelease(RowMarks->lock);
	return found;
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

	LWLockAcquire(RowMarks->lock, LW_SHARED);
	values[0] = Int64GetDatum(RowMarks->inUse);
	LWLockRelease(RowMarks->lock);
	values[1] = Int64GetDatum((int64) pg_atomic_read_u64(&RowMarks->overflows));

	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}
