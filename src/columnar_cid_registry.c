/*-------------------------------------------------------------------------
 *
 * columnar_cid_registry.c
 *		Which command of this transaction wrote each row and delete mark that
 *		this backend flushed to the catalog (#2247).
 *
 * Heap hides a row from the command that wrote it, and from earlier commands,
 * by comparing the row's cmin with the snapshot's curcid. A columnar row has no
 * cmin of its own: its row group is a catalog row written when the buffer is
 * flushed, under whatever command is current then, and a delete mark is a bit
 * in a bitmap that later commands merge into. So a scan cannot learn from the
 * catalog which command wrote a row or a mark of its own transaction.
 *
 * The write buffer and the delete-mark buffer record the writer's command id
 * (columnar_write_state.c, columnar_delete_vector.c). When they flush, they
 * register here which rows and which marks each command wrote. A fetch then
 * hides a row or a mark that this transaction wrote under a command id at or
 * above its snapshot's curcid, exactly as heap would. A row or mark not in the
 * registry was written by another transaction, or by a path that records no
 * command id, and its visibility is the catalog's alone, as before.
 *
 * Non-MVCC snapshots (dirty, self, any) see every write, as they do on heap:
 * the unique check and the trigger re-fetch depend on that.
 *
 * A mark is stored as the rows it marked, not as its row group's bitmap: a
 * single-row DELETE in a loop registers a few bytes, not a group-sized mask
 * (review of #2269). A dense set is kept as a bitmap over the span it covers,
 * whichever is smaller.
 *
 * PARALLEL WORKERS GET A COPY. A STABLE function's query runs under its
 * caller's snapshot and may run in parallel, so a worker can need to hide the
 * caller's writes (review of #2269). Before workers can start -- at the start
 * of a plan that may run in parallel, and again when a parallel scan sets up
 * its shared memory -- the leader serializes the registry into a DSM segment
 * and publishes the segment's handle in a shared-memory slot of its own. A
 * worker reads its lock-group leader's slot and loads the copy before it
 * consults the registry, so it filters exactly as the leader does. The slots
 * need shared_preload_libraries, which pgColumnar requires; without it a
 * leader refuses a parallel plan that would need the copy (see
 * PgColumnarCidRegistryPublish).
 *
 * Written fresh for pgColumnar.
 *
 *-------------------------------------------------------------------------
 */
#include "columnar.h"

#include "columnar_cid_registry.h"
#include "access/parallel.h"
#include "access/twophase.h"
#include "access/xact.h"
#include "executor/execdesc.h"
#include "miscadmin.h"
#include "storage/dsm.h"
#include "storage/ipc.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"
#include "utils/resowner.h"
#include "utils/snapmgr.h"

/* rows [firstRow, firstRow + nrows) of a storage, written by command `cid` */
typedef struct CidRowRun
{
	uint64		storageId;
	uint64		firstRow;
	uint64		nrows;
	CommandId	cid;
	SubTransactionId subid;		/* the subtransaction the flush ran under */
} CidRowRun;

/*
 * The rows one flush marked deleted under command `cid`, all at or above `base`
 * and below base + span. Dense: a bitmap of span bits, bit i = base + i.
 * Otherwise: n sorted offsets from base.
 */
typedef struct CidMarkSet
{
	uint64		storageId;
	uint64		base;
	uint32		span;
	uint32		n;
	bool		dense;
	CommandId	cid;
	SubTransactionId subid;
	char	   *bits;			/* dense: (span + 7) / 8 bytes */
	uint32	   *offsets;		/* sparse: n entries */
} CidMarkSet;

/*
 * The rows of the small mark sets again, by row number. An index scan asks about
 * every old version of a row that this transaction updated many times, and each
 * version's mark is a set of its own, so a walk of CidMarkSets for each version
 * costs the square of their number. A set of more than CID_MARK_HASH_MAX rows is
 * not in here but in CidLargeMarks: a miss means "not in a small set". A parallel
 * worker's copy has no hash, and all its sets are in CidLargeMarks.
 */
#define CID_MARK_HASH_MAX	64

typedef struct CidMarkKey
{
	uint64		storageId;
	uint64		rowNumber;
} CidMarkKey;

typedef struct CidMarkEntry
{
	CidMarkKey	key;			/* hash key, first */
	CommandId	cid;
} CidMarkEntry;

static HTAB *CidMarkHash = NULL;

/*
 * The mark sets that are not in CidMarkHash, by the stretches of CID_MARK_STRETCH row
 * numbers that they have rows in. A walk of all of them for each row costs the square
 * of their number (#2684). A transaction marks a row at most once, so the sets of a
 * stretch are few, however many there are in all.
 */
#define CID_MARK_STRETCH	1024

typedef struct CidLargeMarkKey
{
	uint64		storageId;
	uint64		stretch;		/* row number / CID_MARK_STRETCH */
} CidLargeMarkKey;

typedef struct CidLargeMarkEntry
{
	CidLargeMarkKey key;		/* hash key, first */
	List	   *sets;			/* of CidMarkSet */
} CidLargeMarkEntry;

static HTAB *CidLargeMarks = NULL;

/*
 * The row runs of each storage, sorted by their first row. An older snapshot asks about
 * every row it fetches, of any table, and a transaction that writes in a loop has a run
 * for each write, so a walk of CidRowRuns for each row costs the square of their number
 * (#2711). No two runs of a storage share a row, because a row number is given out once:
 * see PgColumnarCidRegistryDiscardStorage for the storage whose numbers start again.
 */
typedef struct CidStorageRuns
{
	uint64		storageId;		/* hash key, first */
	int			n;
	int			size;
	CidRowRun **runs;
} CidStorageRuns;

static HTAB *CidRunsByStorage = NULL;

static MemoryContext CidRegistryContext = NULL;
static List *CidRowRuns = NIL;
static List *CidMarkSets = NIL;
static bool CidAny = false;
static CommandId CidMax = FirstCommandId;
static bool CidWorkerLoaded = false;
static uint64 CidVersion = 0;	/* bumped whenever the registry changes */

/* one slot per PGPROC: the DSM handle of that backend's published registry */
typedef struct CidSlot
{
	dsm_handle	handle;
	uint32		len;
} CidSlot;

typedef struct CidShared
{
	int			nslots;
	CidSlot		slots[FLEXIBLE_ARRAY_MEMBER];
} CidShared;

static CidShared *CidSharedState = NULL;
static shmem_request_hook_type prev_shmem_request_hook = NULL;
static shmem_startup_hook_type prev_shmem_startup_hook = NULL;

static void cid_worker_load(void);
static void cid_published_discard_subxact(SubTransactionId subid);
static void cid_published_detach_all(void);
static void cid_published_promote_subxact(SubTransactionId subid, SubTransactionId parent);

static MemoryContext
cid_registry_context(void)
{
	if (CidRegistryContext == NULL)
		CidRegistryContext = AllocSetContextCreate(TopTransactionContext,
												   "columnar cid registry",
												   ALLOCSET_SMALL_SIZES);
	return CidRegistryContext;
}

static void
cid_note_max(CommandId cid)
{
	if (!CidAny || cid > CidMax)
		CidMax = cid;
	CidAny = true;
}

/*
 * PgColumnarCidVisible
 *		Can `snapshot` see a write this transaction made under command `cid`?
 *		Yes for a non-MVCC snapshot, and for a write with no recorded command.
 */
bool
PgColumnarCidVisible(Snapshot snapshot, CommandId cid)
{
	if (snapshot == NULL || !IsMVCCSnapshot(snapshot))
		return true;
	if (cid == InvalidCommandId)
		return true;
	return cid < snapshot->curcid;
}

/* can any registered write be hidden from this snapshot? */
static bool
cid_registry_may_hide(Snapshot snapshot)
{
	if (snapshot == NULL || !IsMVCCSnapshot(snapshot))
		return false;
	if (IsParallelWorker() && !CidWorkerLoaded)
		cid_worker_load();
	if (!CidAny)
		return false;
	return CidMax >= snapshot->curcid;
}

/* how many of a storage's runs start at `row` or before it */
static int
cid_runs_up_to(const CidStorageRuns *e, uint64 row)
{
	int			lo = 0;
	int			hi = e->n;

	while (lo < hi)
	{
		int			mid = lo + (hi - lo) / 2;

		PgColumnarRowLookupSteps++;
		if (e->runs[mid]->firstRow <= row)
			lo = mid + 1;
		else
			hi = mid;
	}
	return lo;
}

/* changes whenever this transaction flushes rows or marks, or takes them back */
uint64
PgColumnarCidRegistryVersion(void)
{
	return CidVersion;
}

/*
 * The runs of a storage that end after `row`, in row order: returns the first one's place
 * and sets *n to their number.
 */
static CidRowRun **
cid_runs_from(uint64 storageId, uint64 row, int *n)
{
	CidStorageRuns *e = CidRunsByStorage == NULL ? NULL :
		hash_search(CidRunsByStorage, &storageId, HASH_FIND, NULL);
	int			i;

	*n = 0;
	if (e == NULL)
		return NULL;
	i = cid_runs_up_to(e, row);
	if (i > 0 && row - e->runs[i - 1]->firstRow < e->runs[i - 1]->nrows)
		i--;
	*n = e->n - i;
	return e->runs + i;
}

/* add a run to CidRowRuns and to its storage's; in the registry's memory context */
static void
cid_row_run_add(CidRowRun *r)
{
	CidStorageRuns *e;
	bool		found;
	int			i;

	if (CidRunsByStorage == NULL)
	{
		HASHCTL		ctl;

		memset(&ctl, 0, sizeof(ctl));
		ctl.keysize = sizeof(uint64);
		ctl.entrysize = sizeof(CidStorageRuns);
		ctl.hcxt = CidRegistryContext;
		CidRunsByStorage = hash_create("columnar own row runs", 16, &ctl,
									   HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	CidRowRuns = lappend(CidRowRuns, r);
	e = hash_search(CidRunsByStorage, &r->storageId, HASH_ENTER, &found);
	if (!found)
	{
		e->n = 0;
		e->size = 4;
		e->runs = palloc(sizeof(CidRowRun *) * e->size);
	}
	else if (e->n == e->size)
	{
		e->runs = repalloc(e->runs, sizeof(CidRowRun *) * e->size * 2);
		e->size *= 2;
	}

	/* nearly always the last: only a buffer that took its numbers earlier is not */
	i = e->n;
	if (i > 0 && e->runs[i - 1]->firstRow > r->firstRow)
	{
		i = cid_runs_up_to(e, r->firstRow);
		memmove(e->runs + i + 1, e->runs + i, sizeof(CidRowRun *) * (e->n - i));
	}
	e->runs[i] = r;
	e->n++;
	Assert(i == 0 || e->runs[i - 1]->firstRow + e->runs[i - 1]->nrows <= r->firstRow);
	Assert(i == e->n - 1 || r->firstRow + r->nrows <= e->runs[i + 1]->firstRow);
}

void
PgColumnarCidRegisterRows(uint64 storageId, uint64 firstRow, uint64 nrows,
						  CommandId cid)
{
	MemoryContext old;
	CidRowRun  *r;

	if (nrows == 0 || cid == InvalidCommandId)
		return;
	old = MemoryContextSwitchTo(cid_registry_context());
	r = palloc(sizeof(CidRowRun));
	r->storageId = storageId;
	r->firstRow = firstRow;
	r->nrows = nrows;
	r->cid = cid;
	r->subid = GetCurrentSubTransactionId();
	cid_row_run_add(r);
	MemoryContextSwitchTo(old);
	cid_note_max(cid);
	CidVersion++;
}

/* build a mark set from n sorted row numbers; in the current memory context */
static CidMarkSet *
cid_mark_set_make(uint64 storageId, const uint64 *rows, uint32 n, CommandId cid,
				  SubTransactionId subid)
{
	CidMarkSet *m = palloc0(sizeof(CidMarkSet));
	uint64		span = rows[n - 1] - rows[0] + 1;
	uint32		i;

	m->storageId = storageId;
	m->base = rows[0];
	m->n = n;
	m->cid = cid;
	m->subid = subid;
	Assert(span <= PG_UINT32_MAX);
	m->span = (uint32) span;
	m->dense = ((span + 7) / 8) < (uint64) n * sizeof(uint32);
	if (m->dense)
	{
		m->bits = palloc0((span + 7) / 8);
		for (i = 0; i < n; i++)
		{
			uint64		off = rows[i] - m->base;

			m->bits[off >> 3] |= (char) (1 << (off & 7));
		}
	}
	else
	{
		m->offsets = palloc(sizeof(uint32) * n);
		for (i = 0; i < n; i++)
			m->offsets[i] = (uint32) (rows[i] - m->base);
	}
	return m;
}

/* add m to CidLargeMarks, or take it out; in the registry's memory context */
static void
cid_large_marks_change(CidMarkSet *m, bool add)
{
	uint64		last = PG_UINT64_MAX;
	uint32		step = m->dense ? CID_MARK_STRETCH : 1;
	uint32		end = m->dense ? m->span : m->n;
	uint32		i;

	if (CidLargeMarks == NULL)
	{
		HASHCTL		ctl;

		memset(&ctl, 0, sizeof(ctl));
		ctl.keysize = sizeof(CidLargeMarkKey);
		ctl.entrysize = sizeof(CidLargeMarkEntry);
		ctl.hcxt = CidRegistryContext;
		CidLargeMarks = hash_create("columnar own large delete marks", 64, &ctl,
									HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	/* a dense set has rows all over its span, a sparse one may skip stretches */
	for (i = 0;; i += Min(step, end - 1 - i))
	{
		CidLargeMarkKey key;
		CidLargeMarkEntry *e;
		bool		found;

		key.storageId = m->storageId;
		key.stretch = (m->base + (m->dense ? i : m->offsets[i])) / CID_MARK_STRETCH;
		if (key.stretch != last)
		{
			last = key.stretch;
			e = hash_search(CidLargeMarks, &key, HASH_ENTER, &found);
			if (!found)
				e->sets = NIL;
			e->sets = add ? lappend(e->sets, m) : list_delete_ptr(e->sets, m);
		}
		if (i == end - 1)
			break;
	}
}

/*
 * PgColumnarCidRegisterMarkRows
 *		Register that command `cid` marked these rows deleted. `rows` holds n
 *		row numbers in ascending order, all of one row group.
 */
void
PgColumnarCidRegisterMarkRows(uint64 storageId, const uint64 *rows, uint32 n,
							  CommandId cid)
{
	MemoryContext old;

	if (n == 0 || cid == InvalidCommandId)
		return;
	old = MemoryContextSwitchTo(cid_registry_context());
	CidMarkSets = lappend(CidMarkSets,
						  cid_mark_set_make(storageId, rows, n, cid,
											GetCurrentSubTransactionId()));
	if (n <= CID_MARK_HASH_MAX)
	{
		uint32		i;

		if (CidMarkHash == NULL)
		{
			HASHCTL		ctl;

			memset(&ctl, 0, sizeof(ctl));
			ctl.keysize = sizeof(CidMarkKey);
			ctl.entrysize = sizeof(CidMarkEntry);
			ctl.hcxt = CidRegistryContext;
			CidMarkHash = hash_create("columnar own delete marks", 256, &ctl,
									  HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
		}
		for (i = 0; i < n; i++)
		{
			CidMarkKey	key;
			CidMarkEntry *e;

			key.storageId = storageId;
			key.rowNumber = rows[i];
			e = hash_search(CidMarkHash, &key, HASH_ENTER, NULL);
			e->cid = cid;
		}
	}
	else
		cid_large_marks_change(llast(CidMarkSets), true);
	MemoryContextSwitchTo(old);
	cid_note_max(cid);
	CidVersion++;
}

/*
 * PgColumnarCidMarkSeen
 *		Did this transaction flush a delete mark of the row that `snapshot`
 *		sees? Then the row is gone for it, whatever the catalog holds. False
 *		means "not known here": the caller asks the catalog. SnapshotAny sees
 *		deleted rows too, so it always gets false, and so does a parallel
 *		worker, which has no hash.
 */
bool
PgColumnarCidMarkSeen(uint64 storageId, uint64 rowNumber, Snapshot snapshot)
{
	CidMarkKey	key;
	CidMarkEntry *e;

	if (CidMarkHash == NULL || snapshot == NULL ||
		(snapshot->snapshot_type != SNAPSHOT_MVCC &&
		 snapshot->snapshot_type != SNAPSHOT_SELF &&
		 snapshot->snapshot_type != SNAPSHOT_DIRTY))
		return false;
	key.storageId = storageId;
	key.rowNumber = rowNumber;
	e = hash_search(CidMarkHash, &key, HASH_FIND, NULL);
	return e != NULL && PgColumnarCidVisible(snapshot, e->cid);
}

static bool cid_mark_set_has(const CidMarkSet *m, uint64 rowNumber);

/*
 * PgColumnarCidMarkCid
 *		Did this transaction flush a mark of the row? Then *cid is the command
 *		that made it (#2095 step 6 item 3).
 */
bool
PgColumnarCidMarkCid(uint64 storageId, uint64 rowNumber, CommandId *cid)
{
	ListCell   *lc;

	if (CidMarkHash != NULL)
	{
		CidMarkKey	key;
		CidMarkEntry *e;

		key.storageId = storageId;
		key.rowNumber = rowNumber;
		PgColumnarRowLookupSteps++;
		e = hash_search(CidMarkHash, &key, HASH_FIND, NULL);
		if (e != NULL)
		{
			*cid = e->cid;
			return true;
		}
	}
	if (CidLargeMarks != NULL)
	{
		CidLargeMarkKey key;
		CidLargeMarkEntry *e;

		key.storageId = storageId;
		key.stretch = rowNumber / CID_MARK_STRETCH;
		PgColumnarRowLookupSteps++;
		e = hash_search(CidLargeMarks, &key, HASH_FIND, NULL);
		foreach(lc, e != NULL ? e->sets : NIL)
		{
			CidMarkSet *m = (CidMarkSet *) lfirst(lc);

			PgColumnarRowLookupSteps++;
			if (cid_mark_set_has(m, rowNumber))
			{
				*cid = m->cid;
				return true;
			}
		}
	}
	return false;
}

static bool
cid_mark_set_has(const CidMarkSet *m, uint64 rowNumber)
{
	uint64		off;
	uint32		lo,
				hi;

	if (rowNumber < m->base || rowNumber - m->base >= m->span)
		return false;
	off = rowNumber - m->base;
	if (m->dense)
		return (m->bits[off >> 3] >> (off & 7)) & 1;
	lo = 0;
	hi = m->n;
	while (lo < hi)
	{
		uint32		mid = lo + (hi - lo) / 2;

		if (m->offsets[mid] < off)
			lo = mid + 1;
		else
			hi = mid;
	}
	return lo < m->n && m->offsets[lo] == off;
}

/*
 * PgColumnarCidRowHidden
 *		True when this transaction flushed the row under a command `snapshot`
 *		cannot see.
 */
bool
PgColumnarCidRowHidden(uint64 storageId, uint64 rowNumber, Snapshot snapshot)
{
	CidRowRun **runs;
	int			n;

	if (!cid_registry_may_hide(snapshot))
		return false;
	runs = cid_runs_from(storageId, rowNumber, &n);
	return n > 0 && runs[0]->firstRow <= rowNumber &&
		!PgColumnarCidVisible(snapshot, runs[0]->cid);
}

/*
 * PgColumnarCidMarkHidden
 *		True when this transaction flushed a delete mark for the row under a
 *		command `snapshot` cannot see, so the row still reads as live to it. A
 *		transaction marks a row at most once, so the first match decides.
 */
bool
PgColumnarCidMarkHidden(uint64 storageId, uint64 rowNumber, Snapshot snapshot)
{
	CommandId	cid;

	return cid_registry_may_hide(snapshot) &&
		PgColumnarCidMarkCid(storageId, rowNumber, &cid) &&
		!PgColumnarCidVisible(snapshot, cid);
}

/*
 * PgColumnarCidAdjustGroupMask (#2267)
 *		Correct one row group's delete mask, read from the catalog, for what
 *		`snapshot` may see of this transaction's own flushes, as the fetch path
 *		does per row with PgColumnarCidRowHidden and PgColumnarCidMarkHidden.
 *		The group covers rows [firstRow, firstRow + rowCount); *mask holds one
 *		bit per row of it, or is NULL when no row is marked.
 *
 *		A mark made under a command the snapshot cannot see is cleared, so its
 *		row reads as live. Then a row written under such a command is set, so
 *		it reads as absent, even when its own mark was just cleared: heap does
 *		not show a row its snapshot's command did not yet insert. A mask that
 *		gains a bit is allocated in the current memory context.
 *
 *		Returns at once when nothing registered can be hidden from the snapshot,
 *		which is every scan in a transaction that has not written to a table.
 */
void
PgColumnarCidAdjustGroupMask(uint64 storageId, uint64 firstRow, uint64 rowCount,
							 Snapshot snapshot, char **mask, uint32 *maskLen)
{
	ListCell   *lc;
	CidRowRun **runs;
	int			n;
	uint32		want = (uint32) ((rowCount + 7) / 8);

	if (rowCount == 0 || !cid_registry_may_hide(snapshot))
		return;

	if (*mask != NULL)
	{
		foreach(lc, CidMarkSets)
		{
			CidMarkSet *m = (CidMarkSet *) lfirst(lc);
			uint64		lo,
						hi,
						row;

			if (m->storageId != storageId || PgColumnarCidVisible(snapshot, m->cid))
				continue;
			lo = Max(m->base, firstRow);
			hi = Min(m->base + m->span, firstRow + rowCount);
			for (row = lo; row < hi; row++)
			{
				uint64		off = row - firstRow;

				if (off / 8 < *maskLen && cid_mark_set_has(m, row))
					(*mask)[off >> 3] &= (char) ~(1 << (off & 7));
			}
		}
	}

	runs = cid_runs_from(storageId, firstRow, &n);
	for (; n > 0 && runs[0]->firstRow < firstRow + rowCount; runs++, n--)
	{
		CidRowRun  *r = runs[0];
		uint64		lo,
					hi,
					row;

		if (PgColumnarCidVisible(snapshot, r->cid))
			continue;
		lo = Max(r->firstRow, firstRow);
		hi = Min(r->firstRow + r->nrows, firstRow + rowCount);
		if (*mask == NULL || *maskLen < want)
		{
			char	   *grown = palloc0(want);

			if (*mask != NULL)
				memcpy(grown, *mask, *maskLen);
			*mask = grown;
			*maskLen = want;
		}
		for (row = lo; row < hi; row++)
		{
			uint64		off = row - firstRow;

			(*mask)[off >> 3] |= (char) (1 << (off & 7));
		}
	}
}

/*
 * PgColumnarCidGroupHidden (#2267)
 *		True when one row run this transaction flushed under a command `snapshot`
 *		cannot see covers every row of [firstRow, firstRow + rowCount): the
 *		whole group is absent to the snapshot, whatever its marks, so a scan can
 *		skip it unread. A writing statement whose function scans the table
 *		flushes a small group before each call, and reading each of them on
 *		every later call made the statement quadratic in its own writes
 *		(OffgridwithJD, review of #2309).
 *
 *		Full cover, not overlap. A group mixing rows a snapshot sees with rows
 *		it does not would need an earlier command's rows still buffered when a
 *		later command's rows join them; but every statement flushes its own
 *		rows at its end, and every scan flushes before it starts, so the line
 *		between a snapshot's visible and hidden commands falls on a flush. No
 *		shape tried (cursors between writes, functions inside writes, a
 *		VOLATILE function that writes the table) reaches one, so full cover and
 *		overlap answer alike today; full cover is the one that stays right if a
 *		buffer ever spans that line.
 */
bool
PgColumnarCidGroupHidden(uint64 storageId, uint64 firstRow, uint64 rowCount,
						 Snapshot snapshot)
{
	CidRowRun **runs;
	int			n;

	if (rowCount == 0 || !cid_registry_may_hide(snapshot))
		return false;
	runs = cid_runs_from(storageId, firstRow, &n);
	return n > 0 && !PgColumnarCidVisible(snapshot, runs[0]->cid) &&
		runs[0]->firstRow <= firstRow &&
		firstRow + rowCount <= runs[0]->firstRow + runs[0]->nrows;
}

/*
 * PgColumnarCidGroupAffected (#2267)
 *		True when `snapshot` must not see some row or delete mark of rows
 *		[firstRow, firstRow + rowCount) that this transaction flushed: the
 *		group's catalog metadata (its row count, its zone maps) then describes
 *		rows the snapshot does not see, and only a read of the group, through
 *		PgColumnarCidAdjustGroupMask, answers for it.
 */
bool
PgColumnarCidGroupAffected(uint64 storageId, uint64 firstRow, uint64 rowCount,
						   Snapshot snapshot)
{
	ListCell   *lc;
	CidRowRun **runs;
	int			n;

	if (rowCount == 0 || !cid_registry_may_hide(snapshot))
		return false;
	runs = cid_runs_from(storageId, firstRow, &n);
	for (; n > 0 && runs[0]->firstRow < firstRow + rowCount; runs++, n--)
		if (!PgColumnarCidVisible(snapshot, runs[0]->cid))
			return true;
	foreach(lc, CidMarkSets)
	{
		CidMarkSet *m = (CidMarkSet *) lfirst(lc);

		if (m->storageId == storageId && !PgColumnarCidVisible(snapshot, m->cid) &&
			m->base < firstRow + rowCount && firstRow < m->base + m->span)
			return true;
	}
	return false;
}

/*
 * Forget the writes of one subtransaction, or, with InvalidSubTransactionId, those
 * to one storage.
 */
static void
cid_registry_discard(SubTransactionId subid, uint64 storageId)
{
	bool		bySubid = subid != InvalidSubTransactionId;
	List	   *keptRows = NIL;
	List	   *keptMarks = NIL;
	ListCell   *lc;
	MemoryContext old;

	if (CidRegistryContext == NULL)
		return;
	CidVersion++;
	old = MemoryContextSwitchTo(CidRegistryContext);
	CidAny = false;
	CidMax = FirstCommandId;
	if (CidRunsByStorage != NULL)
	{
		HASH_SEQ_STATUS seq;
		CidStorageRuns *e;

		hash_seq_init(&seq, CidRunsByStorage);
		while ((e = hash_seq_search(&seq)) != NULL)
		{
			int			kept = 0;
			int			i;

			for (i = 0; i < e->n; i++)
				if (bySubid ? e->runs[i]->subid != subid : e->storageId != storageId)
					e->runs[kept++] = e->runs[i];
			e->n = kept;
		}
	}
	foreach(lc, CidRowRuns)
	{
		CidRowRun  *r = (CidRowRun *) lfirst(lc);

		if (bySubid ? r->subid == subid : r->storageId == storageId)
		{
			pfree(r);
			continue;
		}
		keptRows = lappend(keptRows, r);
		cid_note_max(r->cid);
	}
	foreach(lc, CidMarkSets)
	{
		CidMarkSet *m = (CidMarkSet *) lfirst(lc);

		if (bySubid ? m->subid == subid : m->storageId == storageId)
		{
			if (CidMarkHash != NULL && m->n <= CID_MARK_HASH_MAX)
			{
				CidMarkKey	key;
				uint32		i;

				/* a dense set's span is short, a sparse one's need not be */
				key.storageId = m->storageId;
				for (i = 0; i < (m->dense ? m->span : m->n); i++)
				{
					key.rowNumber = m->base + (m->dense ? i : m->offsets[i]);
					if (cid_mark_set_has(m, key.rowNumber))
						hash_search(CidMarkHash, &key, HASH_REMOVE, NULL);
				}
			}
			else
				cid_large_marks_change(m, false);
			if (m->bits)
				pfree(m->bits);
			if (m->offsets)
				pfree(m->offsets);
			pfree(m);
			continue;
		}
		keptMarks = lappend(keptMarks, m);
		cid_note_max(m->cid);
	}
	list_free(CidRowRuns);
	list_free(CidMarkSets);
	MemoryContextSwitchTo(old);
	CidRowRuns = keptRows;
	CidMarkSets = keptMarks;
}

/* a subtransaction aborted: its flushes are undone, so forget them */
void
PgColumnarCidRegistryDiscardSubXact(SubTransactionId subid)
{
	cid_published_discard_subxact(subid);
	cid_registry_discard(subid, 0);
}

/*
 * PgColumnarCidRegistryDiscardStorage
 *		A storage was emptied in place and kept its id, and its row numbers may start
 *		again (#2659, PgColumnarResetMetapage). A mark of an old row would answer for
 *		a new one: the new row would look deleted by this transaction. No open scan can
 *		still need the old rows, because TRUNCATE refuses a table that is in use.
 */
void
PgColumnarCidRegistryDiscardStorage(uint64 storageId)
{
	cid_registry_discard(InvalidSubTransactionId, storageId);
}

/* has this transaction flushed rows or marks of this storage? */
bool
PgColumnarCidRegistryHasStorage(uint64 storageId)
{
	ListCell   *lc;
	int			n;

	(void) cid_runs_from(storageId, 0, &n);
	if (n > 0)
		return true;
	foreach(lc, CidMarkSets)
		if (((CidMarkSet *) lfirst(lc))->storageId == storageId)
			return true;
	return false;
}

/* a subtransaction committed: its flushes now belong to the parent */
void
PgColumnarCidRegistryPromoteSubXact(SubTransactionId subid, SubTransactionId parent)
{
	int			i;

	cid_published_promote_subxact(subid, parent);

	/*
	 * An entry is added at the end, for the subtransaction then running. So those
	 * of the one that ends now are the last ones. A walk of all of them for each
	 * EXCEPTION block of a loop costs the square of their number.
	 */
	for (i = list_length(CidRowRuns) - 1; i >= 0; i--)
	{
		CidRowRun  *r = (CidRowRun *) list_nth(CidRowRuns, i);

		PgColumnarRowLookupSteps++;
		if (r->subid != subid)
			break;
		r->subid = parent;
	}
	for (i = list_length(CidMarkSets) - 1; i >= 0; i--)
	{
		CidMarkSet *m = (CidMarkSet *) list_nth(CidMarkSets, i);

		PgColumnarRowLookupSteps++;
		if (m->subid != subid)
			break;
		m->subid = parent;
	}
}

/* transaction end: the memory goes with TopTransactionContext */
void
PgColumnarCidRegistryReset(void)
{
	cid_published_detach_all();
	CidRegistryContext = NULL;
	CidMarkHash = NULL;
	CidRowRuns = NIL;
	CidRunsByStorage = NULL;
	CidMarkSets = NIL;
	CidLargeMarks = NULL;
	CidAny = false;
	CidMax = FirstCommandId;
	CidWorkerLoaded = false;
}

/* -------------------------------------------------------------------------
 * the copy for parallel workers
 * ------------------------------------------------------------------------- */

static int
cid_slot_count(void)
{
	return MaxBackends + NUM_AUXILIARY_PROCS + max_prepared_xacts;
}

static Size
cid_shared_size(void)
{
	return add_size(offsetof(CidShared, slots),
					mul_size(sizeof(CidSlot), cid_slot_count()));
}

static void
cid_shmem_request(void)
{
	if (prev_shmem_request_hook)
		prev_shmem_request_hook();
	RequestAddinShmemSpace(cid_shared_size());
}

static void
cid_shmem_startup(void)
{
	bool		found;

	if (prev_shmem_startup_hook)
		prev_shmem_startup_hook();
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	CidSharedState = ShmemInitStruct("pgcolumnar cid registry", cid_shared_size(), &found);
	if (!found)
	{
		int			i;

		CidSharedState->nslots = cid_slot_count();
		for (i = 0; i < CidSharedState->nslots; i++)
		{
			CidSharedState->slots[i].handle = DSM_HANDLE_INVALID;
			CidSharedState->slots[i].len = 0;
		}
	}
	LWLockRelease(AddinShmemInitLock);
}

/* _PG_init, under shared_preload_libraries */
void
PgColumnarCidRegistryShmemRegister(void)
{
	prev_shmem_request_hook = shmem_request_hook;
	shmem_request_hook = cid_shmem_request;
	prev_shmem_startup_hook = shmem_startup_hook;
	shmem_startup_hook = cid_shmem_startup;
}

static int
cid_slot_of(PGPROC *proc)
{
	int			i;

	if (CidSharedState == NULL || proc == NULL)
		return -1;
	i = (int) (proc - ProcGlobal->allProcs);
	return (i >= 0 && i < CidSharedState->nslots) ? i : -1;
}

/* append helpers for the serialized form */
static char *
cid_put(char *p, const void *v, Size n)
{
	memcpy(p, v, n);
	return p + n;
}

static const char *
cid_get(const char *p, void *v, Size n)
{
	memcpy(v, p, n);
	return p + n;
}

static Size
cid_mark_payload(const CidMarkSet *m)
{
	return m->dense ? (m->span + 7) / 8 : sizeof(uint32) * m->n;
}

/*
 * ONE COPY PER LEADER QUERY (review of #2269). A plan that may run in parallel
 * publishes once, at ExecutorStart, and pgcolumnar_executor_end detaches its
 * copy after its workers have finished. A parallel query writes nothing, so
 * the registry cannot change while it runs, and the one copy serves all of
 * its Gathers and rescans. A copy is never detached while a worker of its
 * query may still attach it, because ExecutorEnd runs after the query's
 * Gathers have shut their workers down.
 *
 * The copies form a stack, one entry per running query that published, so a
 * nested query restores its caller's handle when it ends. A nested query whose
 * registry is the same as its caller's reuses the caller's segment instead of
 * making another.
 *
 * Each segment is created under TopTransactionResourceOwner, not the query's
 * own resource owner, so its lifetime is this stack's to manage. A
 * subtransaction abort detaches the entries its queries left, and pre-commit
 * detaches anything left, so nothing reaches the resource owner's leak check.
 * A transaction abort lets the resource owner release the rest, quietly.
 */
typedef struct CidPublished
{
	QueryDesc  *query;
	dsm_segment *seg;			/* NULL when the caller's segment is reused */
	dsm_handle	handle;			/* what the slot holds for this query */
	uint64		version;
	SubTransactionId subid;
} CidPublished;

static List *CidPublishedStack = NIL;	/* in TopMemoryContext; innermost last */

static void
cid_slot_set(dsm_handle h, uint32 len)
{
	int			slot = cid_slot_of(MyProc);

	if (slot < 0)
		return;
	CidSharedState->slots[slot].len = len;
	pg_write_barrier();
	CidSharedState->slots[slot].handle = h;
}

/* the slot as the innermost remaining entry left it, or empty */
static void
cid_slot_restore(void)
{
	CidPublished *top = CidPublishedStack != NIL
		? (CidPublished *) llast(CidPublishedStack) : NULL;
	dsm_handle	h = top ? top->handle : DSM_HANDLE_INVALID;
	uint32		len = 0;

	if (top != NULL)
	{
		ListCell   *lc;

		/* the length stored with the segment that owns the handle */
		foreach(lc, CidPublishedStack)
		{
			CidPublished *e = (CidPublished *) lfirst(lc);

			if (e->seg != NULL && e->handle == h)
				len = (uint32) dsm_segment_map_length(e->seg);
		}
	}
	cid_slot_set(h, len);
}

static void
cid_published_pop(CidPublished *e)
{
	if (e->seg != NULL)
		dsm_detach(e->seg);
	CidPublishedStack = list_delete_ptr(CidPublishedStack, e);
	pfree(e);
}

/*
 * PgColumnarCidRegistryPublish
 *		At ExecutorStart of a plan that may run in parallel: put a copy of the
 *		registry where this backend's workers will find it. An empty registry
 *		publishes no segment.
 */
void
PgColumnarCidRegistryPublish(QueryDesc *query, Snapshot snapshot)
{
	int			slot = cid_slot_of(MyProc);
	Size		len;
	ListCell   *lc;
	dsm_segment *seg;
	char	   *p;
	uint32		nr = (uint32) list_length(CidRowRuns);
	uint32		nm = (uint32) list_length(CidMarkSets);
	CidPublished *e;
	CidPublished *top;
	MemoryContext old;
	ResourceOwner oldOwner;

	if (IsParallelWorker())
		return;

	/*
	 * WITHOUT THE SLOTS THERE IS NO COPY, and a worker would see an empty
	 * registry. That is harmless when nothing registered can be hidden from
	 * this plan's snapshot; otherwise the worker would show this transaction's
	 * own writes, so refuse rather than answer wrongly (review of #2269). The
	 * slots exist only under shared_preload_libraries, which pgColumnar
	 * requires. Today this cannot be reached: without preloading, no session
	 * can load the library at all, because _PG_init defines settings fixed at
	 * server start (unique_lock_buckets, row_lock_buckets) and PostgreSQL
	 * refuses those after startup with a FATAL. This keeps the answer right if
	 * that ever changes; statement_self_visibility pins the FATAL.
	 */
	if (slot < 0)
	{
		if (CidAny && (snapshot == NULL || !IsMVCCSnapshot(snapshot) ||
					   CidMax >= snapshot->curcid))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("columnar: a parallel plan cannot read this transaction's own writes when pgcolumnar is not preloaded"),
					 errhint("Add pgcolumnar to shared_preload_libraries and restart the server, or set max_parallel_workers_per_gather to 0.")));
		return;
	}

	old = MemoryContextSwitchTo(TopMemoryContext);
	e = palloc0(sizeof(CidPublished));
	MemoryContextSwitchTo(old);
	e->query = query;
	e->version = CidVersion;
	e->subid = GetCurrentSubTransactionId();
	e->handle = DSM_HANDLE_INVALID;

	top = CidPublishedStack != NIL ? (CidPublished *) llast(CidPublishedStack) : NULL;
	if (nr == 0 && nm == 0)
		e->seg = NULL;			/* nothing to copy: the slot says so */
	else if (top != NULL && top->version == CidVersion)
	{
		e->seg = NULL;			/* the caller's copy is this registry */
		e->handle = top->handle;
	}
	else
	{
		len = 2 * sizeof(uint32);
		len += (Size) nr * (3 * sizeof(uint64) + sizeof(CommandId));
		foreach(lc, CidMarkSets)
		{
			CidMarkSet *m = (CidMarkSet *) lfirst(lc);

			len += 2 * sizeof(uint64) + sizeof(CommandId) + 2 * sizeof(uint32) + 1 +
				cid_mark_payload(m);
		}

		oldOwner = CurrentResourceOwner;
		CurrentResourceOwner = TopTransactionResourceOwner;
		PG_TRY();
		{
			seg = dsm_create(len, 0);
		}
		PG_FINALLY();
		{
			CurrentResourceOwner = oldOwner;
		}
		PG_END_TRY();

		p = dsm_segment_address(seg);
		p = cid_put(p, &nr, sizeof(nr));
		p = cid_put(p, &nm, sizeof(nm));
		foreach(lc, CidRowRuns)
		{
			CidRowRun  *r = (CidRowRun *) lfirst(lc);

			p = cid_put(p, &r->storageId, sizeof(uint64));
			p = cid_put(p, &r->firstRow, sizeof(uint64));
			p = cid_put(p, &r->nrows, sizeof(uint64));
			p = cid_put(p, &r->cid, sizeof(CommandId));
		}
		foreach(lc, CidMarkSets)
		{
			CidMarkSet *m = (CidMarkSet *) lfirst(lc);
			char		dense = m->dense ? 1 : 0;

			p = cid_put(p, &m->storageId, sizeof(uint64));
			p = cid_put(p, &m->base, sizeof(uint64));
			p = cid_put(p, &m->cid, sizeof(CommandId));
			p = cid_put(p, &m->span, sizeof(uint32));
			p = cid_put(p, &m->n, sizeof(uint32));
			p = cid_put(p, &dense, 1);
			p = cid_put(p, m->dense ? (void *) m->bits : (void *) m->offsets,
						cid_mark_payload(m));
		}
		Assert(p == (char *) dsm_segment_address(seg) + len);
		e->seg = seg;
		e->handle = dsm_segment_handle(seg);
	}

	old = MemoryContextSwitchTo(TopMemoryContext);
	CidPublishedStack = lappend(CidPublishedStack, e);
	MemoryContextSwitchTo(old);
	cid_slot_restore();
}

/*
 * PgColumnarCidRegistryUnpublish
 *		At ExecutorEnd, after the query's workers have finished: detach its
 *		copy and give the slot back to its caller's.
 */
void
PgColumnarCidRegistryUnpublish(QueryDesc *query)
{
	ListCell   *lc;

	foreach(lc, CidPublishedStack)
	{
		CidPublished *e = (CidPublished *) lfirst(lc);

		if (e->query == query)
		{
			cid_published_pop(e);
			cid_slot_restore();
			return;
		}
	}
}

/* a subtransaction aborted: its queries never reached ExecutorEnd */
static void
cid_published_discard_subxact(SubTransactionId subid)
{
	bool		changed = false;

	while (CidPublishedStack != NIL)
	{
		CidPublished *e = (CidPublished *) llast(CidPublishedStack);

		if (e->subid != subid)
			break;
		cid_published_pop(e);
		changed = true;
	}
	if (changed)
		cid_slot_restore();
}

/* a subtransaction committed: its running queries now belong to the parent */
static void
cid_published_promote_subxact(SubTransactionId subid, SubTransactionId parent)
{
	ListCell   *lc;

	foreach(lc, CidPublishedStack)
	{
		CidPublished *e = (CidPublished *) lfirst(lc);

		if (e->subid == subid)
			e->subid = parent;
	}
}

/*
 * The transaction is ending: detach anything left, and empty the slot. Called
 * at the COMMIT, ABORT and PREPARE callbacks, which run before the resource
 * owners release, so a segment left by a query that never reached ExecutorEnd
 * is detached here rather than reported as a leak.
 */
static void
cid_published_detach_all(void)
{
	if (IsParallelWorker())
		return;
	while (CidPublishedStack != NIL)
		cid_published_pop((CidPublished *) llast(CidPublishedStack));
	if (CidSharedState != NULL)
		cid_slot_set(DSM_HANDLE_INVALID, 0);
}

/* in a parallel worker: load the leader's copy, once */
static void
cid_worker_load(void)
{
	int			slot = cid_slot_of(MyProc->lockGroupLeader);
	dsm_handle	h;
	dsm_segment *seg;
	const char *p;
	uint32		nr,
				nm,
				i;
	MemoryContext old;

	CidWorkerLoaded = true;
	if (slot < 0)
		return;
	h = CidSharedState->slots[slot].handle;
	pg_read_barrier();
	if (h == DSM_HANDLE_INVALID)
		return;
	seg = dsm_attach(h);
	if (seg == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("columnar: a parallel worker could not attach the leader's own-write registry")));

	old = MemoryContextSwitchTo(cid_registry_context());
	p = dsm_segment_address(seg);
	p = cid_get(p, &nr, sizeof(nr));
	p = cid_get(p, &nm, sizeof(nm));
	for (i = 0; i < nr; i++)
	{
		CidRowRun  *r = palloc(sizeof(CidRowRun));

		p = cid_get(p, &r->storageId, sizeof(uint64));
		p = cid_get(p, &r->firstRow, sizeof(uint64));
		p = cid_get(p, &r->nrows, sizeof(uint64));
		p = cid_get(p, &r->cid, sizeof(CommandId));
		r->subid = InvalidSubTransactionId;
		cid_row_run_add(r);
		cid_note_max(r->cid);
	}
	for (i = 0; i < nm; i++)
	{
		CidMarkSet *m = palloc0(sizeof(CidMarkSet));
		char		dense;
		Size		payload;

		p = cid_get(p, &m->storageId, sizeof(uint64));
		p = cid_get(p, &m->base, sizeof(uint64));
		p = cid_get(p, &m->cid, sizeof(CommandId));
		p = cid_get(p, &m->span, sizeof(uint32));
		p = cid_get(p, &m->n, sizeof(uint32));
		p = cid_get(p, &dense, 1);
		m->dense = (dense != 0);
		m->subid = InvalidSubTransactionId;
		payload = cid_mark_payload(m);
		if (m->dense)
		{
			m->bits = palloc(payload);
			p = cid_get(p, m->bits, payload);
		}
		else
		{
			m->offsets = palloc(payload);
			p = cid_get(p, m->offsets, payload);
		}
		CidMarkSets = lappend(CidMarkSets, m);
		cid_large_marks_change(m, true);
		cid_note_max(m->cid);
	}
	MemoryContextSwitchTo(old);
	dsm_detach(seg);
}
