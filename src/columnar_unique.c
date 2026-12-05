/*-------------------------------------------------------------------------
 *
 * pgcolumnar_unique.c
 *		Concurrent unique-key insert serialization for pgColumnar (issue #5).
 *
 * A columnar row's data is invisible to other backends until its stripe is
 * flushed at statement end, but its btree index entry (with the eagerly
 * reserved synthetic TID) is written immediately. PostgreSQL's dirty-snapshot
 * uniqueness check (_bt_check_unique -> table_index_fetch_tuple_check) resolves
 * that TID through pgcolumnar_index_fetch_tuple, which returns false for a row
 * still buffered in another backend's private write state. So two transactions
 * inserting the same unique key in overlapping windows can both miss the
 * conflict and both commit (see design/ISSUE_5_ANALYSIS.md, section A).
 *
 * The fix here serializes inserters of the SAME unique key. Before a row is
 * handed back to the executor's index maintenance, the table AM insert paths
 * call PgColumnarLockUniqueKeys, which takes a transaction-scoped advisory lock
 * (the same SET_LOCKTAG_ADVISORY primitive used by the issue #4 delete_vector lock)
 * keyed by the row's unique key value(s). Because the lock is held to commit,
 * when a second inserter finally acquires it the first inserter has either
 * committed (its statement-end flush ran, so its row is now visible and the
 * ordinary btree check raises the unique violation) or aborted (its stripe rows
 * are MVCC-invisible, so the second inserter proceeds correctly).
 *
 * Correctness rests on the invariant that two key values that are EQUAL under
 * the index's equality operator map to the SAME lock. Raw bytes are unsafe
 * (numeric 1.0 vs 1.00, citext case, collation-equal text). We therefore hash
 * each key column with the key type's default hash support function, which is
 * defined to be consistent with the type's default equality (numeric normalizes
 * scale, citext folds case, text uses the collation-aware hash). Whenever we
 * cannot prove the index's operator class matches that default equality, or the
 * key type has no hash support, the index is handled with a single coarse
 * per-index lock instead: correctness-preserving over-serialization.
 *
 * This module derives everything from
 * design/NATIVE_FORMAT_AND_INTERFACE_SPEC.md, the issue #5 design analysis, and
 * the public PostgreSQL API. See PROVENANCE.md.
 *
 *-------------------------------------------------------------------------
 */
#include "columnar.h"

#include "access/genam.h"
#include "catalog/index.h"
#include "catalog/pg_am_d.h"
#include "commands/defrem.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "storage/latch.h"
#include "storage/lock.h"
#include "storage/proc.h"
#include "utils/hsearch.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/typcache.h"

/* GUCs (spec 8.3): default on, bounded bucket count to bound the lock budget */
bool		pgcolumnar_enable_unique_lock = true;
int			pgcolumnar_unique_lock_buckets = 128;
int			pgcolumnar_unique_lock_hold_ms = 0;	/* dev/test: #2377 pause between the two locks of a key */

/* 64-bit FNV-1a basis/prime, matching delete_vector_chunk_lock_key's mixer */
#define COLUMNAR_FNV_OFFSET UINT64CONST(1469598103934665603)
#define COLUMNAR_FNV_PRIME  UINT64CONST(1099511628211)

/*
 * Canonical hash contribution for a NULL key column under NULLS NOT DISTINCT
 * (PG15+). Any fixed value works as long as it is used for every NULL, so two
 * rows whose keys are NULL in the same position hash alike.
 */
#define COLUMNAR_NULL_KEY_HASH 0x9E3779B9U

/* one key column of a cached unique index */
typedef struct UniqueKeyCol
{
	FmgrInfo	hashFn;			/* type default hash proc, consistent with = */
	Oid			collation;		/* index column collation for the hash call */
} UniqueKeyCol;

/* one applicable unique index on a relation */
typedef struct UniqueIndexEntry
{
	Oid			indexOid;
	IndexInfo  *indexInfo;		/* for FormIndexDatum (plain and expression) */
	ExprState  *predicate;		/* partial-index predicate, or NULL */
	int			nKeyCols;		/* indnkeyatts: key columns, excludes INCLUDE */
	bool		nullsNotDistinct;	/* PG15+ NULLS NOT DISTINCT */
	bool		coarse;			/* single-bucket lock (hash not provably safe) */
	UniqueKeyCol *cols;			/* [nKeyCols]; unused when coarse */
} UniqueIndexEntry;

/* per-relation cache entry, keyed by relid in RelUniqueCache */
typedef struct RelUniqueCacheEntry
{
	Oid			relid;			/* hash key (must be first) */
	MemoryContext cxt;			/* holds estate, indexInfo, cols */
	EState	   *estate;			/* shared executor state for the row */
	int			nIndexes;
	UniqueIndexEntry *indexes;
} RelUniqueCacheEntry;

static HTAB *RelUniqueCache = NULL;

/*
 * An entry stays alive while a lock loop uses it (#2099). Computing a key can
 * run user code: an expression or predicate in plpgsql, compiled on its first
 * call, reads the catalogs, and a catalog read that opens a catalog accepts
 * pending invalidation messages. An invalidation then dropped the entry the loop
 * was walking, and the loop read freed memory: measured as a segfault in an
 * inserter that waited for one index's key lock while a concurrent build made
 * a second, expression index valid, then computed that index's key. So while a
 * loop runs (pgcolumnar_unique_busy > 0) an invalidated entry leaves the hash
 * table at once, so the next lookup rebuilds it, but its memory is freed only
 * when the last loop ends. Each loop works on a copy of the entry's fields: the
 * hash slot itself may be reused by a rebuild.
 */
static int	pgcolumnar_unique_busy = 0;
static List *pgcolumnar_unique_doomed = NIL;	/* in CacheMemoryContext */

/* -------------------------------------------------------------------------
 * cache management
 * ------------------------------------------------------------------------- */

/*
 * Drop every cached entry. Called on any relcache invalidation: rebuilding on
 * demand is cheap and correctness must not depend on catching the precise relid
 * (an invalidation on an index carries the index's relid, not the table's).
 */
static void
pgcolumnar_unique_invalidate(Datum arg, Oid relid)
{
	HASH_SEQ_STATUS status;
	RelUniqueCacheEntry *entry;

	if (RelUniqueCache == NULL)
		return;

	hash_seq_init(&status, RelUniqueCache);
	while ((entry = (RelUniqueCacheEntry *) hash_seq_search(&status)) != NULL)
	{
		MemoryContext cxt = entry->cxt;

		if (hash_search(RelUniqueCache, &entry->relid, HASH_REMOVE, NULL) == NULL)
			elog(ERROR, "columnar unique cache corrupted");
		if (pgcolumnar_unique_busy > 0)
		{
			MemoryContext old = MemoryContextSwitchTo(CacheMemoryContext);

			pgcolumnar_unique_doomed = lappend(pgcolumnar_unique_doomed, cxt);
			MemoryContextSwitchTo(old);
		}
		else
			MemoryContextDelete(cxt);
	}
}

/* A lock loop ends: free what was invalidated under it, once no loop runs. */
static void
pgcolumnar_unique_release(void)
{
	ListCell   *lc;

	Assert(pgcolumnar_unique_busy > 0);
	if (--pgcolumnar_unique_busy > 0)
		return;
	foreach(lc, pgcolumnar_unique_doomed)
		MemoryContextDelete((MemoryContext) lfirst(lc));
	list_free(pgcolumnar_unique_doomed);
	pgcolumnar_unique_doomed = NIL;
}

static void
pgcolumnar_unique_cache_init(void)
{
	HASHCTL		ctl;

	if (RelUniqueCache != NULL)
		return;

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(Oid);
	ctl.entrysize = sizeof(RelUniqueCacheEntry);
	ctl.hcxt = CacheMemoryContext;
	RelUniqueCache = hash_create("columnar unique index cache", 16, &ctl,
								 HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
}

/*
 * Decide how one key column is hashed. Returns true and fills *out when the
 * index's operator family for the column matches the type's default btree
 * opclass family (so the type's default hash is consistent with the index's
 * equality) and that type has a hash proc. Returns false to request the coarse
 * per-index fallback: a non-default opclass we cannot vouch for, or a type with
 * no hash support.
 */
static bool
pgcolumnar_key_col_hash(Relation indexRel, int c, MemoryContext cxt,
					  UniqueKeyCol *out)
{
	Oid			keyType = indexRel->rd_opcintype[c];
	Oid			indexFamily = indexRel->rd_opfamily[c];
	Oid			defaultOpc;
	TypeCacheEntry *tc;

	defaultOpc = GetDefaultOpClass(keyType, BTREE_AM_OID);
	if (!OidIsValid(defaultOpc))
		return false;

	/*
	 * Same operator family and input type => same equality operator, so the
	 * type's default hash (consistent with that equality) is safe. A different
	 * family (e.g. text_pattern_ops) may compare differently; coarsen.
	 */
	if (get_opclass_family(defaultOpc) != indexFamily)
		return false;

	tc = lookup_type_cache(keyType, TYPECACHE_HASH_PROC_FINFO);
	if (!OidIsValid(tc->hash_proc_finfo.fn_oid))
		return false;

	fmgr_info_copy(&out->hashFn, &tc->hash_proc_finfo, cxt);
	out->collation = indexRel->rd_indcollation[c];
	return true;
}

/* Build (or rebuild) the cache entry for rel. */
static RelUniqueCacheEntry *
pgcolumnar_unique_build(Relation rel)
{
	Oid			relid = RelationGetRelid(rel);
	MemoryContext cxt;
	MemoryContext old;
	RelUniqueCacheEntry *entry;
	List	   *indexOids;
	ListCell   *lc;
	int			nIndexes = 0;
	bool		found;

	pgcolumnar_unique_cache_init();

	cxt = AllocSetContextCreate(CacheMemoryContext,
								"columnar unique index info",
								ALLOCSET_SMALL_SIZES);
	old = MemoryContextSwitchTo(cxt);

	entry = (RelUniqueCacheEntry *) palloc0(sizeof(RelUniqueCacheEntry));
	entry->estate = CreateExecutorState();

	/*
	 * RelationGetIndexList returns a fresh list the caller owns, sorted by index
	 * OID (relcache.c guarantees the order). The entries keep that order, and
	 * PgColumnarLockUniqueKeys takes a row's key locks in it, so every backend
	 * takes the locks of several unique indexes in one order, whichever of them
	 * are valid, and two inserters of one row's keys cannot deadlock on them
	 * (#2099: a concurrent build adds a ready index to the set mid-flight).
	 */
	indexOids = RelationGetIndexList(rel);
	entry->indexes = (UniqueIndexEntry *)
		palloc0(Max(list_length(indexOids), 1) * sizeof(UniqueIndexEntry));

	foreach(lc, indexOids)
	{
		Oid			indexOid = lfirst_oid(lc);
		Relation	indexRel;
		Form_pg_index idxForm;
		UniqueIndexEntry *uidx;
		int			c;

		indexRel = index_open(indexOid, AccessShareLock);
		idxForm = indexRel->rd_index;

		/*
		 * Every ready index that enforces a constraint: unique, immediate or
		 * deferrable, and exclusion (#2063). A deferrable or exclusion check
		 * resolves another inserter's buffered row exactly as the immediate
		 * unique check does, so it misses that row just the same.
		 *
		 * Ready, valid or not (#2099). The executor checks uniqueness on every
		 * ready index, and a CREATE UNIQUE INDEX CONCURRENTLY index is ready
		 * but not valid for the whole of its second and third phases. Two
		 * inserters of one key then went unserialized, both passed the check,
		 * and the index became valid holding the duplicate.
		 */
		if (!(idxForm->indisunique || idxForm->indisexclusion) ||
			!idxForm->indisready)
		{
			index_close(indexRel, AccessShareLock);
			continue;
		}

		uidx = &entry->indexes[nIndexes];
		uidx->indexOid = indexOid;
		uidx->indexInfo = BuildIndexInfo(indexRel);
		uidx->predicate = uidx->indexInfo->ii_Predicate != NIL
			? ExecPrepareQual(uidx->indexInfo->ii_Predicate, entry->estate)
			: NULL;
		uidx->nKeyCols = idxForm->indnkeyatts;
#if PG_VERSION_NUM >= 150000
		uidx->nullsNotDistinct = idxForm->indnullsnotdistinct;
#else
		uidx->nullsNotDistinct = false;
#endif
		/*
		 * Lock the whole index for every exclusion constraint. A non-btree one,
		 * such as gist &&, would fail the hash family test below and go coarse
		 * anyway. A btree one can only use =, so per-key hashing would be
		 * correct for it; it is coarse only to keep one rule for exclusion
		 * constraints, at the cost of serializing inserts of different keys.
		 */
		uidx->coarse = idxForm->indisexclusion;
		uidx->cols = (UniqueKeyCol *)
			palloc0(uidx->nKeyCols * sizeof(UniqueKeyCol));

		for (c = 0; !uidx->coarse && c < uidx->nKeyCols; c++)
		{
			if (!pgcolumnar_key_col_hash(indexRel, c, cxt, &uidx->cols[c]))
			{
				uidx->coarse = true;
				break;
			}
		}

		nIndexes++;
		index_close(indexRel, AccessShareLock);
	}

	list_free(indexOids);
	entry->nIndexes = nIndexes;
	entry->relid = relid;
	entry->cxt = cxt;

	MemoryContextSwitchTo(old);

	{
		RelUniqueCacheEntry *slot;

		slot = (RelUniqueCacheEntry *) hash_search(RelUniqueCache, &relid,
												   HASH_ENTER, &found);
		if (found)
		{
			/* concurrent build within this backend: keep the existing one */
			MemoryContextDelete(cxt);
			return slot;
		}
		memcpy(slot, entry, sizeof(RelUniqueCacheEntry));
		slot->relid = relid;
		return slot;
	}
}

static RelUniqueCacheEntry *
pgcolumnar_unique_lookup(Relation rel)
{
	Oid			relid = RelationGetRelid(rel);
	RelUniqueCacheEntry *entry = NULL;

	if (RelUniqueCache != NULL)
		entry = (RelUniqueCacheEntry *) hash_search(RelUniqueCache, &relid,
													HASH_FIND, NULL);
	if (entry != NULL)
		return entry;

	return pgcolumnar_unique_build(rel);
}

/* -------------------------------------------------------------------------
 * lock-key computation and acquisition
 * ------------------------------------------------------------------------- */

/* splitmix64/murmur3 finalizer, matching delete_vector_chunk_lock_key */
static inline uint64
pgcolumnar_hash_finalize(uint64 h)
{
	h ^= h >> 33;
	h *= UINT64CONST(0xff51afd7ed558ccd);
	h ^= h >> 33;
	h *= UINT64CONST(0xc4ceb9fe1a85ec53);
	h ^= h >> 33;
	return h;
}

/*
 * THE BUDGET (#2377). The buckets are keyed by index, so a bound per index let one
 * statement over many partitions with a unique index hold unique_lock_buckets
 * locks in each, and fill the shared lock table: an UPDATE over 105 primary-key
 * partitions at default settings. A transaction now takes at most a budget of
 * buckets in all, the larger of row_lock_buckets and unique_lock_buckets, so one
 * index never goes past it. The count is its own, not #2371's row-identity count:
 * sharing it would let a primary-key UPDATE's unique buckets spend the row budget
 * inside one storage.
 *
 * Each insert takes two locks, the key's bucket and its index's lock (class 113),
 * and HOLDS ONE of them to transaction end and PROBES the other (acquires, waits if
 * it must, releases at once). Inside the budget it holds the bucket and probes the
 * index lock in RowShareLock. Past it, it holds the index lock in ExclusiveLock and
 * probes the bucket. So past the budget a transaction holds one lock per index, and
 * the count is bounded whatever other transactions do.
 *
 * WHY NO DUPLICATE. Take two inserters of one key into one index, each with its key
 * still buffered, so the btree cannot see it. Both inside: the bucket orders them.
 * Both past: the ExclusiveLock orders them. One inside (I), one past (P): I holds the
 * bucket before it probes the index lock, and P holds the index lock before it probes
 * the bucket. The lock manager orders I's probe and P's grant. If I's probe came
 * first, I already held the bucket, so P's later probe of it waits for I to end. If
 * P's grant came first, I's probe finds it held: I gives its bucket back, waits for
 * P to end, and starts over. Either way the second waits for the first to end, and
 * then the btree sees the first's key. The order of the two steps is what makes this
 * hold, so pgcolumnar.unique_lock_hold_ms pauses between them for the tests.
 *
 * WHY NO NEW DEADLOCK, MOSTLY. An insert inside the budget waits only on a bucket,
 * as before the budget existed, or, holding no bucket of this key, on a transaction
 * past its budget in this index. One past it waits on another such transaction's
 * index lock, holding no bucket of this index except those it took inside its budget,
 * or on a bucket. When it took the index lock just now, it gives the index lock back
 * before it waits on a bucket, so the bucket's holder, perhaps an inserter about to
 * probe that index lock, never waits for it (#2381 review: holding the index lock while
 * waiting on a bucket, or holding RowExclusiveLock to transaction end as an earlier
 * revision did, deadlocked writers of DISJOINT keys). What remains is the price of
 * any escalation: one lock covers every key a transaction inserts past its budget,
 * so an inserter of another key in that index waits for it, and a wait base did not
 * have can close a cycle. A transaction that holds the index lock since an earlier
 * key keeps it while it waits on a bucket, so two writers of disjoint keys deadlock
 * when the bucket's holder then inserts into that index. Before the budget, the same
 * pair deadlocked whenever the escalated transaction's keys there covered the
 * holder's bucket, which a bulk insert's do.
 *
 * The 104 shape (a ShareLock holder and a probe that releases) does not fit here as
 * it is: every inserter both holds and waits, so two transactions past their
 * budgets in one index would each wait for the other's ShareLock, even for
 * disjoint keys.
 *
 * The count is of buckets kept (granted, and the probe after it passed), so a
 * bucket already held is not counted again, and a new local transaction id starts
 * it at zero, whichever way the last one ended, PREPARE included. A rolled-back
 * subtransaction releases what it took and leaves it counted. That only moves the
 * budget earlier, which is safe: past it every insert takes the index lock again
 * (LockAcquire, not a remembered flag), so an index lock the subtransaction took
 * and released is taken back.
 */
static uint64 uniqueLockGranted = 0;
static LocalTransactionId uniqueLockLxid = InvalidLocalTransactionId;

#if PG_VERSION_NUM >= 170000
#define PGC_UNIQUE_MY_LXID (MyProc->vxid.lxid)
#else
#define PGC_UNIQUE_MY_LXID (MyProc->lxid)
#endif

/* This transaction's count of granted buckets, reset at a new transaction. */
static uint64 *
unique_lock_granted(void)
{
	if (uniqueLockLxid != PGC_UNIQUE_MY_LXID)
	{
		uniqueLockLxid = PGC_UNIQUE_MY_LXID;
		uniqueLockGranted = 0;
	}
	return &uniqueLockGranted;
}

/*
 * Wait pgcolumnar.unique_lock_hold_ms, interruptibly, reporting wait event
 * Extension, between the lock an insert holds and the one it probes. Zero (the
 * default) is a no-op.
 */
static void
pgcolumnar_unique_lock_hold(void)
{
	long		remaining = (long) pgcolumnar_unique_lock_hold_ms;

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
pgcolumnar_acquire_key_lock(Oid indexOid, uint32 bucket)
{
	LOCKTAG		tag;
	LOCKTAG		indexTag;
	uint64		budget = (uint64) Max(pgcolumnar_unique_lock_buckets,
									  pgcolumnar_row_lock_buckets);

	SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, (uint32) indexOid, bucket,
						 PGCOLUMNAR_LOCKCLASS_UNIQUE_KEY);
	SET_LOCKTAG_ADVISORY(indexTag, MyDatabaseId, (uint32) indexOid, 0,
						 PGCOLUMNAR_LOCKCLASS_UNIQUE_INDEX);

	for (;;)
	{
		LockAcquireResult got;

		/* a bucket this transaction holds already covers the key */
#if PG_VERSION_NUM >= 170000
		if (LockHeldByMe(&tag, ExclusiveLock, false))
#else
		if (LockHeldByMe(&tag, ExclusiveLock))
#endif
			return;

		if (*unique_lock_granted() < budget)
		{
			/* inside the budget: hold the bucket, then probe the index lock */
			(void) LockAcquire(&tag, ExclusiveLock, false /* transaction lock */ ,
							   false /* wait */ );
			pgcolumnar_unique_lock_hold();
			if (LockAcquire(&indexTag, RowShareLock, false /* transaction lock */ ,
							true /* dontWait */ ) != LOCKACQUIRE_NOT_AVAIL)
			{
				LockRelease(&indexTag, RowShareLock, false);
				(*unique_lock_granted())++;
				return;
			}

			/*
			 * A transaction past its budget holds the index lock. Give the
			 * bucket back, wait for that transaction to end, and start over.
			 */
			LockRelease(&tag, ExclusiveLock, false);
			(void) LockAcquire(&indexTag, RowShareLock, false, false);
			LockRelease(&indexTag, RowShareLock, false);
			continue;
		}

		/* past the budget: hold the index lock, then probe the bucket */
		got = LockAcquire(&indexTag, ExclusiveLock, false /* transaction lock */ ,
						  false /* wait */ );
		pgcolumnar_unique_lock_hold();
		if (LockAcquire(&tag, ExclusiveLock, false /* transaction lock */ ,
						true /* dontWait */ ) != LOCKACQUIRE_NOT_AVAIL)
		{
			LockRelease(&tag, ExclusiveLock, false);
			return;
		}
		if (got == LOCKACQUIRE_OK)
		{
			/*
			 * Taken just now: give the index lock back before waiting on the
			 * bucket, so the bucket's holder never waits for it, then start over.
			 */
			LockRelease(&indexTag, ExclusiveLock, false);
			(void) LockAcquire(&tag, ExclusiveLock, false, false);
			LockRelease(&tag, ExclusiveLock, false);
			continue;
		}
		/* held since an earlier key: keep it, and wait on the bucket */
		(void) LockAcquire(&tag, ExclusiveLock, false, false);
		LockRelease(&tag, ExclusiveLock, false);
		return;
	}
}

/*
 * PgColumnarHasUniqueIndex
 *		Does rel have a unique index that a new row version is checked against?
 *		The same set PgColumnarLockUniqueKeys locks for (unique or exclusion,
 *		ready), read from the same cache. The update path asks it to decide
 *		whether a row must be serialized before its new version is inserted
 *		(#1421). Independent of enable_unique_insert_lock: without that lock the
 *		btree's own uniqueness check still waits on the winner's key.
 */
bool
PgColumnarHasUniqueIndex(Relation rel)
{
	return pgcolumnar_unique_lookup(rel)->nIndexes > 0;
}

/*
 * pgcolumnar_unique_bucket
 *		The lock bucket for uidx's key of the row in slot (the slot must be the
 *		econtext's scan tuple). Returns false when the row takes no lock on this
 *		index: outside a partial index's predicate, or a key with a NULL under
 *		NULLS DISTINCT, which can never conflict.
 */
static bool
pgcolumnar_unique_bucket(RelUniqueCacheEntry *entry, UniqueIndexEntry *uidx,
						 uint32 numBuckets, TupleTableSlot *slot,
						 ExprContext *econtext, uint32 *bucket)
{
	Datum		values[INDEX_MAX_KEYS];
	bool		isnull[INDEX_MAX_KEYS];
	bool		anyNull = false;
	MemoryContext oldcxt;
	int			c;

	ResetPerTupleExprContext(entry->estate);
	oldcxt = MemoryContextSwitchTo(GetPerTupleMemoryContext(entry->estate));

	/* a partial index only enforces uniqueness on rows it indexes */
	if (uidx->predicate != NULL && !ExecQual(uidx->predicate, econtext))
	{
		MemoryContextSwitchTo(oldcxt);
		return false;
	}

	FormIndexDatum(uidx->indexInfo, slot, entry->estate, values, isnull);

	for (c = 0; c < uidx->nKeyCols; c++)
	{
		if (isnull[c])
		{
			anyNull = true;
			break;
		}
	}

	/* NULLS DISTINCT: a key containing a NULL can never conflict */
	if (anyNull && !uidx->nullsNotDistinct)
	{
		MemoryContextSwitchTo(oldcxt);
		return false;
	}

	if (uidx->coarse)
	{
		*bucket = 0;
	}
	else
	{
		uint64		combined = COLUMNAR_FNV_OFFSET;

		for (c = 0; c < uidx->nKeyCols; c++)
		{
			uint32		h;

			if (isnull[c])
				h = COLUMNAR_NULL_KEY_HASH;
			else
				h = DatumGetUInt32(FunctionCall1Coll(&uidx->cols[c].hashFn,
													 uidx->cols[c].collation,
													 values[c]));

			combined = (combined ^ (uint64) h) * COLUMNAR_FNV_PRIME;
		}

		combined = pgcolumnar_hash_finalize(combined);
		*bucket = (uint32) (combined % (uint64) numBuckets);
	}

	MemoryContextSwitchTo(oldcxt);
	return true;
}

/*
 * PgColumnarLockUniqueKeys
 *		For a row about to be inserted into rel (through the table AM), take a
 *		transaction-scoped advisory lock for each applicable unique index's key,
 *		so a concurrent inserter of an equal key serializes behind this one until
 *		commit (issue #5). Idempotent within a backend: advisory locks are
 *		re-entrant, so a same-statement duplicate simply re-locks the same tag.
 *
 *		Handled per index:
 *		  - ready indexes, valid or not, that are unique (immediate or deferrable) or
 *		    back an exclusion constraint (#2063);
 *		  - deferrable unique: the lock is taken at insert and held to commit,
 *		    so the deferred recheck runs after the first inserter has committed;
 *		  - exclusion constraints: always the coarse per-index lock, because the
 *		    operator may not be equality and so equal hashes prove nothing;
 *		  - partial indexes: locked only when the row satisfies the predicate;
 *		  - expression indexes: the indexed expression value is hashed;
 *		  - NULLS DISTINCT (default): a key with any NULL never conflicts and is
 *		    not locked; NULLS NOT DISTINCT (PG15+): NULLs are locked with a
 *		    canonical hash;
 *		  - multi-column keys: all key columns hashed and combined;
 *		  - an index whose opclass we cannot prove matches the type default
 *		    equality, or whose key type has no hash proc, falls back to a single
 *		    coarse per-index lock (over-serializes, always correct).
 *
 *		Past the transaction's budget of buckets, an index's lock replaces its
 *		bucket (#2377; see THE BUDGET above pgcolumnar_acquire_key_lock).
 *
 *		The locks are taken in index OID order (the cache keeps
 *		RelationGetIndexList's order), the same in every backend, so two
 *		inserters whose rows share keys in several unique indexes wait for one
 *		another instead of deadlocking (#2099).
 */
void
PgColumnarLockUniqueKeys(Relation rel, TupleTableSlot *slot)
{
	RelUniqueCacheEntry *entry;
	RelUniqueCacheEntry e;
	ExprContext *econtext;
	TupleTableSlot *saveScanTuple;
	uint32		numBuckets;
	int			i;

	if (!pgcolumnar_enable_unique_lock)
		return;

	entry = pgcolumnar_unique_lookup(rel);
	if (entry->nIndexes == 0)
		return;

	numBuckets = (uint32) Max(1, pgcolumnar_unique_lock_buckets);

	/* a copy, kept alive to the end of the loop (see pgcolumnar_unique_busy) */
	e = *entry;
	pgcolumnar_unique_busy++;

	econtext = GetPerTupleExprContext(e.estate);
	saveScanTuple = econtext->ecxt_scantuple;
	econtext->ecxt_scantuple = slot;

	PG_TRY();
	{
		for (i = 0; i < e.nIndexes; i++)
		{
			UniqueIndexEntry *uidx = &e.indexes[i];
			uint32		bucket;

			if (pgcolumnar_unique_bucket(&e, uidx, numBuckets, slot, econtext,
										 &bucket))
				pgcolumnar_acquire_key_lock(uidx->indexOid, bucket);
		}
	}
	PG_FINALLY();
	{
		econtext->ecxt_scantuple = saveScanTuple;
		pgcolumnar_unique_release();
	}
	PG_END_TRY();
}

/*
 * PgColumnarWaitUniqueKey
 *		Wait until no transaction holds indexOid's key lock for the row in slot,
 *		or its index lock past its budget (#2377), without keeping either (#2099).
 *
 *		The concurrent index validate scan inserts rows the build missed into a
 *		unique index with the btree uniqueness check. A concurrent inserter of
 *		the same key whose statement is still running has an index entry but a
 *		row in its private buffer, which the check cannot see, so the validate
 *		insert would miss the conflict. That inserter holds the key's lock until
 *		commit, so waiting for the lock waits for its row to become visible.
 *
 *		Released at once, not held: the validating transaction goes on to wait
 *		for older snapshots, and an inserter waiting on a held key lock could be
 *		one of them. Releasing is safe because the row being validated is
 *		already committed, so a later inserter's own check sees it.
 */
void
PgColumnarWaitUniqueKey(Relation rel, Oid indexOid, TupleTableSlot *slot)
{
	RelUniqueCacheEntry *entry;
	RelUniqueCacheEntry e;
	ExprContext *econtext;
	TupleTableSlot *saveScanTuple;
	uint32		numBuckets;
	int			i;

	if (!pgcolumnar_enable_unique_lock)
		return;

	entry = pgcolumnar_unique_lookup(rel);
	numBuckets = (uint32) Max(1, pgcolumnar_unique_lock_buckets);

	/* a copy, kept alive to the end of the loop (see pgcolumnar_unique_busy) */
	e = *entry;
	pgcolumnar_unique_busy++;

	econtext = GetPerTupleExprContext(e.estate);
	saveScanTuple = econtext->ecxt_scantuple;
	econtext->ecxt_scantuple = slot;

	PG_TRY();
	{
		for (i = 0; i < e.nIndexes; i++)
		{
			UniqueIndexEntry *uidx = &e.indexes[i];
			uint32		bucket;
			LOCKTAG		tag;

			if (uidx->indexOid != indexOid ||
				!pgcolumnar_unique_bucket(&e, uidx, numBuckets, slot, econtext,
										  &bucket))
				continue;

			SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, (uint32) uidx->indexOid, bucket,
								 PGCOLUMNAR_LOCKCLASS_UNIQUE_KEY);
			(void) LockAcquire(&tag, ExclusiveLock, false, false);
			LockRelease(&tag, ExclusiveLock, false);

			/*
			 * An inserter past its budget holds the index lock, not the bucket
			 * (#2377). RowShareLock conflicts with its ExclusiveLock and with
			 * nothing an inserter inside its budget holds.
			 */
			SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, (uint32) uidx->indexOid, 0,
								 PGCOLUMNAR_LOCKCLASS_UNIQUE_INDEX);
			(void) LockAcquire(&tag, RowShareLock, false, false);
			LockRelease(&tag, RowShareLock, false);
		}
	}
	PG_FINALLY();
	{
		econtext->ecxt_scantuple = saveScanTuple;
		pgcolumnar_unique_release();
	}
	PG_END_TRY();
}

/*
 * PgColumnarUniqueInit
 *		Register the relcache invalidation callback that keeps the per-relation
 *		unique-index cache coherent across DDL. Called once from _PG_init.
 */
void
PgColumnarUniqueInit(void)
{
	CacheRegisterRelcacheCallback(pgcolumnar_unique_invalidate, (Datum) 0);
}
