/*-------------------------------------------------------------------------
 *
 * pgcolumnar_delete_vector.c
 *		Delete and update marking for pgColumnar (spec 7.5, 9). Deletes do not
 *		rewrite stripes; instead a bit is set in the columnar.delete_vector entry for
 *		the affected chunk group. Update is delete-plus-insert, so it also uses
 *		this path for the old row.
 *
 * Marks are accumulated in a per-(sub)transaction in-memory buffer and applied
 * to the catalog in a single pass at flush time. Buffering is required because
 * many rows in one chunk group are typically deleted by a single command, and
 * a shared catalog tuple must not be heap-updated more than once per command.
 * The buffer is flushed at scan start of the same relation (read-your-writes)
 * and at transaction pre-commit, and discarded on rollback and on the rollback
 * of the subtransaction that made the marks.
 *
 * Independent MIT implementation built from
 * design/NATIVE_FORMAT_AND_INTERFACE_SPEC.md and the public PostgreSQL API only.
 *
 *-------------------------------------------------------------------------
 */
#include "columnar.h"

#include "columnar_delete_vector.h"
#include "columnar_cid_registry.h"
#include "columnar_row_mark.h"
#include "columnar_metadata.h"
#include "access/relation.h"
#include "access/xact.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "storage/latch.h"
#include "storage/predicate.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/wait_event.h"

/* one chunk group's accumulated delete bits */
typedef struct DeleteVectorChunkBuffer
{
	uint64		stripeId;
	int			chunkId;
	uint64		startRowNumber;
	uint64		endRowNumber;
	uint64		rowCount;
	char	   *mask;			/* maskLen bytes */
	uint32		maskLen;
	bool		own;			/* this transaction wrote the group (#2694) */

	/*
	 * Which deletes were an UPDATE's or a partition move's (#2095, section 7),
	 * maskLen bytes each, NULL until a row of that kind is marked. A row set
	 * in mask and in neither of these is a DELETE.
	 */
	char	   *updated;
	char	   *moved;
	char	   *key_updated;

	/*
	 * The forward pointers of this chunk's UPDATEs (#2095, 4c; key UPDATEs
	 * too since #2425 B): pairs of (offset in the group, new row number),
	 * nForward of them.
	 */
	int64	   *forward;
	uint32		nForward;
	uint32		maxForward;
} DeleteVectorChunkBuffer;

/* pending delete marks for one storage id under one subtransaction */
typedef struct DeleteVectorBuffer
{
	Oid			relid;
	uint64		storageId;
	SubTransactionId subid;

	/*
	 * Set while the marks are on disk under a subtransaction below the owner,
	 * written by a read there (#1360); invalid otherwise. The marks are kept until
	 * that subtransaction resolves, as PgColumnarWriteState.flushedUnder is.
	 */
	SubTransactionId flushedUnder;

	/*
	 * Which command made each mark (#2247). Every mark was made by firstCid,
	 * except the rows listed in otherCids, one DeleteVectorCidRows per other
	 * command id. UPDATEs and DELETEs in a transaction block leave their marks
	 * here for the next one (#2760), so a buffer can hold the marks of several
	 * commands. They are few then (PgColumnarDeleteVectorsAreFew); no bitmap is
	 * kept per command (review of #2269). firstCid is meaningful while chunks
	 * is not NIL.
	 */
	CommandId	firstCid;
	List	   *otherCids;
	List	   *chunks;			/* DeleteVectorChunkBuffer*, by startRowNumber */
	uint32		nMarks;			/* how many rows were marked since the last reset */
	bool		kept;			/* holds marks of a statement that has ended (#2760) */
	List	   *rowGroupCache;	/* cached NativeRowGroupMetadata* for resolution */
	int			foundGroups;	/* how many of them came by hint, one at a time (#2599) */

	/*
	 * Last lookup results. A delete arrives in row-number order, so the previous
	 * answer is almost always the right one; without these, each row rescans both
	 * lists from the head, and the entry it wants is the one most recently
	 * appended to the tail.
	 */
	NativeRowGroupMetadata *lastGroup;
	DeleteVectorChunkBuffer *lastChunk;
} DeleteVectorBuffer;

/* the rows one command marked, when it is not the buffer's firstCid */
typedef struct DeleteVectorCidRows
{
	CommandId	cid;
	uint64	   *rows;
	uint32		n;
	uint32		cap;
} DeleteVectorCidRows;

static MemoryContext PgColumnarDeleteVectorContext = NULL;
static List *PgColumnarDeleteVectorBuffers = NIL;

static DeleteVectorBuffer *delete_vector_get_buffer(Relation rel, uint64 storageId);
static NativeRowGroupMetadata *delete_vector_find_row_group(DeleteVectorBuffer *buf,
													  uint64 rowNumber);
static DeleteVectorChunkBuffer *delete_vector_chunk_of(DeleteVectorBuffer *buf,
													  uint64 rowNumber);
static DeleteVectorChunkBuffer *delete_vector_get_chunk(DeleteVectorBuffer *buf,
											 uint64 stripeId, int chunkId,
											 uint64 startRowNumber,
											 uint64 endRowNumber,
											 uint64 rowCount);
static void delete_vector_flush_buffer(DeleteVectorBuffer *buf, bool keep);
static void delete_vector_reset_buffer(DeleteVectorBuffer *buf);
static void delete_vector_register_chunk(DeleteVectorBuffer *buf,
										 DeleteVectorChunkBuffer *chunk);

static int
delete_vector_row_cmp(const void *a, const void *b)
{
	uint64		x = *(const uint64 *) a;
	uint64		y = *(const uint64 *) b;

	return x < y ? -1 : (x > y ? 1 : 0);
}

/*
 * delete_vector_chunk_cmp
 *		Total order over chunk-group buffers by (stripeId, chunkId,
 *		startRowNumber). Flushing in this order makes every transaction acquire
 *		the per-chunk-group locks (pgcolumnar_metadata.c) in the same global
 *		order, so two concurrent deleters cannot form an AB-BA deadlock cycle.
 */
static int
delete_vector_chunk_cmp(const ListCell *a, const ListCell *b)
{
	const DeleteVectorChunkBuffer *ca = (const DeleteVectorChunkBuffer *) lfirst(a);
	const DeleteVectorChunkBuffer *cb = (const DeleteVectorChunkBuffer *) lfirst(b);

	if (ca->stripeId != cb->stripeId)
		return ca->stripeId < cb->stripeId ? -1 : 1;
	if (ca->chunkId != cb->chunkId)
		return ca->chunkId < cb->chunkId ? -1 : 1;
	if (ca->startRowNumber != cb->startRowNumber)
		return ca->startRowNumber < cb->startRowNumber ? -1 : 1;
	return 0;
}

/*
 * delete_vector_get_buffer
 *		Find or create the delete buffer for a storage id under the current
 *		subtransaction.
 */
static DeleteVectorBuffer *
delete_vector_get_buffer(Relation rel, uint64 storageId)
{
	SubTransactionId subid = GetCurrentSubTransactionId();
	ListCell   *lc;
	MemoryContext oldContext;
	DeleteVectorBuffer *buf;

	foreach(lc, PgColumnarDeleteVectorBuffers)
	{
		buf = (DeleteVectorBuffer *) lfirst(lc);
		PgColumnarRowLookupSteps++;
		if (buf->storageId == storageId && buf->subid == subid)
			return buf;
	}

	if (PgColumnarDeleteVectorContext == NULL)
		PgColumnarDeleteVectorContext = AllocSetContextCreate(TopTransactionContext,
													   "columnar delete vector",
													   ALLOCSET_DEFAULT_SIZES);

	oldContext = MemoryContextSwitchTo(PgColumnarDeleteVectorContext);
	buf = palloc0(sizeof(DeleteVectorBuffer));
	buf->relid = RelationGetRelid(rel);
	buf->storageId = storageId;
	buf->subid = subid;
	buf->chunks = NIL;
	buf->rowGroupCache = NIL;
	buf->foundGroups = 0;
	buf->lastChunk = NULL;
	buf->lastGroup = NULL;
	PgColumnarDeleteVectorBuffers = lappend(PgColumnarDeleteVectorBuffers, buf);
	MemoryContextSwitchTo(oldContext);

	return buf;
}


/*
 * delete_vector_find_row_group
 *		Native (PGCN v1): return the row group that contains rowNumber,
 *		rebuilding the cache from the catalog on a miss.
 */
static NativeRowGroupMetadata *
delete_vector_find_row_group(DeleteVectorBuffer *buf, uint64 rowNumber)
{
	int			attempt;

	if (buf->lastGroup != NULL &&
		rowNumber >= buf->lastGroup->firstRowNumber &&
		rowNumber < buf->lastGroup->firstRowNumber + buf->lastGroup->rowCount)
		return buf->lastGroup;

	/*
	 * Three tries: the cached list, the list at the active snapshot, then the
	 * list at the latest snapshot. A row only the latest snapshot covers is one
	 * a row lock returned in place of an older version: ON CONFLICT DO UPDATE
	 * updates the conflicting row's newest version, which the statement's
	 * snapshot can predate, as heap does (#2095 step 6 item 1).
	 */
	for (attempt = 0; attempt < 3; attempt++)
	{
		NativeRowGroupMetadata *found =
			PgColumnarRowGroupAmong(buf->rowGroupCache, rowNumber);

		if (found != NULL)
		{
			buf->lastGroup = found;
			return found;
		}

		if (attempt < 2)
		{
			MemoryContext oldContext =
				MemoryContextSwitchTo(PgColumnarDeleteVectorContext);
			Snapshot	snap;

			if (attempt == 1)
				PushActiveSnapshot(GetLatestSnapshot());
			snap = PgColumnarCatalogSnapshot(GetActiveSnapshot());
			if (attempt == 0 && PgColumnarFindOneMoreGroup(buf->foundGroups))
			{
				NativeRowGroupMetadata *g =
					PgColumnarFindRowGroup(buf->storageId, rowNumber, snap);

				if (g != NULL)
				{
					buf->foundGroups++;
					buf->rowGroupCache = PgColumnarRowGroupAdd(buf->rowGroupCache, g);
					buf->lastGroup = g;
					MemoryContextSwitchTo(oldContext);
					return g;
				}
			}
			list_free_deep(buf->rowGroupCache);
			buf->rowGroupCache = PgColumnarReadRowGroupList(buf->storageId, snap);
			buf->lastGroup = NULL;	/* points into the list just replaced */
			if (attempt == 1)
				PopActiveSnapshot();
			MemoryContextSwitchTo(oldContext);
		}
	}

	return NULL;
}

/* how many of the buffer's chunks start at rowNumber or before it */
static int
delete_vector_chunks_up_to(DeleteVectorBuffer *buf, uint64 rowNumber)
{
	int			lo = 0;
	int			hi = list_length(buf->chunks);

	while (lo < hi)
	{
		int			mid = lo + (hi - lo) / 2;

		PgColumnarRowLookupSteps++;
		if (((DeleteVectorChunkBuffer *) list_nth(buf->chunks, mid))->startRowNumber <= rowNumber)
			lo = mid + 1;
		else
			hi = mid;
	}
	return lo;
}

/*
 * delete_vector_chunk_of
 *		The buffered chunk whose rows include rowNumber, or NULL. Asked several
 *		times for each row that a statement changes, so it searches (#2664).
 */
static DeleteVectorChunkBuffer *
delete_vector_chunk_of(DeleteVectorBuffer *buf, uint64 rowNumber)
{
	DeleteVectorChunkBuffer *chunk = buf->lastChunk;
	int			at;

	if (chunk != NULL && rowNumber >= chunk->startRowNumber &&
		rowNumber <= chunk->endRowNumber)
		return chunk;
	at = delete_vector_chunks_up_to(buf, rowNumber);
	if (at == 0)
		return NULL;
	chunk = (DeleteVectorChunkBuffer *) list_nth(buf->chunks, at - 1);
	return rowNumber <= chunk->endRowNumber ? chunk : NULL;
}

/*
 * delete_vector_get_chunk
 *		Find or create the chunk-group delete buffer for a chunk group.
 */
static DeleteVectorChunkBuffer *
delete_vector_get_chunk(DeleteVectorBuffer *buf, uint64 stripeId, int chunkId,
				  uint64 startRowNumber, uint64 endRowNumber, uint64 rowCount)
{
	MemoryContext oldContext;
	DeleteVectorChunkBuffer *chunk = delete_vector_chunk_of(buf, startRowNumber);

	if (chunk != NULL)
	{
		/* two groups of a storage never share a row number */
		Assert(chunk->stripeId == stripeId && chunk->chunkId == chunkId &&
			   chunk->startRowNumber == startRowNumber);
		buf->lastChunk = chunk;
		return chunk;
	}

	oldContext = MemoryContextSwitchTo(PgColumnarDeleteVectorContext);
	chunk = palloc0(sizeof(DeleteVectorChunkBuffer));
	chunk->stripeId = stripeId;
	chunk->chunkId = chunkId;
	chunk->startRowNumber = startRowNumber;
	chunk->endRowNumber = endRowNumber;
	chunk->rowCount = rowCount;
	chunk->maskLen = (uint32) ((rowCount + 7) / 8);
	chunk->mask = palloc0(chunk->maskLen);
	buf->chunks = list_insert_nth(buf->chunks,
								  delete_vector_chunks_up_to(buf, startRowNumber), chunk);
	buf->lastChunk = chunk;
	MemoryContextSwitchTo(oldContext);

	return chunk;
}

/*
 * PgColumnarDeleteVectorGroupOf
 *		The row group a mark of rowNumber goes to, as PgColumnarMarkRowDeleted
 *		finds it: false when none covers the row.
 */
bool
PgColumnarDeleteVectorGroupOf(Relation rel, uint64 storageId, uint64 rowNumber,
							  uint64 *groupNumber)
{
	NativeRowGroupMetadata *rg =
		delete_vector_find_row_group(delete_vector_get_buffer(rel, storageId), rowNumber);

	if (rg == NULL)
		return false;
	*groupNumber = rg->groupNumber;
	return true;
}

/*
 * PgColumnarMarkRowDeleted
 *		Record that the row with the given 1-based row number is deleted, by
 *		setting its bit in the in-memory delete buffer for its chunk group.
 *		The mark targets the whole enclosing row group as one bitmap (chunk id
 *		0), sized to the row group's rowCount, found via
 *		delete_vector_find_row_group using its firstRowNumber and rowCount.
 */
void
PgColumnarMarkRowDeleted(Relation rel, uint64 rowNumber, CommandId cid,
						 uint8 kind)
{
	uint64		storageId = PgColumnarStorageId(rel);
	DeleteVectorBuffer *buf = delete_vector_get_buffer(rel, storageId);
	uint64		startRowNumber;
	uint64		endRowNumber;
	uint64		bitIndex;
	DeleteVectorChunkBuffer *chunk;
	NativeRowGroupMetadata *rg = delete_vector_find_row_group(buf, rowNumber);

	/*
	 * The whole row group is one bitmap (chunk id 0), sized to its row count. The
	 * vestigial stripe_id/chunk_id/start/end columns and group-number re-keying
	 * are pending cleanup (see design/PHASE_F_PLAN.md, F1).
	 */
	if (rg == NULL)
		elog(ERROR,
			 "columnar: cannot delete row " UINT64_FORMAT
			 ": no row group covers it", rowNumber);

	/* which command made the mark (#2247): see DeleteVectorBuffer */
	if (buf->chunks == NIL)
		buf->firstCid = cid;
	else if (cid != buf->firstCid)
	{
		DeleteVectorCidRows *cr = buf->otherCids != NIL
			? (DeleteVectorCidRows *) llast(buf->otherCids) : NULL;
		MemoryContext oldContext = MemoryContextSwitchTo(PgColumnarDeleteVectorContext);

		if (cr == NULL || cr->cid != cid)
		{
			cr = palloc0(sizeof(DeleteVectorCidRows));
			cr->cid = cid;
			buf->otherCids = lappend(buf->otherCids, cr);
		}
		if (cr->n == cr->cap)
		{
			cr->cap = cr->cap == 0 ? 16 : cr->cap * 2;
			cr->rows = cr->rows == NULL ? palloc(sizeof(uint64) * cr->cap)
				: repalloc(cr->rows, sizeof(uint64) * cr->cap);
		}
		cr->rows[cr->n++] = rowNumber;
		MemoryContextSwitchTo(oldContext);
	}

	startRowNumber = rg->firstRowNumber;
	endRowNumber = startRowNumber + rg->rowCount - 1;
	chunk = delete_vector_get_chunk(buf, rg->groupNumber, 0,
							  startRowNumber, endRowNumber, rg->rowCount);
	chunk->own = rg->own;
	buf->nMarks++;
	bitIndex = rowNumber - startRowNumber;
	chunk->mask[bitIndex >> 3] |= (char) (1 << (bitIndex & 7));

	/* the kind, for a locker that reaches the row after the flush (#2095) */
	if (kind == PGCOLUMNAR_ROW_MARK_UPDATE || kind == PGCOLUMNAR_ROW_MARK_NOKEY ||
		kind == PGCOLUMNAR_ROW_MARK_MOVE)
	{
		char	  **kmask = kind == PGCOLUMNAR_ROW_MARK_MOVE
			? &chunk->moved : &chunk->updated;

		if (*kmask == NULL)
			*kmask = MemoryContextAllocZero(PgColumnarDeleteVectorContext,
											chunk->maskLen);
		(*kmask)[bitIndex >> 3] |= (char) (1 << (bitIndex & 7));
	}
	/* an UPDATE that changed a key column: a KeyShare locker waits for it (K2) */
	if (kind == PGCOLUMNAR_ROW_MARK_UPDATE)
	{
		if (chunk->key_updated == NULL)
			chunk->key_updated = MemoryContextAllocZero(PgColumnarDeleteVectorContext,
														chunk->maskLen);
		chunk->key_updated[bitIndex >> 3] |= (char) (1 << (bitIndex & 7));
	}

	/*
	 * The deleted row makes its block not all-visible; clear any VM bit so an
	 * index-only scan never skips the fetch for a block with a dead row (gap 28).
	 * A no-op unless a prior vacuum had marked the block visible.
	 */
	PgColumnarVMClearForRow(rel, rowNumber);
}

/*
 * PgColumnarUnmarkRowDeleted
 *		Take back this transaction's mark of rowNumber, made by
 *		PgColumnarMarkRowDeleted in the current subtransaction and not flushed
 *		yet (#2425, E4). A writer that marked the row and then found that
 *		another transaction had committed a change of it gives the row back
 *		and reports TM_Updated or TM_Deleted, as heap does, instead of 40001.
 *		The bit, its kind bits and its command id go; a chunk left with no
 *		mark and no forward pointer goes too, so the flush writes nothing for
 *		it. The mark has no forward pointer yet: the writer gives it back
 *		before it writes a new version.
 */
void
PgColumnarUnmarkRowDeleted(Relation rel, uint64 rowNumber)
{
	DeleteVectorBuffer *buf = delete_vector_get_buffer(rel, PgColumnarStorageId(rel));
	ListCell   *lc;
	uint64		bitIndex;
	uint32		i;
	DeleteVectorChunkBuffer *chunk = delete_vector_chunk_of(buf, rowNumber);
	char		bit;
	bool		empty = true;

	if (chunk == NULL ||
		!dv_row_deleted(chunk->mask, chunk->maskLen, rowNumber - chunk->startRowNumber))
		elog(ERROR, "columnar: no unflushed mark of row " UINT64_FORMAT " to take back",
			 rowNumber);

	bitIndex = rowNumber - chunk->startRowNumber;
	bit = (char) (1 << (bitIndex & 7));
	chunk->mask[bitIndex >> 3] &= ~bit;
	if (chunk->updated != NULL)
		chunk->updated[bitIndex >> 3] &= ~bit;
	if (chunk->moved != NULL)
		chunk->moved[bitIndex >> 3] &= ~bit;
	if (chunk->key_updated != NULL)
		chunk->key_updated[bitIndex >> 3] &= ~bit;

	/* the command id: listed only when it is not the buffer's firstCid */
	foreach(lc, buf->otherCids)
	{
		DeleteVectorCidRows *cr = (DeleteVectorCidRows *) lfirst(lc);

		for (i = 0; i < cr->n; i++)
			if (cr->rows[i] == rowNumber)
			{
				cr->rows[i] = cr->rows[cr->n - 1];
				cr->n--;
				break;
			}
	}

	for (i = 0; i < chunk->maskLen && empty; i++)
		if (chunk->mask[i] != 0)
			empty = false;
	if (empty && chunk->nForward == 0)
	{
		buf->chunks = list_delete_ptr(buf->chunks, chunk);
		if (buf->lastChunk == chunk)
			buf->lastChunk = NULL;
	}
}

/*
 * PgColumnarMarkRowForward
 *		Record that this transaction's UPDATE of oldRow wrote its new version as
 *		newRow (#2095, section 6; a key UPDATE too since #2425 B). The mark of
 *		oldRow is in this backend's buffer, or already flushed: tuple_update
 *		made it. A pointer whose mark was flushed goes with the next flush.
 */
void
PgColumnarMarkRowForward(Relation rel, uint64 oldRow, uint64 newRow)
{
	uint64		storageId = PgColumnarStorageId(rel);
	DeleteVectorBuffer *buf = delete_vector_get_buffer(rel, storageId);
	NativeRowGroupMetadata *rg = delete_vector_find_row_group(buf, oldRow);
	DeleteVectorChunkBuffer *chunk;

	if (rg == NULL)
		elog(ERROR, "columnar: no row group covers row " UINT64_FORMAT, oldRow);
	chunk = delete_vector_get_chunk(buf, rg->groupNumber, 0, rg->firstRowNumber,
									rg->firstRowNumber + rg->rowCount - 1,
									rg->rowCount);
	chunk->own = rg->own;
	if (chunk->nForward == chunk->maxForward)
	{
		uint32		n = chunk->maxForward == 0 ? 16 : chunk->maxForward * 2;

		chunk->forward = chunk->forward == NULL
			? MemoryContextAlloc(PgColumnarDeleteVectorContext, sizeof(int64) * 2 * n)
			: repalloc(chunk->forward, sizeof(int64) * 2 * n);
		chunk->maxForward = n;
	}
	chunk->forward[2 * chunk->nForward] = (int64) (oldRow - rg->firstRowNumber);
	chunk->forward[2 * chunk->nForward + 1] = (int64) newRow;
	chunk->nForward++;
}

/*
 * PgColumnarDeleteVectorBufferedDeleted
 *		True when the row is marked deleted in an in-memory row-mask buffer that
 *		has not yet been flushed to the catalog. The unique/primary-key check runs
 *		as part of an insert (or the insert half of an update) and fetches a
 *		conflicting row through PgColumnarReadRowByNumber before the delete of the
 *		old row is flushed; consulting the buffer here lets a same-key UPDATE (the
 *		old row is buffered-deleted) proceed. Checks every buffer for the relation,
 *		across subtransactions.
 */
/* the command that made a buffered mark of this row */
static CommandId
delete_vector_mark_cid(DeleteVectorBuffer *buf, uint64 rowNumber)
{
	ListCell   *lc;

	foreach(lc, buf->otherCids)
	{
		DeleteVectorCidRows *cr = (DeleteVectorCidRows *) lfirst(lc);
		uint32		i;

		for (i = 0; i < cr->n; i++)
			if (cr->rows[i] == rowNumber)
				return cr->cid;
	}
	return buf->firstCid;
}

bool
PgColumnarDeleteVectorBufferedDeleted(Relation rel, uint64 rowNumber, Snapshot snapshot)
{
	Oid			relid = RelationGetRelid(rel);
	ListCell   *lc;

	foreach(lc, PgColumnarDeleteVectorBuffers)
	{
		DeleteVectorBuffer *buf = (DeleteVectorBuffer *) lfirst(lc);
		DeleteVectorChunkBuffer *chunk;

		PgColumnarRowLookupSteps++;
		if (buf->relid != relid)
			continue;

		/*
		 * A mark made by this snapshot's own command, or a later one, does
		 * not delete the row for it (#2247). Only an MVCC snapshot filters;
		 * the unique check and the self-modified check see every mark.
		 */
		chunk = delete_vector_chunk_of(buf, rowNumber);
		if (chunk != NULL &&
			dv_row_deleted(chunk->mask, chunk->maskLen,
						   rowNumber - chunk->startRowNumber) &&
			PgColumnarCidVisible(snapshot, delete_vector_mark_cid(buf, rowNumber)))
			return true;
	}

	return false;
}

/*
 * PgColumnarDeleteVectorBufferedMarkCid
 *		Is the row marked deleted in one of this transaction's unflushed
 *		buffers, whatever the command? Then *cid is the command that marked it.
 */
bool
PgColumnarDeleteVectorBufferedMarkCid(Relation rel, uint64 rowNumber, CommandId *cid)
{
	Oid			relid = RelationGetRelid(rel);
	ListCell   *lc;

	foreach(lc, PgColumnarDeleteVectorBuffers)
	{
		DeleteVectorBuffer *buf = (DeleteVectorBuffer *) lfirst(lc);
		DeleteVectorChunkBuffer *chunk;

		PgColumnarRowLookupSteps++;
		if (buf->relid != relid)
			continue;
		chunk = delete_vector_chunk_of(buf, rowNumber);
		if (chunk != NULL &&
			dv_row_deleted(chunk->mask, chunk->maskLen,
						   rowNumber - chunk->startRowNumber))
		{
			*cid = delete_vector_mark_cid(buf, rowNumber);
			return true;
		}
	}
	return false;
}

/*
 * delete_vector_reset_buffer
 *		Empty a buffer whose marks are its owner's on disk.
 */
static void
delete_vector_reset_buffer(DeleteVectorBuffer *buf)
{
	ListCell   *lc;

	/*
	 * Free what the flushed marks held, so a loop of single-row DELETEs keeps
	 * no group-sized mask per statement to commit (review of #2269).
	 */
	foreach(lc, buf->chunks)
	{
		DeleteVectorChunkBuffer *chunk = (DeleteVectorChunkBuffer *) lfirst(lc);

		pfree(chunk->mask);
		if (chunk->forward != NULL)
			pfree(chunk->forward);
		pfree(chunk);
	}
	list_free(buf->chunks);
	foreach(lc, buf->otherCids)
	{
		DeleteVectorCidRows *cr = (DeleteVectorCidRows *) lfirst(lc);

		if (cr->rows)
			pfree(cr->rows);
		pfree(cr);
	}
	list_free(buf->otherCids);
	list_free_deep(buf->rowGroupCache);
	buf->chunks = NIL;
	buf->nMarks = 0;
	buf->kept = false;
	buf->otherCids = NIL;
	buf->rowGroupCache = NIL;
	buf->foundGroups = 0;
	buf->lastChunk = NULL;
	buf->lastGroup = NULL;
}

/*
 * delete_vector_register_chunk
 *		Register one chunk's marks with the command that made each (#2247),
 *		as row lists, not bitmaps: the firstCid's marks, then each other
 *		command's rows that fall in this chunk.
 */
static void
delete_vector_register_chunk(DeleteVectorBuffer *buf, DeleteVectorChunkBuffer *chunk)
{
	uint64	   *rows;
	uint64		size = pg_popcount(chunk->mask, (int) chunk->maskLen);
	uint32		n = 0;
	uint64		bit;
	ListCell   *lc;

	foreach(lc, buf->otherCids)
		size = Max(size, ((DeleteVectorCidRows *) lfirst(lc))->n);
	rows = palloc(sizeof(uint64) * Max(size, 1));
	for (bit = dv_next_marked(chunk->mask, chunk->maskLen, 0);
		 bit < chunk->rowCount;
		 bit = dv_next_marked(chunk->mask, chunk->maskLen, bit + 1))
	{
		uint64		rowNumber = chunk->startRowNumber + bit;

		if (buf->otherCids == NIL ||
			delete_vector_mark_cid(buf, rowNumber) == buf->firstCid)
			rows[n++] = rowNumber;
	}
	PgColumnarCidRegisterMarkRows(buf->storageId, rows, n, buf->firstCid);

	foreach(lc, buf->otherCids)
	{
		DeleteVectorCidRows *cr = (DeleteVectorCidRows *) lfirst(lc);
		uint32		i;

		n = 0;
		for (i = 0; i < cr->n; i++)
			if (cr->rows[i] >= chunk->startRowNumber && cr->rows[i] <= chunk->endRowNumber)
				rows[n++] = cr->rows[i];
		if (n > 1)
			qsort(rows, n, sizeof(uint64), delete_vector_row_cmp);
		PgColumnarCidRegisterMarkRows(buf->storageId, rows, n, cr->cid);
	}
	pfree(rows);
}

/*
 * delete_flush_hold
 *		Dev/test pause (#2268): wait pgcolumnar.delete_flush_hold_ms,
 *		interruptibly, after a flush has taken its chunk-group locks and before
 *		it writes any delete_vector row, so a test can run a lazy VACUUM while
 *		a writer holds a group's lock with no row of its own in the catalog
 *		yet. Reports wait event Extension. Zero (the default) returns at once.
 */
static void
delete_flush_hold(void)
{
	long		remaining = (long) pgcolumnar_delete_flush_hold_ms;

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
 * delete_vector_flush_buffer
 *		Apply one buffer's accumulated marks to the catalog and empty it. Each
 *		chunk group is upserted exactly once, so no catalog tuple is updated
 *		more than once in this command. With `keep`, the marks stay buffered, to
 *		be applied again if the subtransaction they went under aborts (#1360).
 */
static void
delete_vector_flush_buffer(DeleteVectorBuffer *buf, bool keep)
{
	ListCell   *lc;
	bool		pushedSnapshot = false;
	Relation	rel;

	if (buf->chunks == NIL)
		return;

	/* the measure of #2664: the steps that found a row's group since the last flush */
	elog(DEBUG2, "pgcolumnar: delete marks in %d row groups, " UINT64_FORMAT
		 " lookup steps", list_length(buf->chunks), PgColumnarRowLookupSteps);
	PgColumnarRowLookupSteps = 0;

	/* deterministic lock-acquisition order across transactions (issue #4) */
	list_sort(buf->chunks, delete_vector_chunk_cmp);

	if (!ActiveSnapshotSet())
	{
		PushActiveSnapshot(GetTransactionSnapshot());
		pushedSnapshot = true;
	}

	/* before any lock below: see PgColumnarRaiseStorageRowBeforeDelete (#2184) */
	PgColumnarRaiseStorageRowBeforeDelete(buf->storageId);

	/*
	 * The chunk-group lock (class 101) of every group in this flush, in the
	 * sorted order (issue #4), BEFORE the same-row check below. It is held to
	 * commit, and every flush that marks a row of a group takes it, so once a
	 * flush holds them all, any other writer of these rows has committed or
	 * aborted, and the check's committed read sees its marks. That wait is what
	 * serializes two writers of one row, so the check never waits on a
	 * row-identity lock (#2184): see PgColumnarSerializeFlushRows. The upsert
	 * below takes each lock again, which the lock manager makes a no-op.
	 *
	 * Not for a group that this transaction wrote (#2694). No one else can see
	 * it, and one lock for each UPDATE of the same row filled the lock table.
	 */
	foreach(lc, buf->chunks)
	{
		DeleteVectorChunkBuffer *chunk = (DeleteVectorChunkBuffer *) lfirst(lc);

		if (!chunk->own)
			PgColumnarLockChunkGroup(buf->storageId, chunk->stripeId);
	}

	/*
	 * Invalidate pgcolumnar_wait_flushed_mark's free-group cache once every
	 * group lock is held and before any delete_vector row is written (#2474
	 * review), covering marks that overflowed RowMarkTable. No dedicated test
	 * arm reaches this window alone: hitting it under RowMarkTable overflow
	 * requires a hold point between CatalogTupleInsert and
	 * PgColumnarRowMarkFlushed (delete_flush_hold() pauses before the write).
	 */
	PgColumnarRowMarkNoteFlush();

	/* the group locks are held and no delete_vector row is written yet */
	delete_flush_hold();

	/*
	 * issue #5: before writing the delete marks, serialize the rows being flushed
	 * as deleted against concurrent writers of the same rows: raise a
	 * serialization_failure on a committed conflict. Collect the row numbers from
	 * the sorted chunks first, so the batch is ordered the same way for every
	 * transaction, exactly like the chunk-group locks above.
	 *
	 * Not the rows of a group that this transaction wrote, for the reason above:
	 * no one else can write them. Their buckets are shared with other rows, so to
	 * hold one could close a cycle: a withdrawn ON CONFLICT row's bucket was held
	 * while the statement went on to wait for the existing row (#2736).
	 */
	{
		uint64		nrows = 0;
		uint64	   *rows;
		uint64		ri = 0;
		ListCell   *cc;

		foreach(cc, buf->chunks)
		{
			DeleteVectorChunkBuffer *chunk = (DeleteVectorChunkBuffer *) lfirst(cc);

			if (!chunk->own)
				nrows += pg_popcount(chunk->mask, (int) chunk->maskLen);
		}
		if (nrows > 0)
		{
			rows = (uint64 *) palloc(sizeof(uint64) * nrows);
			foreach(cc, buf->chunks)
			{
				DeleteVectorChunkBuffer *chunk = (DeleteVectorChunkBuffer *) lfirst(cc);
				uint64		bit;

				if (chunk->own)
					continue;
				for (bit = dv_next_marked(chunk->mask, chunk->maskLen, 0);
					 bit != PG_UINT64_MAX;
					 bit = dv_next_marked(chunk->mask, chunk->maskLen, bit + 1))
					rows[ri++] = chunk->startRowNumber + bit;
			}
			PgColumnarSerializeFlushRows(buf->storageId, rows, (int) nrows);
			pfree(rows);
		}
	}

	foreach(lc, buf->chunks)
	{
		DeleteVectorChunkBuffer *chunk = (DeleteVectorChunkBuffer *) lfirst(lc);
		DeleteVectorMetadata rm;

		rm.groupNumber = chunk->stripeId;
		rm.ownGroup = chunk->own;
		rm.deletedCount = (int) pg_popcount(chunk->mask, (int) chunk->maskLen);
		rm.bitmap = palloc(chunk->maskLen);
		memcpy(rm.bitmap, chunk->mask, chunk->maskLen);
		rm.bitmapLen = chunk->maskLen;
		rm.updated = chunk->updated;
		rm.moved = chunk->moved;
		rm.key_updated = chunk->key_updated;
		rm.dirtyXmin = InvalidTransactionId;

		/*
		 * The upsert merges the stored bits into rm.bitmap in place, so it gets a
		 * copy: the loop below is about the rows marked here, and not about every
		 * row of the group that anybody deleted before (#2724). A kept chunk must
		 * stay the owner's marks alone too: merged, it would carry marks the
		 * aborting subtransaction made itself, and write them again after it.
		 */
		if (keep)
		{
			if (chunk->updated != NULL)
			{
				rm.updated = palloc(chunk->maskLen);
				memcpy(rm.updated, chunk->updated, chunk->maskLen);
			}
			if (chunk->moved != NULL)
			{
				rm.moved = palloc(chunk->maskLen);
				memcpy(rm.moved, chunk->moved, chunk->maskLen);
			}
			if (chunk->key_updated != NULL)
			{
				rm.key_updated = palloc(chunk->maskLen);
				memcpy(rm.key_updated, chunk->key_updated, chunk->maskLen);
			}
		}

		/*
		 * Which command made which of these marks (#2247). Before the upsert,
		 * which merges the stored marks of every transaction into the mask.
		 */
		delete_vector_register_chunk(buf, chunk);

		PgColumnarUpsertDeleteVector(buf->storageId, &rm);
		pfree(rm.bitmap);

		/*
		 * The forward pointers, before the shared entries go below. A kept
		 * buffer writes them again with its next flush; a reader takes any
		 * copy, and they agree.
		 */
		if (chunk->nForward > 0)
		{
			int64	   *pairs = palloc(sizeof(int64) * 2 * chunk->nForward);

			memcpy(pairs, chunk->forward, sizeof(int64) * 2 * chunk->nForward);
			PgColumnarRowForwardInsert(buf->storageId, chunk->stripeId,
									   chunk->startRowNumber, pairs,
									   (int) chunk->nForward);
			pfree(pairs);
		}
	}

	/*
	 * The catalog rows exist, so a dirty read finds these marks: remove them
	 * from the shared table (#2095, section 5). A kept buffer's marks stay
	 * published, because the subtransaction this flush ran under may abort and
	 * take its catalog rows with it.
	 */
	if (!keep)
		PgColumnarRowMarkFlushed(buf->storageId, buf->subid);

	/*
	 * Clear the VM bits again, now that the delete_vector rows exist (#2059).
	 * PgColumnarMarkRowDeleted cleared them when the rows were marked, but a
	 * VACUUM that ran since then could not see these marks, which were only in
	 * this backend's memory, and may have set the bits again. From here on a
	 * VACUUM sees the in-progress rows under its dirty snapshot and leaves the
	 * groups alone.
	 */
	rel = try_relation_open(buf->relid, AccessShareLock);
	if (rel != NULL)
	{
		foreach(lc, buf->chunks)
		{
			DeleteVectorChunkBuffer *chunk = (DeleteVectorChunkBuffer *) lfirst(lc);
			uint64		lastBlock = PG_UINT64_MAX;
			uint64		bitIndex;

			/* only the blocks of the rows marked here, once each, as the mark cleared them */
			for (bitIndex = dv_next_marked(chunk->mask, chunk->maskLen, 0);
				 bitIndex < chunk->rowCount;
				 bitIndex = dv_next_marked(chunk->mask, chunk->maskLen, bitIndex + 1))
			{
				uint64		rowNumber = chunk->startRowNumber + bitIndex;
				uint64		block = rowNumber / COLUMNAR_VALID_ITEMPOINTER_OFFSETS;

				if (block != lastBlock)
					PgColumnarVMClearForRow(rel, rowNumber);
				lastBlock = block;

				/*
				 * Check for serializable readers again, now that the marks are
				 * written (#2733). The delete checked when it marked the row, but
				 * one that read the group since then took its lock after that
				 * check, and saw no mark. A reader locks first and reads the marks
				 * after, so one whose lock is not here yet will see this version,
				 * and report it. Each row by its own address, because a read by key
				 * locks the row alone (#2724).
				 */
				if (IsolationIsSerializable())
				{
					ItemPointerData tid;

					PgColumnarRowNumberToItemPointer(rowNumber, &tid);
					CheckForSerializableConflictIn(rel, &tid, (BlockNumber) block);
				}
			}
		}
		relation_close(rel, AccessShareLock);
	}

	if (pushedSnapshot)
		PopActiveSnapshot();

	if (!keep)
		delete_vector_reset_buffer(buf);
}

/*
 * PgColumnarFlushDeleteVectorForRelation
 *		Flush pending delete marks for one relation. Called at scan start so a
 *		delete made earlier in this transaction is visible to a later scan.
 */
void
PgColumnarFlushDeleteVectorForRelation(Relation rel)
{
	PgColumnarFlushDeleteVectorForRelid(RelationGetRelid(rel));
}

/*
 * delete_vector_flush_under
 *		Flush one buffer while the subtransaction `current` runs.
 *
 *		An enclosing statement's marks are written and kept (#1360), for the
 *		reason PgColumnarFlushWriteStateForRelation gives, and once written are
 *		visible to any deeper read.
 */
static void
delete_vector_flush_under(DeleteVectorBuffer *buf, SubTransactionId current)
{
	bool		keep = (buf->subid != current);

	if (buf->flushedUnder != InvalidSubTransactionId)
		return;
	delete_vector_flush_buffer(buf, keep);
	if (keep && buf->chunks != NIL)
		buf->flushedUnder = current;
}

/*
 * PgColumnarFlushDeleteVectorForRelid
 *		The same, by relation OID, for a caller that has a plan rather than an
 *		open relation (the index-only-scan flush at executor start, #2169).
 *		Does nothing when this backend holds no marks for the relation.
 */
void
PgColumnarFlushDeleteVectorForRelid(Oid relid)
{
	SubTransactionId current = GetCurrentSubTransactionId();
	ListCell   *lc;

	foreach(lc, PgColumnarDeleteVectorBuffers)
	{
		DeleteVectorBuffer *buf = (DeleteVectorBuffer *) lfirst(lc);

		if (buf->relid == relid)
			delete_vector_flush_under(buf, current);
	}
}

/*
 * PgColumnarFlushDeleteVectorsForRoom
 *		The shared table of row marks is full: flush this backend's marks of
 *		every relation. With the written relation's alone, a statement that
 *		writes several, such as partitions, left the marks of the earlier ones
 *		in the table. They kept it full, and every later row flushed alone
 *		(#2619).
 *
 *		Not those of an enclosing statement: its marks would be written and kept
 *		(delete_vector_flush_under), which frees no place now.
 */
void
PgColumnarFlushDeleteVectorsForRoom(void)
{
	SubTransactionId current = GetCurrentSubTransactionId();
	ListCell   *lc;

	foreach(lc, PgColumnarDeleteVectorBuffers)
	{
		DeleteVectorBuffer *buf = (DeleteVectorBuffer *) lfirst(lc);

		if (buf->subid == current)
			delete_vector_flush_under(buf, current);
	}
}

/* by storage, so that every transaction flushes its tables in one order (#2760) */
static int
delete_vector_buffer_cmp(const ListCell *a, const ListCell *b)
{
	uint64		x = ((const DeleteVectorBuffer *) lfirst(a))->storageId;
	uint64		y = ((const DeleteVectorBuffer *) lfirst(b))->storageId;

	return x < y ? -1 : (x > y ? 1 : 0);
}

/* The statement ends and leaves its marks in memory: see PgColumnarFlushKeptDeleteVectors. */
void
PgColumnarKeepDeleteVectors(void)
{
	ListCell   *lc;

	foreach(lc, PgColumnarDeleteVectorBuffers)
	{
		DeleteVectorBuffer *buf = (DeleteVectorBuffer *) lfirst(lc);

		buf->kept = (buf->chunks != NIL);
	}
}

/* does an earlier statement's mark for this table wait in memory? */
bool
PgColumnarHasKeptDeleteVectors(Oid relid)
{
	ListCell   *lc;

	foreach(lc, PgColumnarDeleteVectorBuffers)
	{
		DeleteVectorBuffer *buf = (DeleteVectorBuffer *) lfirst(lc);

		if (buf->relid == relid && buf->kept &&
			buf->flushedUnder == InvalidSubTransactionId)
			return true;
	}
	return false;
}

/*
 * PgColumnarFlushForRead
 *		Write what this backend holds for one table, before a read of its row groups
 *		that no scan starts, such as an export. First the new rows and then the
 *		marks, as a scan does: with the marks alone, the read misses a row whose old
 *		version is marked and whose new one is still in memory (#2760).
 */
void
PgColumnarFlushForRead(Relation rel)
{
	PgColumnarFlushWriteStateForRelation(RelationGetRelid(rel));
	PgColumnarFlushDeleteVectorForRelation(rel);
}

/*
 * PgColumnarFlushKeptDeleteVectors
 *		Write the marks that statements before this one left in memory (#2760).
 *		-> whether there were any.
 *
 *		The marks of a statement that still runs stay, unless they share a buffer
 *		with kept ones: a trigger for each row would write them row by row. Below
 *		the block that owns them, the marks are written and also stay, for the case
 *		that the block here aborts (delete_vector_flush_under).
 */
bool
PgColumnarFlushKeptDeleteVectors(void)
{
	SubTransactionId current = GetCurrentSubTransactionId();
	ListCell   *lc;
	bool		any = false;

	foreach(lc, PgColumnarDeleteVectorBuffers)
	{
		DeleteVectorBuffer *buf = (DeleteVectorBuffer *) lfirst(lc);

		any |= buf->kept && buf->flushedUnder == InvalidSubTransactionId;
	}
	if (!any)
		return false;

	list_sort(PgColumnarDeleteVectorBuffers, delete_vector_buffer_cmp);
	foreach(lc, PgColumnarDeleteVectorBuffers)
	{
		DeleteVectorBuffer *buf = (DeleteVectorBuffer *) lfirst(lc);

		if (buf->kept)
			delete_vector_flush_under(buf, current);
	}
	return true;
}

/*
 * Are this backend's marks few enough to stay in memory after their statement?
 * Each has a place in the shared table of row marks. A transaction that kept the
 * table full made every other writer flush row by row. So all backends together
 * may keep half of it (#2760).
 */
bool
PgColumnarDeleteVectorsAreFew(void)
{
	uint64		n = 0;
	ListCell   *lc;

	foreach(lc, PgColumnarDeleteVectorBuffers)
		n += ((DeleteVectorBuffer *) lfirst(lc))->nMarks;
	return n <= (uint64) (pgcolumnar_row_lock_marks / (2 * MaxBackends));
}

/*
 * PgColumnarFlushAllDeleteVectors
 *		Flush every pending delete buffer. Called at transaction pre-commit.
 */
void
PgColumnarFlushAllDeleteVectors(void)
{
	ListCell   *lc;

	list_sort(PgColumnarDeleteVectorBuffers, delete_vector_buffer_cmp);
	foreach(lc, PgColumnarDeleteVectorBuffers)
	{
		DeleteVectorBuffer *buf = (DeleteVectorBuffer *) lfirst(lc);

		/* every subtransaction has resolved by now, and with it every kept buffer */
		Assert(buf->flushedUnder == InvalidSubTransactionId);
		delete_vector_flush_buffer(buf, false);
	}
}

/*
 * PgColumnarFlushDeleteVectorsOfSubXact
 *		Flush only the delete buffers the given subtransaction owns, for the reason
 *		PgColumnarFlushPendingWritesOfSubXact gives (#1341).
 */
void
PgColumnarFlushDeleteVectorsOfSubXact(SubTransactionId subid)
{
	ListCell   *lc;

	list_sort(PgColumnarDeleteVectorBuffers, delete_vector_buffer_cmp);
	foreach(lc, PgColumnarDeleteVectorBuffers)
	{
		DeleteVectorBuffer *buf = (DeleteVectorBuffer *) lfirst(lc);

		if (buf->subid == subid)
			delete_vector_flush_buffer(buf, false);
	}
}

/*
 * PgColumnarDiscardAllDeleteVectors
 *		Forget all pending delete buffers (transaction end).
 */
void
PgColumnarDiscardAllDeleteVectors(void)
{
	PgColumnarDeleteVectorBuffers = NIL;
	PgColumnarDeleteVectorContext = NULL;
}

/*
 * PgColumnarDeleteVectorDiscardSubXact
 *		Drop delete buffers made in an aborting subtransaction. The catalog
 *		rows they would have produced were never written (or, if a scan flushed
 *		them, are made invisible by the subtransaction abort itself).
 */
void
PgColumnarDeleteVectorDiscardSubXact(SubTransactionId subid)
{
	List	   *kept = NIL;
	ListCell   *lc;
	MemoryContext oldContext;

	if (PgColumnarDeleteVectorBuffers == NIL)
		return;

	oldContext = MemoryContextSwitchTo(PgColumnarDeleteVectorContext);
	foreach(lc, PgColumnarDeleteVectorBuffers)
	{
		DeleteVectorBuffer *buf = (DeleteVectorBuffer *) lfirst(lc);

		if (buf->subid == subid)
			continue;

		/* an enclosing statement's marks this one wrote out: applied again later (#1360) */
		if (buf->flushedUnder == subid)
			buf->flushedUnder = InvalidSubTransactionId;
		kept = lappend(kept, buf);
	}
	MemoryContextSwitchTo(oldContext);

	PgColumnarDeleteVectorBuffers = kept;
}

/*
 * PgColumnarDeleteVectorPromoteSubXact
 *		On subtransaction commit, reassign its delete buffers to the parent so
 *		they survive until the parent resolves.
 */
void
PgColumnarDeleteVectorPromoteSubXact(SubTransactionId subid, SubTransactionId parent)
{
	ListCell   *lc;

	foreach(lc, PgColumnarDeleteVectorBuffers)
	{
		DeleteVectorBuffer *buf = (DeleteVectorBuffer *) lfirst(lc);
		bool		mine = buf->subid == subid;

		if (mine)
			buf->subid = parent;

		/* kept marks now the owner's are done with; below it, they wait (#1360) */
		if (buf->flushedUnder == subid)
		{
			if (parent == buf->subid)
			{
				/* no later flush would free their places (#2626 review) */
				PgColumnarRowMarkFlushed(buf->storageId, buf->subid);
				delete_vector_reset_buffer(buf);
				buf->flushedUnder = InvalidSubTransactionId;
			}
			else
				buf->flushedUnder = parent;
		}

		/*
		 * A block that wrote its marks out hands over an empty buffer. Kept, one
		 * stays for each EXCEPTION block of a loop, and every later row walks
		 * them all (#2690). The parent makes its own when it marks a row.
		 */
		if (mine && buf->chunks == NIL && buf->flushedUnder == InvalidSubTransactionId)
		{
			PgColumnarDeleteVectorBuffers =
				foreach_delete_current(PgColumnarDeleteVectorBuffers, lc);
			delete_vector_reset_buffer(buf);
			pfree(buf);
		}
	}
}

/*
 * PgColumnarGroupDeletedCount
 *		How many of this row group's rows are deleted, under the given catalog
 *		snapshot. Bits past the group's row count are ignored.
 *
 *		This walks the group's mask the same way the reader does when it builds
 *		one (spec 7.5), which is why it lives beside that code rather than being
 *		reimplemented at each caller.
 *
 *		It does NOT do so to avoid double-counting. An earlier version of this
 *		comment said a group can have several delete_vector rows whose bitmaps
 *		overlap, so summing deletedCount would count a row deleted twice. The
 *		catalog forbids it: delete_vector carries a unique index on
 *		(storage_id, group_number), so there is at most one row per group and
 *		nothing to OR together. The planner estimate now sums deleted_count over
 *		the storage in one scan for exactly that reason.
 */
uint64
PgColumnarGroupDeletedCount(uint64 storageId, NativeRowGroupMetadata *rg,
						  Snapshot snapshot)
{
	uint32		want = (uint32) ((rg->rowCount + 7) / 8);
	char	   *mask;
	List	   *rml;
	ListCell   *mc;
	uint64		deleted = 0;
	uint32		b;

	rml = PgColumnarReadDeleteVectorList(storageId, rg->groupNumber, snapshot);
	if (rml == NIL)
		return 0;

	mask = palloc0(want > 0 ? want : 1);
	foreach(mc, rml)
	{
		DeleteVectorMetadata *rm = (DeleteVectorMetadata *) lfirst(mc);

		if (rm->bitmap == NULL || rm->bitmapLen == 0)
			continue;
		for (b = 0; b < rm->bitmapLen && b < want; b++)
			mask[b] |= rm->bitmap[b];
	}

	for (b = 0; b < want; b++)
	{
		uint64		base = (uint64) b * 8;
		int			i;

		for (i = 0; i < 8; i++)
			if (base + i < rg->rowCount && ((mask[b] >> i) & 1))
				deleted++;
	}

	pfree(mask);
	return deleted;
}
