/*-------------------------------------------------------------------------
 *
 * pgcolumnar_index.c
 *		Index maintenance for callers that insert rows without an executor, and
 *		the executor's INSERT path for the importers.
 *
 * PostgreSQL puts index maintenance in the executor, not in the table access
 * method: ExecInsertIndexTuples is what puts an entry in each index, and
 * table_tuple_insert only writes the row. Anything that inserts rows by calling
 * table_tuple_insert directly therefore has to maintain the indexes itself, or
 * the indexes silently stop describing the table and an index scan returns rows
 * that are not there and misses rows that are.
 *
 * Two callers are in that position: the online rewrite in pgcolumnar_vacuum.c,
 * which moves live rows into fresh groups, and the Arrow and Parquet importers,
 * which load rows from a file. The importers did not maintain indexes at all
 * (issue #153): an index scan over an imported table returned nothing, and a
 * unique index accepted the same key twice.
 *
 * The difference between the two callers is whether the row is new, and it is
 * large enough that they take different routes rather than sharing one with a
 * flag.
 *
 * An import inserts genuinely new rows, so it does what COPY FROM does with
 * each one, through the executor's own functions on a real EState and
 * ResultRelInfo of the target: the BEFORE ROW triggers, the stored generated
 * columns, the constraints, the write, ExecInsertIndexTuples and
 * ExecARInsertTriggers, inside an after-trigger query level of its own and
 * between the statement triggers. That is PgColumnarImportBegin/Row/End, at
 * the end of this file.
 *
 * That is not a stylistic preference. This file used to re-implement what the
 * executor does -- which indexes are ready, whether a partial index covers the
 * row, unique checking, exclusion constraints -- and every one of those is a
 * place the copy can drift from core as core changes. Issues #153 and #167 were
 * both that drift found late. Deferrable constraints (#168) were a third: the
 * hand-rolled path enforced them at insert time where the executor defers them
 * to commit, so an import that transiently collided with a row the same
 * transaction removed failed where an ordinary INSERT succeeded. A fourth was
 * the triggers (#2367): ExecARInsertTriggers was called from the index
 * maintenance, so a target with no index checked no foreign key and fired no
 * AFTER ROW trigger, and nothing called the BEFORE ROW or statement triggers.
 *
 * Going through the executor fixes them by not owning them.
 * ExecInsertIndexTuples picks UNIQUE_CHECK_PARTIAL for a non-immediate index by
 * itself and ExecARInsertTriggers queues the recheck, so deferral is core's
 * behaviour rather than ours to reproduce.
 *
 * Two preconditions are easy to miss and both abort on an assert build rather
 * than misbehave quietly, which is how they were found:
 *
 *   slot->tts_tableOid   ExecInsertIndexTuples asserts the slot names its
 *                        relation, and a trigger reads tableoid from it
 *   the relation's lock  a queued after-trigger event is fired at commit by
 *                        ExecGetTriggerResultRel, which reopens the relation
 *                        with NoLock on the assumption the queuing statement
 *                        still holds one -- so the importers close with NoLock
 *
 * A rewrite is the other case: it moves rows that already satisfied every
 * constraint, and the row it is replacing is still visible while it does, so a
 * conflict check there would find the row against itself, and a trigger must
 * not see a row that was not inserted. It must enforce nothing, and
 * ExecInsertIndexTuples has no mode for that, so it keeps the hand-rolled loop
 * -- index_insert with UNIQUE_CHECK_NO, honouring partial index predicates.
 * That path stays deliberately, not by omission.
 *
 * Written fresh for pgColumnar from the public PostgreSQL index API.
 *
 *-------------------------------------------------------------------------
 */
#include "columnar.h"

#include "access/genam.h"
#include "access/sysattr.h"
#include "access/table.h"
#include "catalog/index.h"
#include "executor/executor.h"
#include "executor/nodeModifyTable.h"
#include "nodes/execnodes.h"
#if PG_VERSION_NUM >= 180000
#include "rewrite/rewriteHandler.h"
#endif
#include "utils/rel.h"
#include "commands/trigger.h"
#include "nodes/parsenodes.h"

/*
 * PgColumnarIndexInsertBegin
 *		Prepare to maintain the relation's indexes for a run of rewritten rows,
 *		checking nothing. The caller must hold a lock on rel that permits
 *		insertion. The importers do not come here: PgColumnarImportBegin gives
 *		them the executor's index maintenance.
 */
PgColumnarIndexInsertState *
PgColumnarIndexInsertBegin(Relation rel)
{
	PgColumnarIndexInsertState *st = palloc0(sizeof(PgColumnarIndexInsertState));
	List	   *oids;
	int			cap;
	ListCell   *lc;

	st->estate = CreateExecutorState();
	st->slot = MakeSingleTupleTableSlot(RelationGetDescr(rel), &TTSOpsVirtual);

	oids = RelationGetIndexList(rel);
	cap = Max(list_length(oids), 1);
	st->n = 0;
	st->rels = palloc(cap * sizeof(Relation));
	st->infos = palloc(cap * sizeof(IndexInfo *));
	st->predicates = palloc(cap * sizeof(ExprState *));

	foreach(lc, oids)
	{
		Oid			ioid = lfirst_oid(lc);
		Relation	irel = index_open(ioid, RowExclusiveLock);
		IndexInfo  *info;

		/*
		 * indisready alone, which is the test the executor applies:
		 * BuildIndexInfo passes indisready as ii_ReadyForInserts and
		 * ExecInsertIndexTuples skips on that, never consulting indisvalid.
		 *
		 * The difference is the whole point of indisready. CREATE INDEX
		 * CONCURRENTLY sets it before its second scan precisely so that
		 * concurrent writers maintain the index while the build runs -- the
		 * builder is not responsible for rows written after it started, so
		 * skipping an indisready index loses them rather than avoiding a
		 * double insert.
		 *
		 * Reachable through CREATE INDEX CONCURRENTLY: from phase 2 the index
		 * is ready but not yet valid, and a write that validate's reference
		 * snapshot does not see reaches the index only through this insert.
		 * Reachable as debris too: a failed concurrent build leaves
		 * the index ready but invalid until someone drops or reindexes it, and
		 * in that state an ordinary INSERT maintains it, so this path must.
		 */
		if (!irel->rd_index->indisready)
		{
			index_close(irel, RowExclusiveLock);
			continue;
		}
		info = BuildIndexInfo(irel);
		st->rels[st->n] = irel;
		st->infos[st->n] = info;
		st->predicates[st->n] = (info->ii_Predicate != NIL)
			? ExecPrepareQual(info->ii_Predicate, st->estate)
			: NULL;
		st->n++;
	}

	return st;
}

/*
 * PgColumnarIndexInsertRow
 *		Put one row into every open index, under the row number's synthetic item
 *		pointer.
 */
void
PgColumnarIndexInsertRow(PgColumnarIndexInsertState *st, Relation rel,
					   Datum *values, bool *isnull, uint64 rowNumber)
{
	int			natts = RelationGetDescr(rel)->natts;
	ExprContext *econtext = GetPerTupleExprContext(st->estate);
	ItemPointerData tid;
	int			i;

	if (st->n == 0)
		return;

	PgColumnarRowNumberToItemPointer(rowNumber, &tid);

	ExecClearTuple(st->slot);
	memcpy(st->slot->tts_values, values, natts * sizeof(Datum));
	memcpy(st->slot->tts_isnull, isnull, natts * sizeof(bool));
	ExecStoreVirtualTuple(st->slot);
	st->slot->tts_tid = tid;
	econtext->ecxt_scantuple = st->slot;

	for (i = 0; i < st->n; i++)
	{
		Datum		ivalues[INDEX_MAX_KEYS];
		bool		inulls[INDEX_MAX_KEYS];

		/* skip rows a partial index does not cover */
		if (st->predicates[i] != NULL && !ExecQual(st->predicates[i], econtext))
			continue;

		FormIndexDatum(st->infos[i], st->slot, st->estate, ivalues, inulls);
		index_insert(st->rels[i], ivalues, inulls, &tid, rel,
					 UNIQUE_CHECK_NO, false, st->infos[i]);

	}
	ResetPerTupleExprContext(st->estate);
}

/*
 * PgColumnarIndexInsertEnd
 *		Close the indexes and free the state. The locks are held until the end of
 *		the transaction, as index_close with RowExclusiveLock leaves them.
 */
void
PgColumnarIndexInsertEnd(PgColumnarIndexInsertState *st)
{
	int			i;

	for (i = 0; i < st->n; i++)
		index_close(st->rels[i], RowExclusiveLock);

	if (st->slot != NULL)
		ExecDropSingleTupleTableSlot(st->slot);
	if (st->estate != NULL)
		FreeExecutorState(st->estate);
}

/*
 * The INSERT path of the importers: what COPY FROM does with each row (#2364,
 * #2367).
 *
 * table_tuple_insert writes the row and does nothing else. The triggers, the
 * stored generated columns, NOT NULL, CHECK, the partition constraint, the
 * index entries and the foreign keys are the executor's, applied by ExecInsert
 * and by CopyFrom around that call. The importers had none of it but the index
 * entries, and those came with ExecARInsertTriggers attached, so a target with
 * no index checked no foreign key and fired no AFTER ROW trigger, and no
 * target fired a BEFORE ROW or statement trigger.
 *
 * This does what CopyFrom does, in its order and on the same conditions:
 *
 *   Begin  an after-trigger query level, transition capture for a trigger
 *          that has a REFERENCING NEW TABLE, ExecBSInsertTriggers
 *   Row    ExecBRInsertTriggers, which may change the row or skip it;
 *          ExecComputeStoredGenerated when the relation has a stored
 *          generated column, ExecConstraints when it has any constraint,
 *          ExecPartitionCheck when it is a partition; table_tuple_insert;
 *          ExecInsertIndexTuples when it has an index; ExecARInsertTriggers,
 *          which queues the AFTER ROW triggers, the foreign keys' checks and
 *          a deferred unique or exclusion recheck
 *   End    ExecASInsertTriggers, and the end of the query level, which fires
 *          what was queued and is not deferred
 *
 * The functions are core's, so whatever decides whether a trigger fires -- its
 * WHEN condition, ALTER TABLE ... DISABLE TRIGGER, session_replication_role --
 * and whether a constraint applies -- NOT ENFORCED, NOT VALID, DEFERRABLE -- is
 * decided as it is for COPY. A row a BEFORE trigger skips is not written and
 * not counted. Importing into a partition names the partition, as COPY into it
 * does: the row triggers it inherited fire, its parent's statement triggers do
 * not.
 *
 * A relation with no trigger, no constraint and no index that is not a
 * partition gets no state at all, and the import pays one test per row.
 */
PgColumnarImportState *
PgColumnarImportBegin(Relation rel)
{
	TupleConstr *constr = RelationGetDescr(rel)->constr;
	bool		partition = rel->rd_rel->relispartition;
	bool		indexes = RelationGetIndexList(rel) != NIL;
	TriggerDesc *trigdesc = rel->trigdesc;
	PgColumnarImportState *st;
	RangeTblEntry *rte;
	TupleDesc	tupdesc = RelationGetDescr(rel);
	Bitmapset  *cols = NULL;
	int			i;

	COLUMNAR_RTE_PERMINFO_DECL(perm);

	if (constr == NULL && !partition && !indexes && trigdesc == NULL)
		return NULL;

	st = palloc0(sizeof(PgColumnarImportState));
	st->constraints = constr != NULL;
	st->generated = constr != NULL && constr->has_generated_stored;
	st->partition = partition;
	st->estate = CreateExecutorState();

	/*
	 * The range table is what ExecConstraints reads the inserted columns from
	 * when it builds the DETAIL: a caller who may insert the columns but not
	 * read them is shown the row, as an INSERT shows it. Every live column is
	 * inserted. No permission is requested here; the importer has checked its
	 * caller's.
	 */
	for (i = 0; i < tupdesc->natts; i++)
		if (!TupleDescAttr(tupdesc, i)->attisdropped)
			cols = bms_add_member(cols, i + 1 - FirstLowInvalidHeapAttributeNumber);

	rte = makeNode(RangeTblEntry);
	rte->rtekind = RTE_RELATION;
	rte->relid = RelationGetRelid(rel);
	rte->relkind = rel->rd_rel->relkind;
	rte->rellockmode = RowExclusiveLock;
	COLUMNAR_RTE_PERMINFO_INIT(rte, perm, RelationGetRelid(rel));
	COLUMNAR_RTE_SET_INSERTED_COLS(rte, perm, cols);
	COLUMNAR_EXEC_INIT_RANGE_TABLE(st->estate, rte, perm);

	st->rri = makeNode(ResultRelInfo);
	InitResultRelInfo(st->rri, rel, 1, NULL, 0);
	st->estate->es_opened_result_relations =
		lappend(st->estate->es_opened_result_relations, st->rri);
	if (indexes)
		ExecOpenIndices(st->rri, false);
	st->beforeRow = st->rri->ri_TrigDesc != NULL &&
		st->rri->ri_TrigDesc->trig_insert_before_row;

	/*
	 * The load gets an after-trigger query level of its own, as COPY does.
	 * Without one there is no level for a deferred constraint's recheck to be
	 * queued against, which is what made this path enforce deferrable
	 * constraints immediately (#168), and the AFTER triggers would fire with
	 * the statement that called the importer rather than with the import.
	 */
	AfterTriggerBeginQuery();
	st->transition = MakeTransitionCaptureState(rel->trigdesc,
												RelationGetRelid(rel),
												CMD_INSERT);
	ExecBSInsertTriggers(st->estate, st->rri);

	return st;
}

/*
 * PgColumnarImportRow
 *		Insert one row as COPY FROM does, the slot holding the file's values.
 *		Returns false when a BEFORE ROW trigger skipped it: nothing is written
 *		and the caller does not count it. A row that breaks a constraint is
 *		refused with INSERT's SQLSTATE, message and DETAIL.
 */
bool
PgColumnarImportRow(PgColumnarImportState *st, Relation rel,
					TupleTableSlot *slot, CommandId cid)
{
	List	   *recheck = NIL;

	if (st == NULL)
	{
		table_tuple_insert(rel, slot, cid, 0, NULL);
		return true;
	}

	/* a trigger reads tableoid from the slot, and the index code asserts it */
	slot->tts_tableOid = RelationGetRelid(rel);

	if (st->beforeRow && !ExecBRInsertTriggers(st->estate, st->rri, slot))
	{
		ResetPerTupleExprContext(st->estate);
		return false;
	}

	if (st->generated)
		ExecComputeStoredGenerated(st->rri, st->estate, slot, CMD_INSERT);
	if (st->constraints)
		ExecConstraints(st->rri, slot, st->estate);
	if (st->partition)
		ExecPartitionCheck(st->rri, slot, st->estate, true);

	table_tuple_insert(rel, slot, cid, 0, NULL);

	/*
	 * A non-immediate index comes back in recheck rather than having been
	 * checked; ExecARInsertTriggers turns it into a constraint event fired at
	 * commit. It is also what makes an exclusion constraint and a partial index
	 * correct here without this file knowing about either.
	 */
	if (st->rri->ri_NumIndices > 0)
		recheck = COLUMNAR_EXEC_INSERT_INDEX_TUPLES(st->rri, slot, st->estate);
	ExecARInsertTriggers(st->estate, st->rri, slot, recheck, st->transition);
	list_free(recheck);

	/*
	 * Last, not first: a BEFORE trigger's new row lives in the per-tuple
	 * memory until it has been written, indexed and queued.
	 */
	ResetPerTupleExprContext(st->estate);
	return true;
}

/*
 * PgColumnarImportEnd
 *		Fire the AFTER STATEMENT triggers and what the rows queued, then free
 *		the state. Deferred events survive this: they fire at commit against
 *		state the trigger machinery builds for itself, which is why the
 *		importers leave the relation locked.
 */
void
PgColumnarImportEnd(PgColumnarImportState *st)
{
	if (st == NULL)
		return;
	ExecASInsertTriggers(st->estate, st->rri, st->transition);
	AfterTriggerEndQuery(st->estate);

	/*
	 * Firing a row trigger made slots in the tuple table that pin the
	 * relation's descriptor; without this the transaction ends with "resource
	 * was not closed: TupleDesc" (#2367). CopyFrom's teardown, in its order.
	 */
	ExecResetTupleTable(st->estate->es_tupleTable, false);
	ExecCloseResultRelations(st->estate);
	FreeExecutorState(st->estate);
	pfree(st);
}

/*
 * Virtual generated column evaluation for direct-storage exporters (#2491).
 *
 * PostgreSQL 18 introduced VIRTUAL generated columns (attgenerated = 'v'),
 * which are also the default for `GENERATED ALWAYS AS (...)`. pgColumnar writes
 * no column chunk for them (src/columnar_write_state.c), so PgColumnarReadNextRow
 * leaves their slots NULL. Normal queries expand their generation expressions in
 * the rewriter; direct-storage exporters (Parquet, parallel Parquet, Arrow)
 * bypass the rewriter and evaluate them here per row before encoding.
 */
struct PgColumnarVirtualGen
{
#if PG_VERSION_NUM >= 180000
	EState	   *estate;
	ExprContext *econtext;
	TupleTableSlot *slot;
	int			natts;
	int			nvirtual;
	int		   *attidxs;
	ExprState **exprs;
#else
	int			unused;
#endif
};

PgColumnarVirtualGen *
PgColumnarVirtualGenBegin(Relation rel)
{
#if PG_VERSION_NUM >= 180000
	TupleDesc	tupdesc = RelationGetDescr(rel);
	int			nvirtual = 0;
	int			i;
	int			k;
	PgColumnarVirtualGen *vg;

	for (i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);

		if (!att->attisdropped && att->attgenerated == ATTRIBUTE_GENERATED_VIRTUAL)
			nvirtual++;
	}
	if (nvirtual == 0)
		return NULL;

	vg = palloc0(sizeof(PgColumnarVirtualGen));
	vg->estate = CreateExecutorState();
	vg->econtext = GetPerTupleExprContext(vg->estate);
	vg->slot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsVirtual);
	vg->natts = tupdesc->natts;
	vg->nvirtual = nvirtual;
	vg->attidxs = palloc(sizeof(int) * nvirtual);
	vg->exprs = palloc(sizeof(ExprState *) * nvirtual);

	k = 0;
	for (i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);

		if (!att->attisdropped && att->attgenerated == ATTRIBUTE_GENERATED_VIRTUAL)
		{
			Node	   *expr = build_generation_expression(rel, i + 1);

			vg->attidxs[k] = i;
			vg->exprs[k] = ExecPrepareExpr((Expr *) expr, vg->estate);
			k++;
		}
	}
	return vg;
#else
	return NULL;
#endif
}

void
PgColumnarVirtualGenEval(PgColumnarVirtualGen *vg, Datum *values, bool *nulls)
{
#if PG_VERSION_NUM >= 180000
	int			i;

	if (vg == NULL)
		return;

	/*
	 * Reset at the start of the row, not the end: varlena and composite Datums
	 * returned by ExecEvalExprSwitchContext live in ecxt_per_tuple_memory while
	 * the caller encodes this row, and are freed before the next row runs.
	 */
	ResetExprContext(vg->econtext);
	ExecClearTuple(vg->slot);
	memcpy(vg->slot->tts_values, values, sizeof(Datum) * vg->natts);
	memcpy(vg->slot->tts_isnull, nulls, sizeof(bool) * vg->natts);
	ExecStoreVirtualTuple(vg->slot);
	vg->econtext->ecxt_scantuple = vg->slot;

	for (i = 0; i < vg->nvirtual; i++)
	{
		int			attidx = vg->attidxs[i];

		values[attidx] = ExecEvalExprSwitchContext(vg->exprs[i],
												   vg->econtext,
												   &nulls[attidx]);
	}
#endif
}

void
PgColumnarVirtualGenEnd(PgColumnarVirtualGen *vg)
{
#if PG_VERSION_NUM >= 180000
	if (vg == NULL)
		return;
	ExecDropSingleTupleTableSlot(vg->slot);
	FreeExecutorState(vg->estate);
	pfree(vg->attidxs);
	pfree(vg->exprs);
	pfree(vg);
#endif
}
