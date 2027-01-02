/*-------------------------------------------------------------------------
 *
 * pgcolumnar_vacuum.c
 *		Compaction, statistics, and storage-id lookup functions for pgColumnar
 *		(spec 8.2, 9). columnar.vacuum rewrites a columnar table's live rows
 *		into fresh, full stripes: this combines many small stripes into few and
 *		physically reclaims the space of rows marked deleted in the delete vector,
 *		since deleted rows are simply not read back. columnar.stats reports the
 *		per-stripe layout (implemented in SQL over the catalog, using the
 *		get_storage_id function here to resolve a relation to its storage id).
 *
 * The rewrite swaps the relation to a new relfilenode (RelationSetNewRelfile-
 * number), which is transactional: on rollback the original storage remains.
 * Because compaction assigns fresh row numbers, indexes are rebuilt afterward
 * so their synthetic item pointers (spec 6) address the new rows.
 *
 * Independent MIT implementation built from
 * design/NATIVE_FORMAT_AND_INTERFACE_SPEC.md and the public PostgreSQL API only.
 *
 *-------------------------------------------------------------------------
 */
#include "columnar.h"
#include "columnar_metadata.h"
#include "columnar_curve.h"
#include "columnar_storage.h"
#include "columnar_write_state.h"
#include "columnar_compat.h"

#include <math.h>

#include "fmgr.h"
#include "access/genam.h"
#include "access/htup_details.h"
#include "access/tableam.h"
#include "catalog/pg_am.h"
#include "access/xact.h"
#include "access/relation.h"
#include "access/table.h"
#include "catalog/index.h"
#include "catalog/pg_class.h"
#include "catalog/pg_type.h"
#include "executor/executor.h"
#include "executor/tuptable.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "storage/latch.h"
#include "storage/lmgr.h"
#include "storage/lock.h"
#include "storage/lockdefs.h"
#include "storage/predicate.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "storage/smgr.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/inval.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/relcache.h"
#include "utils/timestamp.h"
#include "utils/rls.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "commands/trigger.h"
#include "utils/tuplesort.h"
#include "utils/tuplestore.h"
#include "utils/typcache.h"
#include "utils/lsyscache.h"
#include "utils/uuid.h"
#include "utils/builtins.h"

PG_FUNCTION_INFO_V1(pgcolumnar_relation_storageid);
PG_FUNCTION_INFO_V1(pgcolumnar_vacuum);
PG_FUNCTION_INFO_V1(pgcolumnar_vacuum_sorted);
PG_FUNCTION_INFO_V1(pgcolumnar_cluster);
PG_FUNCTION_INFO_V1(pgcolumnar_cluster_hilbert);
PG_FUNCTION_INFO_V1(pgcolumnar_compact);
PG_FUNCTION_INFO_V1(pgcolumnar_expire);
PG_FUNCTION_INFO_V1(pgcolumnar_compact_rewrite);
PG_FUNCTION_INFO_V1(pgcolumnar_recluster);
PG_FUNCTION_INFO_V1(pgcolumnar_recluster_hilbert);
PG_FUNCTION_INFO_V1(pgcolumnar_truncate);
PG_FUNCTION_INFO_V1(pgcolumnar_debug_advance_reserved_offset);
PG_FUNCTION_INFO_V1(pgcolumnar_debug_set_metapage_version);

/* physical end-truncation opt-in (GUC), registered in _PG_init. Default off
 * until the abort/crash path is fully hardened and matrix-validated. */
bool		pgcolumnar_enable_end_truncation = false;

PG_FUNCTION_INFO_V1(pgcolumnar_require_caller_select);

/*
 * pgcolumnar_require_caller_select(rel regclass) -> void
 *		Raise unless the CALLER may SELECT the relation.
 *
 * Exists for pgcolumnar.stats, which is SECURITY DEFINER (#560). stats() reads
 * pgcolumnar's catalog tables, which carry no GRANT, so a columnar table's own
 * owner could not read the statistics of the table they own. Granting SELECT on
 * those catalogs instead would publish pgcolumnar.zone_map, which stores per
 * column minimum, maximum and sum for every columnar table: actual column
 * values, and a much larger disclosure than the bug being fixed.
 *
 * GetOuterUserId, NOT GetUserId. Inside a SECURITY DEFINER function the
 * effective user is the function's OWNER, so GetUserId returns the superuser who
 * installed the extension and pg_class_aclcheck against it returns ACLCHECK_OK
 * for every relation in the database. Such a check refuses nobody while looking
 * exactly like a correct one. Measured on a build of this tree:
 *
 *		plain call   as t_id: cur=t_id      outer=t_id  sess=t_id
 *		definer call as t_id: cur=postgres  outer=t_id  sess=t_id
 *
 * GetOuterUserId is the calling role, and it follows SET ROLE, which is the
 * behaviour wanted: the privilege tested is the one the caller is acting with.
 */
Datum
pgcolumnar_require_caller_select(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	AclResult	ac;

	/*
	 * The lock before the check (#2476), the lock every caller's later
	 * get_storage_id takes. Without it the check ran unlocked, the caller then
	 * waited in get_storage_id, and a REVOKE that committed during that wait
	 * was never seen. Taking it accepts what committed while it waited. Held
	 * to the end of the transaction, as a SELECT holds it.
	 */
	LockRelationOid(relid, AccessShareLock);
	ac = pg_class_aclcheck(relid, GetOuterUserId(), ACL_SELECT);

	if (ac != ACLCHECK_OK)
		aclcheck_error(ac, OBJECT_TABLE, get_rel_name(relid));

	PG_RETURN_VOID();
}

/*
 * PgColumnarRequireNoRowSecurity
 *		Refuse a relation whose row-level security policies apply to this caller.
 *
 * Row-level security is applied by the REWRITER to a query's range table entry.
 * Every entry point that calls this opens storage and reads or writes it
 * directly, so there is no query to rewrite and no policy is ever consulted. A
 * caller holding SELECT but restricted to one row by a policy received every
 * row (#563).
 *
 * Refusing is the fix rather than applying the policies, deliberately. Routing
 * these reads through SPI or the executor would discard the reason
 * direct-storage access exists, and evaluating policies per row would
 * reimplement the rewriter inside an extension. A refusal closes the hole
 * completely, is cheap, and is defensible the day it ships.
 *
 * The bar is RLS_ENABLED and nothing wider. check_enable_rls returns
 * RLS_NONE_ENV for a superuser, a BYPASSRLS role, and an owner without FORCE
 * ROW LEVEL SECURITY. All of those already read every row by other means, so
 * refusing them would break admin tooling and export fixtures while buying no
 * confidentiality. noError is true so the verdict does not change with the
 * row_security GUC.
 *
 * FORCE ROW LEVEL SECURITY makes check_enable_rls return RLS_ENABLED for the
 * owner too, which is why declaring this surface owner-only would narrow the
 * hole rather than close it.
 *
 * Call this AFTER the relation ACL check, not before it, and after the
 * relation lock: a policy that commits while the lock waits is otherwise
 * never seen (#2476).
 *
 * An earlier version of this argued the opposite, that an RLS check below the
 * ACL check "is never reached by the only caller that needs it". That reasoning
 * is wrong and was corrected in review: the caller this exists for HOLDS
 * SELECT, so it passes pg_class_aclcheck without raising and reaches whatever
 * follows. The ACL check only raises for a caller who lacks the privilege.
 *
 * What the order actually decides is the error a caller WITHOUT privilege sees
 * on an RLS table. With this check first, they were told "row-level security is
 * in force", which discloses RLS state that ordinary SQL does not, and disagrees
 * with core, which applies the ACL first. Measured:
 *
 *		RLS on, no-select, ordinary SQL     -> permission denied for table
 *		RLS on, no-select, read_projection  -> row-level security is in force
 *
 * Below the ACL check both say "permission denied", and the intended caller's
 * behaviour is identical either way.
 */
void
PgColumnarRequireNoRowSecurity(Oid relid)
{
	if (check_enable_rls(relid, InvalidOid, true) == RLS_ENABLED)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("row-level security is in force on \"%s\"",
						get_rel_name(relid)),
				 errdetail("pgcolumnar reads and writes this relation's storage "
						   "directly, so row-level security policies are not "
						   "applied."),
				 errhint("Use ordinary SQL against the table, which applies the "
						 "policies.")));
}

/*
 * PgColumnarRefuseOwnLockConflict
 *		Refuse, before any background worker starts, when this transaction already
 *		holds a lock on relid that conflicts with the lock the workers will take
 *		on it (#2183).
 *
 * parallel_export_parquet's workers open the table, or each leaf, with ACCESS
 * SHARE, and parallel_copy's coordinator and loaders open the target, and the
 * partitions they route to, with ROW EXCLUSIVE. Each worker runs in its own
 * transaction, outside this backend's lock group, and this backend waits for
 * them on a latch. So after LOCK TABLE or TRUNCATE in the caller's transaction a
 * worker's lock request waited on the caller's own lock, the deadlock detector
 * never saw the cycle, and the statement waited until statement_timeout.
 *
 * parallel_flush got around the same wait by not opening the table in its
 * workers at all (#2072). These workers scan or load the table itself, so that
 * is not open to them. Nor is letting them past the lock: each runs in its own
 * transaction and cannot see what the caller did under it (after TRUNCATE, an
 * uncommitted new relfilenode). So the call is refused, naming the lock and the
 * relation.
 *
 * Only the modes that conflict with workerlock are refused, read from the lock
 * method's own conflict table: export (ACCESS SHARE) is refused for ACCESS
 * EXCLUSIVE only, and still runs under SHARE; parallel_copy (ROW EXCLUSIVE) is
 * refused for SHARE and stronger, but not for SHARE UPDATE EXCLUSIVE, which is
 * stronger by number and does not conflict. Locks on other relations, and the
 * caller's own ACCESS SHARE from opening the table, conflict with nothing here.
 */
void
PgColumnarRefuseOwnLockConflict(const char *funcname, Oid relid, LOCKMODE workerlock)
{
	LOCKMODE	held;
	const char *hint;

	for (held = MaxLockMode; held > NoLock; held--)
	{
		if (!DoLockModesConflict(held, workerlock) ||
			!CheckRelationOidLockedByMe(relid, held, false))
			continue;

		/*
		 * pgcolumnar.add_projection and drop_projection hold SHARE and SHARE ROW
		 * EXCLUSIVE to transaction end (#2215), so they are a cause too, but only
		 * for workers whose lock conflicts with them: parallel_copy's, not
		 * export's.
		 */
		hint = DoLockModesConflict(ShareLock, workerlock)
			? "Run it in a transaction that does not hold that lock, for example "
			  "before the LOCK TABLE, TRUNCATE, pgcolumnar.add_projection or "
			  "pgcolumnar.drop_projection, or after COMMIT."
			: "Run it in a transaction that does not hold that lock, for example "
			  "before the LOCK TABLE or TRUNCATE, or after COMMIT.";
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("%s cannot run while this transaction holds %s on \"%s\"",
						funcname, GetLockmodeName(DEFAULT_LOCKMETHOD, held),
						get_rel_name(relid)),
				 errdetail("Its background workers take %s on \"%s\" in their own "
						   "transactions, so they would wait for this transaction "
						   "to end.",
						   GetLockmodeName(DEFAULT_LOCKMETHOD, workerlock),
						   get_rel_name(relid)),
				 errhint("%s", hint)));
	}
}

/*
 * PgColumnarRequireTableOwner
 *		Error unless the current user owns the relation (superusers pass). Every
 *		maintenance and projection-DDL function gates on this: they rewrite data,
 *		reclaim space, or take strong locks (truncate takes AccessExclusiveLock),
 *		so they must be owner-only, like VACUUM and CLUSTER.
 */
void
PgColumnarRequireTableOwner(Relation rel)
{
	if (!COLUMNAR_TABLE_OWNERCHECK(RelationGetRelid(rel)))
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE,
					   RelationGetRelationName(rel));
}

/*
 * Same check on an Oid, for callers that must refuse BEFORE table_open (#568).
 * vacuum, vacuum_sorted and cluster open with AccessExclusiveLock, which queues
 * in the lock FIFO ahead of readers. An unprivileged caller that reached
 * table_open would sit in that queue and block every reader of a table it does
 * not own until its own lock request was resolved, so it has to be turned away
 * before the lock is requested rather than after it is held.
 */
void
PgColumnarRequireTableOwnerByOid(Oid relid)
{
	if (!COLUMNAR_TABLE_OWNERCHECK(relid))
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE, get_rel_name(relid));
}

/*
 * Recheck ownership after table_open (#2053 review). An ALTER TABLE ... OWNER
 * TO ... can commit while table_open waits for its lock; for the online
 * rewrites, switch_to_owner then switches to rel->rd_rel->relowner, and for
 * vacuum/cluster, core's reindex_relation does the same, so an unverified lock
 * wait would let a former owner run index code as the new owner. Close rel
 * with lockmode before raising.
 *
 * Every owner-only entry point that checks by Oid and then waits in table_open
 * calls this straight after the open (#2472): without it a former owner's expire
 * deleted the new owner's rows, and her drop_projection dropped the new owner's
 * projection. Core makes the same check after its lock, for VACUUM in
 * vacuum_is_permitted_for_relation and for CLUSTER.
 */
void
PgColumnarRequireTableOwnerAfterLock(Relation rel, LOCKMODE lockmode)
{
	if (!COLUMNAR_TABLE_OWNERCHECK(RelationGetRelid(rel)))
	{
		char	   *relname = pstrdup(RelationGetRelationName(rel));

		table_close(rel, lockmode);
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE, relname);
	}
}

/*
 * pgcolumnar.caller_owns_table(rel regclass, take_lock boolean) -> boolean
 *		Whether the calling role owns rel; for the SECURITY DEFINER helpers that
 *		read the extension's catalogs for analyze and rebuild_projections (#2561).
 *
 *		Those helpers run as the extension's owner, so that a table's owner may
 *		read the catalog rows of their own table, which carry no GRANT. This is
 *		then what keeps every other role's rows from the caller. GetOuterUserId,
 *		as in require_options_owner (#2477): inside a SECURITY DEFINER function
 *		GetUserId is the function's owner, a superuser, who owns everything.
 *
 *		With take_lock, the caller is judged before ShareUpdateExclusiveLock, the
 *		lock ANALYZE takes, and again after it, as #2472 does for the maintenance
 *		verbs. Before, so a role that owns nothing never queues for a lock on a
 *		table it cannot analyze (#568). After, because an ALTER TABLE ... OWNER TO
 *		can commit while the call waits, and the former owner must then get no
 *		rows. Without take_lock it judges once and takes no lock: the no-argument
 *		rebuild_projections asks it of every declared table, and must not queue
 *		on the tables it skips.
 *
 *		A relation that does not exist is not owned. Returns false rather than
 *		raising, so the caller decides whether a refusal names the table.
 */
PG_FUNCTION_INFO_V1(pgcolumnar_caller_owns_table);

Datum
pgcolumnar_caller_owns_table(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	bool		take_lock = PG_GETARG_BOOL(1);
	Oid			caller = GetOuterUserId();

	if (!SearchSysCacheExists1(RELOID, ObjectIdGetDatum(relid)) ||
		!COLUMNAR_TABLE_OWNERCHECK_ROLE(relid, caller))
		PG_RETURN_BOOL(false);
	if (!take_lock)
		PG_RETURN_BOOL(true);

	LockRelationOid(relid, ShareUpdateExclusiveLock);
	if (!SearchSysCacheExists1(RELOID, ObjectIdGetDatum(relid)) ||
		!COLUMNAR_TABLE_OWNERCHECK_ROLE(relid, caller))
	{
		UnlockRelationOid(relid, ShareUpdateExclusiveLock);
		PG_RETURN_BOOL(false);
	}
	PG_RETURN_BOOL(true);
}

/*
 * The caller's identity, saved while a verb runs as the table's owner.
 */
typedef struct OwnerSwitch
{
	Oid			userid;
	int			secContext;
	int			gucNestLevel;
} OwnerSwitch;

/*
 * switch_to_owner
 *		Run the rest of a verb as the table's owner, security-restricted, with
 *		GUC changes local to it (#2053).
 *
 *		An online rewrite puts every moved row back into each index itself
 *		(PgColumnarIndexInsertRow), so it evaluates the owner's index expressions
 *		and partial-index predicates. Those are code the OWNER chose, and they
 *		ran as the CALLER: the maintenance daemon calls compact_rewrite and
 *		recluster as the bootstrap superuser, and a superuser may call either on
 *		any table, so an unprivileged owner's function ran as superuser.
 *		merge_small_groups (#2254) re-inserts the rows of every run it merges
 *		the same way (merge_run), and a superuser may call it on any table, so
 *		it switches too. The callers: compact_rewrite, recluster_verb and
 *		merge_small_groups.
 *
 *		This is what core's cluster_rel and index_build do, on every supported
 *		major (CVE-2022-1552), and the verbs that rebuild through core were
 *		already covered by index_build. RestrictSearchPath arrived in 17.
 *
 *		Called after the caller's post-lock ownership check, which must judge
 *		the caller. A failure needs no restore: transaction and subtransaction abort
 *		put back the user id, the security context and the GUC nest level.
 */
static void
switch_to_owner(Relation rel, OwnerSwitch *sw)
{
	GetUserIdAndSecContext(&sw->userid, &sw->secContext);
	SetUserIdAndSecContext(rel->rd_rel->relowner,
						   sw->secContext | SECURITY_RESTRICTED_OPERATION);
	sw->gucNestLevel = NewGUCNestLevel();
#if PG_VERSION_NUM >= 170000
	RestrictSearchPath();
#endif
}

/* restore_caller: undo switch_to_owner on the success path. */
static void
restore_caller(OwnerSwitch *sw)
{
	AtEOXact_GUC(false, sw->gucNestLevel);
	SetUserIdAndSecContext(sw->userid, sw->secContext);
}

/* Clustering helpers (defined later, used by the online recluster below) */
static bool cluster_type_supported(Oid typid);
static bool group_stores_column(uint64 storageId, uint64 groupNumber, int columnIndex);
static bool group_has_live_null(Relation rel, NativeRowGroupMetadata *rg,
								AttrNumber attno);

/*
 * One row's clustering key, for one curve. Both curves produce the same width
 * from the same ordinals and differ only by the transpose, so a rewrite picks
 * the function once and the read loop below is identical for either (#889).
 */
typedef bytea *(*ClusterKeyFn) (Datum *values, bool *isnull, AttrNumber *atts,
								int ncols, TupleDesc tupdesc);

static bytea *cluster_zorder_key(Datum *values, bool *isnull, AttrNumber *atts,
								 int ncols, TupleDesc tupdesc);
static bytea *cluster_hilbert_key(Datum *values, bool *isnull, AttrNumber *atts,
								  int ncols, TupleDesc tupdesc);
static ClusterKeyFn cluster_key_fn(const char *curve);
static const char *cluster_inherited_curve(Relation rel, int ncols,
										   AttrNumber *atts);
static void pgcolumnar_compact_relation_curve(Relation rel, int ncols,
											  AttrNumber *atts,
											  const char *curve);
/* Names an ordering rewrite records as its key (defined later, #415) */
static List *sort_key_names(TupleDesc tupdesc, AttrNumber *atts, int ncols);
static bool sort_key_matches(TupleDesc tupdesc, AttrNumber *atts, int ncols,
							 List *recorded);
static bool relation_is_hilbert(Relation rel);
static bool vacuum_sorted_gate_is_noop(Relation rel, int ncols,
									   AttrNumber *atts);

/* v1 refuses tables with more groups than this (one advisory lock per group) */
#define RECLUSTER_MAX_GROUPS 8192

static int
uint64_cmp(const void *a, const void *b)
{
	uint64		x = *(const uint64 *) a;
	uint64		y = *(const uint64 *) b;

	return (x < y) ? -1 : (x > y) ? 1 : 0;
}

/*
 * A retired group and the row numbers it held. Recluster needs both: the number
 * to lock and retire in ascending order, and the range to clear from the
 * visibility map, because those row numbers are being reassigned. Carried in
 * one struct rather than parallel arrays so the sort below cannot separate a
 * group from its range.
 */
typedef struct RetiredGroup
{
	uint64		groupNumber;
	uint64		firstRowNumber;
	uint64		rowCount;
}			RetiredGroup;

static int
retired_group_row_cmp(const void *a, const void *b)
{
	uint64		x = ((const RetiredGroup *) a)->firstRowNumber;
	uint64		y = ((const RetiredGroup *) b)->firstRowNumber;

	return (x > y) - (x < y);
}

/*
 * Is rowNumber in one of the n groups of `byRow` (sorted by firstRowNumber)? The
 * online recluster reads only the groups it listed, so a row a concurrent writer
 * committed after the listing is left where it is, as an appended group, rather
 * than rewritten AND kept (#1633).
 */
static bool
row_in_listed_groups(const RetiredGroup *byRow, int n, uint64 rowNumber)
{
	int			lo = 0,
				hi = n - 1;

	while (lo <= hi)
	{
		int			mid = lo + (hi - lo) / 2;

		if (rowNumber < byRow[mid].firstRowNumber)
			hi = mid - 1;
		else if (rowNumber >= byRow[mid].firstRowNumber + byRow[mid].rowCount)
			lo = mid + 1;
		else
			return true;
	}
	return false;
}

static int
retired_group_cmp(const void *a, const void *b)
{
	uint64		x = ((const RetiredGroup *) a)->groupNumber;
	uint64		y = ((const RetiredGroup *) b)->groupNumber;

	return (x < y) ? -1 : (x > y) ? 1 : 0;
}

/* the deleted-row count of one group, as `snapshot` sees its delete vectors */
static int64
group_deleted_count(uint64 storageId, uint64 groupNumber, Snapshot snapshot)
{
	List	   *rmList = PgColumnarReadDeleteVectorList(storageId, groupNumber, snapshot);
	ListCell   *lc;
	int64		deleted = 0;

	foreach(lc, rmList)
		deleted += ((DeleteVectorMetadata *) lfirst(lc))->deletedCount;
	list_free_deep(rmList);
	return deleted;
}

/* is groupNumber in `rgList` (as PgColumnarReadRowGroupList returns it)? */
static bool
group_listed(List *rgList, uint64 groupNumber)
{
	ListCell   *lc;

	foreach(lc, rgList)
		if (((NativeRowGroupMetadata *) lfirst(lc))->groupNumber == groupNumber)
			return true;
	return false;
}

/*
 * refuse_rewrite_past_snapshot (#2167)
 *		Stop a rewrite that would show this transaction rows its snapshot must
 *		not see, or hide rows it must see.
 *
 * Every rewrite reads the newest committed rows (readSnap, taken after its
 * locks), because a row it skipped would be lost when it retires the old
 * groups. It writes them into groups this transaction owns, and a transaction
 * sees its own rows whatever its snapshot. At READ COMMITTED that is
 * harmless: the next statement takes a newer snapshot anyway. At REPEATABLE
 * READ and SERIALIZABLE the transaction keeps its first snapshot, so a row
 * another session inserted after it became visible, and a row another session
 * deleted after it vanished. Heap's CLUSTER keeps each row's xmin and xmax, so
 * the transaction sees neither change. A row group has one xmin for all its
 * rows, so a rewrite cannot do the same.
 *
 * So, at those levels, compare what the two snapshots see of the groups the
 * rewrite reads and retires: `groups` (nGroups of them), or the whole table
 * when groups is NULL. Each listed group must be visible to the transaction's
 * snapshot (the caller listed it under a newer one), with the same number of
 * deleted rows under both. A group's deletions only grow, so equal counts mean
 * the same rows. For the whole table, the two must list the same groups. When
 * they agree, the rewrite writes exactly the rows the transaction saw. When
 * they do not, raise a serialization failure: a retry takes a new snapshot.
 *
 * Both sides are read through PgColumnarCatalogSnapshot, as the rewrite's own
 * reader is, so this transaction's own groups and deletions count alike.
 */
static void
refuse_rewrite_past_snapshot(Relation rel, uint64 storageId, Snapshot readSnap,
							 const uint64 *groups, int nGroups)
{
	Snapshot	xactSnap;
	Snapshot	xs;
	Snapshot	rs;
	List	   *xList;
	bool		differs = false;
	int			i;

	if (!IsolationUsesXactSnapshot())
		return;

	xactSnap = RegisterSnapshot(GetTransactionSnapshot());
	xs = PgColumnarCatalogSnapshot(xactSnap);
	rs = PgColumnarCatalogSnapshot(readSnap);
	xList = PgColumnarReadRowGroupList(storageId, xs);

	if (groups == NULL)
	{
		List	   *rList = PgColumnarReadRowGroupList(storageId, rs);
		ListCell   *lx;
		ListCell   *lr;

		if (list_length(xList) != list_length(rList))
			differs = true;
		else
			forboth(lx, xList, lr, rList)
			{
				uint64		g = ((NativeRowGroupMetadata *) lfirst(lr))->groupNumber;

				if (((NativeRowGroupMetadata *) lfirst(lx))->groupNumber != g ||
					group_deleted_count(storageId, g, xs) !=
					group_deleted_count(storageId, g, rs))
				{
					differs = true;
					break;
				}
			}
	}
	else
	{
		for (i = 0; i < nGroups && !differs; i++)
			differs = !group_listed(xList, groups[i]) ||
				group_deleted_count(storageId, groups[i], xs) !=
				group_deleted_count(storageId, groups[i], rs);
	}

	UnregisterSnapshot(xactSnap);

	if (differs)
		ereport(ERROR,
				(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
				 errmsg("could not rewrite table \"%s\": rows changed after this transaction's snapshot",
						RelationGetRelationName(rel)),
				 errdetail("A rewrite copies the newest committed rows into this transaction, which would then see rows its snapshot does not, or stop seeing rows it does."),
				 errhint("Retry the transaction, or run the rewrite at READ COMMITTED.")));
}

/* -------------------------------------------------------------------------
 * Online rewrite of partially-deleted row groups (Phase F3b)
 *
 * Reclaims the space of deleted rows in a group that is only partially deleted
 * (F3a retires only fully-dead groups) by rewriting the group's live rows into a
 * new group with fresh row numbers, then retiring the old group -- all under
 * ShareUpdateExclusiveLock, concurrent with readers and writers. Correctness
 * rests on the protocol in design/PHASE_F3B_PLAN.md: the rewrite serializes with
 * deleters on the per-chunk-group advisory lock, and a delete that races a
 * rewrite of its group is aborted with a serialization failure by the
 * conflict check in PgColumnarUpsertDeleteVector.
 * ------------------------------------------------------------------------- */

/* the error a rewrite stops with when rewrite_lock_timeout runs out (#2074) */
static void
rewrite_lock_timeout_error(Relation rel)
{
	ereport(ERROR,
			(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
			 errmsg("could not lock the row groups of table \"%s\" for a rewrite within pgcolumnar.rewrite_lock_timeout (%d ms)",
					RelationGetRelationName(rel), pgcolumnar_rewrite_lock_timeout),
			 errdetail("Concurrent writers kept a row group or the table's storage row locked at every try."),
			 errhint("Run it again when fewer writers are active, or raise pgcolumnar.rewrite_lock_timeout. The table is unchanged.")));
}

/*
 * Wait for one rewrite lock (class 101 for `group`, or class 102 when
 * storageRow), holding no other, and give it back at once when giveBack.
 * With a deadline, lock_timeout is lowered to the time left for this wait,
 * and its expiry past the deadline becomes rewrite_lock_timeout_error.
 */
static void
wait_rewrite_lock(Relation rel, uint64 storageId, bool storageRow, uint64 group,
				  TimestampTz deadline, bool giveBack)
{
	int			savedLockTimeout = LockTimeout;
	MemoryContext cxt = CurrentMemoryContext;

	if (deadline != 0)
	{
		long		left = TimestampDifferenceMilliseconds(GetCurrentTimestamp(), deadline);

		if (left <= 0)
			rewrite_lock_timeout_error(rel);
		if (LockTimeout == 0 || left < LockTimeout)
			LockTimeout = (int) left;
	}
	PG_TRY();
	{
		if (storageRow)
			PgColumnarLockStorageRow(storageId);
		else
			PgColumnarLockChunkGroup(storageId, group);
	}
	PG_CATCH();
	{
		LockTimeout = savedLockTimeout;
		if (deadline != 0 && geterrcode() == ERRCODE_LOCK_NOT_AVAILABLE &&
			GetCurrentTimestamp() >= deadline)
		{
			MemoryContextSwitchTo(cxt);
			FlushErrorState();
			rewrite_lock_timeout_error(rel);
		}
		PG_RE_THROW();
	}
	PG_END_TRY();
	LockTimeout = savedLockTimeout;
	if (giveBack)
	{
		if (storageRow)
			PgColumnarUnlockStorageRow(storageId);
		else
			PgColumnarUnlockChunkGroup(storageId, group);
	}
}

/*
 * lock_rewrite_groups
 *		Take the storage-row lock (class 102) and the chunk-group lock (class 101)
 *		of each of `groups`, held to commit, without ever waiting for one class
 *		while holding the other (#2074).
 *
 * A writer holds both classes to commit and can take them in either order. An
 * UPDATE flushes its new row (102) and then its delete vector (101). A DELETE
 * whose marks a later scan flushes takes 101, and an INSERT flushed at its
 * COMMIT then takes 102. A rewrite that waits for either class while holding
 * the other therefore closes a cycle with one of the two, and the deadlock
 * detector aborts a side. Taking 101 first deadlocked with the UPDATE; taking
 * 102 first deadlocked with the DELETE.
 *
 * So the rewrite waits for 102 holding no group lock, then tries the group
 * locks without waiting. When one is busy it gives back everything it took in
 * this round, waits for that group's lock alone, gives it back, and starts
 * over. Each wait holds neither class, so no cycle can pass through the
 * rewrite. Nothing has been written yet, so giving the locks back is safe.
 *
 * One exception remains: a lock this transaction held before the call (its
 * own earlier write to the table, in the same transaction as the rewrite)
 * stays held through the wait, since an unlock undoes only this call's
 * acquisition. The maintenance daemon avoids this case: it runs each verb in a
 * transaction of its own (#2194; see av_maintain_one).
 *
 * Writers do not queue behind the rewrite in the lock manager, since it never
 * waits there while it holds a lock they need. So that a steady stream of them
 * cannot keep some group busy at every try, the rewrite takes its storage's
 * turnstile first and keeps it to commit; a DELETE or UPDATE planned in a
 * transaction that holds no lock yet waits a bounded time for it (#2185; see
 * PgColumnarRewriteTurnstileBeforeWrite in columnar_metadata.c). The writers
 * already in flight finish, and the rewrite gets every lock. The writers that
 * waited then read the rewritten groups, so their deletes are not lost to it.
 *
 * The waiting has a bound, pgcolumnar.rewrite_lock_timeout. When the time runs
 * out, behind a writer that stays open, the rewrite stops with SQLSTATE 55P03
 * and has changed nothing; the maintenance daemon logs a skip and moves on.
 * Each wait runs with lock_timeout lowered to the time left, so a writer that
 * stays open cannot hold the rewrite past the limit either.
 *
 * Groups are tried in the order given; callers pass them ascending.
 *
 * ROW LOCKS (#2095 step 5). With every lock held, it tries the pins
 * (pin_rewrite_groups), never waiting for one. A group a row lock pins, or
 * whose moved row a carried record still names, is dropped. groups is
 * compacted to the groups kept, in order, and their number returned. 0 means
 * rewrite nothing this cycle.
 */
static int	pin_rewrite_groups(uint64 storageId, uint64 *groups, int nGroups);

static int
lock_rewrite_groups(Relation rel, uint64 storageId, uint64 *groups, int nGroups)
{
	TimestampTz deadline = 0;

	if (pgcolumnar_rewrite_lock_timeout > 0)
		deadline = TimestampTzPlusMilliseconds(GetCurrentTimestamp(),
											   pgcolumnar_rewrite_lock_timeout);
	/* held to commit; writers hold it only for an instant, and another rewrite is excluded by SUEL */
	PgColumnarLockRewriteTurnstile(storageId);
	for (;;)
	{
		int			i;
		uint64		busy;

		CHECK_FOR_INTERRUPTS();

		/*
		 * This transaction wrote to the table, so it holds the storage-row lock
		 * in ShareLock, as every other open writer does (#2184). Waiting for
		 * ExclusiveLock here, holding that and the relation's
		 * ShareUpdateExclusiveLock, deadlocks with another such transaction that
		 * runs a rewrite too: each waits for the other's ShareLock, and the other
		 * for its relation lock. So it does not wait. While another writer is
		 * open, it refuses; it has changed nothing.
		 */
		if (PgColumnarStorageRowShareHeldByMe(storageId))
		{
			if (!PgColumnarConditionalLockStorageRow(storageId))
				ereport(ERROR,
						(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
						 errmsg("cannot rewrite table \"%s\" while another open transaction has written to it",
								RelationGetRelationName(rel)),
						 errdetail("This transaction has written to the table too, and a rewrite that waited for the other writer could deadlock with it."),
						 errhint("Commit this transaction's writes, then run the rewrite in a transaction of its own. The table is unchanged.")));
		}
		else
			wait_rewrite_lock(rel, storageId, true, 0, deadline, false);
		for (i = 0; i < nGroups; i++)
			if (!PgColumnarConditionalLockChunkGroup(storageId, groups[i]))
				break;
		if (i == nGroups)
			return pin_rewrite_groups(storageId, groups, nGroups);

		busy = groups[i];
		while (--i >= 0)
			PgColumnarUnlockChunkGroup(storageId, groups[i]);
		PgColumnarUnlockStorageRow(storageId);

		/* wait for the writer that holds it to finish, holding neither class */
		wait_rewrite_lock(rel, storageId, false, busy, deadline, true);
	}
}

/*
 * pin_rewrite_groups
 *		#2095 step 5 (design section 7, "Step 5"). The caller holds the
 *		storage-row lock and every group lock of groups. Try the storage pin,
 *		then each group's pin, in AccessExclusive, never waiting, so no wait
 *		holds a pin (step 5 design review, P1). Each pin is held to commit.
 *
 *		- A busy storage pin: an escalated row lock holds the storage, so
 *		  nothing is rewritten. Returns 0; the locks stay to commit, as a
 *		  rewrite that wrote nothing keeps them.
 *		- A busy group pin: a row lock holds the group. Drop it and give its
 *		  group lock back.
 *		- A group holding a row whose carried record names a holder still in
 *		  progress (finding 10): drop it, and give its pin and lock back.
 *
 *		Compacts groups to those kept, in order, and returns how many.
 */
static int
pin_rewrite_groups(uint64 storageId, uint64 *groups, int nGroups)
{
	uint64	   *live = NULL;
	int			nlive;
	List	   *ranges = NIL;
	int			kept = 0;
	int			i;
	Snapshot	snap;

	if (!PgColumnarRewriteTryStoragePin(storageId))
		return 0;

	/* registered, as the catalog reads under PG 18's visibility assertion need */
	snap = RegisterSnapshot(GetLatestSnapshot());
	nlive = PgColumnarRowLockRecordLiveRows(storageId, snap, &live);
	if (nlive > 0)
		ranges = PgColumnarReadRowGroupList(storageId, snap);
	UnregisterSnapshot(snap);

	for (i = 0; i < nGroups; i++)
	{
		uint64		g = groups[i];
		bool		drop = false;

		if (!PgColumnarRewriteTryGroupPin(storageId, g))
		{
			PgColumnarUnlockChunkGroup(storageId, g);
			continue;
		}
		if (nlive > 0)
		{
			ListCell   *lc;

			foreach(lc, ranges)
			{
				NativeRowGroupMetadata *rg = lfirst(lc);
				int			j;

				if (rg->groupNumber != g)
					continue;
				for (j = 0; j < nlive && !drop; j++)
					drop = (live[j] >= rg->firstRowNumber &&
							live[j] < rg->firstRowNumber + rg->rowCount);
				break;
			}
		}
		if (drop)
		{
			PgColumnarRewriteUnpinGroup(storageId, g);
			PgColumnarUnlockChunkGroup(storageId, g);
			continue;
		}
		groups[kept++] = g;
	}
	if (live != NULL)
		pfree(live);
	return kept;
}

/* the relation's ready indexes, opened once for a rewrite pass */
static void refuse_rewrite_with_pending_triggers(Relation rel);
static void refuse_table_in_use(Relation rel, const char *what);

/*
 * #2425 M1: THE REWRITE MAP. An online rewrite moves each live row of the
 * groups it retires to a new row number, a non-key UPDATE by the system. It
 * records each (old row, new row) pair as it writes, and before it retires a
 * group it stores the group's map in row_forward (PgColumnarRowForwardWriteMap),
 * so a READ COMMITTED writer or locker whose snapshot still saw the old row
 * follows it, as heap follows t_ctid. Nothing is kept without the catalog (the
 * upgrade window).
 */
typedef struct RewriteMap
{
	bool		on;
	int64	   *pairs;
	Size		n;
	Size		max;
	bool		sorted;			/* pairs ascend by old row */
	uint64		minOld;			/* the least and greatest old row added */
	uint64		maxOld;
} RewriteMap;

/*
 * expected: how many pairs the rewrite will add at most, as far as the caller
 * knows (0: unknown). Allocating them once spares the doublings' copies of a
 * million-row map (#2524); rewrite_map_add still grows past it.
 */
static void
rewrite_map_begin(RewriteMap *m, Size expected)
{
	memset(m, 0, sizeof(*m));
	m->on = PgColumnarRowForwardPresent();
	if (m->on && expected > 0)
	{
		m->max = expected;
		m->pairs = MemoryContextAllocHuge(CurrentMemoryContext,
										  sizeof(int64) * 2 * m->max);
	}
}

static void
rewrite_map_add(RewriteMap *m, uint64 oldRow, uint64 newRow)
{
	if (!m->on)
		return;
	if (m->n == m->max)
	{
		m->max = Max(1024, m->max * 2);
		m->pairs = m->pairs == NULL
			? MemoryContextAllocHuge(CurrentMemoryContext, sizeof(int64) * 2 * m->max)
			: repalloc_huge(m->pairs, sizeof(int64) * 2 * m->max);
	}
	/* a rewrite that reads one group in order adds its pairs sorted (#2524) */
	if (m->n == 0)
	{
		m->sorted = true;
		m->minOld = m->maxOld = oldRow;
	}
	else
	{
		if (oldRow <= (uint64) m->pairs[2 * (m->n - 1)])
			m->sorted = false;
		m->minOld = Min(m->minOld, oldRow);
		m->maxOld = Max(m->maxOld, oldRow);
	}
	m->pairs[2 * m->n] = (int64) oldRow;
	m->pairs[2 * m->n + 1] = (int64) newRow;
	m->n++;
}

static int
rewrite_pair_cmp(const void *a, const void *b)
{
	const int64 *x = (const int64 *) a;
	const int64 *y = (const int64 *) b;

	return x[0] < y[0] ? -1 : x[0] > y[0] ? 1 : 0;
}

/*
 * Sort the pairs by old row, once. recluster adds them in its sort's order, so
 * they arrive shuffled, but their old rows are distinct and fill most of
 * [minOld, maxOld] (the live rows of the groups it read). Placing each pair at
 * its old row's slot sorts them in one pass, where qsort cost recluster about
 * 170 ms per million rows (#2524). A sparse map falls back to qsort.
 */
static void
rewrite_map_sort(RewriteMap *m)
{
	uint64		span;

	if (m->sorted || m->n < 2)
	{
		m->sorted = true;
		return;
	}
	span = m->maxOld - m->minOld + 1;
	if (span <= (uint64) m->n * 4)
	{
		int64	   *slot = MemoryContextAllocHuge(CurrentMemoryContext,
												  sizeof(int64) * span);
		Size		i;
		Size		k = 0;

		/* row numbers are below 2^63, so -1 marks an empty slot */
		memset(slot, 0xff, sizeof(int64) * span);
		for (i = 0; i < m->n; i++)
		{
			uint64		o = (uint64) m->pairs[2 * i] - m->minOld;

			Assert(slot[o] == -1);	/* each old row is added once */
			slot[o] = m->pairs[2 * i + 1];
		}
		for (i = 0; i < span; i++)
		{
			if (slot[i] == -1)
				continue;
			m->pairs[2 * k] = (int64) (m->minOld + i);
			m->pairs[2 * k + 1] = slot[i];
			k++;
		}
		Assert(k == m->n);
		pfree(slot);
	}
	else
		qsort(m->pairs, m->n, sizeof(int64) * 2, rewrite_pair_cmp);
	m->sorted = true;
}

/* the first pair whose old row is at least row (the pairs are sorted) */
static Size
rewrite_map_lower_bound(const RewriteMap *m, uint64 row)
{
	Size		lo = 0;
	Size		hi = m->n;

	while (lo < hi)
	{
		Size		mid = lo + (hi - lo) / 2;

		if ((uint64) m->pairs[2 * mid] < row)
			lo = mid + 1;
		else
			hi = mid;
	}
	return lo;
}

/* store the map of one group, before it is retired; snap is the rewrite's */
static void
rewrite_map_write(RewriteMap *m, uint64 storageId, uint64 groupNumber,
				  uint64 firstRow, uint64 rowCount, Snapshot snap)
{
	Size		lo;
	Size		hi;

	if (!m->on)
		return;
	rewrite_map_sort(m);

	/* the group's pairs: old rows in [firstRow, firstRow + rowCount), found by
	 * binary search, as a scan from 0 per group costs groups x rows (#2524) */
	lo = rewrite_map_lower_bound(m, firstRow);
	hi = rewrite_map_lower_bound(m, firstRow + rowCount);
	PgColumnarRowForwardWriteMap(storageId, groupNumber, firstRow, rowCount,
								 m->pairs + 2 * lo, (int) (hi - lo),
								 PgColumnarCatalogSnapshot(snap));
}

/*
 * rewrite_map_end
 *		The rows of rel that the map names have moved, and the old groups' bits in
 *		the visibility map are clear. Call it after the old groups are retired: a
 *		serializable read of a group that is not retired locks only its row, and that
 *		lock must be there for this to find (#2768).
 *
 *		A serializable index-only scan that fetched no row locked only the page of
 *		the row's old number. A later write names the new one, and would miss that
 *		lock (#2733). So every such lock becomes one on the relation, as heap's
 *		rewrites do. A scan after this finds the bits clear, fetches the row, and
 *		locks the relation itself.
 */
static void
rewrite_map_end(Relation rel, RewriteMap *m)
{
	TransferPredicateLocksToHeapRelation(rel);
	if (m->pairs != NULL)
		pfree(m->pairs);
	m->pairs = NULL;
	m->n = m->max = 0;
}

/*
 * Rewrite one group's live rows into a fresh group and retire the old group.
 * Returns the number of live rows moved. Caller holds ShareUpdateExclusiveLock
 * on rel and has opened the indexes in ris. The old group's range goes to *freed.
 */
static int64
rewrite_one_group(Relation rel, PgColumnarIndexInsertState *ris, uint64 storageId,
				  uint64 groupNumber, uint64 firstRow, uint64 rowCount, List **freed)
{
	Oid			relid = RelationGetRelid(rel);
	int			natts = RelationGetDescr(rel)->natts;
	Datum	   *values = palloc(natts * sizeof(Datum));
	bool	   *isnull = palloc(natts * sizeof(bool));
	PgColumnarWriteState *ws;
	Snapshot	snap;
	PgColumnarReadState *rs;
	uint64		oldRn;
	volatile int64 moved = 0;
	RewriteMap	map;

	/*
	 * The caller already holds this group's chunk-group lock, which serializes
	 * with concurrent deleters to it (see PgColumnarUpsertDeleteVector), and the
	 * storage-row lock: lock_rewrite_groups took both (#2074).
	 */

	/* Read the group's live set under a snapshot taken after the lock, so every
	 * delete committed before the lock is reflected. Register it (not just push
	 * active): the reader derives a catalog snapshot copy from it, in
	 * PgColumnarCatalogSnapshot, that must inherit a nonzero regd_count for PG18's
	 * heap-visibility assertion, which a merely-active GetLatestSnapshot does not
	 * provide. */
	snap = RegisterSnapshot(GetLatestSnapshot());
	PushActiveSnapshot(snap);
	refuse_rewrite_past_snapshot(rel, storageId, snap, &groupNumber, 1);

	/*
	 * Rows this transaction buffered before the rewrite go in groups of their
	 * own, without the stamp below: their xmin is this transaction's, which the
	 * stamp, taken from the source group alone, would not say (#2166).
	 */
	PgColumnarFlushWriteStateForRelation(relid);
	PgColumnarSetRewriteStamp(storageId, PgColumnarGroupsSourceXmin(storageId, &groupNumber, 1));
	ws = PgColumnarGetWriteState(rel);
	rewrite_map_begin(&map, (Size) rowCount);

	/*
	 * Stream the group rather than fetching its rows one at a time.
	 *
	 * PgColumnarReadRowByNumber decodes the whole group to return one value and
	 * relies on the fetch cache to make the next call cheap. That cache holds
	 * only what fits under COLUMNAR_FETCH_CACHE_MAX_BYTES, so a group whose
	 * decoded form exceeds the cap re-decodes the columns that did not fit, once
	 * per row rather than once per group.
	 *
	 * That used to be a cliff rather than a slope: the whole entry was dropped,
	 * so a group over the cap by any margin decoded entirely, per row. Three
	 * columns of 150,000 rows with one varlena among them decodes to 34,713,408
	 * bytes against a 33,554,432 cap: 3.5% over. On an idle box, rewriting
	 * 200,000 rows of that shape did not finish inside 120 seconds, while the
	 * same table without the middle column -- under the cap, so cached -- took
	 * 1.9. #359 made the overflow proportional, which shrinks that gap but does
	 * not close it; streaming remains strictly cheaper than fetching per row.
	 *
	 * A reader restricted to this group decodes it once and walks it, which is
	 * what the loop wanted all along, and it does not care how large the group
	 * is: 60 decode calls for the shape above, against one per row per column.
	 * ANALYZE's sampler was moved off the same per-row fetch for the same
	 * reason.
	 */
	PG_TRY();
	{
		rs = PgColumnarBeginRead(rel, snap, NULL, NULL, 0, NULL);
		PgColumnarReadRestrictToGroups(rs, &groupNumber, 1);

		while (PgColumnarReadNextRow(rs, values, isnull, &oldRn))
		{
			uint64		newRn;

			CHECK_FOR_INTERRUPTS();

			newRn = PgColumnarWriteRow(ws, rel, values, isnull);
			PgColumnarProjectionFanoutRow(rel, ws, newRn, values, isnull);
			PgColumnarIndexInsertRow(ris, rel, values, isnull, newRn);
			rewrite_map_add(&map, oldRn, newRn);
			moved++;
		}

		PgColumnarEndRead(rs);
		PgColumnarFlushWriteStateForRelation(relid);
	}
	PG_FINALLY();
	{
		PgColumnarClearRewriteStamp();
	}
	PG_END_TRY();

	/* atomically (same transaction) the new group is now in the catalog; drop the
	 * old one. Heap MVCC keeps the old group readable to older snapshots.
	 *
	 * The rows just moved carry NEW row numbers, so the old numbers' visibility
	 * map bits must go with the group. Without this an index-only scan answers
	 * from the index for a TID whose group no longer exists. */
	PgColumnarVMClearForRowRange(rel, firstRow, rowCount);
	rewrite_map_write(&map, storageId, groupNumber, firstRow, rowCount, snap);
	PgColumnarRetireGroup(storageId, groupNumber, freed);
	rewrite_map_end(rel, &map);

	PopActiveSnapshot();
	UnregisterSnapshot(snap);
	pfree(values);
	pfree(isnull);
	return moved;
}

/* one candidate group to rewrite */
typedef struct RewriteCandidate
{
	uint64		groupNumber;
	uint64		firstRow;
	uint64		rowCount;
} RewriteCandidate;

/*
 * pgcolumnar_rewrite_partial_groups
 *		Rewrite up to maxGroups groups whose deleted fraction is at least
 *		minDeletedFraction (and which are not fully dead -- F3a handles those).
 *		maxGroups <= 0 means all. Returns the number of groups rewritten.
 */
static int64
pgcolumnar_rewrite_partial_groups(Relation rel, double minDeletedFraction,
								int maxGroups)
{
	uint64		storageId = PgColumnarStorageId(rel);
	Oid			relid = RelationGetRelid(rel);
	Snapshot	snap;
	List	   *rgList;
	ListCell   *lc;
	List	   *cands = NIL;
	List	   *freed = NIL;
	PgColumnarIndexInsertState *ris;
	int64		rewritten = 0;

	refuse_rewrite_with_pending_triggers(rel);

	/* persist own pending work so the group list and deletes are current */
	PgColumnarFlushWriteStateForRelation(relid);
	PgColumnarFlushDeleteVectorForRelation(rel);

	/* drop any free_space row overlapping a live group (the residual of a crash
	 * in end-truncation's narrow window) before reusing anything */
	PgColumnarReconcileFreeList(rel);

	/* collect candidate groups first (do not mutate the catalog mid-scan) */
	snap = RegisterSnapshot(GetLatestSnapshot());
	rgList = PgColumnarReadRowGroupList(storageId, snap);
	foreach(lc, rgList)
	{
		NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);
		List	   *rmList;
		ListCell   *lc2;
		int64		deleted = 0;

		if (rg->rowCount == 0)
			continue;
		rmList = PgColumnarReadDeleteVectorList(storageId, rg->groupNumber, snap);
		foreach(lc2, rmList)
			deleted += ((DeleteVectorMetadata *) lfirst(lc2))->deletedCount;

		/* partially deleted and past the threshold; fully-dead is F3a's job */
		if (deleted > 0 && deleted < (int64) rg->rowCount &&
			(double) deleted / (double) rg->rowCount >= minDeletedFraction)
		{
			RewriteCandidate *c = palloc(sizeof(RewriteCandidate));

			c->groupNumber = rg->groupNumber;
			c->firstRow = rg->firstRowNumber;
			c->rowCount = rg->rowCount;
			cands = lappend(cands, c);
		}
	}
	UnregisterSnapshot(snap);

	if (cands == NIL)
		return 0;

	if (maxGroups > 0 && list_length(cands) > maxGroups)
		cands = list_truncate(cands, maxGroups);

	/* every group's lock before the first write (#2074; see lock_rewrite_groups) */
	{
		uint64	   *groups = palloc(sizeof(uint64) * list_length(cands));
		int			n = 0;

		List	   *keep = NIL;
		int			j;

		foreach(lc, cands)
			groups[n++] = ((RewriteCandidate *) lfirst(lc))->groupNumber;
		n = lock_rewrite_groups(rel, storageId, groups, n);

		/* step 5: only the groups no row lock pins */
		foreach(lc, cands)
		{
			RewriteCandidate *c = (RewriteCandidate *) lfirst(lc);

			for (j = 0; j < n; j++)
				if (groups[j] == c->groupNumber)
				{
					keep = lappend(keep, c);
					break;
				}
		}
		cands = keep;
		pfree(groups);
	}

	ris = PgColumnarIndexInsertBegin(rel);
	foreach(lc, cands)
	{
		RewriteCandidate *c = (RewriteCandidate *) lfirst(lc);

		rewrite_one_group(rel, ris, storageId, c->groupNumber,
						  c->firstRow, c->rowCount, &freed);
		rewritten++;
	}
	PgColumnarRecordFreedRanges(storageId, freed);
	PgColumnarIndexInsertEnd(ris);

	COLUMNAR_ASSERT_NO_OVERLAP(storageId);
	return rewritten;
}

/*
 * pgcolumnar_compact_rewrite
 *		SQL: pgcolumnar.compact_rewrite(tablename regclass,
 *			 min_deleted_fraction float8 default 0.2, max_groups int default 0).
 *		The lazy online space-reclaiming path (Phase F3b): rewrite partially
 *		deleted groups to drop their dead rows, under ShareUpdateExclusiveLock
 *		(concurrent reads and writes). Returns the number of groups rewritten.
 */
/*
 * record_online_sorted_extent
 *		Mark where this online rewrite's ordered run ends, when it can prove
 *		where that is (#311).
 *
 *		The rewrite holds ShareUpdateExclusiveLock, so another session can be
 *		inserting while it works. sort_status reads the mark as a boundary,
 *		"every group numbered at or below this one is ordered", and a single
 *		boundary can only say that if no foreign group is numbered below it.
 *
 *		A concurrent inserter reserves its stripe id when it buffers its first
 *		row and commits some time later, so its group can be absent from any list
 *		this reads while still owning an id among the rewrite's own.
 *
 *		The run is therefore recorded as a range, [ours[0], runEnd], not as a
 *		single upper bound. Ids come from one serialized counter, so a foreign id
 *		strictly inside that range must have been drawn between two of the
 *		rewrite's own draws, which breaks the consecutive run below and truncates
 *		it before reaching that id. An id drawn below the rewrite's first falls
 *		outside the range by construction. Both cases hold whenever the foreign
 *		transaction commits, because neither depends on seeing it.
 *
 *		An earlier version marked only an upper bound and tried to exclude the
 *		below case by requiring the lowest live group to equal ours[0]. That
 *		could not work (#342): the group list was read under the rewrite's own
 *		snapshot, taken before it read a row, and PgColumnarCatalogSnapshot only
 *		advances curcid rather than refreshing xmin/xmax, so a concurrent
 *		inserter's group was invisible to the check whenever it committed. A
 *		foreign group written just before the rewrite's first reservation was
 *		then swept under the mark and counted as ordered.
 *
 *		Truncating at the first gap still marks only the part it can prove. That
 *		reports more decay than there is, which is the direction to fail in: it
 *		can prompt a re-sort that was not needed, where the opposite leaves a
 *		decayed table looking ordered and costs every query against it.
 */
static void
record_online_sorted_extent(Relation rel, uint64 storageId,
							PgColumnarWriteState *writeState, int stripeMark,
							List *sortByNames, const char *sortedKind)
{
	int			nAll;
	uint64	   *all = PgColumnarWriteStateStripeIds(writeState, &nAll);
	int			nOurs = nAll - stripeMark;
	uint64	   *ours;
	uint64		runEnd;
	int			i;

	if (nOurs <= 0)
		return;					/* this rewrite reserved nothing */

	/*
	 * Our own reservations, ascending -- including the ones our projection
	 * fan-out drew (#345). A projection writes through its own write state but
	 * reserves from this relation's stripe counter, so its ids interleave with
	 * ours and would otherwise read as foreign reservations, truncating the run
	 * at the first projection flush. They are ours: the same transaction drew
	 * them. Only ids at or above our own first one are taken, so anything drawn
	 * before this rewrite began is still excluded.
	 */
	ours = (uint64 *) palloc(sizeof(uint64) * nOurs);
	memcpy(ours, all + stripeMark, sizeof(uint64) * nOurs);
	qsort(ours, nOurs, sizeof(uint64), uint64_cmp);

	{
		int			nProj = 0;
		uint64	   *projIds = PgColumnarWriteStateProjStripeIds(writeState, &nProj);

		if (nProj > 0)
		{
			uint64		lo = ours[0];
			uint64	   *merged = (uint64 *) palloc(sizeof(uint64) * (nOurs + nProj));
			int			m = nOurs;
			int			j;

			memcpy(merged, ours, sizeof(uint64) * nOurs);
			for (j = 0; j < nProj; j++)
			{
				if (projIds[j] >= lo)
					merged[m++] = projIds[j];
			}
			pfree(ours);
			ours = merged;
			nOurs = m;
			qsort(ours, nOurs, sizeof(uint64), uint64_cmp);
		}
		if (projIds != NULL)
			pfree(projIds);
	}

	/* the consecutive run of our own ids, starting at the lowest */
	runEnd = ours[0];
	for (i = 1; i < nOurs; i++)
	{
		if (ours[i] != runEnd + 1)
			break;				/* a foreign reservation took this id */
		runEnd = ours[i];
	}

	PgColumnarSetSortedExtent(storageId, (int64) ours[0], (int64) runEnd,
							  sortByNames, sortedKind);
	pfree(ours);
}

static void pgcolumnar_maintenance_hold(void);

/*
 * pgcolumnar_recluster_online
 *		Re-establish global clustering on `curve` over the relation's live rows
 *		online (Phase F3c): read all live rows under a snapshot taken after
 *		advisory-locking every group, sort them on the curve key, write them back
 *		as fresh groups with online index maintenance, and retire the old groups
 *		in the same transaction. Holds ShareUpdateExclusiveLock (the caller's), so
 *		reads never block; deletes to the reclustered groups serialize and retry
 *		via the F3b conflict protocol. Returns the number of groups retired.
 *
 *		`curve` is one of the COLUMNAR_CURVE_* names and decides three things
 *		together, which is why it is one parameter rather than three: the key
 *		this rewrite sorts on, the kind its self-gate compares against, and the
 *		kind it records. Splitting them is how a table gets laid on one curve and
 *		labelled the other.
 */
static int64
pgcolumnar_recluster_online(Relation rel, int ncols, AttrNumber *atts,
							const char *curve)
{
	ClusterKeyFn keyfn = cluster_key_fn(curve);
	uint64		storageId = PgColumnarStorageId(rel);
	Oid			relid = RelationGetRelid(rel);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	int			natts = tupdesc->natts;
	AttrNumber	keyAtt = (AttrNumber) (natts + 1);
	Snapshot	listSnap;
	List	   *rgList;
	ListCell   *lc;
	RetiredGroup *oldGroups;
	RetiredGroup *byRow;
	List	   *freed = NIL;
	int			nGroups = 0;
	int			i;
	Snapshot	snap;
	TupleDesc	augdesc;
	Tuplesortstate *tsort;
	TupleTableSlot *readSlot;
	TupleTableSlot *putSlot;
	TupleTableSlot *augSlot;
	TypeCacheEntry *tce;
	Oid			byteaLt;
	Oid			sortColl = InvalidOid;
	bool		nullsFirst = false;
	PgColumnarReadState *readState;
	PgColumnarWriteState *writeState;
	PgColumnarIndexInsertState *ris;
	uint64		rowNumber;
	int			stripeMark;
	AttrNumber	oldAtt = (AttrNumber) (natts + 2);	/* #2425 M1: the old row number */
	RewriteMap	map;
	uint64		nSorted = 0;	/* rows put into tsort, the map's pairs */

	refuse_rewrite_with_pending_triggers(rel);

	/* persist own pending work so the group list and deletes are current */
	PgColumnarFlushWriteStateForRelation(relid);
	PgColumnarFlushDeleteVectorForRelation(rel);

	/* drop any free_space row overlapping a live group (the residual of a crash
	 * in end-truncation's narrow window) before reusing anything */
	PgColumnarReconcileFreeList(rel);

	/* capture the current groups (retired at the end, after the new ones exist) */
	listSnap = RegisterSnapshot(GetLatestSnapshot());
	rgList = PgColumnarReadRowGroupList(storageId, listSnap);
	oldGroups = palloc(sizeof(RetiredGroup) *
					   (list_length(rgList) > 0 ? list_length(rgList) : 1));
	foreach(lc, rgList)
	{
		NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);

		oldGroups[nGroups].groupNumber = rg->groupNumber;
		oldGroups[nGroups].firstRowNumber = rg->firstRowNumber;
		oldGroups[nGroups].rowCount = rg->rowCount;
		nGroups++;
	}
	UnregisterSnapshot(listSnap);

	if (nGroups == 0)
		return 0;
	if (nGroups > RECLUSTER_MAX_GROUPS)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("table has %d row groups, above the online recluster limit of %d",
						nGroups, RECLUSTER_MAX_GROUPS),
				 errhint("Use pgcolumnar.cluster() for a one-shot reorg of a very large table.")));

	/* lock every group in ascending order (deadlock-safe), held to commit */
	qsort(oldGroups, nGroups, sizeof(RetiredGroup), retired_group_cmp);

	/*
	 * Self-gate (#415): if the whole live relation is already THIS curve's run
	 * over exactly these columns -- nothing appended past the recorded run, same
	 * kind, same key -- there is nothing to recluster. Return before locking and
	 * rewriting every group, so a scheduler (or a user) can call recluster
	 * speculatively without paying a full rewrite each time. Any mismatch
	 * (appended groups, a different key, a lexicographic or unknown run, or a
	 * run on the OTHER curve) falls through to the full reorg below, so
	 * re-clustering by a new key and switching curves both still work.
	 *
	 * The kind compared is `curve`, the curve this call will lay, and NOT the
	 * literal 'zorder' it was before #889. Comparing against a fixed literal
	 * gates a Hilbert recluster on a Z-order label, which reads as "already
	 * clustered" for a table that is not on this curve at all.
	 */
	{
		int64		sfrom,
					sthrough;
		List	   *skey;
		char	   *skind;
		bool		sameKey;

		PgColumnarGetSortedInfo(storageId, &sfrom, &sthrough, &skey, &skind);
		sameKey = (skind != NULL && strcmp(skind, curve) == 0 &&
				   sort_key_matches(tupdesc, atts, ncols, skey));
		if (sameKey && sfrom >= 0 && sthrough >= 0 &&
			(int64) oldGroups[0].groupNumber >= sfrom &&
			(int64) oldGroups[nGroups - 1].groupNumber <= sthrough)
		{
			pfree(oldGroups);
			/* no active snapshot pushed yet at this point -- see below */
			return 0;
		}
	}

	/*
	 * dev/test: hold with the work set fixed by the listing above, before the group
	 * locks and the read snapshot, so a concurrent writer can be placed inside the
	 * whole window deterministically (recluster_extent, #1632, #1633). Waiting for
	 * the group locks is part of that window in production too.
	 */
	pgcolumnar_maintenance_hold();

	/* the storage-row lock and every group's lock, held to commit (#2074; see lock_rewrite_groups) */
	{
		uint64	   *groups = palloc(sizeof(uint64) * nGroups);

		int			kept;
		int			j = 0;

		for (i = 0; i < nGroups; i++)
			groups[i] = oldGroups[i].groupNumber;
		kept = lock_rewrite_groups(rel, storageId, groups, nGroups);

		/* step 5: sort only the groups no row lock pins, in order */
		for (i = 0; i < nGroups && j < kept; i++)
			if (oldGroups[i].groupNumber == groups[j])
				oldGroups[j++] = oldGroups[i];
		nGroups = kept;
		pfree(groups);
		if (nGroups == 0)
		{
			pfree(oldGroups);
			return 0;
		}
	}

	/* read all live rows into a Morton-keyed tuplesort (as in eager cluster).
	 * Register the snapshot (not just push active) so the catalog snapshot copies
	 * the reader derives satisfy PG18's heap-visibility assertion. */
	snap = RegisterSnapshot(GetLatestSnapshot());
	PushActiveSnapshot(snap);
	{
		uint64	   *groups = palloc(sizeof(uint64) * nGroups);

		for (i = 0; i < nGroups; i++)
			groups[i] = oldGroups[i].groupNumber;
		refuse_rewrite_past_snapshot(rel, storageId, snap, groups, nGroups);
		pfree(groups);
	}

	augdesc = CreateTemplateTupleDesc(natts + 2);
	for (i = 1; i <= natts; i++)
		TupleDescCopyEntry(augdesc, (AttrNumber) i, tupdesc, (AttrNumber) i);
	TupleDescInitEntry(augdesc, keyAtt, "__curvekey", BYTEAOID, -1, 0);
	TupleDescInitEntry(augdesc, oldAtt, "__oldrow", INT8OID, -1, 0);
#if PG_VERSION_NUM >= 190000
	/* PG19 requires a manually-built TupleDesc to be finalized before use, which
	 * computes firstNonCachedOffsetAttr (asserted by the tuple routines) after the
	 * TupleDescCopyEntry calls filled the FormData array directly. */
	TupleDescFinalize(augdesc);
#endif

	tce = lookup_type_cache(BYTEAOID, TYPECACHE_LT_OPR);
	byteaLt = tce->lt_opr;
	tsort = tuplesort_begin_heap(augdesc, 1, &keyAtt, &byteaLt, &sortColl,
								 &nullsFirst, maintenance_work_mem, NULL,
								 COLUMNAR_TUPLESORT_NONACCESS);

	readSlot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsVirtual);
	putSlot = MakeSingleTupleTableSlot(augdesc, &TTSOpsVirtual);
	augSlot = MakeSingleTupleTableSlot(augdesc, &TTSOpsMinimalTuple);

	/*
	 * Read only the groups listed above (#1633). The listing and this read are two
	 * snapshots apart, with the group locks between them; a group a concurrent
	 * writer committed in that window is visible to `snap` but is not retired
	 * below, so reading it would rewrite its rows AND keep them. A DELETE committed
	 * in the window is visible to `snap`, so a deleted row is not read back either.
	 */
	byRow = palloc(sizeof(RetiredGroup) * nGroups);
	memcpy(byRow, oldGroups, sizeof(RetiredGroup) * nGroups);
	qsort(byRow, nGroups, sizeof(RetiredGroup), retired_group_row_cmp);

	readState = PgColumnarBeginRead(rel, snap, NULL, NULL, 0, NULL);
	while (PgColumnarReadNextRow(readState, readSlot->tts_values,
							   readSlot->tts_isnull, &rowNumber))
	{
		bytea	   *ckey;

		CHECK_FOR_INTERRUPTS();
		if (!row_in_listed_groups(byRow, nGroups, rowNumber))
			continue;
		memcpy(putSlot->tts_values, readSlot->tts_values, natts * sizeof(Datum));
		memcpy(putSlot->tts_isnull, readSlot->tts_isnull, natts * sizeof(bool));
		ckey = keyfn(readSlot->tts_values, readSlot->tts_isnull,
					 atts, ncols, tupdesc);
		putSlot->tts_values[natts] = PointerGetDatum(ckey);
		putSlot->tts_isnull[natts] = false;
		putSlot->tts_values[oldAtt - 1] = Int64GetDatum((int64) rowNumber);
		putSlot->tts_isnull[oldAtt - 1] = false;
		ExecStoreVirtualTuple(putSlot);
		tuplesort_puttupleslot(tsort, putSlot);
		ExecClearTuple(putSlot);
		nSorted++;
	}
	PgColumnarEndRead(readState);
	pfree(byRow);
	ExecDropSingleTupleTableSlot(readSlot);
	ExecDropSingleTupleTableSlot(putSlot);
	tuplesort_performsort(tsort);

	/* write the sorted rows back as fresh groups, with online index maintenance */
	ris = PgColumnarIndexInsertBegin(rel);

	/*
	 * Each group written below records the newest source among every listed
	 * group (#2166). Rows this transaction buffered earlier were flushed at the
	 * top, so the groups below hold only the rows read from the listed groups.
	 */
	{
		uint64	   *groups = palloc(sizeof(uint64) * Max(nGroups, 1));

		for (i = 0; i < nGroups; i++)
			groups[i] = oldGroups[i].groupNumber;
		PgColumnarSetRewriteStamp(storageId, PgColumnarGroupsSourceXmin(storageId, groups, nGroups));
		pfree(groups);
	}
	writeState = PgColumnarGetWriteState(rel);
	/*
	 * Note where this rewrite's own stripe reservations begin (#311). The write
	 * state can already hold entries from earlier work in this transaction, so
	 * only the tail from here on belongs to us.
	 */
	stripeMark = PgColumnarWriteStateStripeCount(writeState);
	rewrite_map_begin(&map, (Size) nSorted);
	PG_TRY();
	{
		while (tuplesort_gettupleslot(tsort, true, false, augSlot, NULL))
		{
			uint64		newRn;

			CHECK_FOR_INTERRUPTS();
			slot_getallattrs(augSlot);
			newRn = PgColumnarWriteRow(writeState, rel, augSlot->tts_values,
									 augSlot->tts_isnull);
			PgColumnarProjectionFanoutRow(rel, writeState, newRn, augSlot->tts_values,
										augSlot->tts_isnull);
			PgColumnarIndexInsertRow(ris, rel, augSlot->tts_values,
								   augSlot->tts_isnull, newRn);
			rewrite_map_add(&map, (uint64) DatumGetInt64(augSlot->tts_values[oldAtt - 1]),
							newRn);
		}
		PgColumnarFlushWriteStateForRelation(relid);
	}
	PG_FINALLY();
	{
		PgColumnarClearRewriteStamp();
	}
	PG_END_TRY();
	PgColumnarIndexInsertEnd(ris);
	tuplesort_end(tsort);
	ExecDropSingleTupleTableSlot(augSlot);

	/*
	 * Retire the old groups; heap MVCC keeps them readable to older snapshots.
	 *
	 * Clear the visibility map over the row numbers each retired group held.
	 * Recluster reassigns those rows fresh numbers, so an index-only scan that
	 * answers from the index for an old TID would answer for a group that is
	 * gone. That is the same rule expire follows, and it holds wherever LIVE
	 * rows are renumbered rather than only where they expire.
	 */
	for (i = 0; i < nGroups; i++)
	{
		PgColumnarVMClearForRowRange(rel, oldGroups[i].firstRowNumber,
									 oldGroups[i].rowCount);
		rewrite_map_write(&map, storageId, oldGroups[i].groupNumber,
						  oldGroups[i].firstRowNumber, oldGroups[i].rowCount, snap);
		PgColumnarRetireGroup(storageId, oldGroups[i].groupNumber, &freed);
	}
	PgColumnarRecordFreedRanges(storageId, freed);
	rewrite_map_end(rel, &map);

	/* record how far the reordered run reaches (#311) and BY WHAT (#415) */
	record_online_sorted_extent(rel, storageId, writeState, stripeMark,
								sort_key_names(tupdesc, atts, ncols), curve);

	PopActiveSnapshot();
	UnregisterSnapshot(snap);
	pfree(oldGroups);

	COLUMNAR_ASSERT_NO_OVERLAP(storageId);
	return nGroups;
}

/*
 * cluster_curve_label
 *		The curve's name as it appears in an error message. One place, so the
 *		two verbs cannot describe the same refusal differently.
 */
static const char *
cluster_curve_label(const char *curve)
{
	return (strcmp(curve, COLUMNAR_CURVE_HILBERT) == 0) ? "Hilbert" : "Z-order";
}

/*
 * cluster_verb_validate
 *		The argument checking every clustering entry point does, once (#889).
 *
 *		cluster(), recluster(), cluster_hilbert() and recluster_hilbert() take
 *		the identical arguments and must refuse the identical inputs with the
 *		identical SQLSTATEs. That was ~90 lines duplicated per verb; at four
 *		verbs it is the shape in which two of them drift apart, and
 *		test/hilbert_cluster.sh S1 asserts each new verb's state against the
 *		state its sibling raises on the byte-identical input precisely because
 *		that drift is silent.
 *
 *		On return the relation is open under `lockmode`, *ncolsp holds the column
 *		count and the returned array holds their attribute numbers. Every refusal
 *		below closes the relation first, and ownership is checked BEFORE
 *		table_open (#568) so an unprivileged caller never joins the lock queue.
 *
 *		The SQLSTATEs, which are the contract:
 *		  22004 a null table name
 *		  22023 no columns, more than eight, a null column name, or a virtual
 *		        generated column
 *		  42809 not a columnar table
 *		  42703 no such column
 *		  0A000 a column whose type has no order-preserving ordinal
 *		  42501 the caller does not own the table
 */
static AttrNumber *
cluster_verb_validate(FunctionCallInfo fcinfo, const char *curve,
					  LOCKMODE lockmode, Relation *relp, int *ncolsp)
{
	Oid			relid;
	ArrayType  *colArray;
	Datum	   *colDatums;
	bool	   *colNulls;
	int			ncols;
	Relation	rel;
	TupleDesc	tupdesc;
	AttrNumber *atts;
	int			i;

	if (PG_ARGISNULL(0))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("table name cannot be null")));
	if (PG_ARGISNULL(1))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("at least one clustering column is required")));

	relid = PG_GETARG_OID(0);
	colArray = PG_GETARG_ARRAYTYPE_P(1);
	deconstruct_array(colArray, NAMEOID, NAMEDATALEN, false, 'c',
					  &colDatums, &colNulls, &ncols);
	if (ncols < 1)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("at least one clustering column is required")));
	if (ncols > 8)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("%s clustering supports at most 8 columns",
						cluster_curve_label(curve))));

	/* Ownership before the lock (#568), as in pgcolumnar_vacuum. */
	PgColumnarRequireTableOwnerByOid(relid);

	rel = table_open(relid, lockmode);
	PgColumnarRequireTableOwnerAfterLock(rel, lockmode);

	PgColumnarRefusePartitioned(relid);
	if (!PgColumnarIsColumnarRelation(relid))
	{
		table_close(rel, lockmode);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table",
						RelationGetRelationName(rel))));
	}

	tupdesc = RelationGetDescr(rel);
	atts = palloc(ncols * sizeof(AttrNumber));
	for (i = 0; i < ncols; i++)
	{
		char	   *colname;
		AttrNumber	attno;
		Form_pg_attribute att;

		if (colNulls[i])
		{
			table_close(rel, lockmode);
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("clustering column name cannot be null")));
		}
		colname = NameStr(*DatumGetName(colDatums[i]));
		attno = get_attnum(relid, colname);
		if (attno == InvalidAttrNumber || attno <= 0 ||
			TupleDescAttr(tupdesc, attno - 1)->attisdropped)
		{
			table_close(rel, lockmode);
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_COLUMN),
					 errmsg("column \"%s\" does not exist in table \"%s\"",
							colname, RelationGetRelationName(rel))));
		}
		att = TupleDescAttr(tupdesc, attno - 1);

		/*
		 * A virtual generated column ('v', PG18+) has no stored value, so rows
		 * cannot be clustered by it (#2505). Checked before cluster_type_supported
		 * so an unsupported-type virtual column is refused as virtual (22023)
		 * rather than told to use vacuum_sorted(), which also refuses it. The
		 * literal is inert on PG < 18, where attgenerated is only '\0' or 's'.
		 * Stored generated columns are fine.
		 */
		if (att->attgenerated == 'v')
		{
			table_close(rel, lockmode);
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("column \"%s\" is a virtual generated column and cannot be a clustering key",
							colname),
					 errhint("Virtual generated columns are not stored, so rows cannot be clustered by them.")));
		}

		if (!cluster_type_supported(att->atttypid))
		{
			table_close(rel, lockmode);
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("column \"%s\" of type %s cannot be used as a clustering key",
							colname, format_type_be(att->atttypid)),
					 errhint("%s clustering supports integer, date/time, boolean, floating-point, numeric, uuid and text columns. "
							 "For another btree-orderable key, use pgcolumnar.vacuum_sorted() "
							 "(lexicographic sort on the given columns), optionally declared via set_options(..., sort_by => ...).",
							 cluster_curve_label(curve))));
		}
		atts[i] = attno;
	}

	*relp = rel;
	*ncolsp = ncols;
	return atts;
}

/*
 * recluster_verb
 *		The body behind pgcolumnar.recluster and pgcolumnar.recluster_hilbert.
 *
 *		`curve` is NULL for the plain verb, which names no curve and therefore
 *		INHERITS the table's own (the ruling on #889: see
 *		cluster_inherited_curve). recluster_hilbert names its curve, so it never
 *		inherits -- naming the verb is how a curve is switched.
 */
static int64
recluster_verb(FunctionCallInfo fcinfo, const char *curve)
{
	Relation	rel;
	int			ncols;
	AttrNumber *atts;
	int64		reclustered;
	OwnerSwitch sw;

	/* the lazy lock: concurrent reads and writes during the recluster */
	atts = cluster_verb_validate(fcinfo,
								 curve ? curve : COLUMNAR_CURVE_ZORDER,
								 ShareUpdateExclusiveLock, &rel, &ncols);

	if (curve == NULL)
		curve = cluster_inherited_curve(rel, ncols, atts);

	switch_to_owner(rel, &sw);
	reclustered = pgcolumnar_recluster_online(rel, ncols, atts, curve);
	restore_caller(&sw);

	table_close(rel, NoLock);
	return reclustered;
}

/*
 * cluster_verb
 *		The body behind pgcolumnar.cluster and pgcolumnar.cluster_hilbert. Same
 *		curve rule as recluster_verb, under AccessExclusiveLock.
 */
static void
cluster_verb(FunctionCallInfo fcinfo, const char *curve)
{
	Relation	rel;
	int			ncols;
	AttrNumber *atts;

	atts = cluster_verb_validate(fcinfo,
								 curve ? curve : COLUMNAR_CURVE_ZORDER,
								 AccessExclusiveLock, &rel, &ncols);

	if (curve == NULL)
		curve = cluster_inherited_curve(rel, ncols, atts);

	pgcolumnar_compact_relation_curve(rel, ncols, atts, curve);

	/* keep the lock until end of transaction */
	table_close(rel, NoLock);
}

/*
 * pgcolumnar_recluster
 *		SQL: pgcolumnar.recluster(tablename regclass, VARIADIC columns name[]).
 *		The lazy online counterpart to cluster(): re-establish global clustering
 *		under ShareUpdateExclusiveLock (concurrent reads and writes), not the
 *		AccessExclusiveLock the eager cluster() reorg takes. Returns the number
 *		of groups reclustered.
 *
 *		Z-order, unless the table is already on another curve over exactly these
 *		columns, in which case that curve is maintained (#889). This verb names
 *		no curve, so it does not silently re-declare one.
 */
Datum
pgcolumnar_recluster(PG_FUNCTION_ARGS)
{
	PgColumnarWriteKeptMarks();
	PG_RETURN_INT64(recluster_verb(fcinfo, NULL));
}

/*
 * pgcolumnar_recluster_hilbert
 *		SQL: pgcolumnar.recluster_hilbert(tablename regclass,
 *		VARIADIC columns name[]). recluster() on the Hilbert curve (#889).
 *
 *		A separate verb rather than a parameter because PostgreSQL cannot extend
 *		the existing signature in either direction: a defaulted parameter cannot
 *		precede a VARIADIC one, and an array-plus-kind overload makes the
 *		documented recluster('t','a','b') call ambiguous.
 */
Datum
pgcolumnar_recluster_hilbert(PG_FUNCTION_ARGS)
{
	PgColumnarWriteKeptMarks();
	PG_RETURN_INT64(recluster_verb(fcinfo, COLUMNAR_CURVE_HILBERT));
}

/*
 * Dev/test fault injection (#415): hold the caller's lock for
 * pgcolumnar.maintenance_hold_ms, interruptibly. A query-cancel -- including the
 * one the lock manager sends when this process holds a lock blocking a stronger
 * request while carrying PROC_IS_AUTOVACUUM (the maintenance daemon's yield) --
 * fires at CHECK_FOR_INTERRUPTS and aborts the verb, which is what the yield test
 * asserts. Zero (default) is a no-op.
 */
static void
pgcolumnar_maintenance_hold(void)
{
	long		remaining = (long) pgcolumnar_maintenance_hold_ms;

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

Datum
pgcolumnar_compact_rewrite(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	double		minFrac = PG_ARGISNULL(1) ? 0.2 : PG_GETARG_FLOAT8(1);
	int			maxGroups = PG_ARGISNULL(2) ? 0 : PG_GETARG_INT32(2);
	Relation	rel;
	int64		rewritten;
	OwnerSwitch sw;

	PgColumnarWriteKeptMarks();

	if (PG_ARGISNULL(0))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("table name cannot be null")));
	if (isnan(minFrac) || minFrac < 0.0 || minFrac > 1.0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("min_deleted_fraction must be a number between 0 and 1")));

	PgColumnarRequireTableOwnerByOid(relid);

	rel = table_open(relid, ShareUpdateExclusiveLock);
	PgColumnarRequireTableOwnerAfterLock(rel, ShareUpdateExclusiveLock);

	PgColumnarRefusePartitioned(relid);
	if (!PgColumnarIsColumnarRelation(relid))
	{
		table_close(rel, ShareUpdateExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table",
						RelationGetRelationName(rel))));
	}

	/* dev/test: hold SUEL so the daemon's yield is observable (#415) */
	pgcolumnar_maintenance_hold();

	switch_to_owner(rel, &sw);
	rewritten = pgcolumnar_rewrite_partial_groups(rel, minFrac, maxGroups);
	restore_caller(&sw);

	table_close(rel, NoLock);
	PG_RETURN_INT64(rewritten);
}

/*
 * merge_run (#2254)
 *		Rewrite the live rows of a run of physically adjacent row groups into
 *		fresh, full row groups, and retire the old groups. The caller holds
 *		every group's chunk-group lock and the storage-row lock
 *		(lock_rewrite_groups). Returns the number of groups retired, and adds
 *		their ranges to *freed.
 *
 *		The same path as rewrite_one_group, over several groups: rows read
 *		under a snapshot taken after the locks, written in row order through
 *		the writer (which flushes at stripe_row_limit), fanned out to the
 *		projections, and inserted into the indexes next to the old entries.
 *		The old groups' visibility-map ranges are cleared before they are
 *		retired, and heap MVCC keeps them readable to older snapshots.
 */
static int64
merge_run(Relation rel, PgColumnarIndexInsertState *ris, uint64 storageId,
		  uint64 *groups, uint64 *firstRows, uint64 *rowCounts, int k, List **freed)
{
	Oid			relid = RelationGetRelid(rel);
	int			natts = RelationGetDescr(rel)->natts;
	Datum	   *values = palloc(natts * sizeof(Datum));
	bool	   *isnull = palloc(natts * sizeof(bool));
	PgColumnarWriteState *ws;
	Snapshot	snap;
	PgColumnarReadState *rs;
	uint64		oldRn;
	int			i;
	RewriteMap	map;

	snap = RegisterSnapshot(GetLatestSnapshot());
	PushActiveSnapshot(snap);
	refuse_rewrite_past_snapshot(rel, storageId, snap, groups, k);
	{
		Size		expected = 0;

		for (i = 0; i < k; i++)
			expected += (Size) rowCounts[i];
		rewrite_map_begin(&map, expected);
	}

	/*
	 * The groups written below record the newest source among the run's groups
	 * (#2166), as compact_rewrite's and recluster's do. Rows this transaction
	 * buffered before the merge go in groups of their own, without the stamp.
	 */
	PgColumnarFlushWriteStateForRelation(relid);
	PgColumnarSetRewriteStamp(storageId, PgColumnarGroupsSourceXmin(storageId, groups, k));
	ws = PgColumnarGetWriteState(rel);
	PG_TRY();
	{
		rs = PgColumnarBeginRead(rel, snap, NULL, NULL, 0, NULL);
		PgColumnarReadRestrictToGroups(rs, groups, k);
		while (PgColumnarReadNextRow(rs, values, isnull, &oldRn))
		{
			uint64		newRn;

			CHECK_FOR_INTERRUPTS();
			newRn = PgColumnarWriteRow(ws, rel, values, isnull);
			PgColumnarProjectionFanoutRow(rel, ws, newRn, values, isnull);
			PgColumnarIndexInsertRow(ris, rel, values, isnull, newRn);
			rewrite_map_add(&map, oldRn, newRn);
		}
		PgColumnarEndRead(rs);
		PgColumnarFlushWriteStateForRelation(relid);
	}
	PG_FINALLY();
	{
		PgColumnarClearRewriteStamp();
	}
	PG_END_TRY();

	for (i = 0; i < k; i++)
	{
		PgColumnarVMClearForRowRange(rel, firstRows[i], rowCounts[i]);
		rewrite_map_write(&map, storageId, groups[i], firstRows[i], rowCounts[i], snap);
		PgColumnarRetireGroup(storageId, groups[i], freed);
	}
	rewrite_map_end(rel, &map);

	PopActiveSnapshot();
	UnregisterSnapshot(snap);
	pfree(values);
	pfree(isnull);
	return k;
}

static int
uint64_cmp_asc(const void *a, const void *b)
{
	uint64		x = *(const uint64 *) a;
	uint64		y = *(const uint64 *) b;

	return (x < y) ? -1 : (x > y) ? 1 : 0;
}

static int
rowgroup_first_row_cmp(const ListCell *a, const ListCell *b)
{
	uint64		fa = ((NativeRowGroupMetadata *) lfirst(a))->firstRowNumber;
	uint64		fb = ((NativeRowGroupMetadata *) lfirst(b))->firstRowNumber;

	return (fa < fb) ? -1 : (fa > fb) ? 1 : 0;
}

/*
 * pgcolumnar_merge_small_groups_rel (#2254)
 *		Merge runs of small, settled row groups. A group is a candidate when it
 *		holds fewer than min_fill * stripe_row_limit rows and VACUUM's own test
 *		finds it all-visible (PgColumnarComputeAllVisibleGroups): no delete,
 *		and committed before every running snapshot, so no open transaction
 *		owns its rows. A run is a stretch of candidates with no other live
 *		group between them, by first row number, so only physically adjacent
 *		groups merge and row order is kept. A run is merged only when it has at
 *		least two groups and at least min_fill * stripe_row_limit rows in all,
 *		so a merged group is never small enough to qualify again, and an
 *		unchanged table merges nothing on a second call. Returns the number of
 *		groups retired.
 */
static int64
pgcolumnar_merge_small_groups_rel(Relation rel, double minFill)
{
	uint64		storageId = PgColumnarStorageId(rel);
	Oid			relid = RelationGetRelid(rel);
	uint64		limit = (uint64) pgcolumnar_effective_stripe_row_limit(relid);
	uint64		threshold = (uint64) (minFill * (double) limit);
	Snapshot	snap;
	List	   *rgList;
	List	   *visible;
	ListCell   *lc;
	Bitmapset  *candidate = NULL;
	PgColumnarIndexInsertState *ris = NULL;
	int64		retired = 0;
	int			n;
	int			i;
	uint64	   *groups;
	uint64	   *firstRows;
	uint64	   *rowCounts;
	int		   *runStart;
	int			nruns;
	int			ngroups;

	refuse_rewrite_with_pending_triggers(rel);

	PgColumnarFlushWriteStateForRelation(relid);
	PgColumnarFlushDeleteVectorForRelation(rel);
	PgColumnarReconcileFreeList(rel);

	visible = PgColumnarComputeAllVisibleGroups(storageId, PgColumnarOldestXmin(rel));
	foreach(lc, visible)
	{
		PgColumnarRowRange *r = (PgColumnarRowRange *) lfirst(lc);

		if (r->rowCount < threshold)
			candidate = bms_add_member(candidate, (int) r->groupNumber);
	}

	snap = RegisterSnapshot(GetLatestSnapshot());
	rgList = PgColumnarReadRowGroupList(storageId, snap);
	UnregisterSnapshot(snap);
	list_sort(rgList, rowgroup_first_row_cmp);

	n = list_length(rgList);
	groups = palloc(sizeof(uint64) * (n + 1));
	firstRows = palloc(sizeof(uint64) * (n + 1));
	rowCounts = palloc(sizeof(uint64) * (n + 1));

	/* dev/test (#2254): a pause between choosing the runs and locking them */
	{
		long		remaining = (long) pgcolumnar_merge_hold_ms;

		while (remaining > 0)
		{
			long		slice = Min(remaining, 1000L);
			int			rc = WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
									   slice, PG_WAIT_EXTENSION);

			if (rc & WL_LATCH_SET)
				ResetLatch(MyLatch);
			CHECK_FOR_INTERRUPTS();
			remaining -= slice;
		}
	}

	/*
	 * Choose every run first, then lock every group of every run in one call,
	 * and only then write. lock_rewrite_groups never waits for a group lock
	 * while it holds the storage-row lock; locking run B after writing run A
	 * would wait for B's groups while holding the storage-row lock A took, and a
	 * writer that holds a group of B and then inserts deadlocks with it
	 * (OffgridwithJD, review of #2306).
	 */
	nruns = 0;
	runStart = palloc(sizeof(int) * (n + 1));
	ngroups = 0;
	i = 0;
	while (i < n)
	{
		int			k = 0;
		uint64		rows = 0;
		int			start = ngroups;

		while (i < n)
		{
			NativeRowGroupMetadata *rg = list_nth(rgList, i);

			if (rg->rowCount == 0 || !bms_is_member((int) rg->groupNumber, candidate))
				break;
			groups[ngroups + k] = rg->groupNumber;
			firstRows[ngroups + k] = rg->firstRowNumber;
			rowCounts[ngroups + k] = rg->rowCount;
			rows += rg->rowCount;
			k++;
			i++;
		}
		if (k >= 2 && rows >= threshold)
		{
			runStart[nruns++] = start;
			ngroups += k;
		}
		if (k == 0)
			i++;
	}
	runStart[nruns] = ngroups;

	if (nruns > 0)
	{
		uint64	   *sorted = palloc(sizeof(uint64) * ngroups);
		int			r;

		int			kept;
		int			nr = 0;
		int			ng = 0;
		List	   *freed = NIL;
		int		   *oldStart = palloc(sizeof(int) * (nruns + 1));

		memcpy(sorted, groups, sizeof(uint64) * ngroups);
		qsort(sorted, ngroups, sizeof(uint64), uint64_cmp_asc);
		kept = lock_rewrite_groups(rel, storageId, sorted, ngroups);
		memcpy(oldStart, runStart, sizeof(int) * (nruns + 1));

		/*
		 * Step 5: a group a row lock pins was dropped. Split each run where a
		 * group went, and keep a piece only if it still has two groups and
		 * enough rows, as the plan above requires. The groups of a piece left
		 * out stay locked to commit, as every group of a run does.
		 */
		for (r = 0; r < nruns; r++)
		{
			int			j = oldStart[r];

			while (j < oldStart[r + 1])
			{
				int			start = j;
				int			k;
				uint64		rows = 0;

				while (j < oldStart[r + 1] &&
					   bsearch(&groups[j], sorted, kept, sizeof(uint64), uint64_cmp_asc) != NULL)
					rows += rowCounts[j++];
				k = j - start;
				if (k >= 2 && rows >= threshold)
				{
					memmove(groups + ng, groups + start, sizeof(uint64) * k);
					memmove(firstRows + ng, firstRows + start, sizeof(uint64) * k);
					memmove(rowCounts + ng, rowCounts + start, sizeof(uint64) * k);
					runStart[nr++] = ng;
					ng += k;
				}
				if (k == 0)
					j++;
			}
		}
		runStart[nr] = ng;
		nruns = nr;
		pfree(oldStart);
		ris = PgColumnarIndexInsertBegin(rel);
		for (r = 0; r < nruns; r++)
			retired += merge_run(rel, ris, storageId, groups + runStart[r],
								 firstRows + runStart[r], rowCounts + runStart[r],
								 runStart[r + 1] - runStart[r], &freed);
		PgColumnarRecordFreedRanges(storageId, freed);
		PgColumnarIndexInsertEnd(ris);
	}

	COLUMNAR_ASSERT_NO_OVERLAP(storageId);
	return retired;
}

PG_FUNCTION_INFO_V1(pgcolumnar_merge_small_groups);
Datum
pgcolumnar_merge_small_groups(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	double		minFill = PG_ARGISNULL(1) ? 0.5 : PG_GETARG_FLOAT8(1);
	Relation	rel;
	int64		retired;
	OwnerSwitch sw;

	PgColumnarWriteKeptMarks();

	if (PG_ARGISNULL(0))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("table name cannot be null")));
	if (isnan(minFill) || minFill <= 0.0 || minFill > 1.0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("min_fill must be a number above 0 and at most 1")));

	PgColumnarRequireTableOwnerByOid(relid);
	rel = table_open(relid, ShareUpdateExclusiveLock);
	PgColumnarRequireTableOwnerAfterLock(rel, ShareUpdateExclusiveLock);
	PgColumnarRefusePartitioned(relid);
	if (!PgColumnarIsColumnarRelation(relid))
	{
		table_close(rel, ShareUpdateExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table",
						RelationGetRelationName(rel))));
	}
	pgcolumnar_maintenance_hold();
	switch_to_owner(rel, &sw);
	retired = pgcolumnar_merge_small_groups_rel(rel, minFill);
	restore_caller(&sw);
	table_close(rel, NoLock);
	PG_RETURN_INT64(retired);
}

/* -------------------------------------------------------------------------
 * Z-order (Morton) clustering (Phase F2)
 *
 * Space-filling-curve clustering orders rows so that rows close in a
 * multi-column key space are close on disk, which tightens every clustered
 * column's per-vector min/max zone maps at once (unlike a single-column sort,
 * which only tightens the lead column). We map each clustered column value to
 * an order-preserving unsigned 64-bit ordinal, then bit-interleave the ordinals
 * most-significant-round-first into a byte string whose memcmp order is the
 * Z-order. Rows are rewritten sorted by that key (spec 9). Clean-room from the
 * public description of Morton/Z-order codes.
 * ------------------------------------------------------------------------- */

/*
 * Map a value of a supported clustering type to an order-preserving uint64:
 * a < b (in the type's default order) iff ordinal(a) < ordinal(b). Signed
 * integers flip the sign bit; floats flip the sign bit when positive and all
 * bits when negative (the standard radix-sort float transform). NULL is mapped
 * by the caller to 0 (sorts first).
 */
/*
 * The first 8 bytes of a string, big-endian, zero-padded: the byte-prefix
 * ordinal of a text key (#2111). It orders as memcmp orders, which is the C
 * collation's order. Under any other collation it is a locality heuristic, not
 * the collation's order. Clustering only places rows, so a key that orders
 * differently costs zone-map tightness, never a row.
 */
static uint64
cluster_prefix_ordinal(const char *p, int len)
{
	uint64		v = 0;
	int			k;

	for (k = 0; k < 8; k++)
		v = (v << 8) | (uint64) (k < len ? (unsigned char) p[k] : 0);
	return v;
}

static uint64
cluster_type_ordinal(Datum value, Oid typid)
{
	switch (typid)
	{
		case TEXTOID:
		case VARCHAROID:
			{
				text	   *t = DatumGetTextPP(value);

				return cluster_prefix_ordinal(VARDATA_ANY(t), VARSIZE_ANY_EXHDR(t));
			}
		case BPCHAROID:
			{
				/* without the padding, so equal char(n) values map alike */
				BpChar	   *b = DatumGetBpCharPP(value);
				int			len = VARSIZE_ANY_EXHDR(b);
				const char *p = VARDATA_ANY(b);

				while (len > 0 && p[len - 1] == ' ')
					len--;
				return cluster_prefix_ordinal(p, len);
			}
		case UUIDOID:
			/* uuids compare bytewise, so the first 8 bytes order exactly */
			return cluster_prefix_ordinal((const char *) DatumGetUUIDP(value)->data, UUID_LEN);
		case NUMERICOID:
			/*
			 * As float8, then the float transform below. A numeric past
			 * float8's range clamps to +/-Infinity instead of raising, so
			 * one huge value can't abort the whole cluster; one too small
			 * becomes 0. NaN and the infinities sort where numeric sorts them.
			 */
			return cluster_type_ordinal(DirectFunctionCall1(numeric_float8_no_overflow, value),
										FLOAT8OID);
		case BOOLOID:
			return DatumGetBool(value) ? 1 : 0;
		case INT2OID:
			return (uint64) ((int64) DatumGetInt16(value)) ^ UINT64CONST(0x8000000000000000);
		case INT4OID:
		case DATEOID:
			return (uint64) ((int64) DatumGetInt32(value)) ^ UINT64CONST(0x8000000000000000);
		case INT8OID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			return (uint64) DatumGetInt64(value) ^ UINT64CONST(0x8000000000000000);
		case FLOAT8OID:
			{
				uint64		b;
				float8		f = DatumGetFloat8(value);

				memcpy(&b, &f, sizeof(b));
				return b ^ ((b >> 63) ? UINT64CONST(0xFFFFFFFFFFFFFFFF)
							: UINT64CONST(0x8000000000000000));
			}
		case FLOAT4OID:
			{
				uint32		b;
				float4		f = DatumGetFloat4(value);
				uint32		o;

				memcpy(&b, &f, sizeof(b));
				o = b ^ ((b >> 31) ? 0xFFFFFFFFu : 0x80000000u);
				return ((uint64) o) << 32;	/* keep the ordering in the high bits */
			}
		default:
			{
				/* a domain orders as its base type */
				Oid			base = getBaseType(typid);

				if (base != typid)
					return cluster_type_ordinal(value, base);
			}
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("column type %s cannot be used as a clustering key",
							format_type_be(typid)),
					 errhint("Z-order clustering supports integer, date/time, boolean, floating-point, numeric, uuid and text columns.")));
			return 0;				/* keep the compiler happy */
	}
}

/* true when a type is usable as a Z-order clustering key */
static bool
cluster_type_supported(Oid typid)
{
	switch (getBaseType(typid))
	{
		case TEXTOID:
		case VARCHAROID:
		case BPCHAROID:
		case UUIDOID:
		case NUMERICOID:
		case BOOLOID:
		case INT2OID:
		case INT4OID:
		case DATEOID:
		case INT8OID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
		case FLOAT8OID:
		case FLOAT4OID:
			return true;
		default:
			return false;
	}
}

/*
 * cluster_key_ordinals
 *		The ncols clustering columns of one row, as order-preserving uint64s.
 *
 * Shared by both curves so the type gate, the NULL rule and
 * cluster_type_ordinal have exactly one implementation. NULL maps to 0, which
 * sorts it first -- note that this is a statement about the ORDINAL and not
 * about the key: under Hilbert the index is not monotone in any single
 * coordinate, so a row NULL in one clustering column is not thereby first.
 */
static uint64 *
cluster_key_ordinals(Datum *values, bool *isnull, AttrNumber *atts, int ncols,
					 TupleDesc tupdesc)
{
	uint64	   *ord = (uint64 *) palloc(ncols * sizeof(uint64));
	int			c;

	for (c = 0; c < ncols; c++)
	{
		AttrNumber	a = atts[c];
		Form_pg_attribute att = TupleDescAttr(tupdesc, a - 1);

		ord[c] = isnull[a - 1] ? 0
			: cluster_type_ordinal(values[a - 1], att->atttypid);
	}
	return ord;
}

/*
 * Build the Z-order key for one row: interleave the ncols column ordinals
 * MSB-first into an 8*ncols-byte string. Output bit stream is
 * ord[0].bit63, ord[1].bit63, ..., ord[n-1].bit63, ord[0].bit62, ... packed
 * MSB-first, so lexicographic (memcmp) order over the bytea equals Z-order.
 *
 * The interleave now lives in columnar_curve.c, shared with the Hilbert key.
 * The bytes it produces are frozen by test/hilbert_curve.sh's C7 arms, which
 * hold it against hex captured from this loop BEFORE it moved -- so this
 * refactor is checked against a record rather than against itself.
 */
static bytea *
cluster_zorder_key(Datum *values, bool *isnull, AttrNumber *atts, int ncols,
				   TupleDesc tupdesc)
{
	int			keybytes = ncols * 8;
	bytea	   *result = (bytea *) palloc(VARHDRSZ + keybytes);
	uint64	   *ord = cluster_key_ordinals(values, isnull, atts, ncols, tupdesc);

	SET_VARSIZE(result, VARHDRSZ + keybytes);
	cluster_pack_interleave(ord, ncols, (unsigned char *) VARDATA(result));

	pfree(ord);
	return result;
}

/*
 * Build the Hilbert key for one row (#889).
 *
 * The same ordinals, the same packer and the same 8*ncols width as the Z-order
 * key; the whole difference between the two curves is the transpose in the
 * middle. Skilling's observation is that the Hilbert index IS the MSB-first
 * interleave of the transposed coordinates, so memcmp order over the result is
 * Hilbert order for exactly the reason it is Z-order above, and every caller
 * downstream -- the tuplesort, the bytea comparator, the writer -- is unchanged.
 *
 * The transpose is held by test/hilbert_curve.sh against the properties that
 * define a Hilbert curve, and against frozen hex.
 */
static bytea *
cluster_hilbert_key(Datum *values, bool *isnull, AttrNumber *atts, int ncols,
					TupleDesc tupdesc)
{
	int			keybytes = ncols * 8;
	bytea	   *result = (bytea *) palloc(VARHDRSZ + keybytes);
	uint64	   *ord = cluster_key_ordinals(values, isnull, atts, ncols, tupdesc);

	SET_VARSIZE(result, VARHDRSZ + keybytes);
	cluster_hilbert_transpose(ord, ncols);
	cluster_pack_interleave(ord, ncols, (unsigned char *) VARDATA(result));

	pfree(ord);
	return result;
}

/*
 * The key builder for a named curve, resolved ONCE per rewrite rather than per
 * row. An unrecognised name is a programming error, not user input: every call
 * site passes one of the two constants.
 */
static ClusterKeyFn
cluster_key_fn(const char *curve)
{
	if (strcmp(curve, COLUMNAR_CURVE_HILBERT) == 0)
		return cluster_hilbert_key;
	Assert(strcmp(curve, COLUMNAR_CURVE_ZORDER) == 0);
	return cluster_zorder_key;
}


/*
 * PgColumnarRefusePartitioned
 *		A partitioned table has no storage of its own, so a verb that needs a
 *		columnar table's storage refuses it here (#2337). Each caller runs its
 *		privilege check first, so a role that may not read the table is refused
 *		by that check and learns nothing about the table's layout. The code is
 *		42809, as every other refusal of a table that is not columnar. The
 *		verbs and exports of #2348 call it too, each after its own check, and
 *		so do drop_projection, read_projection and reconstruct_via_projection
 *		(#2352).
 */
/*
 * The pg_partition_tree argument a partition hint names: the table
 * schema-qualified always. stats and the other definer functions run with
 * search_path pinned to pg_catalog, where an unqualified name would not
 * resolve, and a hint should read the same whoever calls it.
 */
static char *
partition_tree_argument(Oid relid)
{
	return quote_literal_cstr(quote_qualified_identifier(get_namespace_name(get_rel_namespace(relid)),
														 get_rel_name(relid)));
}

void
PgColumnarRefusePartitioned(Oid relid)
{
	if (get_rel_relkind(relid) != RELKIND_PARTITIONED_TABLE)
		return;

	ereport(ERROR,
			(errcode(ERRCODE_WRONG_OBJECT_TYPE),
			 errmsg("relation \"%s\" is a partitioned table", get_rel_name(relid)),
			 errdetail("A partitioned table has no storage of its own."),
			 errhint("Call it on each partition; pg_partition_tree(%s) lists them.",
					 partition_tree_argument(relid))));
}

/*
 * PgColumnarRefusePartitionedImport
 *		import_arrow's refusal of a partitioned table (#2352). It reads as
 *		import_parquet's refusal of a relation with no storage, the same
 *		SQLSTATE, message and detail, and adds the hint that names the
 *		partitions and the INSERT that routes rows to them. The caller runs its
 *		privilege checks first, as for PgColumnarRefusePartitioned.
 */
void
PgColumnarRefusePartitionedImport(Oid relid)
{
	if (get_rel_relkind(relid) != RELKIND_PARTITIONED_TABLE)
		return;

	ereport(ERROR,
			(errcode(ERRCODE_WRONG_OBJECT_TYPE),
			 errmsg("cannot import into relation \"%s\"", get_rel_name(relid)),
			 errdetail("It has no storage of its own."),
			 errhint("Import into each partition, which pg_partition_tree(%s) lists, or INSERT into it from pgcolumnar.read_arrow, which routes each row to its partition.",
					 partition_tree_argument(relid))));
}

/*
 * pgcolumnar_relation_storageid
 *		SQL: columnar.get_storage_id(regclass) -> bigint. Reads the relation's
 *		metapage and returns its storage id (spec 3), so SQL-level functions
 *		such as columnar.stats can join the metadata catalog by storage id.
 */
Datum
pgcolumnar_relation_storageid(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	Relation	rel;
	uint64		storageId;

	/*
	 * The lock before the check (#2476). Taking it accepts what committed while
	 * it waited, so a REVOKE that commits during the wait is seen.
	 * try_relation_open below takes it again; a dropped relid still fails in
	 * the ACL check, as before.
	 */
	LockRelationOid(relid, AccessShareLock);

	/*
	 * SELECT on the relation (#566). This returns an internal storage identifier
	 * of a caller-supplied relation and checked nothing, so USAGE on the schema
	 * was the whole boundary. The value is not otherwise reachable: a role with
	 * schema USAGE is refused pgcolumnar.storage directly. A reader who may
	 * SELECT the table may know its storage id; anyone else may not.
	 */
	{
		AclResult	ac = pg_class_aclcheck(relid, GetUserId(), ACL_SELECT);

		if (ac != ACLCHECK_OK)
			aclcheck_error(ac, OBJECT_TABLE, get_rel_name(relid));
	}

	rel = try_relation_open(relid, AccessShareLock);
	if (rel == NULL)
		PG_RETURN_NULL();

	PgColumnarRefusePartitioned(relid);

	if (!PgColumnarIsColumnarRelation(relid))
	{
		relation_close(rel, AccessShareLock);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table",
						RelationGetRelationName(rel))));
	}

	storageId = PgColumnarStorageId(rel);
	relation_close(rel, AccessShareLock);

	PG_RETURN_INT64((int64) storageId);
}

/*
 * sort_key_names
 *		The attribute names behind an ordering rewrite's key, as a list of
 *		palloc'd strings for pgcolumnar.storage.sorted_by (#415).
 *
 *		Names, not attnums, because the column is read back long after the rewrite
 *		and has to survive an ALTER that renumbers attributes, the same reason
 *		pgcolumnar.options.sort_by stores names (#288).
 */
static List *
sort_key_names(TupleDesc tupdesc, AttrNumber *atts, int ncols)
{
	List	   *names = NIL;
	int			i;

	for (i = 0; i < ncols; i++)
		names = lappend(names,
						pstrdup(NameStr(TupleDescAttr(tupdesc, atts[i] - 1)->attname)));
	return names;
}

/*
 * sort_key_matches
 *		Is the key RECORDED on this storage exactly atts[0 .. ncols-1], in this
 *		order?
 *
 *		The inverse of sort_key_names, and the comparison all three gates make:
 *		the online recluster's, vacuum_sorted's, and the sticky-curve resolver's.
 *		Written once because three copies of a loop that must agree is how two of
 *		them drift.
 *
 *		Order matters: (a,b) and (b,a) are different layouts under either curve,
 *		so this is a sequence comparison and not a set one.
 */
static bool
sort_key_matches(TupleDesc tupdesc, AttrNumber *atts, int ncols, List *recorded)
{
	ListCell   *lc;
	int			i = 0;

	if (list_length(recorded) != ncols)
		return false;

	foreach(lc, recorded)
	{
		const char *want = NameStr(TupleDescAttr(tupdesc, atts[i] - 1)->attname);

		if (strcmp((char *) lfirst(lc), want) != 0)
			return false;
		i++;
	}
	return true;
}

/*
 * relation_is_hilbert
 *		Is this relation's recorded layout the Hilbert curve, over ANY key?
 *
 *		The key is not compared, on purpose. This answers "is this table
 *		clustered on a curve that a lexicographic rewrite would destroy", and
 *		that is true of every Hilbert key, not only the one the caller happened
 *		to name.
 */
static bool
relation_is_hilbert(Relation rel)
{
	int64		sfrom,
				sthrough;
	List	   *skey;
	char	   *skind;

	PgColumnarGetSortedInfo(PgColumnarStorageId(rel), &sfrom, &sthrough,
							&skey, &skind);

	return (skind != NULL && strcmp(skind, COLUMNAR_CURVE_HILBERT) == 0);
}

/*
 * cluster_inherited_curve
 *		The curve the PLAIN verbs -- cluster() and recluster() -- lay on this
 *		relation.
 *
 *		THE CURVE IS STICKY (the owner's ruling on #889). sorted_kind is the
 *		table's DECLARED INTENT, not a property of each call. cluster() and
 *		recluster() name no curve, so on a table already laid on one over
 *		exactly the key they were handed they MAINTAIN it, rather than
 *		converting it to Z-order and relabelling it. That conversion is what the
 *		ruling forbids: it is silent, it is not what the caller asked for, and
 *		nothing in the call says it happened.
 *
 *		A DIFFERENT key is the explicit re-declaration, so nothing is inherited
 *		there and the plain verbs' own curve applies. recluster('t','b','a') on a
 *		Hilbert table over (a,b) is therefore an honest switch back to Z-order,
 *		which is what keeps "sticky" from meaning "unescapable".
 *
 *		Switching curves on the SAME key is done by naming the other verb.
 */
static const char *
cluster_inherited_curve(Relation rel, int ncols, AttrNumber *atts)
{
	int64		sfrom,
				sthrough;
	List	   *skey;
	char	   *skind;

	PgColumnarGetSortedInfo(PgColumnarStorageId(rel), &sfrom, &sthrough,
							&skey, &skind);

	if (skind != NULL && strcmp(skind, COLUMNAR_CURVE_HILBERT) == 0 &&
		sort_key_matches(RelationGetDescr(rel), atts, ncols, skey))
		return COLUMNAR_CURVE_HILBERT;

	return COLUMNAR_CURVE_ZORDER;
}

/*
 * record_sorted_extent
 *		Mark where the ordered run this rewrite just wrote ends (issue #301), and
 *		what ordering it is (#415, #758).
 *
 *		Called only by the rewrites that order every live row, after the write
 *		state is flushed, so every group they wrote is in pgcolumnar.row_group and
 *		nothing has been appended yet. The highest group number present is
 *		therefore the end of the run, and later inserts get higher numbers.
 *
 *		sortByNames and sortedKind say WHICH ordering, and are not optional for a
 *		caller that applied one. Both eager rewrites used to pass NIL and NULL, so
 *		an eagerly sorted relation and an eagerly Z-ordered one were identical in
 *		the catalog: same run extent, same NULL kind, and sort_status fell back to
 *		reporting the DECLARED options.sort_by for both. Z-order over two or more
 *		columns is not a sort on any one of them, so that fallback reported an
 *		order the rows were not in. The base schema has always specified this
 *		column as 'zorder' (recluster/cluster) or 'lexicographic' (vacuum_sorted);
 *		only the online recluster wrote it.
 *
 *		A rewrite that produced no groups at all, meaning the relation held no
 *		live rows, leaves the mark alone. There is no run to record, and the
 *		reader reports no decay because there are no groups.
 */
static void
record_sorted_extent(Relation rel, List *sortByNames, const char *sortedKind)
{
	uint64		storageId = PgColumnarStorageId(rel);
	List	   *groups;
	uint64		lastGroup = 0;
	uint64		firstGroup = 0;
	bool		haveGroup = false;
	ListCell   *lc;

	groups = PgColumnarReadRowGroupList(storageId,
									  PgColumnarCatalogSnapshot(GetActiveSnapshot()));
	foreach(lc, groups)
	{
		NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);

		if (!haveGroup || rg->groupNumber > lastGroup)
			lastGroup = rg->groupNumber;
		if (!haveGroup || rg->groupNumber < firstGroup)
			firstGroup = rg->groupNumber;
		haveGroup = true;
	}
	list_free_deep(groups);

	if (haveGroup)
		PgColumnarSetSortedExtent(storageId, (int64) firstGroup, (int64) lastGroup,
								  sortByNames, sortedKind);
}

/*
 * refuse_table_in_use
 *		Refuse a verb that moves or retires row groups while a query of this
 *		session still reads the table: an open cursor, or the very statement
 *		calling the verb (#2319). The check is CheckTableNotInUse's, a relcache
 *		reference count, so it sees exactly the readers that can still fetch.
 *
 *		Retiring a group deletes its catalog rows in this transaction. Heap MVCC
 *		keeps them readable to other sessions' older snapshots, but the
 *		by-row-number read paths read the catalog with curcid moved up to the
 *		current command (PgColumnarCatalogSnapshot), so an older snapshot of THIS
 *		transaction sees the retirement. Measured before this check, with a
 *		cursor opened before compact_rewrite: an Index Scan returned 2726 of 3000
 *		rows and a Bitmap Heap Scan returned one row 218 times, with no error;
 *		after pgcolumnar.vacuum a Seq Scan cursor failed with XX001 "row group 2
 *		... has no column chunks". PostgreSQL's CLUSTER, VACUUM FULL and TRUNCATE
 *		refuse an open cursor the same way, with 55006.
 *
 *		The verb's own table_open is the one expected reference. The maintenance
 *		daemon runs each verb in a transaction of its own, with no cursor.
 */
static void
refuse_table_in_use(Relation rel, const char *what)
{
	int			expected = rel->rd_isnailed ? 2 : 1;

	if (rel->rd_refcnt != expected)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_IN_USE),
				 errmsg("cannot %s pgcolumnar table \"%s\" because it is being used by active queries in this session",
						what, RelationGetRelationName(rel)),
				 errhint("Close the cursors that read it first, or run it in a transaction of its own.")));
}

/*
 * refuse_rewrite_with_pending_triggers
 *		Refuse a whole-table rewrite while this transaction has trigger events
 *		queued for the table (#2288). A rewrite gives every row a new row number,
 *		and a queued event holds the old item pointer, so at COMMIT its trigger
 *		could not fetch the row and failed with XX000. PostgreSQL's CLUSTER and
 *		VACUUM FULL refuse the same way (CheckTableNotInUse). That function also
 *		refuses an open cursor on the table, and so does this one, through
 *		refuse_table_in_use (#2319).
 *
 *		The online rewrites (compact_rewrite, recluster, recluster_hilbert) call
 *		it too (OffgridwithJD, review of #2297). They move rows and mark the old
 *		versions deleted by this transaction, so a pending deferred check
 *		fetched the old version, saw it deleted by its own transaction, and
 *		skipped the check: COMMIT stored an orphan row or a duplicate key with no
 *		error. Only this transaction's queued events matter, so the session-local
 *		AfterTriggerPendingOnRel is enough: the maintenance daemon runs each verb
 *		in a transaction of its own, and another session's uncommitted rows are
 *		invisible to the rewrite's snapshot, so they are never moved.
 */
static void
refuse_rewrite_with_pending_triggers(Relation rel)
{
	refuse_table_in_use(rel, "rewrite");

	if (AfterTriggerPendingOnRel(RelationGetRelid(rel)))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_IN_USE),
				 errmsg("cannot rewrite pgcolumnar table \"%s\" because it has pending trigger events",
						RelationGetRelationName(rel)),
				 errhint("Run SET CONSTRAINTS ALL IMMEDIATE first, or run the rewrite in a transaction of its own.")));
}

/*
 * pgcolumnar_compact_relation
 *		Rewrite every live row of a columnar relation into fresh stripes. The
 *		relation is already open with AccessExclusiveLock.
 *
 *		When nsortkeys == 0 the rows are rewritten in their existing order
 *		(plain compaction). When nsortkeys > 0 the live rows are first sorted
 *		ascending / NULLS LAST on the attributes in sortAtts[] (in order), so
 *		the table is stored physically sorted on that key (gap 26, piece 1).
 *		Sorting is a one-shot physical reorder; it is not persisted or
 *		auto-maintained, so rows inserted afterward append in insert order.
 */
static void
pgcolumnar_compact_relation(Relation rel, int nsortkeys, AttrNumber *sortAtts)
{
	Oid			relid = RelationGetRelid(rel);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	uint64		oldStorageId;
	Snapshot	snapshot;
	PgColumnarReadState *readState;
	PgColumnarWriteState *writeState;
	Tuplestorestate *tstore = NULL;
	Tuplesortstate *tsort = NULL;
	TupleTableSlot *readSlot;
	TupleTableSlot *writeSlot;
	uint64		rowNumber;

	List	   *oldProjs;

	refuse_rewrite_with_pending_triggers(rel);

	/* persist any pending work so the read below sees it (spec 9) */
	PgColumnarFlushWriteStateForRelation(relid);
	PgColumnarFlushDeleteVectorForRelation(rel);

	/*
	 * A table a crash reset names storage 0, under which no projection is
	 * recorded; move it first, so the rewrite carries its projections (#2105).
	 */
	(void) PgColumnarPrepareUnloggedWrite(rel);
	oldStorageId = PgColumnarStorageId(rel);

	/*
	 * Capture the table's projections (gap 26) before the storage swap. Compaction
	 * reassigns base row numbers, so each projection must be rebuilt from the
	 * compacted base; we re-record the definitions under the new storage id below
	 * and the rewrite loop re-fans-out every live row into them.
	 */
	oldProjs = PgColumnarListProjections(oldStorageId);

	/*
	 * Take the read snapshot AFTER the AccessExclusiveLock the caller already
	 * holds, not the caller's pre-lock statement snapshot (#295). A row group
	 * committed by another transaction while we waited for the lock is in that
	 * pre-lock snapshot's in-progress set, so it would be invisible to the row
	 * enumeration below and silently discarded by the relfilenode swap -- data
	 * loss. A fresh GetLatestSnapshot sees every commit as of now. Register it
	 * (not merely push active): PgColumnarBeginRead derives a PgColumnarCatalogSnapshot
	 * copy that must inherit a nonzero regd_count for PG18's heap-visibility
	 * assertion, exactly as the sibling rewrite/retire paths document.
	 */
	snapshot = RegisterSnapshot(GetLatestSnapshot());
	PushActiveSnapshot(snapshot);
	refuse_rewrite_past_snapshot(rel, oldStorageId, snapshot, NULL, 0);

	/*
	 * Read every live row (the reader skips row-mask-deleted rows) and
	 * materialize it, copying values out of the scan so they survive the
	 * storage swap below. A virtual slot receives the reader's values. Without a
	 * sort key the rows go into a tuplestore in read order; with a sort key they
	 * go into a tuplesort so they come back ordered. Either way a minimal-tuple
	 * slot reads them back.
	 */
	if (nsortkeys > 0)
	{
		Oid		   *sortOps = palloc(nsortkeys * sizeof(Oid));
		Oid		   *sortColls = palloc(nsortkeys * sizeof(Oid));
		bool	   *nullsFirst = palloc0(nsortkeys * sizeof(bool));
		int			i;

		for (i = 0; i < nsortkeys; i++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, sortAtts[i] - 1);
			TypeCacheEntry *tce = lookup_type_cache(att->atttypid,
													TYPECACHE_LT_OPR);

			if (!OidIsValid(tce->lt_opr))
				ereport(ERROR,
						(errcode(ERRCODE_UNDEFINED_FUNCTION),
						 errmsg("column \"%s\" of type %s has no default ordering operator",
								NameStr(att->attname),
								format_type_be(att->atttypid)),
						 errhint("Sorting requires a type with a default btree operator class.")));

			sortOps[i] = tce->lt_opr;
			sortColls[i] = att->attcollation;
			/* ascending, NULLS LAST (PostgreSQL's default for ASC) */
			nullsFirst[i] = false;
		}

		tsort = tuplesort_begin_heap(tupdesc, nsortkeys, sortAtts, sortOps,
									 sortColls, nullsFirst, maintenance_work_mem,
									 NULL, COLUMNAR_TUPLESORT_NONACCESS);
	}
	else
		tstore = tuplestore_begin_heap(false, false, work_mem);

	readSlot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsVirtual);
	writeSlot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsMinimalTuple);

	readState = PgColumnarBeginRead(rel, snapshot, NULL, NULL, 0, NULL);
	while (PgColumnarReadNextRow(readState, readSlot->tts_values,
							   readSlot->tts_isnull, &rowNumber))
	{
		CHECK_FOR_INTERRUPTS();
		ExecStoreVirtualTuple(readSlot);
		if (tsort != NULL)
			tuplesort_puttupleslot(tsort, readSlot);
		else
			tuplestore_puttupleslot(tstore, readSlot);
		ExecClearTuple(readSlot);
	}
	PgColumnarEndRead(readState);
	ExecDropSingleTupleTableSlot(readSlot);

	if (tsort != NULL)
		tuplesort_performsort(tsort);

	/*
	 * Swap to a brand-new relfilenode. This creates fresh, empty columnar
	 * storage (a new metapage with a new storage id) transactionally; the old
	 * storage is discarded at commit. Then forget the cached write state (it
	 * still points at the old storage id) and remove the old metadata rows.
	 */
	PgColumnarSetNewStorageKeepingRows(rel);
	PgColumnarForgetWriteStateForRelation(relid);
	PgColumnarDeleteMetadata(oldStorageId);

	/*
	 * Stamp this transaction into the new metapage (#2298). A snapshot taken
	 * before it commits will find the new relfilenode but none of the row
	 * groups written below, and the old storage goes at commit, so such a
	 * snapshot must be refused rather than read an empty table.
	 */
	PgColumnarSetRewriteXid(rel);

	/*
	 * Realign projections to the compacted base (gap 26): drop each old
	 * projection's storage and its now-stale catalog row (keyed by the old base
	 * storage id), then re-record the definitions under the new base storage id
	 * with fresh projection storage ids. The rewrite loop below re-fans-out every
	 * live row into them, so they end up sorted and aligned to the new row
	 * numbers. No-op for a table without projections.
	 */
	if (oldProjs != NIL)
	{
		uint64		newStorageId = PgColumnarStorageId(rel);
		ListCell   *lc;

		foreach(lc, oldProjs)
		{
			PgColumnarProjection *p = (PgColumnarProjection *) lfirst(lc);

			if (p->projStorageId != oldStorageId)
				PgColumnarDeleteMetadata(p->projStorageId);
			PgColumnarDeleteProjectionRow(oldStorageId, p->projectionId);
		}
		foreach(lc, oldProjs)
		{
			PgColumnarProjection *p = (PgColumnarProjection *) lfirst(lc);
			PgColumnarProjection np = *p;

			np.storageId = newStorageId;
			np.projStorageId = (p->projectionId == 0) ? newStorageId
				: PgColumnarNextStorageId();
			PgColumnarInsertProjectionRow(&np);
		}
	}

	/* write the live rows back into the fresh storage, in sorted order if any */
	writeState = PgColumnarGetWriteState(rel);
	if (tsort != NULL)
	{
		while (tuplesort_gettupleslot(tsort, true, false, writeSlot, NULL))
		{
			uint64		newRowNumber;

			CHECK_FOR_INTERRUPTS();
			slot_getallattrs(writeSlot);
			newRowNumber = PgColumnarWriteRow(writeState, rel, writeSlot->tts_values,
											writeSlot->tts_isnull);
			PgColumnarProjectionFanoutRow(rel, writeState, newRowNumber,
										writeSlot->tts_values, writeSlot->tts_isnull);
			ExecClearTuple(writeSlot);
		}
	}
	else
	{
		while (tuplestore_gettupleslot(tstore, true, false, writeSlot))
		{
			uint64		newRowNumber;

			CHECK_FOR_INTERRUPTS();
			slot_getallattrs(writeSlot);
			newRowNumber = PgColumnarWriteRow(writeState, rel, writeSlot->tts_values,
											writeSlot->tts_isnull);
			PgColumnarProjectionFanoutRow(rel, writeState, newRowNumber,
										writeSlot->tts_values, writeSlot->tts_isnull);
			ExecClearTuple(writeSlot);
		}
	}
	PgColumnarFlushWriteStateForRelation(relid);

	/*
	 * A sorted rewrite leaves the whole relation ordered, so record its extent.
	 * An unsorted one does not: the new storage row's zero already says the
	 * layout is unsorted, and overwriting it would claim an order that is not
	 * there.
	 */
	if (tsort != NULL)
		record_sorted_extent(rel, sort_key_names(tupdesc, sortAtts, nsortkeys),
							 "lexicographic");

	if (tsort != NULL)
		tuplesort_end(tsort);
	else
		tuplestore_end(tstore);
	ExecDropSingleTupleTableSlot(writeSlot);

	/*
	 * Rewrite assigned fresh row numbers, so rebuild the indexes to repoint
	 * their synthetic item pointers (spec 6). A relation with no indexes is a
	 * no-op here.
	 *
	 * REINDEX_REL_CHECK_CONSTRAINTS (#2181): without it PostgreSQL builds each
	 * unique index as if it were not unique. A table that already held a
	 * duplicate key, as the row-number wrap of #2073 let in, then came out with
	 * a valid unique index holding the duplicate, and only a later REINDEX
	 * noticed. With it the rebuild refuses with 23505 naming the key, and the
	 * rewrite rolls back.
	 */
	PgColumnarReindexRelation(relid, REINDEX_REL_PROCESS_TOAST |
							  REINDEX_REL_CHECK_CONSTRAINTS);

	PopActiveSnapshot();
	UnregisterSnapshot(snapshot);
}

/*
 * pgcolumnar_compact_relation_curve
 *		Rewrite every live row of a columnar relation ordered by `curve`'s
 *		space-filling code over atts[0..ncols-1] (Phase F2, #889). Mirrors
 *		pgcolumnar_compact_relation, but sorts by a computed key carried as a
 *		trailing bytea column of an augmented tuple, so the sort still spills to
 *		disk through tuplesort. The relation is already open AccessExclusiveLock.
 *
 *		`curve` picks the key builder AND is the kind recorded at the end, for
 *		the same reason it is one parameter in the online path: a table laid on
 *		one curve and labelled the other gates wrongly forever afterwards. It was
 *		named _zorder while Z-order was the only curve; the name went with the
 *		parameter, because a function called _zorder that lays Hilbert is the
 *		same trap in a different place.
 */
static void
pgcolumnar_compact_relation_curve(Relation rel, int ncols, AttrNumber *atts,
								  const char *curve)
{
	ClusterKeyFn keyfn = cluster_key_fn(curve);
	Oid			relid = RelationGetRelid(rel);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	int			natts = tupdesc->natts;
	AttrNumber	keyAtt = (AttrNumber) (natts + 1);
	uint64		oldStorageId;
	Snapshot	snapshot;
	PgColumnarReadState *readState;
	PgColumnarWriteState *writeState;
	Tuplesortstate *tsort;
	TupleDesc	augdesc;
	TupleTableSlot *readSlot;
	TupleTableSlot *putSlot;
	TupleTableSlot *augSlot;
	TypeCacheEntry *tce;
	Oid			byteaLt;
	Oid			sortColl = InvalidOid;
	bool		nullsFirst = false;
	uint64		rowNumber;
	List	   *oldProjs;
	int			i;

	refuse_rewrite_with_pending_triggers(rel);

	/* persist pending work so the read below sees it (spec 9) */
	PgColumnarFlushWriteStateForRelation(relid);
	PgColumnarFlushDeleteVectorForRelation(rel);

	/*
	 * A table a crash reset names storage 0, under which no projection is
	 * recorded; move it first, so the rewrite carries its projections (#2105).
	 */
	(void) PgColumnarPrepareUnloggedWrite(rel);
	oldStorageId = PgColumnarStorageId(rel);
	oldProjs = PgColumnarListProjections(oldStorageId);
	/* fresh snapshot AFTER the AccessExclusiveLock, not the caller's pre-lock one,
	 * so a row group committed during the lock wait is copied rather than dropped
	 * by the swap (#295); registered for PG18's catalog-snapshot regd_count. Same
	 * reasoning as pgcolumnar_compact_relation. */
	snapshot = RegisterSnapshot(GetLatestSnapshot());
	PushActiveSnapshot(snapshot);
	refuse_rewrite_past_snapshot(rel, oldStorageId, snapshot, NULL, 0);

	/* augmented descriptor: the table's columns plus a trailing bytea curve key */
	augdesc = CreateTemplateTupleDesc(natts + 1);
	for (i = 1; i <= natts; i++)
		TupleDescCopyEntry(augdesc, (AttrNumber) i, tupdesc, (AttrNumber) i);
	TupleDescInitEntry(augdesc, keyAtt, "__curvekey", BYTEAOID, -1, 0);
#if PG_VERSION_NUM >= 190000
	/* PG19 requires a manually-built TupleDesc to be finalized before use, which
	 * computes firstNonCachedOffsetAttr (asserted by the tuple routines) after the
	 * TupleDescCopyEntry calls filled the FormData array directly. */
	TupleDescFinalize(augdesc);
#endif

	tce = lookup_type_cache(BYTEAOID, TYPECACHE_LT_OPR);
	byteaLt = tce->lt_opr;
	tsort = tuplesort_begin_heap(augdesc, 1, &keyAtt, &byteaLt, &sortColl,
								 &nullsFirst, maintenance_work_mem, NULL,
								 COLUMNAR_TUPLESORT_NONACCESS);

	readSlot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsVirtual);
	putSlot = MakeSingleTupleTableSlot(augdesc, &TTSOpsVirtual);
	augSlot = MakeSingleTupleTableSlot(augdesc, &TTSOpsMinimalTuple);

	readState = PgColumnarBeginRead(rel, snapshot, NULL, NULL, 0, NULL);
	while (PgColumnarReadNextRow(readState, readSlot->tts_values,
							   readSlot->tts_isnull, &rowNumber))
	{
		bytea	   *ckey;

		CHECK_FOR_INTERRUPTS();
		memcpy(putSlot->tts_values, readSlot->tts_values, natts * sizeof(Datum));
		memcpy(putSlot->tts_isnull, readSlot->tts_isnull, natts * sizeof(bool));
		ckey = keyfn(readSlot->tts_values, readSlot->tts_isnull,
					 atts, ncols, tupdesc);
		putSlot->tts_values[natts] = PointerGetDatum(ckey);
		putSlot->tts_isnull[natts] = false;
		ExecStoreVirtualTuple(putSlot);
		tuplesort_puttupleslot(tsort, putSlot);
		ExecClearTuple(putSlot);
	}
	PgColumnarEndRead(readState);
	ExecDropSingleTupleTableSlot(readSlot);
	ExecDropSingleTupleTableSlot(putSlot);
	tuplesort_performsort(tsort);

	/* swap to fresh storage and drop old metadata (as in compact_relation) */
	PgColumnarSetNewStorageKeepingRows(rel);
	PgColumnarForgetWriteStateForRelation(relid);
	PgColumnarDeleteMetadata(oldStorageId);
	/* an older snapshot is refused, not shown an empty table (#2298) */
	PgColumnarSetRewriteXid(rel);

	/* realign projections to the compacted base (as in compact_relation) */
	if (oldProjs != NIL)
	{
		uint64		newStorageId = PgColumnarStorageId(rel);
		ListCell   *lc;

		foreach(lc, oldProjs)
		{
			PgColumnarProjection *p = (PgColumnarProjection *) lfirst(lc);

			if (p->projStorageId != oldStorageId)
				PgColumnarDeleteMetadata(p->projStorageId);
			PgColumnarDeleteProjectionRow(oldStorageId, p->projectionId);
		}
		foreach(lc, oldProjs)
		{
			PgColumnarProjection *p = (PgColumnarProjection *) lfirst(lc);
			PgColumnarProjection np = *p;

			np.storageId = newStorageId;
			np.projStorageId = (p->projectionId == 0) ? newStorageId
				: PgColumnarNextStorageId();
			PgColumnarInsertProjectionRow(&np);
		}
	}

	/* write the live rows back in curve order; the trailing key column is ignored */
	writeState = PgColumnarGetWriteState(rel);
	while (tuplesort_gettupleslot(tsort, true, false, augSlot, NULL))
	{
		uint64		newRowNumber;

		CHECK_FOR_INTERRUPTS();
		slot_getallattrs(augSlot);
		newRowNumber = PgColumnarWriteRow(writeState, rel, augSlot->tts_values,
										augSlot->tts_isnull);
		PgColumnarProjectionFanoutRow(rel, writeState, newRowNumber,
									augSlot->tts_values, augSlot->tts_isnull);
		ExecClearTuple(augSlot);
	}
	PgColumnarFlushWriteStateForRelation(relid);

	/* A curve is an order, so the same extent applies (see record_sorted_extent). */
	record_sorted_extent(rel, sort_key_names(tupdesc, atts, ncols), curve);

	tuplesort_end(tsort);
	ExecDropSingleTupleTableSlot(augSlot);

	/* check unique indexes as they are rebuilt (#2181; see pgcolumnar_compact_relation) */
	PgColumnarReindexRelation(relid, REINDEX_REL_PROCESS_TOAST |
							  REINDEX_REL_CHECK_CONSTRAINTS);

	PopActiveSnapshot();
	UnregisterSnapshot(snapshot);
}

/*
 * PgColumnarCopyForCluster (#2103)
 *		The work of relation_copy_for_cluster, which CLUSTER and VACUUM FULL
 *		reach on 15 through 19, and REPACK on 19. Core has made NewTable, an
 *		empty transient named pg_temp_<oid of OldTable> with a fresh storage id
 *		(make_new_heap), and holds AccessExclusiveLock on OldTable. This copies
 *		the live rows of OldTable into it, in OldIndex's order when there is
 *		one. Core then swaps the two relations' files (finish_heap_swap),
 *		rebuilds OldTable's indexes over the new file, and drops the transient,
 *		which now holds the old file.
 *
 *		It is pgcolumnar_compact_relation's rewrite, written into the
 *		transient instead of a new relfilenode of the table itself, and so
 *		follows its rules:
 *
 *		- The rows are read with a snapshot taken now, after the lock, and a
 *		  transaction at REPEATABLE READ or SERIALIZABLE whose snapshot sees a
 *		  different table is refused with 40001 (#2167). A single-table CLUSTER
 *		  can run in a transaction block, so that case is reachable.
 *		- The new metapage carries this transaction's xid (#2298), so a
 *		  snapshot taken before the commit refuses the table with 40001 rather
 *		  than read it empty. Heap's VACUUM FULL keeps every tuple an older
 *		  snapshot may see, with its xmin. A row group has one xmin for all its
 *		  rows, so that cannot be matched, and the deleted rows are not kept:
 *		  tups_recently_dead is always 0.
 *		- The projections are recorded again under the new storage id and every
 *		  copied row is fanned out into them, so they are rebuilt aligned to the
 *		  new row numbers.
 *
 *		The old storage's catalog rows, its projections' among them, are not
 *		deleted here. They go when core drops the transient at the end of the
 *		statement: the drop hook reads the old storage id from the file the
 *		transient then holds (pgcolumnar_object_access). So they are dropped
 *		when the transaction commits and kept when it rolls back.
 *
 *		Deferred trigger events on the table are refused by core before this
 *		is called (CheckTableNotInUse), which #2288 does by hand for the
 *		rewrite verbs. The unique indexes are rebuilt by core without the
 *		constraint check, as for heap: the rows are the same rows.
 *
 *		The storage row is written by the flush with the transient's oid, so
 *		it is pointed at OldTable here; the swap gives OldTable this storage.
 *		The cutoffs go back invalid: columnar freezes nothing, and relfrozenxid
 *		stays 0, as relation_set_new_filelocator leaves it.
 */
void
PgColumnarCopyForCluster(Relation OldTable, Relation NewTable, Relation OldIndex,
						 double *num_tuples, double *tups_vacuumed)
{
	Oid			oldRelid = RelationGetRelid(OldTable);
	Oid			newRelid = RelationGetRelid(NewTable);
	TupleDesc	tupdesc = RelationGetDescr(OldTable);
	int			natts = tupdesc->natts;
	uint64		oldStorageId;
	uint64		newStorageId;
	uint64		storedRows = 0;
	double		liveRows = 0;
	Snapshot	snapshot;
	List	   *groups;
	List	   *oldProjs;
	ListCell   *lc;
	Tuplesortstate *tsort = NULL;
	PgColumnarWriteState *writeState;
	Datum	   *values = palloc(natts * sizeof(Datum));
	bool	   *isnull = palloc(natts * sizeof(bool));

	/*
	 * No flush of this transaction's buffered rows and deletes first, unlike
	 * pgcolumnar_compact_relation. Every statement writes its buffers out when
	 * it ends (pgcolumnar_executor_end), so none are left when CLUSTER or
	 * VACUUM FULL starts. Measured: with an explicit flush here removed, a
	 * CLUSTER after a DELETE and an INSERT in its own transaction kept and
	 * counted every row.
	 */
	oldStorageId = PgColumnarStorageId(OldTable);
	newStorageId = PgColumnarStorageId(NewTable);

	snapshot = RegisterSnapshot(GetLatestSnapshot());
	PushActiveSnapshot(snapshot);
	refuse_rewrite_past_snapshot(OldTable, oldStorageId, snapshot, NULL, 0);

	/* every row version the old storage holds, deleted ones included */
	groups = PgColumnarReadRowGroupList(oldStorageId,
										PgColumnarCatalogSnapshot(snapshot));
	foreach(lc, groups)
		storedRows += ((NativeRowGroupMetadata *) lfirst(lc))->rowCount;

	/*
	 * Record the projections under the new storage id before the first write,
	 * so the fan-out finds them, as pgcolumnar_compact_relation does. The base
	 * projection (id 0) is the table itself.
	 */
	oldProjs = PgColumnarListProjections(oldStorageId);
	foreach(lc, oldProjs)
	{
		PgColumnarProjection *p = (PgColumnarProjection *) lfirst(lc);
		PgColumnarProjection np = *p;

		np.storageId = newStorageId;
		np.projStorageId = (p->projectionId == 0) ? newStorageId
			: PgColumnarNextStorageId();
		PgColumnarInsertProjectionRow(&np);
	}

	writeState = PgColumnarGetWriteState(NewTable);

	if (OldIndex != NULL && OldIndex->rd_rel->relam == BTREE_AM_OID)
	{
		/*
		 * A btree order is reproduced by a sort over the index's own key,
		 * expressions and collations included, as heap does when the planner
		 * prefers it to an index scan. Here it always does: an index scan
		 * would fetch each row from its row group on its own.
		 */
		PgColumnarReadState *readState;
		uint64		rowNumber;
		HeapTuple	tuple;

		tsort = tuplesort_begin_cluster(tupdesc, OldIndex, maintenance_work_mem,
										NULL, COLUMNAR_TUPLESORT_NONACCESS);
		readState = PgColumnarBeginRead(OldTable, snapshot, NULL, NULL, 0, NULL);
		while (PgColumnarReadNextRow(readState, values, isnull, &rowNumber))
		{
			CHECK_FOR_INTERRUPTS();
			tuple = heap_form_tuple(tupdesc, values, isnull);
			tuplesort_putheaptuple(tsort, tuple);
			heap_freetuple(tuple);
			liveRows += 1;
		}
		PgColumnarEndRead(readState);
		tuplesort_performsort(tsort);

		while ((tuple = tuplesort_getheaptuple(tsort, true)) != NULL)
		{
			uint64		newRowNumber;

			CHECK_FOR_INTERRUPTS();
			heap_deform_tuple(tuple, tupdesc, values, isnull);
			newRowNumber = PgColumnarWriteRow(writeState, NewTable, values, isnull);
			PgColumnarProjectionFanoutRow(NewTable, writeState, newRowNumber,
										  values, isnull);
		}
		tuplesort_end(tsort);
	}
	else if (OldIndex != NULL)
	{
		/*
		 * Any other index CLUSTER accepts (GiST): its order is read by a scan
		 * of the index, under the same snapshot.
		 */
		IndexScanDesc scan;
		TupleTableSlot *slot = table_slot_create(OldTable, NULL);

		scan = COLUMNAR_INDEX_BEGINSCAN_NOKEYS(OldTable, OldIndex, snapshot);
		index_rescan(scan, NULL, 0, NULL, 0);
		while (index_getnext_slot(scan, ForwardScanDirection, slot))
		{
			uint64		newRowNumber;

			CHECK_FOR_INTERRUPTS();
			slot_getallattrs(slot);
			newRowNumber = PgColumnarWriteRow(writeState, NewTable,
											  slot->tts_values, slot->tts_isnull);
			PgColumnarProjectionFanoutRow(NewTable, writeState, newRowNumber,
										  slot->tts_values, slot->tts_isnull);
			liveRows += 1;
		}
		index_endscan(scan);
		ExecDropSingleTupleTableSlot(slot);
	}
	else
	{
		/* VACUUM FULL: the rows in the order they are stored */
		PgColumnarReadState *readState;
		uint64		rowNumber;

		readState = PgColumnarBeginRead(OldTable, snapshot, NULL, NULL, 0, NULL);
		while (PgColumnarReadNextRow(readState, values, isnull, &rowNumber))
		{
			uint64		newRowNumber;

			CHECK_FOR_INTERRUPTS();
			newRowNumber = PgColumnarWriteRow(writeState, NewTable, values, isnull);
			PgColumnarProjectionFanoutRow(NewTable, writeState, newRowNumber,
										  values, isnull);
			liveRows += 1;
		}
		PgColumnarEndRead(readState);
	}

	PgColumnarFlushWriteStateForRelation(newRelid);
	PgColumnarForgetWriteStateForRelation(newRelid);

	PgColumnarSetStorageRelation(newStorageId, oldRelid);
	PgColumnarSetRewriteXid(NewTable);

	*num_tuples = liveRows;
	*tups_vacuumed = (double) storedRows - liveRows;

	PopActiveSnapshot();
	UnregisterSnapshot(snapshot);
	pfree(values);
	pfree(isnull);
}

/*
 * pgcolumnar_vacuum
 *		SQL: columnar.vacuum(tablename regclass, stripe_count int default 0).
 *		Compacts a columnar table by combining its stripes and reclaiming the
 *		space of deleted rows (spec 8.2, 9). stripe_count is accepted for
 *		interface compatibility; this implementation always rewrites the whole
 *		relation into full stripes, which is the strongest form of the "combine
 *		recent stripes" contract.
 */
Datum
pgcolumnar_vacuum(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	Relation	rel;

	PgColumnarWriteKeptMarks();

	/*
	 * stripe_count is refused rather than honoured (#560).
	 *
	 * It was documented as bounding how many row groups are combined in one
	 * call, and it has never been read: this function fetched argument 0 and
	 * passed a literal 0 as the bound. A caller asking for a bound of 4 got an
	 * unbounded whole-relation rewrite and no indication of it.
	 *
	 * Honouring it is not a small change and must not be attempted here.
	 * pgcolumnar_compact_relation's second parameter is nsortkeys, not a bound,
	 * and its body dereferences sortAtts[i]. More seriously it swaps the whole
	 * relation to a NEW relfilenode, so rewriting only some row groups would
	 * leave the rest behind in storage that is then discarded. Bounded
	 * compaction is a different algorithm, and one already exists:
	 * pgcolumnar.compact_rewrite passes its max_groups through to
	 * pgcolumnar_rewrite_partial_groups.
	 *
	 * So refuse, and name the thing that works. An accepted-and-ignored
	 * argument is a documented promise the code does not keep; an error is the
	 * only answer that is both truthful and non-breaking for the default form.
	 */
	if (!PG_ARGISNULL(1) && PG_GETARG_INT32(1) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("pgcolumnar.vacuum does not support a stripe_count bound"),
				 errdetail("The argument was accepted and ignored in earlier "
						   "releases: every call rewrote the whole relation."),
				 errhint("Use pgcolumnar.compact_rewrite(rel, min_deleted_fraction, "
						 "max_groups), which bounds the number of row groups it "
						 "rewrites, or omit stripe_count to rewrite the whole "
						 "relation.")));

	/* Ownership before the AccessExclusiveLock, so a non-owner cannot queue in
	 * the lock FIFO and block readers of a table it does not own (#568). */
	PgColumnarRequireTableOwnerByOid(relid);

	rel = table_open(relid, AccessExclusiveLock);
	PgColumnarRequireTableOwnerAfterLock(rel, AccessExclusiveLock);

	PgColumnarRefusePartitioned(relid);
	if (!PgColumnarIsColumnarRelation(relid))
	{
		table_close(rel, AccessExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table",
						RelationGetRelationName(rel))));
	}

	pgcolumnar_compact_relation(rel, 0, NULL);

	/* keep the lock until end of transaction */
	table_close(rel, NoLock);

	PG_RETURN_VOID();
}

/*
 * vacuum_sorted_gate_is_noop
 *		Would pgcolumnar.vacuum_sorted(rel, atts...) change anything?
 *
 *		#415 gave the online recluster a self-gate so a scheduler can call it
 *		speculatively without paying a full rewrite each time;
 *		design/ISSUE_415_AUTOVACUUM.md promises the mirror here, and #760 says
 *		why the mirror cannot be a copy.
 *
 *		vacuum_sorted has TWO jobs, not one: it orders the live rows AND it
 *		physically reclaims deleted-row space and combines small stripes
 *		(docs/ARCHITECTURE.md). recluster only orders, so "is it already in
 *		this order" is a complete skip condition there and is NOT one here --
 *		it would answer yes on a relation that is in order and full of dead
 *		rows, and silently stop reclaiming. That is a data-size regression
 *		with no error and no report, which is worse than the rewrite it saves.
 *
 *		So the gate is "already in this order AND there is nothing to reclaim":
 *
 *		  1. the recorded run is lexicographic (a zorder run over the same
 *		     columns is NOT this order -- Z-order over two or more columns is
 *		     not a sort on any one of them);
 *		  2. the recorded key is exactly these columns, in this order;
 *		  3. every row group lies inside [sorted_from, sorted_through], so no
 *		     group was appended past the run or drawn by a concurrent writer
 *		     below it. This also covers stripe-combining: a group inside the
 *		     run was produced BY the rewrite that set the mark, so it is
 *		     already combined;
 *		  4. no group carries a deleted row, and none is empty. This is the
 *		     half recluster does not need and the reason #760 exists.
 *
 *		Any mismatch falls through to the full rewrite, so re-sorting by a new
 *		key, re-sorting a Z-ordered table, and reclaiming all still work. A
 *		mark written before sorted_from/sorted_kind existed leaves them unset
 *		and never gates, which is the safe pre-#415 default.
 */
static bool
vacuum_sorted_gate_is_noop(Relation rel, int ncols, AttrNumber *atts)
{
	uint64		storageId = PgColumnarStorageId(rel);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	int64		sfrom,
				sthrough;
	List	   *skey;
	char	   *skind;
	Snapshot	snap;
	List	   *rgList;
	ListCell   *lc;
	bool		noop = true;

	PgColumnarGetSortedInfo(storageId, &sfrom, &sthrough, &skey, &skind);

	/* 1 + 2: a lexicographic run over exactly this key */
	if (skind == NULL || strcmp(skind, "lexicographic") != 0)
		return false;
	if (!sort_key_matches(tupdesc, atts, ncols, skey))
		return false;
	if (sfrom < 0 || sthrough < 0)
		return false;

	/*
	 * Persist own pending work before reading the group list and the delete
	 * vectors, as pgcolumnar_compact_relation does on the fall-through path.
	 * Both flushes are idempotent.
	 *
	 * Stated honestly: this is defensive, not a fix for an observed hole, and
	 * no arm in test/vacuum_sorted_gate.sh goes red without it. The write
	 * state and the delete vector are both flushed at end of statement, so by
	 * the time a later vacuum_sorted() runs, everything an earlier statement
	 * in the same transaction wrote is already in row_group (measured: a
	 * 500-row insert below chunk_group_row_limit shows storedrows=20500
	 * immediately, inside the transaction).
	 *
	 * It stays because the gate SKIPS A REWRITE on what it reads, so reading
	 * stale state is a silent correctness bug, and the invariant that makes
	 * the flush unnecessary belongs to another module. The transaction arms in
	 * that suite pin the invariant rather than this flush: if end-of-statement
	 * flushing ever stops holding, they go red and this becomes load-bearing.
	 */
	PgColumnarFlushWriteStateForRelation(RelationGetRelid(rel));
	PgColumnarFlushDeleteVectorForRelation(rel);

	snap = RegisterSnapshot(GetLatestSnapshot());
	rgList = PgColumnarReadRowGroupList(storageId, snap);
	if (rgList == NIL)
		noop = false;			/* nothing written: let the ordinary path run */
	foreach(lc, rgList)
	{
		NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);
		List	   *rmList;
		ListCell   *lc2;

		/* 3: inside the recorded run */
		if ((int64) rg->groupNumber < sfrom || (int64) rg->groupNumber > sthrough)
		{
			noop = false;
			break;
		}

		/* 4: an empty group is space a rewrite would drop, so it is work */
		if (rg->rowCount == 0)
		{
			noop = false;
			break;
		}
		rmList = PgColumnarReadDeleteVectorList(storageId, rg->groupNumber, snap);
		foreach(lc2, rmList)
		{
			if (((DeleteVectorMetadata *) lfirst(lc2))->deletedCount > 0)
			{
				noop = false;
				break;
			}
		}
		if (!noop)
			break;
	}
	UnregisterSnapshot(snap);

	return noop;
}

/*
 * pgcolumnar_vacuum_sorted
 *		SQL: columnar.vacuum_sorted(tablename regclass, VARIADIC sort_columns name[]).
 *		Like columnar.vacuum, but rewrites the live rows physically sorted
 *		ascending / NULLS LAST on the named columns, in order (gap 26, piece 1).
 *		Storing the table sorted on a key tightens per-chunk-group min/max ranges
 *		and helps the RLE/DELTA encodings on that key, so range predicates and
 *		ordered scans skip far more chunk groups. Results are unchanged; this only
 *		reorders physical storage. It is a one-shot reorder (not auto-maintained).
 *
 *		With no explicit columns (vacuum_sorted('t')) it applies the table's
 *		declared sort_by key from pgcolumnar.options (#288), like a bare
 *		"CLUSTER t" re-applying a remembered index; it errors if none is set.
 *		Sorting supports any btree-orderable column, text included; the Z-order
 *		cluster() path takes integer, date/time, boolean and floating-point
 *		columns.
 */
Datum
pgcolumnar_vacuum_sorted(PG_FUNCTION_ARGS)
{
	Oid			relid;
	Relation	rel;
	TupleDesc	tupdesc;
	List	   *colNames = NIL;
	bool		fromPersisted = false;
	AttrNumber *sortAtts;
	int			ncols;
	int			i;
	ListCell   *lc;

	PgColumnarWriteKeptMarks();

	if (PG_ARGISNULL(0))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("table name cannot be null")));
	relid = PG_GETARG_OID(0);

	/* Ownership before the AccessExclusiveLock (#568), as in pgcolumnar_vacuum. */
	PgColumnarRequireTableOwnerByOid(relid);

	rel = table_open(relid, AccessExclusiveLock);
	PgColumnarRequireTableOwnerAfterLock(rel, AccessExclusiveLock);

	PgColumnarRefusePartitioned(relid);
	if (!PgColumnarIsColumnarRelation(relid))
	{
		table_close(rel, AccessExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table",
						RelationGetRelationName(rel))));
	}

	/*
	 * Collect the sort-column names. Explicit columns win; when none are given
	 * (vacuum_sorted('t'), or an empty/NULL VARIADIC array) fall back to the
	 * sort_by key declared with set_options (#288). Both sources feed one
	 * resolution + validation loop below so the explicit and declared paths
	 * cannot diverge. Mirrors bare "CLUSTER t" re-applying a remembered index.
	 */
	if (PG_NARGS() >= 2 && !PG_ARGISNULL(1))
	{
		ArrayType  *colArray = PG_GETARG_ARRAYTYPE_P(1);
		Datum	   *colDatums;
		bool	   *colNulls;
		int			n;

		deconstruct_array(colArray, NAMEOID, NAMEDATALEN, false, 'c',
						  &colDatums, &colNulls, &n);
		for (i = 0; i < n; i++)
		{
			if (colNulls[i])
			{
				table_close(rel, AccessExclusiveLock);
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("sort column name cannot be null")));
			}
			colNames = lappend(colNames,
							   pstrdup(NameStr(*DatumGetName(colDatums[i]))));
		}
	}

	if (colNames == NIL)
	{
		colNames = PgColumnarReadSortBy(relid);
		fromPersisted = true;
	}

	if (colNames == NIL)
	{
		table_close(rel, AccessExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("no sort columns given and table \"%s\" has no declared sort_by key",
						RelationGetRelationName(rel))),
				errhint("Pass the sort columns explicitly, or declare them with "
						"pgcolumnar.set_options(..., sort_by => ARRAY[...])."));
	}

	tupdesc = RelationGetDescr(rel);
	ncols = list_length(colNames);
	sortAtts = palloc(ncols * sizeof(AttrNumber));

	i = 0;
	foreach(lc, colNames)
	{
		char	   *colname = (char *) lfirst(lc);
		AttrNumber	attno = get_attnum(relid, colname);
		Form_pg_attribute att;

		if (attno == InvalidAttrNumber || attno <= 0 ||
			TupleDescAttr(tupdesc, attno - 1)->attisdropped)
		{
			table_close(rel, AccessExclusiveLock);
			if (fromPersisted)
				ereport(ERROR,
						(errcode(ERRCODE_UNDEFINED_COLUMN),
						 errmsg("declared sort_by column \"%s\" does not exist in table \"%s\"",
								colname, RelationGetRelationName(rel)),
						 errhint("A column named in sort_by was dropped or renamed. Update it with "
								 "pgcolumnar.set_options(..., sort_by => ARRAY[...]) or clear it with "
								 "pgcolumnar.reset_options(..., sort_by => true).")));
			else
				ereport(ERROR,
						(errcode(ERRCODE_UNDEFINED_COLUMN),
						 errmsg("column \"%s\" does not exist in table \"%s\"",
								colname, RelationGetRelationName(rel))));
		}

		att = TupleDescAttr(tupdesc, attno - 1);

		/*
		 * A virtual generated column ('v', PG18+) has no stored value, so rows
		 * cannot be ordered by it. The literal is inert on PG < 18, where
		 * attgenerated is only '\0' or 's'. Stored generated columns are fine.
		 */
		if (att->attgenerated == 'v')
		{
			table_close(rel, AccessExclusiveLock);
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("column \"%s\" is a virtual generated column and cannot be a sort key",
							colname),
					 errhint("Virtual generated columns are not stored, so rows cannot be ordered by them.")));
		}

		sortAtts[i++] = attno;
	}

	/*
	 * THE CURVE IS STICKY, so vacuum_sorted leaves a Hilbert table alone (the
	 * owner's ruling on #889).
	 *
	 * sorted_kind is the table's declared intent. A lexicographic rewrite would
	 * destroy a Hilbert layout AND relabel it 'lexicographic', so the table
	 * would afterwards claim an ordering nobody asked for and the recluster
	 * gates would agree with the label. That pair -- rewrite and relabel -- is
	 * what the ruling names as the defect.
	 *
	 * It is a NO-OP, not a refusal. vacuum_sorted is what the maintenance
	 * daemon and an operator's cron both call across a whole database; raising
	 * there turns one clustered table into a failing maintenance pass for
	 * everything behind it. Skipping is reported at DEBUG1, exactly as the #760
	 * gate below reports its own skip.
	 *
	 * Z-order is deliberately NOT included. Re-sorting a Z-ordered table
	 * lexicographically is behaviour that shipped and is pinned by
	 * test/vacuum_sorted_gate.sh; the ruling is about Hilbert, and widening it
	 * to every curve is a separate decision with its own removal proof.
	 */
	if (relation_is_hilbert(rel))
		ereport(DEBUG1,
				(errmsg("pgcolumnar: \"%s\" is clustered on the Hilbert curve, skipping the lexicographic rewrite",
						RelationGetRelationName(rel))));

	/*
	 * Self-gate (#760): skip the rewrite when the relation is already exactly
	 * this lexicographic run with nothing appended and nothing to reclaim. See
	 * vacuum_sorted_gate_is_noop for why the reclaim half is not optional.
	 */
	else if (vacuum_sorted_gate_is_noop(rel, ncols, sortAtts))
		ereport(DEBUG1,
				(errmsg("pgcolumnar: \"%s\" is already sorted on this key with nothing to reclaim, skipping rewrite",
						RelationGetRelationName(rel))));
	else
		pgcolumnar_compact_relation(rel, ncols, sortAtts);

	/* keep the lock until end of transaction */
	table_close(rel, NoLock);

	PG_RETURN_VOID();
}

/*
 * pgcolumnar_cluster
 *		SQL: pgcolumnar.cluster(tablename regclass, VARIADIC columns name[]).
 *		Physically reorders a columnar table by the Z-order (Morton) space-filling
 *		curve over the named columns (Phase F2, spec 9) -- or by the curve the
 *		table is already laid on over exactly those columns, which this verb
 *		maintains rather than re-declaring (#889). Unlike vacuum_sorted's
 *		single lead-column sort, Z-order clustering tightens the min/max zone maps
 *		of ALL clustered columns at once, so multi-column range and point
 *		predicates skip far more vectors and chunks. Results are unchanged; this
 *		only reorders physical storage.
 *
 *		This is the EAGER / offline reorg: it rewrites the whole relation and
 *		swaps the relfilenode, so it holds AccessExclusiveLock for the duration
 *		(like PostgreSQL's own CLUSTER / VACUUM FULL) and blocks concurrent reads
 *		and writes. Use it for an initial bulk reorg. The routine, online path that
 *		reclusters incrementally under ShareUpdateExclusiveLock (concurrent reads
 *		and writes allowed) is Phase F3; every maintenance op must offer that lazy
 *		path.
 */
Datum
pgcolumnar_cluster(PG_FUNCTION_ARGS)
{
	PgColumnarWriteKeptMarks();
	cluster_verb(fcinfo, NULL);
	PG_RETURN_VOID();
}

/*
 * pgcolumnar_cluster_hilbert
 *		SQL: pgcolumnar.cluster_hilbert(tablename regclass,
 *		VARIADIC columns name[]). cluster() on the Hilbert curve (#889).
 *
 *		Hilbert keeps neighbouring keys neighbouring in storage more tightly than
 *		Morton order does -- Morton's jumps at a bit boundary are what a Hilbert
 *		curve has none of -- so the min/max zone maps over the clustered columns
 *		are tighter and a range predicate skips more vectors. Everything else,
 *		including the key width and the sort, is identical to cluster().
 *
 *		A separate verb rather than a parameter: see pgcolumnar_recluster_hilbert.
 */
Datum
pgcolumnar_cluster_hilbert(PG_FUNCTION_ARGS)
{
	PgColumnarWriteKeptMarks();
	cluster_verb(fcinfo, COLUMNAR_CURVE_HILBERT);
	PG_RETURN_VOID();
}

/*
 * pgcolumnar_compact
 *		SQL: pgcolumnar.compact(tablename regclass) -> bigint. The LAZY / online
 *		maintenance path (Phase F3a): retire every row group that is fully deleted
 *		as-of the oldest-xmin horizon, dropping its catalog rows so scans no longer
 *		read it. Runs under ShareUpdateExclusiveLock, so it is concurrent with
 *		readers and writers -- unlike vacuum / cluster, it never takes
 *		AccessExclusiveLock. Returns the number of groups retired. Physical page
 *		reclaim of retired groups is deferred; run the eager vacuum to reclaim the
 *		file, or a later F3 pass. Rewriting partially-deleted groups online is
 *		Phase F3b.
 */
/*
 * pgcolumnar_expire
 *		Drop every row group whose rows are ALL older than the retention declared
 *		by set_options(ttl_column, ttl_interval) (#403 item 5a). Returns the
 *		number of groups dropped.
 *
 *		The decision is a catalog read. A group's zone map records the maximum
 *		value of each column in it, so a group whose maximum is below the cutoff
 *		holds no row that is still within the retention. Nothing is decoded and
 *		nothing is rewritten; the group's catalog rows are retired exactly as
 *		pgcolumnar.compact retires a fully deleted one, under the same
 *		ShareUpdateExclusiveLock, so readers and writers continue throughout.
 *
 *		A group that STRADDLES the cutoff is kept whole. Its expired rows survive
 *		until every row in the group has expired. That is the price of deciding
 *		by group rather than by row, and it is the safe direction: the
 *		alternative drops rows that are still inside the retention.
 *
 *		A NULL in the retention column is the same kind of straddle. The zone
 *		map's maximum covers only the non-NULL timestamps, so a group whose
 *		timestamps are all past the cutoff can still hold rows whose retention
 *		is unknown. Dropping it would delete those rows.
 *
 *		A group written before the retention column was added stores no chunk and
 *		no zone map for it. Every one of its rows reads as the column's missing
 *		value, so that one value is compared instead (#2538).
 *
 *		Retiring a live group also clears the visibility-map bits covering its
 *		row numbers. VACUUM may already have marked the group all-visible, and
 *		an index-only scan would then return the expired keys from the index
 *		without fetching. A fetch would correctly fail once the catalog rows
 *		are gone; skipping the fetch is what made the ghosts visible.
 *
 *		It deletes rows, so nothing calls it implicitly: not vacuum, not compact.
 *		The maintenance daemon calls it only when pgcolumnar.autovacuum_expire is
 *		on, a switch that is off by default (#1290), so turning the daemon on
 *		does not by itself apply a retention.
 */
Datum
pgcolumnar_expire(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	Relation	rel;
	TupleDesc	tupdesc;
	char	   *ttlColumn;
	Interval   *ttlInterval;
	AttrNumber	attno = InvalidAttrNumber;
	Form_pg_attribute att;
	Datum		cutoff;
	TypeCacheEntry *tce;
	uint64		storageId;
	List	   *groups;
	bool		anyDeletes;
	Datum		missingVal;
	bool		missingNull;
	ListCell   *lc;
	List	   *freed = NIL;
	int64		retired = 0;
	bool		storagePinTried = false;
	bool		storagePinned = false;
	uint64	   *liveRecords = NULL;
	int			nLiveRecords = 0;
	int			i;

	PgColumnarWriteKeptMarks();

	PgColumnarRequireTableOwnerByOid(relid);

	/*
	 * Before the retention: a partitioned parent USING pgcolumnar may hold a
	 * retention as a default for its new partitions, and one that does not was
	 * told it has none, with a hint to declare one that set_options refuses.
	 */
	PgColumnarRefusePartitioned(relid);

	if (!PgColumnarReadTtl(relid, &ttlColumn, &ttlInterval))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("table \"%s\" has no declared retention",
						get_rel_name(relid)),
				 errhint("Declare one with pgcolumnar.set_options(..., ttl_column => ..., ttl_interval => ...).")));

	/* the lazy lock, as compact takes: readers and writers continue */
	rel = table_open(relid, ShareUpdateExclusiveLock);
	PgColumnarRequireTableOwnerAfterLock(rel, ShareUpdateExclusiveLock);

	/* dev/test: hold SUEL so the daemon's yield is observable in expire too (#1290) */
	pgcolumnar_maintenance_hold();

	if (!PgColumnarIsColumnarRelation(relid))
	{
		table_close(rel, ShareUpdateExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table",
						RelationGetRelationName(rel))));
	}

	/* it retires live groups, as the rewrites do (#2319) */
	refuse_table_in_use(rel, "expire rows of");

	tupdesc = RelationGetDescr(rel);
	for (i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute a = TupleDescAttr(tupdesc, i);

		if (!a->attisdropped && strcmp(NameStr(a->attname), ttlColumn) == 0)
		{
			attno = a->attnum;
			break;
		}
	}
	if (attno == InvalidAttrNumber)
	{
		table_close(rel, ShareUpdateExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_COLUMN),
				 errmsg("retention column \"%s\" does not exist in table \"%s\"",
						ttlColumn, get_rel_name(relid))));
	}

	att = TupleDescAttr(tupdesc, attno - 1);

	/*
	 * A virtual generated column ('v', PG18+) has no stored chunk and no zone
	 * map, so expire() could never retire a group on it (#2531). Checked before
	 * the type switch so a non-time virtual column reports 22023 (virtual)
	 * rather than 42804 (datatype mismatch). The literal is inert on PG < 18,
	 * where attgenerated is only '\0' or 's'. Stored generated columns are fine.
	 */
	if (att->attgenerated == 'v')
	{
		table_close(rel, ShareUpdateExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("retention column \"%s\" is a virtual generated column and cannot be used for expiration",
						ttlColumn),
				 errhint("Virtual generated columns are not stored and have no zone maps, so pgcolumnar.expire() cannot evaluate retention on them.")));
	}

	/*
	 * The cutoff is computed in the column's own type, so the comparison below
	 * is the type's own ordering rather than a coercion invented here.
	 */
	switch (att->atttypid)
	{
		case TIMESTAMPTZOID:
			cutoff = DirectFunctionCall2(timestamptz_mi_interval,
										 TimestampTzGetDatum(GetCurrentTimestamp()),
										 IntervalPGetDatum(ttlInterval));
			break;
		case TIMESTAMPOID:
			cutoff = DirectFunctionCall2(timestamp_mi_interval,
										 DirectFunctionCall1(timestamptz_timestamp,
															 TimestampTzGetDatum(GetCurrentTimestamp())),
										 IntervalPGetDatum(ttlInterval));
			break;
		case DATEOID:

			/*
			 * A date partition key is an ordinary shape for retention, and this
			 * file already handles DATEOID in its zone-map key and sortability
			 * paths; only the cutoff refused it (#1135).
			 *
			 * THE CUTOFF IS TRUNCATED, AND THE DIRECTION IS THE POINT. There is
			 * no date-minus-interval that yields a date: PostgreSQL's
			 * date_mi_interval returns a timestamp, so the instant has to be
			 * reduced to the day that contains it.
			 *
			 * AND IT IS LOAD-BEARING EVEN FOR A WHOLE-DAY INTERVAL, which is the
			 * part that looks wrong at a glance. The cutoff starts from
			 * GetCurrentTimestamp(), not from CURRENT_DATE, so it carries a time
			 * of day. Measured on 2026-09-22:
			 *
			 *     now() - interval '3 days'      2026-09-19 00:47:25
			 *     truncated                      2026-09-19
			 *     CURRENT_DATE - interval '3 days'   2026-09-19 00:00:00
			 *
			 * A row dated 2026-09-19 is midnight, so against the UNTRUNCATED
			 * cutoff it compares `<` and is expired; against the truncated one it
			 * is kept. The `CURRENT_DATE - interval` form would already be
			 * midnight and need no truncation, but that is not the value this
			 * computes.
			 *
			 * So truncation moves the cutoff EARLIER by the current time of day,
			 * which KEEPS a row up to a day older than the retention window
			 * rather than dropping one younger than it. That is the direction to
			 * err in for a function whose failure mode is deleting data. A row
			 * dated exactly on the cutoff is inside the window under the `<`
			 * comparison below, the same rule the two arms above use, and
			 * test/ttl_expire.sh pins it with an arm that reddens when the cutoff
			 * moves a day either way.
			 */
			cutoff = DirectFunctionCall1(timestamp_date,
										 DirectFunctionCall2(timestamp_mi_interval,
															 DirectFunctionCall1(timestamptz_timestamp,
																				 TimestampTzGetDatum(GetCurrentTimestamp())),
															 IntervalPGetDatum(ttlInterval)));
			break;
		default:
			table_close(rel, ShareUpdateExclusiveLock);
			ereport(ERROR,
					(errcode(ERRCODE_DATATYPE_MISMATCH),
					 errmsg("retention column \"%s\" must be date, timestamp or timestamptz",
							ttlColumn)));
			cutoff = (Datum) 0;	/* keep the compiler quiet */
			break;
	}

	tce = lookup_type_cache(att->atttypid, TYPECACHE_CMP_PROC_FINFO);
	if (!OidIsValid(tce->cmp_proc_finfo.fn_oid))
	{
		table_close(rel, ShareUpdateExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_FUNCTION),
				 errmsg("retention column \"%s\" has no ordering to compare against",
						ttlColumn)));
	}

	storageId = PgColumnarStorageId(rel);

	/*
	 * THE NO-OP PASS ENDS HERE (#1310). Most of the daemon's passes retire
	 * nothing, and the loop below proves that with one zone-map probe per group.
	 * The column's extent (#1304 option 5) bounds every value a group visible to
	 * this snapshot can hold, this transaction's own flushed groups included, so
	 * when its minimum is not below the cutoff no group's maximum is either, and
	 * nothing can qualify. A column with no value at all has nothing to retire
	 * either: its groups have no minimum and maximum, which the loop keeps.
	 *
	 * An extent can be wider than the data, never narrower, and a wider one only
	 * means no early exit. With no complete extent the loop decides as before.
	 */
	{
		/* read only when the column has a value; initialised for gcc's LTO pass */
		Datum		emin = (Datum) 0,
					emax = (Datum) 0;
		bool		hasValues = false;

		if (PgColumnarExtentBound(rel, attno - 1, GetActiveSnapshot(),
								  &emin, &emax, &hasValues) &&
			(!hasValues ||
			 DatumGetInt32(FunctionCall2Coll(&tce->cmp_proc_finfo, att->attcollation,
											 emin, cutoff)) >= 0))
		{
			table_close(rel, NoLock);
			PG_RETURN_INT64(0);
		}
	}

	groups = PgColumnarReadRowGroupList(storageId, GetActiveSnapshot());

	/*
	 * One probe for the whole storage, not one per group. With no delete vector
	 * anywhere, a zone map's write-time nullCount is still exact, so expire
	 * keeps its metadata-only path and reads nothing at all -- which is what it
	 * promises. Only a table that has deletes can have a stale nullCount, and
	 * only groups in such a table are looked at.
	 *
	 * This is COARSE on purpose, and what it costs is recorded here so that
	 * changing it later is a decision rather than a rediscovery. A per-group
	 * deleted count would skip the read for a null-bearing group carrying no
	 * deletes; this probe makes one delete anywhere in the storage send every
	 * such group down the read path.
	 *
	 * Measured on PG 17.10 at 10000 rows a group, six repetitions, arm order
	 * alternated, every point asserting both arms retired all N groups so they
	 * differ only in the path:
	 *
	 *      5 groups   read 3-7 ms     metadata 1-2 ms
	 *     40 groups   read 21-37 ms   metadata 2-5 ms
	 *
	 * THOSE ARE TOTALS, AND THEY ARE NOT A RATE. Do not divide by the group
	 * count and multiply back up. Two independent sweeps on this same box, at
	 * this same geometry, agree on the totals and disagree on the decomposition:
	 * fitting a + b*groups gives roughly 0.7 ms fixed with 0.59 ms per group
	 * from one, and 2.6 ms fixed with 0.27 ms per group from the other. Neither
	 * dataset determines which, because the repetition spread (21 to 37 ms at 40
	 * groups) is comparable to the difference being fitted. A reader who took
	 * 0.5 ms per group and multiplied by a table of several thousand groups
	 * would get seconds, and nothing here supports that.
	 *
	 * What IS supported: at these sizes the whole thing is milliseconds, and the
	 * read arm is under 40 ms for a 400,000-row table. Nothing has been measured
	 * at the shipped stripe_row_limit of 150000, where a group holds fifteen
	 * times these rows.
	 *
	 * AND THE INSTRUMENT IS WALL CLOCK ON A SHARED, CONTENDED HOST, which is the
	 * likeliest reason the two sweeps decomposed differently at all: the same 40
	 * groups timed 21-37 ms in one and 12-21 ms in the other, taken while a
	 * second tenant was building and running suites on the same eight cores.
	 * That difference is larger than the effect either fit was resolving. These
	 * numbers bound the MAGNITUDE and cannot support a shape. If the shape ever
	 * matters, measure instructions retired by the backend (perf stat -p on the
	 * backend pid) rather than elapsed time: contention moves the clock and does
	 * not move the instruction count.
	 *
	 * It is kept because of what kind of path this is. relation_estimate_size
	 * runs on every plan of every query, and a per-group fold there was worth
	 * removing. expire is a maintenance function called by name, where a few
	 * milliseconds is a different class of problem -- and the per-group count is
	 * only exposed in a header by a separate PR, so using it would couple this
	 * fix to that one landing first.
	 */
	anyDeletes = PgColumnarStorageHasDeleteVector(storageId, GetActiveSnapshot());

	/*
	 * What the reader supplies for a group older than the column (#2538). A later
	 * SET DEFAULT or DROP DEFAULT does not change it. NULL when the column was
	 * added with no default.
	 */
	missingVal = getmissingattr(tupdesc, attno, &missingNull);

	foreach(lc, groups)
	{
		NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);
		NativeZoneMapMetadata *z;
		char	   *cur;
		Datum		maxv;
		int32		c;

		z = PgColumnarReadZoneMapForColumn(storageId, rg->groupNumber,
										   attno - 1, GetActiveSnapshot(), NULL);

		/*
		 * A zone map without min/max means nothing is known about what this group
		 * holds. Keeping it is the only safe reading: dropping on an absent bound
		 * would drop groups whose contents were never examined. A group with no
		 * zone map is kept too, unless it is older than the column and the
		 * missing value is not NULL (#2538). A NULL has an unknown retention.
		 */
		if (z == NULL ? missingNull : !z->hasMinMax)
			continue;

		/*
		 * Keep any group that holds a LIVE NULL in the retention column. The
		 * maximum cannot speak for those rows, and treating "every timestamp we
		 * can see is expired" as "the group is expired" drops them.
		 *
		 * z->nullCount is recorded at WRITE time and never revised, so it still
		 * counts rows a later DELETE marked. Reading it as the live count keeps
		 * a group whose every live row is past retention and whose NULL rows
		 * have all been deleted -- and keeps it FOREVER, because nothing
		 * rewrites a zone map on delete. That trades data loss for permanent
		 * over-retention, which is quieter and not better.
		 *
		 * With no deletes the two counts agree, so the metadata answer stands
		 * and expire still reads nothing. Only a group with recorded NULLs AND
		 * deletes is ambiguous, and only that group is looked at.
		 */
		if (z != NULL && z->nullCount > 0)
		{
			if (!anyDeletes || group_has_live_null(rel, rg, attno))
				continue;
		}

		if (z == NULL)
			maxv = missingVal;
		else
		{
			cur = (char *) z->maximum;
			maxv = PgColumnarDecodeValue(att, &cur, z->maximum + z->maximumLen,
										 CurrentMemoryContext);
		}

		c = DatumGetInt32(FunctionCall2Coll(&tce->cmp_proc_finfo,
										   att->attcollation, maxv, cutoff));

		/*
		 * The missing value describes the group only when the group stores no
		 * chunk for the column. A chunk with no zone map holds values that were
		 * never examined. Asked last, so a group that stays costs no chunk scan.
		 */
		if (c < 0 && z == NULL &&
			group_stores_column(storageId, rg->groupNumber, attno - 1))
			continue;

		if (c < 0)
		{
			/*
			 * The deleted count is read before the group's delete vector goes
			 * with it: the same stored count a rollup's refresh compares (#1328).
			 */
			uint64		deleted = 0;
			ListCell   *dc;

			/*
			 * #2095 step 5 / #2474 review: a group a row lock pins, or that
			 * holds a row with a live carried record (whose holder pins only
			 * the older version's group), keeps its rows past retention this
			 * cycle. The pins are tried, never waited for, and held to commit;
			 * expire takes no group lock to wait under. A busy storage pin
			 * means an escalated row lock, so nothing is retired.
			 */
			if (!storagePinTried)
			{
				storagePinTried = true;
				storagePinned = PgColumnarRewriteTryStoragePin(storageId);
				if (storagePinned)
				{
					Snapshot	snap = RegisterSnapshot(GetLatestSnapshot());

					nLiveRecords = PgColumnarRowLockRecordLiveRows(storageId, snap,
																   &liveRecords);
					UnregisterSnapshot(snap);
				}
			}
			if (!storagePinned || !PgColumnarRewriteTryGroupPin(storageId, rg->groupNumber))
				continue;
			if (nLiveRecords > 0)
			{
				bool		hasLiveRecord = false;
				int			j;

				for (j = 0; j < nLiveRecords; j++)
				{
					if (liveRecords[j] >= rg->firstRowNumber &&
						liveRecords[j] < rg->firstRowNumber + rg->rowCount)
					{
						hasLiveRecord = true;
						break;
					}
				}
				if (hasLiveRecord)
				{
					PgColumnarRewriteUnpinGroup(storageId, rg->groupNumber);
					continue;
				}
			}

			foreach(dc, PgColumnarReadDeleteVectorList(storageId, rg->groupNumber,
													  GetActiveSnapshot()))
				deleted += (uint64) ((DeleteVectorMetadata *) lfirst(dc))->deletedCount;

			PgColumnarVMClearForRowRange(rel, rg->firstRowNumber, rg->rowCount);
			PgColumnarRetireGroup(storageId, rg->groupNumber, &freed);
			PgColumnarRecordRetention(storageId, rg->groupNumber, deleted);
			retired++;
		}
	}

	/*
	 * Every row of the retired groups is gone, and no mark says so. A
	 * serializable index-only scan that fetched no row locked only the pages of
	 * its rows, and would be missed (#2733). So check as TRUNCATE does, for a lock
	 * of any kind on the table. After the write: a scan that locks later finds
	 * the visibility map bits clear, fetches, and sees that the group is gone.
	 */
	if (retired > 0)
		CheckTableForSerializableConflictIn(rel);

	PgColumnarRecordFreedRanges(storageId, freed);

	if (liveRecords != NULL)
		pfree(liveRecords);

	/* keep the lock until end of transaction, as compact does */
	table_close(rel, NoLock);

	PG_RETURN_INT64(retired);
}

/*
 * group_stores_column
 *		Does this group hold a chunk for the column? It does not when the group
 *		was written before ALTER TABLE ... ADD COLUMN added it.
 */
static bool
group_stores_column(uint64 storageId, uint64 groupNumber, int columnIndex)
{
	List	   *chunks = PgColumnarReadColumnChunkList(storageId, groupNumber,
													   GetActiveSnapshot());
	ListCell   *lc;

	foreach(lc, chunks)
	{
		if (((NativeColumnChunkMetadata *) lfirst(lc))->columnIndex == columnIndex)
			return true;
	}
	return false;
}

/*
 * group_has_live_null
 *		Does any LIVE row of this group hold a NULL in the retention column?
 *
 * The zone map's nullCount is recorded at WRITE time and is never revised, so it
 * still counts rows that a later DELETE marked. It answers "were any NULLs ever
 * written here", which is not the question expire has to ask.
 *
 * Nothing in the metadata says WHICH rows were null, so when the group has both
 * recorded NULLs and deletes the only way to tell is to look. This reads one
 * column of one group through the ordinary reader, which merges the delete
 * vector, so every row it yields is live.
 */
static bool
group_has_live_null(Relation rel, NativeRowGroupMetadata *rg, AttrNumber attno)
{
	TupleDesc	tupdesc = RelationGetDescr(rel);
	Datum	   *values = palloc(sizeof(Datum) * tupdesc->natts);
	bool	   *isnull = palloc(sizeof(bool) * tupdesc->natts);
	PgColumnarReadState *rs;
	uint64		rowNumber;
	bool		found = false;

	rs = PgColumnarBeginRead(rel, GetActiveSnapshot(), NULL, NULL, 0, NULL);
	PgColumnarReadRestrictToGroups(rs, &rg->groupNumber, 1);
	while (PgColumnarReadNextRow(rs, values, isnull, &rowNumber))
	{
		CHECK_FOR_INTERRUPTS();
		if (isnull[attno - 1])
		{
			found = true;
			break;
		}
	}
	PgColumnarEndRead(rs);

	pfree(values);
	pfree(isnull);
	return found;
}

Datum
pgcolumnar_compact(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	Relation	rel;
	int64		retired;

	PgColumnarWriteKeptMarks();

	if (PG_ARGISNULL(0))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("table name cannot be null")));

	PgColumnarRequireTableOwnerByOid(relid);

	/* the lazy lock: concurrent reads and writes are allowed during compaction */
	rel = table_open(relid, ShareUpdateExclusiveLock);
	PgColumnarRequireTableOwnerAfterLock(rel, ShareUpdateExclusiveLock);

	PgColumnarRefusePartitioned(relid);
	if (!PgColumnarIsColumnarRelation(relid))
	{
		table_close(rel, ShareUpdateExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table",
						RelationGetRelationName(rel))));
	}

	/* self-heal a truncate crash-residual so the no-overlap assert holds eagerly,
	 * even though compact does not reuse (see PgColumnarReconcileFreeList) */
	PgColumnarReconcileFreeList(rel);

	retired = PgColumnarRetireFullyDeletedGroups(rel);

	COLUMNAR_ASSERT_NO_OVERLAP(PgColumnarStorageId(rel));

	/* keep the lock until end of transaction */
	table_close(rel, NoLock);

	PG_RETURN_INT64(retired);
}

/*
 * pgcolumnar_end_truncation_storages
 *		Collect the distinct storage ids that share this relation's file: the base
 *		storage plus every projection's own storage. Returns a list of palloc'd
 *		uint64. All must be considered when computing the safe truncation point,
 *		because they all place data in the one shared file.
 */
static List *
pgcolumnar_end_truncation_storages(uint64 base)
{
	List	   *projs = PgColumnarListProjections(base);
	List	   *result = NIL;
	ListCell   *lc;
	uint64	   *b = palloc(sizeof(uint64));

	*b = base;
	result = lappend(result, b);

	foreach(lc, projs)
	{
		PgColumnarProjection *pr = (PgColumnarProjection *) lfirst(lc);
		ListCell   *rc;
		bool		dup = false;

		foreach(rc, result)
			if (*(uint64 *) lfirst(rc) == pr->projStorageId)
			{
				dup = true;
				break;
			}
		if (!dup)
		{
			uint64	   *s = palloc(sizeof(uint64));

			*s = pr->projStorageId;
			result = lappend(result, s);
		}
	}
	return result;
}

/*
 * pgcolumnar_do_end_truncation
 *		Compute the safe truncation point and, if the trailing region is entirely
 *		reclaimable, physically shrink the main fork. The caller holds
 *		AccessExclusiveLock, so no reader or writer is concurrent. Returns the
 *		number of blocks returned to the OS (0 if nothing was truncated).
 *
 *		Safe point = the end of the highest-offset LIVE row group across every
 *		storage id in the file (footprints are page-aligned). The trailing region
 *		[liveEnd, EOF) is truncated only when every free_space range there was
 *		freed before the oldest-xmin horizon: a more recent retirement could still
 *		be read by a snapshot older than it, and that read would fault past the
 *		shrunken EOF.
 *
 *		Ordering for crash safety: the physical smgrtruncate is done BEFORE the
 *		metapage highwater is lowered. The highwater lowering is a full-page-image
 *		WAL that persists even on abort, whereas the free_space deletes are
 *		transactional; performing the shrink first means a crash in the large
 *		window (after the truncate, before the highwater is lowered) leaves
 *		"highwater still high + free_space restored + file short", which the
 *		gap-tolerant write path self-heals. The function also runs outside a
 *		transaction block (see pgcolumnar_truncate), so a user ROLLBACK cannot land
 *		in the residual window between lowering the highwater and commit; and it
 *		first purges any free_space row at or above the current highwater, which
 *		under the exclusive lock is stale by definition and would otherwise be the
 *		artifact of a prior crash in that residual window. Readers only ever touch
 *		live groups, none of which are in the truncated region.
 */
static int64
pgcolumnar_do_end_truncation(Relation rel)
{
	uint64		base = PgColumnarStorageId(rel);
	List	   *storages = pgcolumnar_end_truncation_storages(base);
	ListCell   *lc;
	uint64		liveEnd = COLUMNAR_FIRST_LOGICAL_OFFSET;
	PgColumnarMetapage meta;
	uint64		highwater;
	Snapshot	snap;
	BlockNumber oldnblocks;
	BlockNumber truncBlock;
	FullTransactionId newestFreedXid = InvalidFullTransactionId;

	PgColumnarReadMetapage(rel, &meta);
	highwater = meta.reservedOffset;

	/*
	 * Self-heal a prior crash. Two residual shapes are possible and both are
	 * cleaned before we proceed: a free_space row at or above the highwater (freed
	 * ranges are always below it, so any such row is the artifact of a crash
	 * between lowering the highwater and commit), and a row below the highwater
	 * that overlaps a live group (a range this truncation would have removed, left
	 * by such a crash and then covered by a later insert). The latter also keeps
	 * the end-of-run no-overlap assert valid.
	 */
	foreach(lc, storages)
		PgColumnarDeleteFreeSpaceAtOrAbove(*(uint64 *) lfirst(lc), highwater);
	PgColumnarReconcileFreeList(rel);

	/* highest live-data end across all storages, in the latest committed state */
	snap = RegisterSnapshot(GetLatestSnapshot());
	foreach(lc, storages)
	{
		uint64		sid = *(uint64 *) lfirst(lc);
		List	   *rgs = PgColumnarReadRowGroupList(sid, snap);
		ListCell   *g;

		foreach(g, rgs)
		{
			NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(g);
			uint64		end = rg->fileOffset + COLUMNAR_PAGE_ROUND_UP(rg->byteLength);

			if (end > liveEnd)
				liveEnd = end;
		}
	}
	UnregisterSnapshot(snap);

	Assert(liveEnd % COLUMNAR_BYTES_PER_PAGE == 0);
	truncBlock = (BlockNumber) (liveEnd / COLUMNAR_BYTES_PER_PAGE);

	oldnblocks = smgrnblocks(RelationGetSmgr(rel), MAIN_FORKNUM);
	if (truncBlock >= oldnblocks)
		return 0;				/* no trailing blocks to reclaim */

	/*
	 * The trailing region must be entirely behind the horizon. The call before
	 * the checks is not for its value: it brings this backend's horizon up to
	 * date, which their GlobalVisCheckRemovableFullXid relies on, as btree's
	 * recycling does (nbtpage.c, _bt_pendingfsm_finalize).
	 */
	(void) PgColumnarOldestXmin(rel);
	foreach(lc, storages)
		if (!PgColumnarTrailingFreeSpaceSafe(rel, *(uint64 *) lfirst(lc), liveEnd,
										   &newestFreedXid))
			return 0;			/* a recent retirement is in the tail; retry later */

	/*
	 * That horizon is the primary's only. The next append writes new groups at
	 * the offsets dropped here, so a standby snapshot that still sees a retired
	 * group in the tail must be cancelled first, as on reuse (#2440). The
	 * truncate's AccessExclusiveLock reaches only standby sessions that already
	 * hold a lock on the table.
	 */
	PgColumnarLogReuseConflict(rel, newestFreedXid, truncBlock);

	/* drop the trailing free ranges, shrink the file, THEN lower the highwater */
	foreach(lc, storages)
		PgColumnarDeleteFreeSpaceAtOrAbove(*(uint64 *) lfirst(lc), liveEnd);
	CommandCounterIncrement();
	PgColumnarTruncateMainFork(rel, truncBlock);
	PgColumnarSetReservedOffset(rel, liveEnd);

	/* stale offset-keyed cache entries for this relation must go */
	CacheInvalidateRelcacheByRelid(RelationGetRelid(rel));
	COLUMNAR_ASSERT_NO_OVERLAP(base);

	return (int64) (oldnblocks - truncBlock);
}

/*
 * pgcolumnar_truncate
 *		SQL: pgcolumnar.truncate(regclass) -> bigint (blocks returned to the OS).
 *		Physically shrinks a columnar table's file by dropping trailing blocks that
 *		reclaim has freed. Opt-in (gated by pgcolumnar.enable_end_truncation) and
 *		best-effort: it takes AccessExclusiveLock CONDITIONALLY for the brief
 *		physical step (as PostgreSQL's own lazy-VACUUM truncation does) and returns
 *		0 without waiting if the table is busy, so it never blocks concurrent load.
 */
Datum
pgcolumnar_truncate(PG_FUNCTION_ARGS)
{
	Oid			relid;
	Relation	rel;
	int64		result = 0;

	PgColumnarWriteKeptMarks();

	if (PG_ARGISNULL(0))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("table name cannot be null")));
	relid = PG_GETARG_OID(0);

	/*
	 * Must not run inside a transaction block. The physical smgrtruncate is not
	 * rolled back on abort, but the metapage highwater lowering (a full-page-image
	 * WAL, which persists across abort) and the free_space deletes (transactional,
	 * which do roll back) are not the same persistence class. A user ROLLBACK
	 * around truncate would therefore leave them inconsistent with the shortened
	 * file -- a lowered highwater with the trailing free ranges restored -- which a
	 * later insert plus compaction could overwrite. Forbidding a transaction block
	 * (as VACUUM does) removes that hazard and keeps the AccessExclusiveLock brief.
	 */
	if (IsTransactionBlock())
		ereport(ERROR,
				(errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
				 errmsg("pgcolumnar.truncate() cannot run inside a transaction block")));

	/*
	 * Owner-only, checked by OID before table_open, as the other maintenance
	 * verbs do (#749, #1384). Checked after the open, a non-owner queued behind
	 * the owner's lock, and every later request queued behind it; and the type
	 * check below told it what kind of relation it had named.
	 */
	PgColumnarRequireTableOwnerByOid(relid);

	/* serialize with other lazy maintenance (compact/recluster also take SUEL) */
	rel = table_open(relid, ShareUpdateExclusiveLock);
	PgColumnarRequireTableOwnerAfterLock(rel, ShareUpdateExclusiveLock);
	PgColumnarRefusePartitioned(relid);
	if (!PgColumnarIsColumnarRelation(relid))
	{
		table_close(rel, ShareUpdateExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table",
						RelationGetRelationName(rel))));
	}

	if (pgcolumnar_enable_end_truncation &&
		ConditionalLockRelation(rel, AccessExclusiveLock))
		result = pgcolumnar_do_end_truncation(rel);

	/* keep the locks until end of transaction */
	table_close(rel, NoLock);
	PG_RETURN_INT64(result);
}

/*
 * pgcolumnar_debug_advance_reserved_offset
 *		SQL test hook: advance a columnar table's write highwater by N pages
 *		without writing data, leaving a gap between the physical EOF and the
 *		highwater so the next write exercises the gap-tolerant path. Not bound in
 *		the shipped catalog; the gap test creates the SQL binding itself.
 */
Datum
pgcolumnar_debug_advance_reserved_offset(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	int32		npages = PG_GETARG_INT32(1);
	Relation	rel;

	/*
	 * Owner-only, checked before table_open like the other maintenance verbs
	 * (#568, #707). This function ships unbound, but a binding is one CREATE
	 * FUNCTION away (the test suites do exactly that), and a storage-metadata
	 * mutator with no gate is a footgun waiting for that binding.
	 */
	PgColumnarRequireTableOwnerByOid(relid);

	if (npages < 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("npages must be non-negative")));

	rel = table_open(relid, RowExclusiveLock);
	PgColumnarRequireTableOwnerAfterLock(rel, RowExclusiveLock);
	if (!PgColumnarIsColumnarRelation(relid))
	{
		table_close(rel, RowExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table",
						RelationGetRelationName(rel))));
	}

	PgColumnarAdvanceReservedOffset(rel, (uint64) npages * COLUMNAR_BYTES_PER_PAGE);

	table_close(rel, NoLock);
	PG_RETURN_VOID();
}

/*
 * pgcolumnar_debug_set_metapage_version
 *		Test hook: overwrite a columnar table's stored metapage format version so
 *		a subsequent read exercises the unsupported-version rejection in
 *		PgColumnarReadMetapage. Not bound in the shipped catalog; the format suite
 *		creates the binding when it needs it (like the advance helper above).
 */
Datum
pgcolumnar_debug_set_metapage_version(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	int32		major = PG_GETARG_INT32(1);
	int32		minor = PG_GETARG_INT32(2);
	Relation	rel;

	/* owner-only before the open, same as advance_reserved_offset (#707) */
	PgColumnarRequireTableOwnerByOid(relid);

	rel = table_open(relid, RowExclusiveLock);
	PgColumnarRequireTableOwnerAfterLock(rel, RowExclusiveLock);
	if (!PgColumnarIsColumnarRelation(relid))
	{
		table_close(rel, RowExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table",
						RelationGetRelationName(rel))));
	}

	PgColumnarDebugSetMetapageVersion(rel, (uint32) major, (uint32) minor);

	table_close(rel, NoLock);
	PG_RETURN_VOID();
}
