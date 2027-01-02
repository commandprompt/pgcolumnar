/*-------------------------------------------------------------------------
 *
 * pgcolumnar_metadata.c
 *		Access to the "columnar" metadata catalog tables and the storage-id
 *		sequence (spec 7). Most metadata are ordinary heap tables keyed by
 *		storage id (the options and projection_declaration tables are keyed by
 *		relation OID instead); we read and write them with direct catalog access
 *		so we do not depend on SPI reentrancy.
 *
 *-------------------------------------------------------------------------
 */
#include "columnar.h"
#include "columnar_write_state.h"

#include "columnar_cid_registry.h"
#include "columnar_metadata.h"
#include "fmgr.h"
#include "columnar_compat.h"
#include "columnar_reader.h"
#include "columnar_row_mark.h"	/* the kinds a delete records (#2095) */
#include "access/genam.h"
#include "access/htup_details.h"
#include "access/subtrans.h"
#include "access/table.h"
#include "access/heapam.h"
#include "access/detoast.h"
#include "access/heaptoast.h"
#include "access/toast_internals.h"
#include "executor/tuptable.h"
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/indexing.h"
#include "catalog/namespace.h"
#include "catalog/partition.h"
#include "catalog/pg_class.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "commands/sequence.h"
#include "miscadmin.h"
#include "storage/bufmgr.h"
#include "storage/lmgr.h"
#include "storage/lock.h"
#include "storage/procarray.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/fmgroids.h"
#include "utils/inval.h"
#include "utils/memutils.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"
#include "utils/xid8.h"
#include "access/transam.h"
#include "storage/latch.h"
#include "storage/predicate.h"
#include "storage/proc.h"

/* ----------
 * Catalog scans at SERIALIZABLE (#2724)
 *
 * The catalog is shared by every columnar table, and its indexes are small. An
 * MVCC scan leaves a predicate lock on each index page it reads, and there a
 * write to any columnar table inserts. So transactions that shared no table
 * failed with 40001.
 *
 * What protects a read of a columnar table is the lock on the table itself, which
 * every read takes and every write checks (#2498, #2733). The catalog has to
 * give the other half alone: a writer whose rows or marks the read does not see
 * must be reported. So a SERIALIZABLE scan of the catalog runs under SnapshotAny,
 * which leaves no locks, tests each version against the caller's snapshot, and
 * reports to SSI as heap does. At any other level it is systable_getnext.
 *
 * It reports the writer of every version that is not visible, where an MVCC scan
 * stops at the visible one and reports the next writer alone. That matters for a
 * delete_vector row, which holds the marks of many rows (#2733): its versions
 * come from transactions that touched different rows.
 * ----------
 */
static SysScanDesc
catalog_beginscan(Relation rel, Oid indexId, bool indexOK, Snapshot snapshot,
				  int nkeys, ScanKey key)
{
	SysScanDesc scan;
	SnapshotData own;

	if (!IsolationIsSerializable() ||
		(snapshot != NULL && snapshot->snapshot_type != SNAPSHOT_MVCC))
		return systable_beginscan(rel, indexId, indexOK, snapshot, nkeys, key);

	if (snapshot == NULL)
		snapshot = GetCatalogSnapshot(RelationGetRelid(rel));

	/*
	 * Register a copy of our own, always. The caller's snapshot is often the one
	 * that PgColumnarCatalogSnapshot made, with `copied` set, in the memory of the
	 * query. RegisterSnapshot would link that very struct into its list. When a
	 * query fails, its memory goes before its snapshots are unregistered, so the
	 * list would lead through freed memory. The copy made here lives as long as
	 * the transaction.
	 */
	own = *snapshot;
	own.copied = false;
	snapshot = RegisterSnapshot(&own);
	scan = systable_beginscan(rel, indexId, indexOK, SnapshotAny, nkeys, key);
	Assert(scan->snapshot == NULL);
	scan->snapshot = snapshot;	/* systable_endscan unregisters it */
	return scan;
}

static bool
catalog_scan_is_serializable(SysScanDesc scan)
{
	return scan->snapshot != NULL &&
		(scan->iscan != NULL ? scan->iscan->xs_snapshot : scan->scan->rs_snapshot) == SnapshotAny;
}

/*
 * A version that the caller's snapshot sees was deleted or replaced by a
 * transaction that it does not see. Who reads row_group clears and asks it.
 */
static bool catalogReplacedSeen = false;

/* report_all_writers is at work: report who deleted an unseen version too */
static bool catalogReportAll = false;

/* a read that the query's answer does not depend on: report nothing (#2724) */
static bool catalogQuiet = false;
static void report_all_writers(uint64 storageId, Snapshot snapshot);
static void report_all_writers_now(uint64 storageId, Snapshot snapshot);
static bool lock_whole_table(uint64 storageId, Snapshot snapshot);

/*
 * PgColumnarCatalogQuiet
 *		Turn the reports of catalog reads to SSI off or on again. Returns what it was.
 */
bool
PgColumnarCatalogQuiet(bool quiet)
{
	bool		before = catalogQuiet;

	catalogQuiet = quiet;
	return before;
}
static List *read_row_groups(uint64 storageId, const uint64 *groupNumber, Snapshot snapshot);

/* does the caller's snapshot see the version in the slot? Reports to SSI. */
static bool
catalog_version_visible(SysScanDesc scan, HeapTuple tuple)
{
	Buffer		buffer = ((BufferHeapTupleTableSlot *) scan->slot)->buffer;
	bool		visible;

	LockBuffer(buffer, BUFFER_LOCK_SHARE);
	visible = HeapTupleSatisfiesVisibility(tuple, scan->snapshot, buffer);
	if (catalogQuiet)
	{
		LockBuffer(buffer, BUFFER_LOCK_UNLOCK);
		return visible;
	}
	HeapCheckForSerializableConflictOut(visible, scan->heap_rel, tuple, buffer,
										scan->snapshot);
	if (!(tuple->t_data->t_infomask & HEAP_XMAX_INVALID) &&
		!HEAP_XMAX_IS_LOCKED_ONLY(tuple->t_data->t_infomask))
	{
		TransactionId xid = HeapTupleHeaderGetUpdateXid(tuple->t_data);

		if (visible)
			catalogReplacedSeen = true;
		else if (catalogReportAll && TransactionIdIsNormal(xid) &&
				 !TransactionIdPrecedes(xid, TransactionXmin) &&
				 !TransactionIdIsCurrentTransactionId(xid))
		{
			/* as HeapCheckForSerializableConflictOut does it */
			xid = SubTransGetTopmostTransaction(xid);
			if (!TransactionIdPrecedes(xid, TransactionXmin))
				CheckForSerializableConflictOut(scan->heap_rel, xid, scan->snapshot);
		}
	}
	LockBuffer(buffer, BUFFER_LOCK_UNLOCK);
	return visible;
}

static HeapTuple
catalog_getnext(SysScanDesc scan)
{
	IndexScanDesc iscan = scan->iscan;
	HeapTuple	tuple;
	bool		returned;
	bool		shouldFree;

	if (!catalog_scan_is_serializable(scan))
		return systable_getnext(scan);

	if (iscan == NULL)
	{
		while (HeapTupleIsValid(tuple = systable_getnext(scan)))
			if (catalog_version_visible(scan, tuple))
				return tuple;
		return NULL;
	}

	/*
	 * One visible version for an index entry, as an MVCC scan gives. A HOT chain
	 * is open here only after its visible version was returned: the rest of it is
	 * reported, and not returned.
	 */
	returned = iscan->xs_heap_continue;
	for (;;)
	{
		if (!iscan->xs_heap_continue)
		{
			if (index_getnext_tid(iscan, ForwardScanDirection) == NULL)
				return NULL;
			returned = false;
		}
		if (!index_fetch_heap(iscan, scan->slot))
			continue;
		tuple = ExecFetchSlotHeapTuple(scan->slot, false, &shouldFree);
		if (catalog_version_visible(scan, tuple) && !returned)
			return tuple;
	}
}

/* attribute numbers for columnar.options (spec 7.4) */
#define Anum_options_regclass 1
#define Anum_options_chunk_group_row_limit 2
#define Anum_options_stripe_row_limit 3
#define Anum_options_compression_level 4
#define Anum_options_compression 5
#define Anum_options_encode_effort 6
#define Anum_options_sort_by 7
#define Anum_options_ttl_column 8
#define Anum_options_ttl_interval 9
/*
 * #1309. A NULLABLE column added by the alpha6 upgrade, so an options catalog
 * that has not been upgraded has nine attributes; every read is guarded by
 * tupdesc->natts, as zone_map.max_upper's is.
 */
#define Anum_options_sketch_columns 10
/* Nine, not seven: ttl_column and ttl_interval (#403 item 5a) widened the table
 * and this constant was left behind. It sizes the values/nulls/replace arrays
 * handed to heap_modify_tuple, which iterates tupdesc->natts, so a short value
 * here reads past three stack arrays at once. test/catalog_natts.sh pins every
 * Natts_* against the width the server reports. */
#define Natts_options 10

/* attribute numbers for columnar.projection (gap 26, format 2.2) */
#define Anum_projection_declaration_rel 1
#define Anum_projection_declaration_name 2
#define Anum_projection_declaration_columns 3
#define Anum_projection_declaration_sort_key 4
#define Natts_projection_declaration 4

#define Anum_projection_storage_id 1
#define Anum_projection_projection_id 2
#define Anum_projection_name 3
#define Anum_projection_proj_storage_id 4
#define Anum_projection_sort_key 5
#define Anum_projection_columns 6
#define Natts_projection 6

/* attribute numbers for the native format catalog (PGCN v1, native spec 11) */
#define Anum_native_storage_storage_id 1
#define Anum_native_storage_relation_oid 2
#define Anum_native_storage_format_version 3
#define Anum_native_storage_vector_length 4
#define Anum_native_storage_row_group_limit 5
#define Anum_native_storage_sorted_through 6
#define Anum_native_storage_sorted_from 7
#define Anum_native_storage_sorted_by 8
#define Anum_native_storage_sorted_kind 9
#define Natts_native_storage 9

#define Anum_row_group_storage_id 1
#define Anum_row_group_group_number 2
#define Anum_row_group_file_offset 3
#define Anum_row_group_row_count 4
#define Anum_row_group_byte_length 5
#define Anum_row_group_first_row_number 6
#define Anum_row_group_sort_key 7
#define Anum_row_group_source_xmin 8
#define Natts_row_group 8

#define Anum_column_chunk_storage_id 1
#define Anum_column_chunk_group_number 2
#define Anum_column_chunk_column_index 3
#define Anum_column_chunk_value_count 4
#define Anum_column_chunk_encoding_descriptor 5
#define Anum_column_chunk_block_codec 6
#define Anum_column_chunk_page_offset 7
#define Anum_column_chunk_page_length 8
#define Natts_column_chunk 8

#define Anum_zone_map_storage_id 1
#define Anum_zone_map_group_number 2
#define Anum_zone_map_column_index 3
#define Anum_zone_map_vector_index 4
#define Anum_zone_map_minimum 5
#define Anum_zone_map_maximum 6
#define Anum_zone_map_sum 7
#define Anum_zone_map_value_count 8
#define Anum_zone_map_null_count 9
/*
 * #1144. A NULLABLE column added by the alpha6 upgrade, so a catalog that has
 * not been upgraded has NINE attributes and this attnum does not exist in it.
 * Every read of it is guarded by tupdesc->natts, because heap_getattr past natts
 * CRASHES rather than returning NULL -- this repository has paid for that once.
 */
#define Anum_zone_map_max_upper 10
#define Natts_zone_map 10

#define Anum_bloom_storage_id 1
#define Anum_bloom_group_number 2
#define Anum_bloom_column_index 3
#define Anum_bloom_filter 4
#define Natts_bloom 4

/* pgcolumnar.sketch (#1309): one HyperLogLog register array per row group and column */
#define Anum_sketch_storage_id 1
#define Anum_sketch_group_number 2
#define Anum_sketch_column_index 3
#define Anum_sketch_registers 4
#define Natts_sketch 4

/* pgcolumnar.load_fingerprint (#403 item 7) */
#define Anum_load_fingerprint_relation_oid 1
#define Anum_load_fingerprint_fingerprint 2
#define Anum_load_fingerprint_rows 3
#define Anum_load_fingerprint_loaded_at 4
#define Natts_load_fingerprint 4

/* attribute numbers for columnar.free_space (Phase F physical reclaim) */
#define Anum_free_space_storage_id 1
#define Anum_free_space_file_offset 2
#define Anum_free_space_byte_length 3
#define Anum_free_space_freed_xid 4
#define Natts_free_space 4

/* attribute numbers for pgcolumnar.column_extent (#1304 option 5) */
#define Anum_column_extent_storage_id 1
#define Anum_column_extent_column_index 2
#define Anum_column_extent_complete 3
#define Anum_column_extent_minimum 4
#define Anum_column_extent_maximum 5
#define Natts_column_extent 5

/* attribute numbers for pgcolumnar.retired_group (#1294) */
#define Anum_retired_group_storage_id 1
#define Anum_retired_group_group_number 2
#define Anum_retired_group_retired_at 3
#define Anum_retired_group_deleted_count 4
#define Natts_retired_group 4

/* attribute numbers for columnar.delete_vector (spec 7.5) */
#define Anum_delete_vector_storage_id 1
#define Anum_delete_vector_group_number 2
/* pgcolumnar.row_forward (#2095, step 4c): see PgColumnarRowForwardInsert */
#define Natts_row_forward 6
#define Anum_row_forward_storage_id 1
#define Anum_row_forward_group_number 2
#define Anum_row_forward_first_row 3	/* #2425 M2: found by row, not group */
#define Anum_row_forward_offsets 4
#define Anum_row_forward_rows 5
#define Anum_row_forward_map_row_count 6	/* #2425 M1: an online rewrite's map */
#define Anum_delete_vector_bitmap 3
#define Anum_delete_vector_deleted_count 4
#define Anum_delete_vector_updated 5
#define Anum_delete_vector_moved 6
#define Anum_delete_vector_key_updated 7
#define Natts_delete_vector 7

static Oid	pgcolumnar_schema_oid(void);
static Relation open_columnar_table(const char *name, LOCKMODE lockmode);
static Oid	pgcolumnar_index_oid(const char *name);
static Oid	pgcolumnar_scan_index_oid(Relation rel, const char *name);

/*
 * pgcolumnar_schema_oid
 *		OID of the "columnar" schema. It always exists once the extension is
 *		installed.
 */
static Oid
pgcolumnar_schema_oid(void)
{
	return get_namespace_oid(COLUMNAR_SCHEMA_NAME, false);
}

/*
 * #445: a metadata flush session.
 *
 * Every PgColumnarInsert*Row opened its catalog with open_columnar_table,
 * inserted one row, and closed. A stripe flush inserts a chunk row per column
 * and about 16 zone rows per column, so it opened a metadata relation on the
 * order of natts * 17 times per flush. Each open ran get_namespace_oid plus
 * get_relname_relid (catcache probes) and table_open (a relcache lookup, a lock,
 * a resource-owner remember), and the matching close undid it. A profile of the
 * numeric write path (#445) put that per-row open and close cycle, not the
 * encoding, at the top of the profile.
 *
 * A session caches each metadata relation and its index state the first time the
 * flush opens it, and reuses that open for every later row of the same flush. The
 * relation is closed once, when the flush ends. The rows written, their values,
 * their order, and the indexes updated are all unchanged, so the catalog and the
 * on-disk bytes are byte-for-byte identical. This is a scan-local optimisation,
 * not a format change.
 */
#define MD_FLUSH_MAX 8
typedef struct MetadataFlushSession
{
	bool		active;
	int			count;
	const char *names[MD_FLUSH_MAX];
	LOCKMODE	locks[MD_FLUSH_MAX];
	Relation	rels[MD_FLUSH_MAX];
	CatalogIndexState indstates[MD_FLUSH_MAX];	/* lazily opened on first insert */
} MetadataFlushSession;

static MetadataFlushSession md_flush = {0};

/*
 * Count of real metadata relation opens during the active session. It is the
 * work-done witness for the #445 batching: with the session off it counts one
 * open per inserted metadata row, with it on it counts one per distinct table.
 * native_metadata_flush.sh asserts on it via the DEBUG1 line End emits.
 */
static uint64 md_flush_opens = 0;

static Relation
open_columnar_table(const char *name, LOCKMODE lockmode)
{
	Oid			nspOid;
	Oid			relOid;
	Relation	rel;

	/*
	 * A write to row_group or delete_vector changes what SnapshotSelf sees
	 * there, so the SnapshotSelf liveness memo goes stale (#2168). Every
	 * writer of either catalog opens it here: a flushed group, a flushed
	 * delete mark, a retired group, a metadata wipe. Before the reuse below,
	 * which hands a flush session its open relation without passing here
	 * again.
	 */
	if (lockmode >= RowExclusiveLock &&
		(strcmp(name, "row_group") == 0 || strcmp(name, "delete_vector") == 0))
		PgColumnarSelfMemoInvalidate();

	/* Reuse a relation already open for this flush session. */
	if (md_flush.active)
	{
		int			i;

		for (i = 0; i < md_flush.count; i++)
			if (md_flush.locks[i] == lockmode &&
				strcmp(md_flush.names[i], name) == 0)
				return md_flush.rels[i];
	}

	nspOid = pgcolumnar_schema_oid();
	relOid = get_relname_relid(name, nspOid);

	/*
	 * NAME THE REMEDY (#1341 item 66). The usual way here is the upgrade window:
	 * the new library is installed and the server restarted (docs/installation.md
	 * steps 1 and 2), but this database's catalog is still the previous release's
	 * until ALTER EXTENSION UPDATE (step 3). A catalog table this library added,
	 * such as retired_group in 1.0-alpha6, is then missing, and DROP TABLE,
	 * TRUNCATE and pgcolumnar.vacuum() stop here. The error alone named only the
	 * table, which says neither why nor what to do.
	 */
	if (!OidIsValid(relOid))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_TABLE),
				 errmsg("columnar metadata table \"%s.%s\" does not exist",
						COLUMNAR_SCHEMA_NAME, name),
				 errhint("The pgcolumnar catalog in this database may be older than the installed library. "
						 "Run ALTER EXTENSION pgcolumnar UPDATE in this database.")));

	rel = table_open(relOid, lockmode);

	/*
	 * Count every real open reached during a session, whether or not it is
	 * cached. With reuse on this is one per distinct table; with reuse removed it
	 * is one per inserted row, which is what the removal proof in
	 * native_metadata_flush.sh relies on.
	 */
	if (md_flush.active)
		md_flush_opens++;

	/*
	 * Cache it for the rest of the flush. The names are string literals with
	 * static lifetime, so storing the pointer is safe. If more than MD_FLUSH_MAX
	 * distinct tables are ever opened in one flush (there are five), the extra
	 * relation is left uncached and metadata_flush_close closes it as before, so
	 * nothing leaks.
	 */
	if (md_flush.active && md_flush.count < MD_FLUSH_MAX)
	{
		int			i = md_flush.count++;

		md_flush.names[i] = name;
		md_flush.locks[i] = lockmode;
		md_flush.rels[i] = rel;
		md_flush.indstates[i] = NULL;
	}
	return rel;
}

/*
 * metadata_flush_insert
 *		Insert one metadata tuple. Under a flush session the relation's index
 *		state is opened once and reused, so CatalogOpenIndexes does not run per
 *		row. Off-session it is the plain CatalogTupleInsert, unchanged.
 */
static void
metadata_flush_insert(Relation rel, HeapTuple tuple)
{
	if (md_flush.active)
	{
		int			i;

		for (i = 0; i < md_flush.count; i++)
		{
			if (md_flush.rels[i] == rel)
			{
				if (md_flush.indstates[i] == NULL)
					md_flush.indstates[i] = CatalogOpenIndexes(rel);
				CatalogTupleInsertWithInfo(rel, tuple, md_flush.indstates[i]);
				return;
			}
		}
	}
	CatalogTupleInsert(rel, tuple);
}

/*
 * metadata_flush_close
 *		Close a metadata relation, unless the session owns it (then the session
 *		closes it once at the end). Off-session it is the plain table_close.
 */
static void
metadata_flush_close(Relation rel, LOCKMODE lockmode)
{
	if (md_flush.active)
	{
		int			i;

		for (i = 0; i < md_flush.count; i++)
			if (md_flush.rels[i] == rel)
				return;			/* PgColumnarEndMetadataFlush closes it */
	}
	table_close(rel, lockmode);
}

/*
 * PgColumnarBeginMetadataFlush / EndMetadataFlush / ResetMetadataFlush
 *		Bracket the metadata inserts of one stripe flush so the inserters share
 *		one open per table. Begin and End are the success path. Reset is the
 *		error path: the aborting subtransaction closes the relations through the
 *		resource owner, so Reset only drops the session pointer, so that a later
 *		open never reads a relation the abort has freed.
 */
void
PgColumnarBeginMetadataFlush(void)
{
	Assert(!md_flush.active);	/* nesting would orphan the outer opens */
	md_flush.active = true;
	md_flush.count = 0;
	md_flush_opens = 0;
}

void
PgColumnarEndMetadataFlush(void)
{
	int			i;

	if (!md_flush.active)
		return;
	for (i = 0; i < md_flush.count; i++)
	{
		if (md_flush.indstates[i] != NULL)
			CatalogCloseIndexes(md_flush.indstates[i]);
		table_close(md_flush.rels[i], md_flush.locks[i]);
	}
	md_flush.active = false;
	if (message_level_is_interesting(DEBUG1))
		elog(DEBUG1, "pgcolumnar metadata flush: opens=%lu tables=%d",
			 (unsigned long) md_flush_opens, md_flush.count);
	md_flush.count = 0;
}

void
PgColumnarResetMetadataFlush(void)
{
	md_flush.active = false;
	md_flush.count = 0;
}

/*
 * #744: close one scan's zone_map handle.
 *
 * Called from PgColumnarEndRead on the normal path. On an error path it is not
 * called at all, and must not be: the resource owner has already released the
 * relation by then, and it does so silently because leak warnings are printed
 * only when isCommit (resowner.c). The session lives in the scan's read state,
 * so the pointer goes away with the scan and can never reach another one.
 */
void
PgColumnarCloseZoneMapSession(PgColumnarZoneMapSession *sess)
{
	if (sess == NULL)
		return;
	if (sess->rel != NULL)
	{
		table_close(sess->rel, AccessShareLock);
		sess->rel = NULL;
	}
	sess->idxOid = InvalidOid;
	if (message_level_is_interesting(DEBUG1))
		elog(DEBUG1, "pgcolumnar zone map %s: probes=%lu opens=%lu",
			 sess->what != NULL ? sess->what : "read",
			 (unsigned long) sess->probes, (unsigned long) sess->opens);
}

/*
 * pgcolumnar_index_oid
 *		The OID of one of the metadata indexes, by name. Returns InvalidOid when
 *		it cannot be resolved, which callers pass through to systable_beginscan
 *		as indexOK = false so the lookup degrades to a heap scan rather than
 *		failing.
 */
static Oid
pgcolumnar_index_oid(const char *name)
{
	return get_relname_relid(name, pgcolumnar_schema_oid());
}

/*
 * PgColumnarLockIndexFetchCatalogs
 *		Lock, to transaction end, the catalog tables and indexes the index fetch
 *		reads, before a write can reach a unique index insert (#2447).
 *
 *		A unique index insert calls our index fetch with the btree leaf locked
 *		exclusively (_bt_check_unique), and the fetch reads row_group and
 *		delete_vector through their primary keys (PgColumnarReadRowGroupList,
 *		PgColumnarReadDeleteVectorList). Every catalog read releases its lock at
 *		close, so the fetch asked the lock manager again, and a VACUUM FULL,
 *		CLUSTER, REINDEX or LOCK of one of them holding or waiting for
 *		AccessExclusiveLock made it sleep there, holding the leaf's LWLock.
 *		Interrupts are held off under an LWLock, so neither a cancel nor
 *		statement_timeout could end the wait, the deadlock detector cannot see
 *		it, and every other inserter on that leaf queued behind it until the
 *		DDL ended.
 *
 *		Holding these four locks from before the write's first row, the fetch's
 *		requests are granted from the local lock table and never wait. A wait
 *		behind such DDL now happens here instead, before any LWLock is held, as
 *		an ordinary lock wait that a cancel, lock_timeout and the deadlock
 *		detector all reach. Called when a write state is made, which every
 *		INSERT, COPY and UPDATE does before its first index insert; a deferred
 *		unique check at commit runs in a transaction that has written, so it
 *		finds the locks held too.
 *
 *		Only lock, without opening the relations: a write state can be made
 *		while a metadata flush session is open, and the session owns the
 *		relations it opened. Each table is locked before its index. A catalog
 *		this release does not have yet (the upgrade window) is skipped; the
 *		read that needs it reports the missing table itself.
 */
void
PgColumnarLockIndexFetchCatalogs(void)
{
	static const char *const names[] = {
		"row_group", "row_group_pkey",
		"delete_vector", "delete_vector_pkey",
	};
	Oid			nspOid = pgcolumnar_schema_oid();
	int			i;

	for (i = 0; i < lengthof(names); i++)
	{
		Oid			relOid = get_relname_relid(names[i], nspOid);

		if (OidIsValid(relOid))
			LockRelationOid(relOid, AccessShareLock);
	}
}

/*
 * pgcolumnar_index_min_blocks
 *		Heap pages at or above which pgcolumnar_scan_index_oid() prefers an
 *		index probe to a sequential scan. Zero probes always; a very large
 *		value never probes.
 *
 *		DERIVED BY MEASUREMENT (#1213). Total buffers for `compact()` over 40
 *		row groups with 20 retired, against every threshold from "always probe"
 *		to "never probe", on PG 15, 17 and 19, over two families of fixture:
 *		many small columnar tables (0 to 1000, catalogs 8 to 65 pages) and one
 *		deep one (catalogs 8 to 390 pages). 24 size points in all.
 *
 *		Scored against the cheapest threshold at each point:
 *
 *		    threshold   total cost above best   worst point   worse than main
 *		            0             1561 buffers          155   10 of 24 points
 *		            2              448                   69    7
 *		            3               19                    4    3
 *		            5               95                   42    none
 *		          8..16          791..3862          162..716   none
 *		        never           15477                 7913     --
 *
 *		3 costs least overall by a factor of five and never more than 4 buffers
 *		at any point. Its whole cost is one shape: a `zone_map` of exactly four
 *		pages, which is worth scanning and gets probed. THE OPTIMUM IS NOT THE
 *		SAME FOR EVERY CATALOG, because the hot ones are scanned more often per
 *		retired group: `row_group` pays for a probe at three pages (probing it
 *		there saves 42), `zone_map` not until five (probing it at four costs 4).
 *		One value for all six is a deliberate compromise, and the measurement
 *		above prices it at 19 buffers across 24 points.
 *
 *		Re-derive rather than adjust. #1217 would cache the index Oid, which
 *		removes the fixed cost of a probe and so moves this number down.
 */
int			pgcolumnar_index_min_blocks = 3;

/*
 * pgcolumnar_scan_index_oid
 *		The index to hand systable_beginscan for a keyed scan of `rel`, or
 *		InvalidOid to read the heap instead.
 *
 *		An index probe is not unconditionally cheaper than a sequential scan.
 *		Reading a heap of n pages costs n buffer touches; probing costs the
 *		btree descent plus the heap fetch, plus the two catcache lookups
 *		pgcolumnar_index_oid() makes on every call. Below a few pages the
 *		sequential scan is the cheaper read.
 *
 *		Both sides of that comparison are reachable in one installation,
 *		because these catalogs are shared by every columnar table in the
 *		database: `row_group` is one page where there is one table and 23 in a
 *		database holding two million rows of columnar data. A path that commits
 *		to one access method is therefore wrong at one end of that range
 *		whichever end it picks, and #1213 measured it wrong at both.
 *
 *		So ask the relation. RelationGetNumberOfBlocks() answers from smgr's
 *		cached block count after the first call in a backend. The decision is
 *		per relation and per call, so a path touching six catalogs of different
 *		sizes picks for each rather than committing all six one way.
 *
 *		pgcolumnar_index_min_blocks is derived by measurement; see its
 *		declaration above.
 */
static Oid
pgcolumnar_scan_index_oid(Relation rel, const char *name)
{
	if (RelationGetNumberOfBlocks(rel) < (BlockNumber) pgcolumnar_index_min_blocks)
		return InvalidOid;
	return pgcolumnar_index_oid(name);
}

/*
 * PgColumnarNextStorageId
 *		Draw the next value from pgcolumnar.storageid_seq (spec 3, 7.6).
 *
 *		DROP EXTENSION and CREATE EXTENSION start the sequence again. If this
 *		transaction wrote under an id before that, its registered rows and marks
 *		would answer for the new storage, so such an id is passed over (#2669). They
 *		cannot be dropped instead: ROLLBACK TO SAVEPOINT can bring the old table
 *		back. The table's file cannot be part of their key, because SET TABLESPACE
 *		changes the file and keeps the id.
 */
uint64
PgColumnarNextStorageId(void)
{
	Oid			nspOid = pgcolumnar_schema_oid();
	Oid			seqOid = get_relname_relid("storageid_seq", nspOid);
	int64		value;

	if (!OidIsValid(seqOid))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_OBJECT),
				 errmsg("pgcolumnar.storageid_seq does not exist")));

	do
		value = nextval_internal(seqOid, false);
	while (PgColumnarCidRegistryHasStorage((uint64) value));
	return (uint64) value;
}

/*
 * PgColumnarCatalogSnapshot
 *		Return a snapshot for reading the columnar metadata catalog that also
 *		sees this transaction's own writes made in the current command (spec 9).
 *		curcid only affects visibility of the current transaction's own tuples,
 *		so advancing it yields read-your-writes without weakening isolation from
 *		other transactions.
 */
Snapshot
PgColumnarCatalogSnapshot(Snapshot base)
{
	Snapshot	copy;
	CommandId	now;

	if (base == NULL || !IsMVCCSnapshot(base))
		return base;

	copy = (Snapshot) palloc(sizeof(SnapshotData));
	*copy = *base;

	now = GetCurrentCommandId(false);
	if (copy->curcid <= now)
		copy->curcid = now + 1;

	return copy;
}

/* -------------------------------------------------------------------------
 * inserts
 * ------------------------------------------------------------------------- */




/* -------------------------------------------------------------------------
 * reads
 * ------------------------------------------------------------------------- */




/*
 * PgColumnarGroupHasDeleteDirty
 *		True when the row group has a delete_vector row with a deleted row that
 *		is committed or in progress (a dirty snapshot). The test both
 *		PgColumnarComputeAllVisibleGroups and lazy VACUUM's set apply (#2268).
 */
bool
PgColumnarGroupHasDeleteDirty(uint64 storageId, uint64 groupNumber)
{
	SnapshotData dirty;
	List	   *rmList;
	ListCell   *lc;

	InitDirtySnapshot(dirty);
	rmList = PgColumnarReadDeleteVectorList(storageId, groupNumber, &dirty);
	foreach(lc, rmList)
	{
		if (((DeleteVectorMetadata *) lfirst(lc))->deletedCount > 0)
			return true;
	}
	return false;
}

/*
 * PgColumnarComputeAllVisibleGroups
 *		Return the chunk groups that are all-visible to every snapshot (gap 28
 *		phase 3): the covering stripe's insert xid is frozen or precedes
 *		`oldestXmin` (so every current/future snapshot sees the insert), and the
 *		group has no deletes -- committed *or* in progress. Deletes are checked
 *		under a dirty snapshot so a group being modified concurrently is excluded;
 *		combined with clear-on-write (which removes a bit for any later
 *		delete/insert), this keeps a set bit from ever covering a modified row.
 *		Returns a List of PgColumnarRowRange * (one per all-visible group).
 */
List *
PgColumnarComputeAllVisibleGroups(uint64 storageId, TransactionId oldestXmin)
{
	return PgColumnarComputeAllVisibleGroupsEx(storageId, oldestXmin, NULL);
}

/*
 * PgColumnarComputeAllVisibleGroupsEx
 *		The same, and when totalRows is not NULL it is set to the row count of
 *		every row group the scan sees, all-visible or not, deleted rows
 *		included: the rows that hold row numbers. Lazy VACUUM bounds the
 *		visibility map by it (#2313), from the same catalog scan.
 */
List *
PgColumnarComputeAllVisibleGroupsEx(uint64 storageId, TransactionId oldestXmin,
									uint64 *totalRows)
{
	Relation	grel = open_columnar_table("row_group", AccessShareLock);
	Oid			rgIdx = pgcolumnar_scan_index_oid(grel, "row_group_pkey");
	TupleDesc	gtd = RelationGetDescr(grel);
	ScanKeyData gkey[1];
	SysScanDesc gscan;
	HeapTuple	gtuple;
	Snapshot	snap;
	List	   *ranges = NIL;
	uint64		rows = 0;

	/*
	 * Register the MVCC snapshot: PG18 asserts that a snapshot used for heap
	 * visibility in a scan is registered or active (heapam_visibility.c). Called
	 * from the vacuum path, there is no active snapshot to rely on.
	 *
	 * A row group is all-visible when its catalog row (inserted in the flushing
	 * transaction) precedes oldestXmin and the group has no delete (committed or
	 * in progress, checked under a dirty snapshot). The whole row group is one
	 * all-visible range. Clear-on-write removes the bit for any later delete or
	 * insert, so a set bit never covers a modified row.
	 */
	snap = RegisterSnapshot(GetLatestSnapshot());

	ScanKeyInit(&gkey[0], Anum_row_group_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	gscan = catalog_beginscan(grel, rgIdx, OidIsValid(rgIdx), snap, 1, gkey);
	while (HeapTupleIsValid(gtuple = catalog_getnext(gscan)))
	{
		TransactionId xmin = HeapTupleHeaderGetXmin(gtuple->t_data);
		bool		isnull;
		uint64		groupNumber,
					firstRow,
					rowCount;
		PgColumnarRowRange *r;

		rowCount = (uint64) DatumGetInt64(
			heap_getattr(gtuple, Anum_row_group_row_count, gtd, &isnull));
		rows += rowCount;

		if (TransactionIdIsNormal(xmin) &&
			!TransactionIdPrecedes(xmin, oldestXmin))
			continue;

		groupNumber = (uint64) DatumGetInt64(
			heap_getattr(gtuple, Anum_row_group_group_number, gtd, &isnull));
		firstRow = (uint64) DatumGetInt64(
			heap_getattr(gtuple, Anum_row_group_first_row_number, gtd, &isnull));
		if (rowCount == 0)
			continue;

		if (PgColumnarGroupHasDeleteDirty(storageId, groupNumber))
			continue;

		r = palloc(sizeof(PgColumnarRowRange));
		r->firstRowNumber = firstRow;
		r->rowCount = rowCount;
		r->groupNumber = groupNumber;
		ranges = lappend(ranges, r);
	}
	systable_endscan(gscan);
	table_close(grel, AccessShareLock);
	UnregisterSnapshot(snap);

	if (totalRows != NULL)
		*totalRows = rows;
	return ranges;
}

/*
 * PgColumnarComputeFullyDeletedGroups
 *		Return the group numbers of row groups every one of whose rows is deleted
 *		as-of oldestXmin -- i.e. the group's catalog row and every delete on it
 *		committed before oldestXmin, so every live snapshot agrees the group is
 *		dead (Phase F3a). Such a group can be retired online (its catalog rows
 *		dropped) with no rewrite and no row-number remap, and the retirement is
 *		race-free: a fully-dead-to-all group has no visible rows for any writer to
 *		delete or any inserter to target, and old-snapshot readers keep the old
 *		catalog version via heap MVCC. Returns a List of palloc'd uint64.
 */
static List *
PgColumnarComputeFullyDeletedGroups(uint64 storageId, TransactionId oldestXmin)
{
	Relation	grel = open_columnar_table("row_group", AccessShareLock);
	Oid			rgIdx = pgcolumnar_scan_index_oid(grel, "row_group_pkey");
	TupleDesc	gtd = RelationGetDescr(grel);
	Relation	mrel = open_columnar_table("delete_vector", AccessShareLock);
	TupleDesc	mtd = RelationGetDescr(mrel);
	ScanKeyData gkey[1];
	SysScanDesc gscan;
	HeapTuple	gtuple;
	Snapshot	snap;
	List	   *groups = NIL;
	Oid			dvIdx = pgcolumnar_index_oid("delete_vector_pkey");

	snap = RegisterSnapshot(GetLatestSnapshot());

	ScanKeyInit(&gkey[0], Anum_row_group_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	gscan = catalog_beginscan(grel, rgIdx, OidIsValid(rgIdx), snap, 1, gkey);
	while (HeapTupleIsValid(gtuple = catalog_getnext(gscan)))
	{
		TransactionId xmin = HeapTupleHeaderGetXmin(gtuple->t_data);
		bool		isnull;
		uint64		groupNumber;
		uint64		rowCount;
		int64		deletedSeen = 0;
		ScanKeyData mkey[2];
		SysScanDesc mscan;
		HeapTuple	mtuple;

		/* only settled groups: created and committed before oldestXmin */
		if (TransactionIdIsNormal(xmin) &&
			!TransactionIdPrecedes(xmin, oldestXmin))
			continue;

		groupNumber = (uint64) DatumGetInt64(
			heap_getattr(gtuple, Anum_row_group_group_number, gtd, &isnull));
		rowCount = (uint64) DatumGetInt64(
			heap_getattr(gtuple, Anum_row_group_row_count, gtd, &isnull));
		if (rowCount == 0)
			continue;

		/*
		 * Sum the deleted-row counts of this group's delete_vector rows, counting only
		 * masks whose own xmin precedes oldestXmin -- those are visible to every
		 * live snapshot. A more recent delete (xmin >= oldestXmin) is not yet
		 * visible to all, so the group is not retired this pass.
		 */
		ScanKeyInit(&mkey[0], Anum_delete_vector_storage_id, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum((int64) storageId));
		ScanKeyInit(&mkey[1], Anum_delete_vector_group_number, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum((int64) groupNumber));
		mscan = catalog_beginscan(mrel, dvIdx, OidIsValid(dvIdx), snap, 2, mkey);
		while (HeapTupleIsValid(mtuple = catalog_getnext(mscan)))
		{
			TransactionId mxmin = HeapTupleHeaderGetXmin(mtuple->t_data);

			if (TransactionIdIsNormal(mxmin) &&
				!TransactionIdPrecedes(mxmin, oldestXmin))
				continue;
			deletedSeen += DatumGetInt32(
				heap_getattr(mtuple, Anum_delete_vector_deleted_count, mtd, &isnull));
		}
		systable_endscan(mscan);

		if (deletedSeen >= (int64) rowCount)
		{
			uint64	   *g = palloc(sizeof(uint64));

			*g = groupNumber;
			groups = lappend(groups, g);
		}
	}
	systable_endscan(gscan);
	table_close(mrel, AccessShareLock);
	table_close(grel, AccessShareLock);
	UnregisterSnapshot(snap);

	return groups;
}

/*
 * delete_group_rows
 *		Delete every row of a metadata table matching (storageAttno, groupAttno),
 *		probing through indexName.
 *
 *		ONE SOURCE LINE HERE IS FIVE SCAN SITES AT RUN TIME. The relation comes
 *		from a PARAMETER, and PgColumnarDeleteGroupMetadata calls this five
 *		times -- delete_vector, column_chunk, zone_map, bloom, row_group -- so
 *		the single systable_beginscan below ran once per catalog per retired
 *		group. With InvalidOid that was five sequential scans of five catalogs
 *		for every group a compaction retires, walking every OTHER columnar
 *		table's rows each time.
 *
 *		IT WAS INVISIBLE TO BOTH AUDITS OF THESE SCANS (#1207). Each of them
 *		attributed a systable_beginscan to a catalog by reading the
 *		open_columnar_table("<name>") that produced its relation handle, or by
 *		finding the nearest scan key. Neither can resolve a relation that
 *		arrives as an argument: at this call site the catalog has no name. What
 *		found it was a reconciliation rather than a better reading -- probing
 *		all 44 systable_beginscan sites in this file and requiring
 *		sum(probes that ran with InvalidOid) == sum(seq_scan over pgcolumnar),
 *		which failed at 41 counted against 22 probed.
 *
 *		The caller passes the index name because this function cannot derive it:
 *		the pkey of the table named by tableName is what it needs, and only the
 *		caller knows which table that is. Every one of the five is a prefix
 *		match on the two keys below, so none of this needs a new index:
 *
 *		    delete_vector_pkey  (storage_id, group_number)              exact
 *		    row_group_pkey      (storage_id, group_number)              exact
 *		    column_chunk_pkey   (storage_id, group_number, column_index)
 *		    bloom_pkey          (storage_id, group_number, column_index)
 *		    zone_map_pkey       (storage_id, group_number, column_index, ...)
 *
 *		Deleting while scanning through the index is the pattern core uses for
 *		its own catalogs (see deleteDependencyRecordsFor and its siblings): the
 *		scan holds its position by tid, and CatalogTupleDelete updates the index
 *		entries behind it.
 */
static void
delete_group_rows(const char *tableName, const char *indexName,
				  AttrNumber storageAttno,
				  AttrNumber groupAttno, uint64 storageId, uint64 groupNumber)
{
	Relation	rel = open_columnar_table(tableName, RowExclusiveLock);
	Oid			idx = pgcolumnar_scan_index_oid(rel, indexName);
	ScanKeyData key[2];
	SysScanDesc scan;
	HeapTuple	tuple;

	ScanKeyInit(&key[0], storageAttno, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], groupAttno, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) groupNumber));

	scan = catalog_beginscan(rel, idx, OidIsValid(idx), NULL, 2, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
		CatalogTupleDelete(rel, &tuple->t_self);
	systable_endscan(scan);

	table_close(rel, RowExclusiveLock);
}

/* read a row group's data byte range; false if the group is not found */
static bool
read_row_group_range(uint64 storageId, uint64 groupNumber,
					 uint64 *fileOffset, uint64 *byteLength)
{
	Relation	rel = open_columnar_table("row_group", AccessShareLock);
	TupleDesc	td = RelationGetDescr(rel);
	Oid			rgIdx = pgcolumnar_scan_index_oid(rel, "row_group_pkey");
	ScanKeyData key[2];
	SysScanDesc scan;
	HeapTuple	tuple;
	Snapshot	snap;
	bool		found = false;

	snap = RegisterSnapshot(GetLatestSnapshot());
	ScanKeyInit(&key[0], Anum_row_group_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_row_group_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) groupNumber));
	/*
	 * row_group_pkey IS (storage_id, group_number), so these two keys are the
	 * whole index. One more sequential scan per retired group, beside the five
	 * delete_group_rows makes (#1207).
	 */
	scan = catalog_beginscan(rel, rgIdx, OidIsValid(rgIdx), snap, 2, key);
	if (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;

		*fileOffset = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_row_group_file_offset, td, &isnull));
		*byteLength = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_row_group_byte_length, td, &isnull));
		found = true;
	}
	systable_endscan(scan);
	UnregisterSnapshot(snap);
	table_close(rel, AccessShareLock);
	return found;
}

/* physical reclaim: split freed ranges on allocate and coalesce on free */
bool		pgcolumnar_reclaim_coalesce = true;

/*
 * free_space.freed_xid holds the FULL 64-bit xid of the freeing transaction
 * (#2445). A 32-bit xid compared in circular order reads as being in the future
 * once 2^31 transactions pass, and nothing ever visits a columnar table to freeze
 * it: its relfrozenxid is 0, so anti-wraparound VACUUM never picks it. A full xid
 * never wraps. 0, 1 and 2 (the special xids) are kept as they are: as 64-bit values
 * they precede every real full xid, so every gate reads them as frozen.
 *
 * THE BELT. A development build marked 1.0-alpha5, which was never released, stored
 * the 32-bit xid. No upgrade script starts at that version, but this library still
 * reads such a database. Read raw, such a value written in epoch 1 or later is an
 * epoch-0 full xid, about 2^32 old, and its range would be reused at once while a
 * snapshot that can see the retired group may still be open. So a normal value
 * below 2^32 read while the epoch is above 0 is widened to the newest full xid at
 * or before the next one with the same low 32 bits: exact for a range freed less
 * than 2^32 transactions ago. A genuine epoch-0 full xid is at least 2^32 old by
 * then, and widening it only makes it look younger, which delays its reuse and
 * never hastens it. The upgrade script from 1.0-alpha4 widens stored values the
 * same way, once.
 */
static FullTransactionId
widen_narrow_freed_xid(uint64 stored, FullTransactionId next)
{
	uint64		cur = U64FromFullTransactionId(next);

	if (stored >= FirstNormalTransactionId && stored <= (uint64) PG_UINT32_MAX &&
		EpochFromFullTransactionId(next) > 0)
		stored = cur - ((cur - stored) % ((uint64) PG_UINT32_MAX + 1));
	return FullTransactionIdFromU64(stored);
}

static FullTransactionId
free_space_freed_xid(HeapTuple tuple, TupleDesc td, FullTransactionId next)
{
	bool		isnull;

	return widen_narrow_freed_xid((uint64) DatumGetInt64(
		heap_getattr(tuple, Anum_free_space_freed_xid, td, &isnull)), next);
}

/* insert one free_space row (offset, length page-aligned, freed at freedXid) */
static void
insert_free_space_row(Relation rel, TupleDesc td, uint64 storageId,
					  uint64 fileOffset, uint64 byteLength, FullTransactionId freedXid)
{
	Datum		values[Natts_free_space];
	bool		nulls[Natts_free_space];
	HeapTuple	tuple;

	memset(nulls, false, sizeof(nulls));
	values[Anum_free_space_storage_id - 1] = Int64GetDatum((int64) storageId);
	values[Anum_free_space_file_offset - 1] = Int64GetDatum((int64) fileOffset);
	values[Anum_free_space_byte_length - 1] = Int64GetDatum((int64) byteLength);
	values[Anum_free_space_freed_xid - 1] =
		Int64GetDatum((int64) U64FromFullTransactionId(freedXid));

	tuple = heap_form_tuple(td, values, nulls);
	CatalogTupleInsert(rel, tuple);
	heap_freetuple(tuple);
}

/* one freed data range, as record_free_ranges sorts and joins them */
typedef struct FreedRange
{
	uint64		off;
	uint64		len;			/* whole pages */
	ItemPointerData tid;		/* its free_space row, or invalid if it has none yet */
} FreedRange;

static int
freed_range_cmp(const void *a, const void *b)
{
	uint64		l = ((const FreedRange *) a)->off;
	uint64		r = ((const FreedRange *) b)->off;

	return l < r ? -1 : l > r;
}

/*
 * PgColumnarRecordFreedRanges
 *		Record the data ranges of retired row groups for later reuse (Phase F
 *		physical reclaim), and free the list. PgColumnarRetireGroup collected them.
 *
 *		A range is stored as its page-aligned footprint (the group's data rounded
 *		up to a whole page), so free ranges tile the file page-aligned and a split
 *		remnant or a joined range stays page-aligned.
 *
 *		When pgcolumnar.reclaim_coalesce is on, ranges that touch are joined, so a
 *		later request larger than each can still be met from contiguous space. This
 *		transaction's earlier free_space rows take part. Ranges that another
 *		transaction freed do not: the joined range would need the newest freeing
 *		xid, because reuse waits until every part is behind the horizon, and that
 *		would delay space that is reusable already.
 *
 *		A command calls this once, after it has retired its last group. Recording
 *		one range at a time deleted and inserted the joined row again for every
 *		group, and each search for a neighbour then read all those dead versions
 *		(#2665). A writer may allocate space in between. It would not take these
 *		ranges anyway, because this transaction has not ended yet.
 */
void
PgColumnarRecordFreedRanges(uint64 storageId, List *freed)
{
	Relation	rel;
	TupleDesc	td;
	FullTransactionId freedXid;
	FreedRange *r;
	int			n = 0;
	int			cap = list_length(freed);
	int			i;
	int			j;
	ListCell   *lc;

	if (freed == NIL)
		return;

	rel = open_columnar_table("free_space", RowExclusiveLock);
	td = RelationGetDescr(rel);
	freedXid = GetCurrentFullTransactionId();
	r = MemoryContextAllocHuge(CurrentMemoryContext, sizeof(FreedRange) * cap);
	foreach(lc, freed)
		r[n++] = *(FreedRange *) lfirst(lc);

	if (!pgcolumnar_reclaim_coalesce)
	{
		for (i = 0; i < n; i++)
			insert_free_space_row(rel, td, storageId, r[i].off, r[i].len, freedXid);
	}
	else
	{
		Snapshot	snap = RegisterSnapshot(GetLatestSnapshot());
		FullTransactionId next = ReadNextFullTransactionId();
		Oid			fsIdx = pgcolumnar_scan_index_oid(rel, "free_space_pkey");
		ScanKeyData key[1];
		SysScanDesc scan;
		HeapTuple	tuple;
		int			nJoined = 0;

		/* storage_id leads free_space_pkey, so this is a prefix probe (#1207) */
		ScanKeyInit(&key[0], Anum_free_space_storage_id, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum((int64) storageId));
		scan = catalog_beginscan(rel, fsIdx, OidIsValid(fsIdx), snap, 1, key);
		while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
		{
			bool		isnull;

			if (!FullTransactionIdEquals(free_space_freed_xid(tuple, td, next), freedXid))
				continue;
			if (n == cap)
				r = repalloc_huge(r, sizeof(FreedRange) * (cap *= 2));
			r[n].off = (uint64) DatumGetInt64(
				heap_getattr(tuple, Anum_free_space_file_offset, td, &isnull));
			r[n].len = (uint64) DatumGetInt64(
				heap_getattr(tuple, Anum_free_space_byte_length, td, &isnull));
			r[n++].tid = tuple->t_self;
		}
		systable_endscan(scan);

		/*
		 * Join each run of ranges that touch into its first. A row that touches
		 * nothing stays as it is; the rows of a longer run go.
		 */
		qsort(r, n, sizeof(FreedRange), freed_range_cmp);
		for (i = 0; i < n; i = j)
		{
			FreedRange	run = r[i];

			for (j = i + 1; j < n && r[j].off == run.off + run.len; j++)
				run.len += r[j].len;
			if (j == i + 1 && ItemPointerIsValid(&run.tid))
				continue;
			for (; i < j; i++)
				if (ItemPointerIsValid(&r[i].tid))
					CatalogTupleDelete(rel, &r[i].tid);
			r[nJoined++] = run;
		}

		/* a unique check passes over rows that its own transaction has deleted */
		for (i = 0; i < nJoined; i++)
			insert_free_space_row(rel, td, storageId, r[i].off, r[i].len, freedXid);
		UnregisterSnapshot(snap);

		/*
		 * LOAD-BEARING FOR #84 IN THE DEFAULT CONFIGURATION, not an optimisation
		 * detail (#1194). It makes the new rows visible to the next scan within
		 * the same command, which is the same visibility the #84 fix provides in
		 * PgColumnarAllocateFreeSpace -- so with coalescing on, this increment
		 * masks #84 entirely.
		 *
		 * Measured on PG17. Remove BOTH increments and the SHIPPED configuration
		 * breaks; the regression guard reaches the defect only because it sets
		 * reclaim_coalesce off:
		 *
		 *     #84 fix removed, this one kept      12 passed + 0 failed  (masked)
		 *     both removed, coalescing default     8 passed + 4 failed
		 *       ERROR: tuple already updated by self
		 *
		 * So deleting this line is safe only while the #84 fix is present, and
		 * nothing in the tree would catch it being deleted together with that fix.
		 * test/native_reclaim_cycles.sh guards #84 with coalescing OFF, which is a
		 * configuration no production cluster uses.
		 */
		CommandCounterIncrement();
	}

	pfree(r);
	list_free_deep(freed);
	table_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarRecordRetention
 *		Record that pgcolumnar.expire retired a row group for retention (#1294).
 *		An incremental rollup that keeps history must not recompute a bucket whose
 *		raw rows retention dropped, and this row is how its refresh tells such a
 *		group from one a delete or a rewrite removed. deletedCount is the group's
 *		deleted count at retirement, so a refresh can tell that rows were deleted
 *		since it last folded the group (#1328). Called only by expire, in its
 *		transaction, so a rolled-back expire leaves no record.
 */
void
PgColumnarRecordRetention(uint64 storageId, uint64 groupNumber, uint64 deletedCount)
{
	Relation	rel = open_columnar_table("retired_group", RowExclusiveLock);
	Datum		values[Natts_retired_group];
	bool		nulls[Natts_retired_group];
	HeapTuple	tuple;

	memset(nulls, false, sizeof(nulls));
	values[Anum_retired_group_storage_id - 1] = Int64GetDatum((int64) storageId);
	values[Anum_retired_group_group_number - 1] = Int64GetDatum((int64) groupNumber);
	values[Anum_retired_group_retired_at - 1] = TimestampTzGetDatum(GetCurrentTransactionStartTimestamp());
	values[Anum_retired_group_deleted_count - 1] = Int64GetDatum((int64) deletedCount);

	tuple = heap_form_tuple(RelationGetDescr(rel), values, nulls);
	CatalogTupleInsert(rel, tuple);
	heap_freetuple(tuple);
	table_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarRetireGroup
 *		Drop all catalog rows for one row group (row_group, column_chunk,
 *		zone_map, bloom, delete_vector) in the current transaction (Phase F3a). The
 *		storage row is left intact. Heap MVCC on these deletes keeps the group
 *		readable to older snapshots. The group's data byte range is added to *freed,
 *		and the caller passes that list to PgColumnarRecordFreedRanges after its last
 *		group. A later reservation can then reuse the range once the oldest-xmin
 *		horizon passes this transaction (physical reclaim); the blocks are not freed
 *		here.
 *		The caller must have verified the group is fully deleted as-of oldestXmin.
 */
void
PgColumnarRetireGroup(uint64 storageId, uint64 groupNumber, List **freed)
{
	uint64		fileOffset = 0;
	uint64		byteLength = 0;
	bool		haveRange = read_row_group_range(storageId, groupNumber,
												 &fileOffset, &byteLength);

	delete_group_rows("delete_vector", "delete_vector_pkey", Anum_delete_vector_storage_id,
					  Anum_delete_vector_group_number, storageId, groupNumber);
	/*
	 * #2425 M3: the group's row_forward rows stay. They are found by row
	 * number, and a READ COMMITTED writer or locker whose snapshot still saw a
	 * row of this group follows them after the group is gone. Lazy VACUUM
	 * prunes them once no snapshot can need them (PgColumnarPruneRowLockCatalog).
	 */
	delete_group_rows("column_chunk", "column_chunk_pkey", Anum_column_chunk_storage_id,
					  Anum_column_chunk_group_number, storageId, groupNumber);
	delete_group_rows("zone_map", "zone_map_pkey", Anum_zone_map_storage_id,
					  Anum_zone_map_group_number, storageId, groupNumber);
	delete_group_rows("bloom", "bloom_pkey", Anum_bloom_storage_id,
					  Anum_bloom_group_number, storageId, groupNumber);
	if (PgColumnarSketchCatalogPresent())
		delete_group_rows("sketch", "sketch_pkey", Anum_sketch_storage_id,
						  Anum_sketch_group_number, storageId, groupNumber);
	delete_group_rows("row_group", "row_group_pkey", Anum_row_group_storage_id,
					  Anum_row_group_group_number, storageId, groupNumber);

	/*
	 * A group-list memo built earlier in the SAME command would serve this
	 * group after these deletes -- with its delete vectors just gone,
	 * resurrecting rows -- so drop the memo with the group (#709). This
	 * reset was once removed on the theory that every reachable
	 * same-command retirement crosses a CommandCounterIncrement first
	 * (changing the memo's key), and on PG17 the rewrite path does. On PG18
	 * it does not: the same-statement rewrite arm of
	 * native_fetch_group_memo.sh read one doubled row there (the first
	 * post-rewrite probe hit the stale memo through the old index entry
	 * before refresh-on-miss healed it). The CCI is an accident of the
	 * flush's storage-row update, major-dependent, and nothing to lean on;
	 * that arm is this reset's removal proof.
	 */
	PgColumnarGroupMemoReset(true);

	/*
	 * A group leaving the storage may take the column's minimum or maximum with
	 * it, so its extent is recomputed before this transaction commits (#1304
	 * option 5): a shrink is recomputed, never guessed. Every path that retires a
	 * group comes through here.
	 */
	PgColumnarExtentMarkRecompute(storageId);

	/* the caller records the ranges of all its groups at once (#2665) */
	if (haveRange && byteLength > 0)
	{
		FreedRange *range = palloc0(sizeof(FreedRange));

		range->off = fileOffset;
		range->len = COLUMNAR_PAGE_ROUND_UP(byteLength);
		*freed = lappend(*freed, range);
	}
}

/*
 * PgColumnarAllocateFreeSpace
 *		Try to satisfy a data reservation of dataLength bytes from a previously
 *		freed range (Phase F physical reclaim). Returns true and sets *fileOffset
 *		to a page-aligned freed range that is large enough AND whose freeing
 *		transaction precedes oldestXmin (so no snapshot can still read its old
 *		contents), consuming that free_space row. Best-fit (smallest fitting range)
 *		to limit waste. Reservations are serialized by the relation extension lock,
 *		so no two callers race for the same row. *freedXid is set to the range's
 *		freeing transaction: the horizon knows only the primary's snapshots, so the
 *		caller WAL-logs it as a conflict horizon for standby snapshots (#2440).
 *
 *		The gate is GlobalVisCheckRemovableFullXid on dataRel, the table whose
 *		storage this is, as btree's recycle test is (nbtpage.c): it compares full
 *		xids and widens nothing (#2445). As there, the caller must have called
 *		GetOldestNonRemovableTransactionId(dataRel) first, or a newly removable
 *		xid may not be recognized.
 */
bool
PgColumnarAllocateFreeSpace(Relation dataRel, uint64 storageId, uint64 dataLength,
						  uint64 *fileOffset, FullTransactionId *freedXid)
{
	FullTransactionId next = ReadNextFullTransactionId();
	Oid			scanIdx;
	Relation	rel = open_columnar_table("free_space", RowExclusiveLock);
	TupleDesc	td = RelationGetDescr(rel);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Snapshot	snap;
	bool		found = false;
	uint64		bestOff = 0;
	uint64		bestLen = 0;
	FullTransactionId bestXid = InvalidFullTransactionId;
	ItemPointerData bestTid;

	ItemPointerSetInvalid(&bestTid);
	snap = RegisterSnapshot(GetLatestSnapshot());
	ScanKeyInit(&key[0], Anum_free_space_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	scanIdx = pgcolumnar_scan_index_oid(rel, "free_space_pkey");
	scan = catalog_beginscan(rel, scanIdx, OidIsValid(scanIdx), snap, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		uint64		len = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_free_space_byte_length, td, &isnull));
		FullTransactionId fxid = free_space_freed_xid(tuple, td, next);

		if (len < dataLength)
			continue;
		/* not reusable until every live snapshot has passed the freeing xid */
		if (!GlobalVisCheckRemovableFullXid(dataRel, fxid))
			continue;
		if (!found || len < bestLen)
		{
			found = true;
			bestLen = len;
			bestXid = fxid;
			bestOff = (uint64) DatumGetInt64(
				heap_getattr(tuple, Anum_free_space_file_offset, td, &isnull));
			bestTid = tuple->t_self;
		}
	}
	systable_endscan(scan);

	if (found)
	{
		CatalogTupleDelete(rel, &bestTid);
		*fileOffset = bestOff;
		*freedXid = bestXid;

		/*
		 * Split: the reservation consumes a whole number of pages (allocLen), so
		 * the remnant beyond it stays page-aligned and reusable. Record it back
		 * with the same freeing xid as the consumed range (already frozen, so the
		 * same oldest-xmin gate still applies). Without this the tail of an
		 * oversized freed range would leak until its group is re-freed.
		 */
		if (pgcolumnar_reclaim_coalesce)
		{
			uint64		allocLen = COLUMNAR_PAGE_ROUND_UP(dataLength);

			if (bestLen > allocLen)
				insert_free_space_row(rel, td, storageId, bestOff + allocLen,
									  bestLen - allocLen, bestXid);
		}

		/*
		 * A single compaction command can allocate many blocks in a row. Make
		 * this consumption (and any remnant) visible to the next allocation's scan
		 * within the same command; otherwise it would still see this row as free,
		 * re-select it, and fail with "tuple already updated by self" on the
		 * second delete.
		 */
		CommandCounterIncrement();
	}
	UnregisterSnapshot(snap);
	table_close(rel, RowExclusiveLock);
	return found;
}

#ifdef USE_ASSERT_CHECKING
typedef struct ReclaimRange
{
	uint64		off;
	uint64		len;
} ReclaimRange;

static int
reclaim_range_cmp(const void *a, const void *b)
{
	uint64		oa = ((const ReclaimRange *) a)->off;
	uint64		ob = ((const ReclaimRange *) b)->off;

	if (oa < ob)
		return -1;
	if (oa > ob)
		return 1;
	return 0;
}

/*
 * PgColumnarCheckFreeSpaceNoOverlap
 *		Assert-only invariant check for physical reclaim: a storage's live
 *		row-group footprints (data rounded up to whole pages) and its free_space
 *		ranges must not overlap. An overlap would mean a reused block was handed
 *		out on top of live data or another free range, i.e. corruption. Called at
 *		the end of the online maintenance operations in assert builds.
 */
void
PgColumnarCheckFreeSpaceNoOverlap(uint64 storageId)
{
	Relation	rg;
	Relation	fs;
	Oid			rgIdx;
	Oid			fsIdx;
	TupleDesc	rgd;
	TupleDesc	fsd;
	Snapshot	snap;
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	t;
	ReclaimRange *ranges;
	int			n = 0;
	int			cap = 64;
	int			i;

	/* see this transaction's own writes made so far in the command */
	CommandCounterIncrement();
	snap = RegisterSnapshot(GetLatestSnapshot());
	rg = open_columnar_table("row_group", AccessShareLock);
	fs = open_columnar_table("free_space", AccessShareLock);
	rgIdx = pgcolumnar_scan_index_oid(rg, "row_group_pkey");
	fsIdx = pgcolumnar_scan_index_oid(fs, "free_space_pkey");
	rgd = RelationGetDescr(rg);
	fsd = RelationGetDescr(fs);
	ranges = palloc(sizeof(ReclaimRange) * cap);

	ScanKeyInit(&key[0], Anum_row_group_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	/*
	 * ASSERT-ONLY, AND THAT IS EXACTLY WHY IT WAS THE LAST ONE FOUND. This
	 * check does not run in a release build, so a measurement taken on one
	 * reports zero sequential scans here while every assert-enabled CI leg pays
	 * two per maintenance operation. Both keys below lead their table's primary
	 * key, and the loops qsort what they collect, so index order changes
	 * nothing (#1207).
	 */
	scan = catalog_beginscan(rg, rgIdx, OidIsValid(rgIdx), snap, 1, key);
	while (HeapTupleIsValid(t = catalog_getnext(scan)))
	{
		bool		isnull;
		uint64		off = (uint64) DatumGetInt64(
			heap_getattr(t, Anum_row_group_file_offset, rgd, &isnull));
		uint64		blen = (uint64) DatumGetInt64(
			heap_getattr(t, Anum_row_group_byte_length, rgd, &isnull));

		if (blen == 0)
			continue;
		if (n == cap)
			ranges = repalloc(ranges, sizeof(ReclaimRange) * (cap *= 2));
		ranges[n].off = off;
		ranges[n].len = COLUMNAR_PAGE_ROUND_UP(blen);
		n++;
	}
	systable_endscan(scan);

	ScanKeyInit(&key[0], Anum_free_space_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	scan = catalog_beginscan(fs, fsIdx, OidIsValid(fsIdx), snap, 1, key);
	while (HeapTupleIsValid(t = catalog_getnext(scan)))
	{
		bool		isnull;
		uint64		off = (uint64) DatumGetInt64(
			heap_getattr(t, Anum_free_space_file_offset, fsd, &isnull));
		uint64		len = (uint64) DatumGetInt64(
			heap_getattr(t, Anum_free_space_byte_length, fsd, &isnull));

		if (len == 0)
			continue;
		if (n == cap)
			ranges = repalloc(ranges, sizeof(ReclaimRange) * (cap *= 2));
		ranges[n].off = off;
		ranges[n].len = len;
		n++;
	}
	systable_endscan(scan);

	qsort(ranges, n, sizeof(ReclaimRange), reclaim_range_cmp);
	for (i = 1; i < n; i++)
	{
		if (ranges[i].off < ranges[i - 1].off + ranges[i - 1].len)
			elog(ERROR,
				 "columnar reclaim: overlapping ranges [" UINT64_FORMAT ",+"
				 UINT64_FORMAT ") and [" UINT64_FORMAT ",+" UINT64_FORMAT ")",
				 ranges[i - 1].off, ranges[i - 1].len,
				 ranges[i].off, ranges[i].len);
	}

	pfree(ranges);
	table_close(fs, AccessShareLock);
	table_close(rg, AccessShareLock);
	UnregisterSnapshot(snap);
}
#endif							/* USE_ASSERT_CHECKING */

/*
 * PgColumnarTrailingFreeSpaceSafe
 *		Physical end-truncation guard: return false if any free_space row for this
 *		storage at or above liveEnd was freed at a transaction the oldest-xmin
 *		horizon has NOT passed. Such a row is a recently retired group whose bytes
 *		lie in the truncation region; a snapshot older than that retirement can
 *		still see the group and read those bytes, so truncating them would fault
 *		that reader. Only when every trailing free range is behind the horizon is
 *		the tail safe to drop.
 *
 *		*newestFreedXid is raised to the newest freeing transaction among those
 *		trailing ranges, compared as full xids, and left alone when there is none.
 *		The horizon knows only the primary's snapshots, so the caller WAL-logs it
 *		as a conflict horizon for standby snapshots before dropping the tail
 *		(#2440).
 *
 *		The gate is GlobalVisCheckRemovableFullXid on dataRel, as in
 *		PgColumnarAllocateFreeSpace, and the caller must likewise have called
 *		GetOldestNonRemovableTransactionId(dataRel) before the checks (#2445).
 */
bool
PgColumnarTrailingFreeSpaceSafe(Relation dataRel, uint64 storageId, uint64 liveEnd,
							  FullTransactionId *newestFreedXid)
{
	FullTransactionId next = ReadNextFullTransactionId();
	Oid			scanIdx;
	Relation	rel = open_columnar_table("free_space", AccessShareLock);
	TupleDesc	td = RelationGetDescr(rel);
	Snapshot	snap = RegisterSnapshot(GetLatestSnapshot());
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	bool		safe = true;

	ScanKeyInit(&key[0], Anum_free_space_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	scanIdx = pgcolumnar_scan_index_oid(rel, "free_space_pkey");
	scan = catalog_beginscan(rel, scanIdx, OidIsValid(scanIdx), snap, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		uint64		off = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_free_space_file_offset, td, &isnull));
		FullTransactionId fxid = free_space_freed_xid(tuple, td, next);

		if (off < liveEnd)
			continue;
		if (!GlobalVisCheckRemovableFullXid(dataRel, fxid))
		{
			safe = false;
			break;
		}
		if (FullTransactionIdFollows(fxid, *newestFreedXid))
			*newestFreedXid = fxid;
	}
	systable_endscan(scan);
	UnregisterSnapshot(snap);
	table_close(rel, AccessShareLock);
	return safe;
}

/*
 * PgColumnarDeleteFreeSpaceAtOrAbove
 *		Physical end-truncation: drop every free_space row for this storage whose
 *		offset is at or above liveEnd. Those ranges are being physically removed
 *		from the file, so they must no longer appear as reusable space. The caller
 *		holds AccessExclusiveLock and has verified the tail is safe.
 */
void
PgColumnarDeleteFreeSpaceAtOrAbove(uint64 storageId, uint64 liveEnd)
{
	Oid			scanIdx;
	Relation	rel = open_columnar_table("free_space", RowExclusiveLock);
	TupleDesc	td = RelationGetDescr(rel);
	Snapshot	snap = RegisterSnapshot(GetLatestSnapshot());
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	List	   *tids = NIL;
	ListCell   *lc;

	ScanKeyInit(&key[0], Anum_free_space_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	scanIdx = pgcolumnar_scan_index_oid(rel, "free_space_pkey");
	scan = catalog_beginscan(rel, scanIdx, OidIsValid(scanIdx), snap, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		uint64		off = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_free_space_file_offset, td, &isnull));

		if (off >= liveEnd)
		{
			ItemPointer tid = palloc(sizeof(ItemPointerData));

			*tid = tuple->t_self;
			tids = lappend(tids, tid);
		}
	}
	systable_endscan(scan);

	foreach(lc, tids)
		CatalogTupleDelete(rel, (ItemPointer) lfirst(lc));

	UnregisterSnapshot(snap);
	table_close(rel, RowExclusiveLock);
}

typedef struct FootRange
{
	uint64		off;
	uint64		end;
} FootRange;

static int
footrange_cmp(const void *a, const void *b)
{
	uint64		oa = ((const FootRange *) a)->off;
	uint64		ob = ((const FootRange *) b)->off;

	if (oa < ob)
		return -1;
	if (oa > ob)
		return 1;
	return 0;
}

/* append live row-group footprints for one storage to foots[] */
static void
collect_footprints(uint64 storageId, Snapshot snap, FootRange **foots,
				   int *nf, int *capf)
{
	List	   *rgs = PgColumnarReadRowGroupList(storageId, snap);
	ListCell   *lc;

	foreach(lc, rgs)
	{
		NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);

		if (rg->byteLength == 0)
			continue;
		if (*nf == *capf)
			*foots = repalloc(*foots, sizeof(FootRange) * (*capf *= 2));
		(*foots)[*nf].off = rg->fileOffset;
		(*foots)[*nf].end = rg->fileOffset + COLUMNAR_PAGE_ROUND_UP(rg->byteLength);
		(*nf)++;
	}
}

/*
 * Does [start, end) overlap any footprint? foots is sorted ascending by offset
 * and the footprints are non-overlapping (they tile live groups), so ends are
 * also ascending; the footprint with the largest offset below `end` has the
 * largest end among candidates, so one binary search plus one check settles it.
 */
static bool
range_overlaps_footprint(uint64 start, uint64 end, FootRange *foots, int nf)
{
	int			lo = 0;
	int			hi = nf;			/* find last index with off < end */

	while (lo < hi)
	{
		int			mid = (lo + hi) / 2;

		if (foots[mid].off < end)
			lo = mid + 1;
		else
			hi = mid;
	}
	/* lo is the count of footprints with off < end; check the last one's end */
	return lo > 0 && foots[lo - 1].end > start;
}

/*
 * PgColumnarReconcileFreeList
 *		Delete any free_space row (for the base or any projection storage of this
 *		relation) that overlaps a LIVE row-group footprint as-of the latest
 *		committed state.
 *
 *		Retirement is atomic on this catalog design (the row_group delete and the
 *		free_space insert are both transactional), so a normal aborted compaction
 *		leaves no stale entries. The one seam that remains is physical
 *		end-truncation: it lowers the metapage highwater (a non-transactional
 *		full-page-image write that persists on abort) while deleting free_space
 *		rows (transactional, which roll back). A crash in the narrow window between
 *		the highwater lowering and commit can therefore leave a lowered highwater
 *		with the trailing free rows restored; a later insert then places a live
 *		group over one of those ranges. Running this at the start of every reuse
 *		(compact_rewrite, recluster), under ShareUpdateExclusiveLock and before any
 *		PgColumnarAllocateFreeSpace, drops such an entry before it can be handed out
 *		on top of a live group. Inserts never reuse, so no stale entry is consumed
 *		between the crash and the next reuse.
 */
void
PgColumnarReconcileFreeList(Relation dataRel)
{
	uint64		base = PgColumnarStorageId(dataRel);
	List	   *projs = PgColumnarListProjections(base);
	ListCell   *lc;
	Snapshot	snap;
	FootRange  *foots;
	int			nf = 0;
	int			capf = 64;
	Relation	fsrel;
	Oid			fsIdx;
	TupleDesc	td;
	List	   *storages = NIL;
	List	   *tids = NIL;

	foots = palloc(sizeof(FootRange) * capf);
	snap = RegisterSnapshot(GetLatestSnapshot());

	/* live footprints and the storage id set (base + distinct projections). Store
	 * storage ids as heap uint64s, not stuffed into pointers, so an id > 2^32 is
	 * safe on 32-bit builds (matches pgcolumnar_end_truncation_storages). */
	collect_footprints(base, snap, &foots, &nf, &capf);
	{
		uint64	   *s = palloc(sizeof(uint64));

		*s = base;
		storages = lappend(storages, s);
	}
	foreach(lc, projs)
	{
		PgColumnarProjection *p = (PgColumnarProjection *) lfirst(lc);

		if (p->projStorageId != base)
		{
			uint64	   *s = palloc(sizeof(uint64));

			collect_footprints(p->projStorageId, snap, &foots, &nf, &capf);
			*s = p->projStorageId;
			storages = lappend(storages, s);
		}
	}

	/* sort once so each free row is checked with a binary search, not a linear
	 * scan of every footprint (this runs on every reuse op, usually purging
	 * nothing) */
	qsort(foots, nf, sizeof(FootRange), footrange_cmp);

	fsrel = open_columnar_table("free_space", RowExclusiveLock);
	fsIdx = pgcolumnar_scan_index_oid(fsrel, "free_space_pkey");
	td = RelationGetDescr(fsrel);
	foreach(lc, storages)
	{
		uint64		sid = *(uint64 *) lfirst(lc);
		ScanKeyData key[1];
		SysScanDesc scan;
		HeapTuple	tuple;

		ScanKeyInit(&key[0], Anum_free_space_storage_id, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum((int64) sid));
		/*
		 * storage_id leads free_space_pkey. The loop tests each row against the
		 * footprints independently and collects tids, deleting only after every
		 * scan has finished, so index order rather than heap order changes
		 * nothing about which rows are collected (#1207).
		 */
		scan = catalog_beginscan(fsrel, fsIdx, OidIsValid(fsIdx), snap, 1, key);
		while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
		{
			bool		isnull;
			uint64		off = (uint64) DatumGetInt64(
				heap_getattr(tuple, Anum_free_space_file_offset, td, &isnull));
			uint64		len = (uint64) DatumGetInt64(
				heap_getattr(tuple, Anum_free_space_byte_length, td, &isnull));

			if (range_overlaps_footprint(off, off + len, foots, nf))
			{
				ItemPointer tid = palloc(sizeof(ItemPointerData));

				*tid = tuple->t_self;
				tids = lappend(tids, tid);
			}
		}
		systable_endscan(scan);
	}

	foreach(lc, tids)
		CatalogTupleDelete(fsrel, (ItemPointer) lfirst(lc));
	if (tids != NIL)
		CommandCounterIncrement();

	table_close(fsrel, RowExclusiveLock);
	UnregisterSnapshot(snap);
	list_free_deep(storages);
	list_free_deep(tids);
	pfree(foots);
}

/*
 * PgColumnarRetireFullyDeletedGroups
 *		Online compaction (Phase F3a, lazy path): retire every row group that is
 *		fully deleted as-of oldestXmin. Safe under ShareUpdateExclusiveLock,
 *		concurrent with readers and writers. Returns the number of groups retired.
 */
int64
PgColumnarRetireFullyDeletedGroups(Relation rel)
{
	uint64		storageId = PgColumnarStorageId(rel);
	TransactionId oldestXmin = PgColumnarOldestXmin(rel);
	List	   *groups = PgColumnarComputeFullyDeletedGroups(storageId, oldestXmin);
	ListCell   *lc;
	List	   *freed = NIL;
	int64		retired = 0;

	foreach(lc, groups)
	{
		PgColumnarRetireGroup(storageId, *(uint64 *) lfirst(lc), &freed);
		retired++;
	}
	PgColumnarRecordFreedRanges(storageId, freed);
	return retired;
}



/*
 * The value that attr points to in TOAST, still compressed if it is stored so, or
 * NULL when not every chunk is there.
 */
static struct varlena *
dv_toast_read(struct varlena *attr)
{
	struct varatt_external ptr;
	struct varlena *result;
	Relation	toastrel;
	Relation   *idx;
	int			nidx;
	int			valid;
	ScanKeyData key[1];
	SnapshotData snap;
	SysScanDesc scan;
	HeapTuple	tup;
	int32		size;
	int32		done = 0;
	int32		next = 0;

	VARATT_EXTERNAL_GET_POINTER(ptr, attr);
	size = VARATT_EXTERNAL_GET_EXTSIZE(ptr);
	result = (struct varlena *) palloc(size + VARHDRSZ);
	if (VARATT_EXTERNAL_IS_COMPRESSED(ptr))
		SET_VARSIZE_COMPRESSED(result, size + VARHDRSZ);
	else
		SET_VARSIZE(result, size + VARHDRSZ);

	memset(&snap, 0, sizeof(snap));
	snap.snapshot_type = SNAPSHOT_TOAST;
	toastrel = table_open(ptr.va_toastrelid, AccessShareLock);
	valid = toast_open_indexes(toastrel, AccessShareLock, &idx, &nidx);
	ScanKeyInit(&key[0], (AttrNumber) 1, BTEqualStrategyNumber, F_OIDEQ,
				ObjectIdGetDatum(ptr.va_valueid));
	scan = systable_beginscan_ordered(toastrel, idx[valid], &snap, 1, key);
	while ((tup = systable_getnext_ordered(scan, ForwardScanDirection)) != NULL)
	{
		bool		isnull;
		int32		seq = DatumGetInt32(heap_getattr(tup, 2, RelationGetDescr(toastrel), &isnull));
		struct varlena *chunk = (struct varlena *)
			DatumGetPointer(heap_getattr(tup, 3, RelationGetDescr(toastrel), &isnull));
		int32		len = (int32) VARSIZE_ANY_EXHDR(chunk);

		if (seq != next || len != Min((int32) TOAST_MAX_CHUNK_SIZE, size - done))
			break;
		memcpy(VARDATA(result) + done, VARDATA_ANY(chunk), len);
		done += len;
		next++;
	}
	systable_endscan_ordered(scan);
	toast_close_indexes(idx, nidx, AccessShareLock);
	table_close(toastrel, AccessShareLock);
	if (done == size)
		return result;
	pfree(result);
	return NULL;
}

/*
 * dv_mask
 *		DatumGetByteaP for a mask in a delete_vector tuple. NULL when the tuple's
 *		writer has rolled back (#2753).
 *
 *		A dirty read, and a SERIALIZABLE fetch that looks for the writer of a row,
 *		read the version of a writer that is still open. It can roll back at any
 *		moment. No snapshot keeps the TOAST of its version then, so a vacuum can
 *		remove that before or while it is read here, and the version itself can
 *		outlive it. So let chunks be missing, and ask how the writer ended after the
 *		read: to ask before it is too early. A version like that was never there.
 *
 *		With endpoint, the caller is the planner's look at the end of an index
 *		(#2759). Its snapshot returns each version that no vacuum could remove when
 *		it was judged, so also one that a committed writer has replaced or deleted.
 *		Once the last snapshot that sees it ends, a vacuum can remove its TOAST
 *		while it is read here. NULL then too: the version that replaced it holds its
 *		marks. When an online rewrite retired the row group, the version was deleted
 *		and nothing replaced it. To skip it is right there as well, since this look
 *		only feeds an estimate. A writer that is still open at this look is not
 *		before the caller's own snapshot, which then keeps the TOAST.
 */
static bytea *
dv_mask(HeapTuple tuple, Datum mask, bool endpoint)
{
	struct varlena *attr = (struct varlena *) DatumGetPointer(mask);
	TransactionId xmin = HeapTupleHeaderGetXmin(tuple->t_data);
	struct varlena *stored;
	bytea	   *result;
	bool		replaced = endpoint &&
		!(tuple->t_data->t_infomask & HEAP_XMAX_INVALID) &&
		!HEAP_XMAX_IS_LOCKED_ONLY(tuple->t_data->t_infomask) &&
		TransactionIdDidCommit(HeapTupleHeaderGetUpdateXid(tuple->t_data));

	if (!VARATT_IS_EXTERNAL_ONDISK(attr) || TransactionIdIsCurrentTransactionId(xmin) ||
		(!replaced && TransactionIdDidCommit(xmin)))
		return DatumGetByteaP(mask);
	stored = dv_toast_read(attr);
	if (TransactionIdDidAbort(xmin) || (stored == NULL && replaced))
		return NULL;
	if (stored == NULL)
		return DatumGetByteaP(mask);	/* damaged: let core say so */
	result = DatumGetByteaP(PointerGetDatum(stored));
	if (result != stored)
		pfree(stored);
	return result;
}

/*
 * One delete_vector tuple as DeleteVectorMetadata, palloc'd. NULL when its writer
 * has rolled back, which can only be for a writer that the caller saw as open, and,
 * with endpoint, when a vacuum removed a replaced version (dv_mask).
 */
static DeleteVectorMetadata *
dv_tuple_meta_ex(HeapTuple tuple, TupleDesc tupdesc, uint64 stripeId, bool endpoint)
{
	DeleteVectorMetadata *rm = palloc0(sizeof(DeleteVectorMetadata));
	bool		isnull;
	Datum		bitmapDatum;

	rm->groupNumber = stripeId;
	rm->deletedCount = DatumGetInt32(
		heap_getattr(tuple, Anum_delete_vector_deleted_count, tupdesc, &isnull));

	bitmapDatum = heap_getattr(tuple, Anum_delete_vector_bitmap, tupdesc, &isnull);
	if (!isnull)
	{
		bytea	   *bitmapb = dv_mask(tuple, bitmapDatum, endpoint);

		if (bitmapb == NULL)
		{
			pfree(rm);
			return NULL;
		}
		rm->bitmapLen = VARSIZE(bitmapb) >= VARHDRSZ ?
			(uint32) (VARSIZE(bitmapb) - VARHDRSZ) : 0;
		rm->bitmap = palloc(rm->bitmapLen + 1);
		memcpy(rm->bitmap, VARDATA(bitmapb), rm->bitmapLen);
		if ((Pointer) bitmapb != DatumGetPointer(bitmapDatum))
			pfree(bitmapb);
	}
	else
	{
		rm->bitmap = NULL;
		rm->bitmapLen = 0;
	}
	return rm;
}

static DeleteVectorMetadata *
dv_tuple_meta(HeapTuple tuple, TupleDesc tupdesc, uint64 stripeId)
{
	return dv_tuple_meta_ex(tuple, tupdesc, stripeId, false);
}

static bool
dv_has_bit(const DeleteVectorMetadata *rm, uint64 bit)
{
	return bit / 8 < rm->bitmapLen && (((uint8) rm->bitmap[bit / 8]) & (1 << (bit % 8))) != 0;
}

/* dst |= src, dst growing to src's length */
static void
dv_bits_or(DeleteVectorMetadata *dst, const DeleteVectorMetadata *src)
{
	uint32		i;

	if (src->bitmapLen > dst->bitmapLen)
	{
		char	   *grown = palloc0(src->bitmapLen + 1);

		if (dst->bitmapLen > 0)
			memcpy(grown, dst->bitmap, dst->bitmapLen);
		dst->bitmap = grown;
		dst->bitmapLen = src->bitmapLen;
	}
	for (i = 0; i < src->bitmapLen; i++)
		dst->bitmap[i] |= src->bitmap[i];
}

/*
 * Where this transaction's newest version of a group's delete_vector row is (#2651).
 *
 * Each statement that deletes writes a new version, and the older ones stay until the
 * transaction ends. An index scan for the key passes over all of them, so a loop of
 * one-row DELETEs got slower with each. No other transaction can write the row while
 * this one holds a version of it, so a version found here, and still visible to
 * SnapshotSelf, is the only one that is.
 *
 * A subtransaction's abort forgets everything, because its versions are dead and the
 * next one can be built on another committed version. So does a rewrite of the catalog
 * table, which moves its rows.
 */
typedef struct DvOwnKey
{
	uint64		storageId;
	uint64		groupNumber;
} DvOwnKey;

typedef struct DvOwnRow
{
	DvOwnKey	key;			/* must be first */
	ItemPointerData tid;		/* this transaction's newest version */
	ItemPointerData baseTid;	/* the committed version it was built on */
	bool		hasBase;
	bool		complete;		/* no committed version but the base matters */
} DvOwnRow;

static HTAB *DvOwnRows = NULL;
static MemoryContext DvOwnCx = NULL;
static Oid	DvOwnFile = InvalidOid;

/* at the end of the transaction, and when a subtransaction aborts */
void
PgColumnarDvOwnForget(void)
{
	if (DvOwnCx != NULL)
		MemoryContextDelete(DvOwnCx);
	DvOwnCx = NULL;
	DvOwnRows = NULL;
}

static DvOwnRow *
dv_own_find(Relation rel, uint64 storageId, uint64 groupNumber)
{
	DvOwnKey	key;

	if (DvOwnRows == NULL)
		return NULL;
	if (DvOwnFile != rel->rd_rel->relfilenode)
	{
		PgColumnarDvOwnForget();
		return NULL;
	}
	key.storageId = storageId;
	key.groupNumber = groupNumber;
	return hash_search(DvOwnRows, &key, HASH_FIND, NULL);
}

/*
 * The version at tid, a copy, when it is this group's row and `snapshot` sees it.
 * NULL otherwise.
 */
static HeapTuple
dv_own_fetch(Relation rel, ItemPointer tid, uint64 storageId, uint64 groupNumber,
			 Snapshot snapshot)
{
	HeapTupleData tup;
	Buffer		buf;
	HeapTuple	result = NULL;
	bool		isnull;

	tup.t_self = *tid;
	if (!heap_fetch(rel, snapshot, &tup, &buf, false))
		return NULL;
	if ((uint64) DatumGetInt64(heap_getattr(&tup, Anum_delete_vector_storage_id,
											RelationGetDescr(rel), &isnull)) == storageId &&
		(uint64) DatumGetInt64(heap_getattr(&tup, Anum_delete_vector_group_number,
											RelationGetDescr(rel), &isnull)) == groupNumber)
		result = heap_copytuple(&tup);
	ReleaseBuffer(buf);
	return result;
}

/*
 * Remember the version just written. For a group with no entry yet, one scan over
 * every version finds the committed one that this transaction's are built on.
 */
static void
dv_own_note(Relation rel, Oid dvIdx, ScanKey key, uint64 storageId,
			uint64 groupNumber, ItemPointer tid)
{
	DvOwnRow   *row = dv_own_find(rel, storageId, groupNumber);
	DvOwnKey	k;

	if (row == NULL)
	{
		SysScanDesc scan;
		HeapTuple	tuple;
		ItemPointerData base;
		int			bases = 0;
		int			others = 0;

		scan = catalog_beginscan(rel, dvIdx, OidIsValid(dvIdx), SnapshotAny, 2, key);
		while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
		{
			BufferHeapTupleTableSlot *bslot = (BufferHeapTupleTableSlot *) scan->slot;

			LockBuffer(bslot->buffer, BUFFER_LOCK_SHARE);
			if (!TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetXmin(tuple->t_data)))
			{
				if (!(tuple->t_data->t_infomask & HEAP_XMAX_INVALID) &&
					!HEAP_XMAX_IS_LOCKED_ONLY(tuple->t_data->t_infomask) &&
					TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetUpdateXid(tuple->t_data)))
				{
					base = tuple->t_self;
					bases++;
				}
				else
					others++;
			}
			LockBuffer(bslot->buffer, BUFFER_LOCK_UNLOCK);
		}
		systable_endscan(scan);

		if (DvOwnRows == NULL)
		{
			HASHCTL		ctl;

			DvOwnCx = AllocSetContextCreate(TopTransactionContext,
											"columnar own delete vectors",
											ALLOCSET_SMALL_SIZES);
			memset(&ctl, 0, sizeof(ctl));
			ctl.keysize = sizeof(DvOwnKey);
			ctl.entrysize = sizeof(DvOwnRow);
			ctl.hcxt = DvOwnCx;
			DvOwnRows = hash_create("columnar own delete vectors", 64, &ctl,
									HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
			DvOwnFile = rel->rd_rel->relfilenode;
		}
		memset(&k, 0, sizeof(k));
		k.storageId = storageId;
		k.groupNumber = groupNumber;
		row = hash_search(DvOwnRows, &k, HASH_ENTER, NULL);
		row->hasBase = (bases == 1);
		if (row->hasBase)
			row->baseTid = base;
		/* a snapshot that sees the base sees no version before it */
		row->complete = (bases == 1 || (bases == 0 && others == 0));
	}
	row->tid = *tid;
}

/*
 * dv_read_own_newest
 *		What dv_read_own_writer returns, without its walk over every version: true
 *		when the snapshot sees both this transaction's newest version and the
 *		committed one it was built on. Then it sees nothing else. Not for
 *		SERIALIZABLE, whose conflict checks need the walk.
 */
static bool
dv_read_own_newest(Relation rel, uint64 storageId, uint64 groupNumber,
				   Snapshot snapshot, List **result)
{
	DvOwnRow   *row = dv_own_find(rel, storageId, groupNumber);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	HeapTuple	tuple;
	DeleteVectorMetadata *own;
	DeleteVectorMetadata *base = NULL;

	if (row == NULL || !row->complete || IsolationIsSerializable())
		return false;
	if (row->hasBase)
	{
		TransactionId xmin;

		tuple = dv_own_fetch(rel, &row->baseTid, storageId, groupNumber, SnapshotAny);
		if (tuple == NULL)
			return false;
		xmin = HeapTupleHeaderGetXmin(tuple->t_data);
		if (XidInMVCCSnapshot(xmin, snapshot) || !TransactionIdDidCommit(xmin))
			return false;
		base = dv_tuple_meta(tuple, tupdesc, groupNumber);
	}
	tuple = dv_own_fetch(rel, &row->tid, storageId, groupNumber, snapshot);
	if (tuple == NULL)
		return false;
	own = dv_tuple_meta(tuple, tupdesc, groupNumber);
	if (base != NULL)
	{
		uint32		i;

		for (i = 0; i < Min(own->bitmapLen, base->bitmapLen); i++)
			own->bitmap[i] &= ~base->bitmap[i];
		own->deletedCount = (int) pg_popcount(own->bitmap, (int) own->bitmapLen);
		*result = lappend(*result, base);
	}
	*result = lappend(*result, own);
	return true;
}

/*
 * dv_read_own_writer
 *		The group's marks as an MVCC snapshot of a transaction that may have
 *		written them itself (#2609).
 *
 *		A flush ORs the group's stored marks into its own and writes the result
 *		as its version of the group's one delete_vector row. Under SnapshotSelf
 *		(PgColumnarUpsertDeleteVector), the stored row is the latest committed
 *		one, E, even when this transaction's snapshot predates it. So this
 *		transaction's version carries marks of transactions its snapshot does
 *		not see. And its snapshot sees two versions of the row: its own, and
 *		the committed one before E's writer, whose deleter it does not see. An
 *		MVCC index scan returns only the first visible member of a HOT chain,
 *		that older one, and this transaction's own marks were lost.
 *
 *		So every version is read here, and the snapshot is given:
 *		- the committed versions it sees;
 *		- E, when E's writer is visible to it. This transaction deleted E, so E
 *		  is not visible to a later command of its own, which must still see
 *		  every mark in it;
 *		- its own visible version, without E's marks: what is left are the
 *		  marks this transaction made. No other transaction can write the row
 *		  while this one holds its version, so E is the base of all of them.
 */
static List *
dv_read_own_writer(Relation rel, Oid dvIdx, ScanKey key, Snapshot snapshot,
				   uint64 stripeId)
{
	TupleDesc	tupdesc = RelationGetDescr(rel);
	SysScanDesc scan;
	HeapTuple	tuple;
	List	   *result = NIL;
	DeleteVectorMetadata *own = NULL;
	DeleteVectorMetadata *base = NULL;
	bool		ownMerged = false;

	/*
	 * At SERIALIZABLE, a read must also report the writers of marks that this
	 * snapshot does not see. The scan below reports nothing. So read once as any
	 * other reader does, for the reports alone.
	 */
	if (IsolationIsSerializable())
	{
		scan = catalog_beginscan(rel, dvIdx, OidIsValid(dvIdx), snapshot, 2, key);
		while (HeapTupleIsValid(catalog_getnext(scan)))
			;
		systable_endscan(scan);
	}

	scan = catalog_beginscan(rel, dvIdx, OidIsValid(dvIdx), SnapshotAny, 2, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		BufferHeapTupleTableSlot *bslot = (BufferHeapTupleTableSlot *) scan->slot;
		bool		visible;
		bool		ownXmin;
		bool		builtOn = false;
		bool		baseSeen = false;
		TransactionId xmin;

		/*
		 * One lock for both questions. A transaction that writes the row many
		 * times leaves a version each time, and every read visits all of them.
		 */
		LockBuffer(bslot->buffer, BUFFER_LOCK_SHARE);
		visible = HeapTupleSatisfiesVisibility(tuple, snapshot, bslot->buffer);
		xmin = HeapTupleHeaderGetXmin(tuple->t_data);
		ownXmin = TransactionIdIsCurrentTransactionId(xmin);
		if (!ownXmin &&
			!(tuple->t_data->t_infomask & HEAP_XMAX_INVALID) &&
			!HEAP_XMAX_IS_LOCKED_ONLY(tuple->t_data->t_infomask))
			builtOn = TransactionIdIsCurrentTransactionId(
				HeapTupleHeaderGetUpdateXid(tuple->t_data));
		LockBuffer(bslot->buffer, BUFFER_LOCK_UNLOCK);

		/* E is committed: SnapshotSelf, which the upsert read it with, saw it */
		if (builtOn)
			baseSeen = !XidInMVCCSnapshot(xmin, snapshot) &&
				TransactionIdDidCommit(xmin);

		if (ownXmin)
		{
			if (visible)
			{
				DeleteVectorMetadata *rm = dv_tuple_meta(tuple, tupdesc, stripeId);

				if (own == NULL)
					own = rm;
				else
				{
					dv_bits_or(own, rm);
					ownMerged = true;
				}
			}
			continue;
		}
		if (builtOn)
		{
			DeleteVectorMetadata *rm = dv_tuple_meta(tuple, tupdesc, stripeId);

			if (base == NULL)
				base = rm;
			else
				dv_bits_or(base, rm);
			if (baseSeen && !visible)
				result = lappend(result, dv_tuple_meta(tuple, tupdesc, stripeId));
		}
		if (visible)
			result = lappend(result, dv_tuple_meta(tuple, tupdesc, stripeId));
	}
	systable_endscan(scan);

	if (own != NULL)
	{
		if (base != NULL)
		{
			uint32		i;

			for (i = 0; i < Min(own->bitmapLen, base->bitmapLen); i++)
				own->bitmap[i] &= ~base->bitmap[i];
		}
		/* the stored count is right unless bits were taken out or ORed in */
		if (base != NULL || ownMerged)
			own->deletedCount = (int) pg_popcount(own->bitmap, (int) own->bitmapLen);
		result = lappend(result, own);
	}
	return result;
}

/*
 * dv_getnext
 *		systable_getnext, except that a test can pause it between an index entry
 *		and the row the entry leads to (#2721), as index_getnext_slot reads them.
 */
static HeapTuple
dv_getnext(SysScanDesc scan)
{
	IndexScanDesc iscan = scan->iscan;

	if (pgcolumnar_row_lock_count_hold != PGCOLUMNAR_COUNT_HOLD_MARKROW || iscan == NULL ||
		catalog_scan_is_serializable(scan))
		return catalog_getnext(scan);
	for (;;)
	{
		bool		shouldFree;

		if (!iscan->xs_heap_continue)
		{
			if (index_getnext_tid(iscan, ForwardScanDirection) == NULL)
				return NULL;
			PgColumnarRowCountHold(PGCOLUMNAR_COUNT_HOLD_MARKROW);
		}
		if (index_fetch_heap(iscan, scan->slot))
			return ExecFetchSlotHeapTuple(scan->slot, false, &shouldFree);
	}
}

/*
 * dv_any_committed
 *		Has the group a delete_vector row that is committed now? One MVCC
 *		snapshot sees one version of the row, wherever an update has put it.
 */
static bool
dv_any_committed(Relation rel, Oid dvIdx, ScanKeyData *key)
{
	Snapshot	now = RegisterSnapshot(GetLatestSnapshot());
	SysScanDesc scan = catalog_beginscan(rel, dvIdx, OidIsValid(dvIdx), now, 2, key);
	bool		found = HeapTupleIsValid(catalog_getnext(scan));

	systable_endscan(scan);
	UnregisterSnapshot(now);
	return found;
}

/*
 * PgColumnarReadDeleteVectorList
 *		Read all delete_vector rows for a stripe (spec 7.5). Returns a list of
 *		DeleteVectorMetadata* allocated in the current memory context.
 */
List *
PgColumnarReadDeleteVectorList(uint64 storageId, uint64 stripeId, Snapshot snapshot)
{
	return PgColumnarReadDeleteVectorListEx(storageId, stripeId, snapshot, NULL);
}

/*
 * PgColumnarReadDeleteVectorListEx
 *		The same. *sawEntry tells whether the index had an entry for the group,
 *		even one whose row the snapshot does not see. Only a caller whose
 *		statement holds a snapshot may ask: a version replaced or deleted since
 *		then keeps its entry, so no entry means that the group had no marks when
 *		the index was read (jdatcmd, #2721). Where that cannot be told, it is true.
 */
List *
PgColumnarReadDeleteVectorListEx(uint64 storageId, uint64 stripeId, Snapshot snapshot,
								 bool *sawEntry)
{
	bool		entry = true;
	Relation	rel = open_columnar_table("delete_vector", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[2];
	SysScanDesc scan;
	HeapTuple	tuple;
	List	   *result = NIL;
	Oid			dvIdx = pgcolumnar_index_oid("delete_vector_pkey");

	ScanKeyInit(&key[0], Anum_delete_vector_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_delete_vector_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) stripeId));

	/*
	 * An MVCC snapshot of a transaction that has an xid may have written the
	 * marks itself (#2609). One without an xid has written nothing.
	 */
	if (snapshot != NULL && snapshot->snapshot_type == SNAPSHOT_MVCC &&
		TransactionIdIsValid(GetTopTransactionIdIfAny()))
	{
		if (!dv_read_own_newest(rel, storageId, stripeId, snapshot, &result))
			result = dv_read_own_writer(rel, dvIdx, key, snapshot, stripeId);
		table_close(rel, AccessShareLock);
		return result;
	}

	/* this transaction's own version is the only one these snapshots see (#2651) */
	if (snapshot != NULL && (snapshot->snapshot_type == SNAPSHOT_SELF ||
							 snapshot->snapshot_type == SNAPSHOT_DIRTY))
	{
		DvOwnRow   *row = dv_own_find(rel, storageId, stripeId);

		if (row != NULL &&
			(tuple = dv_own_fetch(rel, &row->tid, storageId, stripeId, snapshot)) != NULL)
		{
			DeleteVectorMetadata *rm = dv_tuple_meta(tuple, tupdesc, stripeId);

			if (snapshot->snapshot_type == SNAPSHOT_DIRTY)
				rm->dirtyXmin = snapshot->xmin;
			table_close(rel, AccessShareLock);
			return lappend(result, rm);
		}
	}

reread:
	scan = catalog_beginscan(rel, dvIdx, OidIsValid(dvIdx), snapshot, 2, key);
	if (scan->iscan != NULL)
		ItemPointerSetInvalid(&scan->iscan->xs_heaptid);	/* not set by core */
	while (HeapTupleIsValid(tuple = dv_getnext(scan)))
	{
		DeleteVectorMetadata *rm = dv_tuple_meta_ex(tuple, tupdesc, stripeId,
													snapshot != NULL &&
													snapshot->snapshot_type == SNAPSHOT_NON_VACUUMABLE);

		if (rm == NULL)
			continue;			/* gone meanwhile (#2753, #2759) */

		/*
		 * HeapTupleSatisfiesDirty judged this tuple just now and left its
		 * in-progress inserter in the snapshot; the next tuple resets it (#2390).
		 */
		if (snapshot != NULL && snapshot->snapshot_type == SNAPSHOT_DIRTY)
			rm->dirtyXmin = snapshot->xmin;
		result = lappend(result, rm);
	}
	if (sawEntry != NULL)
	{
		entry = scan->iscan == NULL || ItemPointerIsValid(&scan->iscan->xs_heaptid);
#if PG_VERSION_NUM < 170000
		/* a vacuum may then remove what an old snapshot needs */
		if (OldSnapshotThresholdActive())
			entry = true;
#endif
		*sawEntry = entry;
	}
	systable_endscan(scan);

	/*
	 * #2721: a version that a dirty snapshot returned was the current one when it
	 * was read. That it returned none proves nothing: another writer's commit can
	 * replace the row after its index entry was read, and the new version has an
	 * entry of its own that this scan did not see. So ask again, with a snapshot
	 * that cannot miss it. Without any entry there was nothing to replace, and
	 * most groups have no marks: they pay for no second read.
	 */
	if (result == NIL && entry && snapshot != NULL &&
		snapshot->snapshot_type == SNAPSHOT_DIRTY &&
		dv_any_committed(rel, dvIdx, key))
	{
		CHECK_FOR_INTERRUPTS();
		goto reread;
	}
	table_close(rel, AccessShareLock);

	return result;
}

/*
 * PgColumnarReadDeleteVectorListQuiet
 *		PgColumnarReadDeleteVectorList without a report to SSI (#2724). For a
 *		writer that asks whether its row is still live, as heap's update does, and
 *		for a caller that reports by row with PgColumnarMarksUnseen.
 */
List *
PgColumnarReadDeleteVectorListQuiet(uint64 storageId, uint64 groupNumber, Snapshot snapshot)
{
	List	   *result;
	bool		before = catalogQuiet;

	catalogQuiet = true;
	PG_TRY();
	{
		result = PgColumnarReadDeleteVectorList(storageId, groupNumber, snapshot);
	}
	PG_FINALLY();
	{
		catalogQuiet = before;
	}
	PG_END_TRY();
	return result;
}

/*
 * PgColumnarReadForEstimate
 *		The storage's row groups and its count of deleted rows, for the planner.
 *		An estimate is no read of the query, so nothing is reported to SSI.
 */
List *
PgColumnarReadForEstimate(uint64 storageId, Snapshot snapshot, uint64 *deleted)
{
	List	   *result;
	bool		before = catalogQuiet;

	catalogQuiet = true;
	PG_TRY();
	{
		result = read_row_groups(storageId, NULL, snapshot);
		*deleted = PgColumnarStorageDeletedCount(storageId, snapshot);
	}
	PG_FINALLY();
	{
		catalogQuiet = before;
	}
	PG_END_TRY();
	return result;
}

/*
 * Who would HeapCheckForSerializableConflictOut report for this version? The
 * caller holds the buffer lock.
 */
static TransactionId
conflict_out_xid(HeapTuple tuple, bool visible, Buffer buffer)
{
	TransactionId xid = InvalidTransactionId;

	switch (HeapTupleSatisfiesVacuum(tuple, TransactionXmin, buffer))
	{
		case HEAPTUPLE_LIVE:
			if (!visible)
				xid = HeapTupleHeaderGetXmin(tuple->t_data);
			break;
		case HEAPTUPLE_RECENTLY_DEAD:
		case HEAPTUPLE_DELETE_IN_PROGRESS:
			xid = visible ? HeapTupleHeaderGetUpdateXid(tuple->t_data) :
				HeapTupleHeaderGetXmin(tuple->t_data);
			break;
		case HEAPTUPLE_INSERT_IN_PROGRESS:
			xid = HeapTupleHeaderGetXmin(tuple->t_data);
			break;
		case HEAPTUPLE_DEAD:
			break;
	}
	if (!TransactionIdIsNormal(xid) || TransactionIdPrecedes(xid, TransactionXmin) ||
		TransactionIdIsCurrentTransactionId(xid))
		return InvalidTransactionId;
	xid = SubTransGetTopmostTransaction(xid);
	return TransactionIdPrecedes(xid, TransactionXmin) ? InvalidTransactionId : xid;
}

static int
unseen_version_cmp(const void *a, const void *b)
{
	int32		x = ((const PgColumnarUnseenVersion *) a)->count;
	int32		y = ((const PgColumnarUnseenVersion *) b)->count;

	return x < y ? -1 : x > y ? 1 : 0;
}

/*
 * PgColumnarMarksUnseen
 *		Which versions of a group's marks does snapshot not see, and who wrote
 *		each (#2724)? Fills *out for PgColumnarReportUnseenMark, in the current
 *		memory context.
 *
 *		A flush writes the marks it found and its own, so each version holds the
 *		bits of the one before. In order of their count, the first version that
 *		holds a row's bit is the one of the row's writer. A writer that replaced a
 *		version and left none, as a rewrite that retires the group does, concerns
 *		every row.
 *
 *		This does not read the marks of the unseen versions. A group of 150,000
 *		rows has 19 kB in each, and a join can come back to the group for each row.
 */
void
PgColumnarMarksUnseen(uint64 storageId, uint64 groupNumber, Snapshot snapshot,
					  PgColumnarUnseenMarks *out)
{
	Relation	rel = open_columnar_table("delete_vector", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	Oid			dvIdx = pgcolumnar_index_oid("delete_vector_pkey");
	ScanKeyData key[2];
	SysScanDesc scan;
	HeapTuple	tuple;
	int			allocated = 0;
	int			i;

	memset(out, 0, sizeof(*out));
	out->cx = CurrentMemoryContext;

	ScanKeyInit(&key[0], Anum_delete_vector_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_delete_vector_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) groupNumber));
	scan = systable_beginscan(rel, dvIdx, OidIsValid(dvIdx), SnapshotAny, 2, key);
	while (HeapTupleIsValid(tuple = systable_getnext(scan)))
	{
		Buffer		buffer = ((BufferHeapTupleTableSlot *) scan->slot)->buffer;
		bool		visible;
		TransactionId xmin;
		TransactionId xid;

		LockBuffer(buffer, BUFFER_LOCK_SHARE);
		visible = HeapTupleSatisfiesVisibility(tuple, snapshot, buffer);
		xmin = HeapTupleHeaderGetXmin(tuple->t_data);
		xid = conflict_out_xid(tuple, visible, buffer);
		LockBuffer(buffer, BUFFER_LOCK_UNLOCK);

		/*
		 * This transaction's own version also holds the marks of transactions that
		 * its snapshot does not see. They have versions of their own here.
		 */
		if (TransactionIdIsCurrentTransactionId(xmin))
			continue;
		if (visible)
		{
			DeleteVectorMetadata *rm = dv_tuple_meta(tuple, tupdesc, groupNumber);

			if (out->seen == NULL)
				out->seen = rm;
			else
				dv_bits_or(out->seen, rm);
			if (TransactionIdIsValid(xid))
				out->everyRow = lappend_oid(out->everyRow, xid);
		}
		else if (TransactionIdIsValid(xid))
		{
			PgColumnarUnseenVersion *v;
			bool		isnull;

			if (out->nversions == allocated)
			{
				allocated = Max(8, allocated * 2);
				out->versions = out->versions == NULL ?
					palloc(allocated * sizeof(PgColumnarUnseenVersion)) :
					repalloc_huge(out->versions, (Size) allocated * sizeof(PgColumnarUnseenVersion));
			}
			v = &out->versions[out->nversions++];
			v->at.tid = tuple->t_self;
			v->at.xmin = xmin;
			v->xid = xid;
			v->count = DatumGetInt32(heap_getattr(tuple, Anum_delete_vector_deleted_count,
												  tupdesc, &isnull));
			v->marks = NULL;
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	if (out->nversions > 1)
		qsort(out->versions, out->nversions, sizeof(PgColumnarUnseenVersion), unseen_version_cmp);
	if (out->everyRow != NIL)
		for (i = 0; i < out->nversions; i++)
			out->everyRow = list_delete_oid(out->everyRow, out->versions[i].xid);
}

/*
 * Does version i hold the mark of row bit? Keeps the marks it read while all that are
 * kept fit in work_mem. Sets *gone when the version's writer rolled back since the
 * list was made and a vacuum may have removed it, or its TOAST alone (dv_mask). No
 * vacuum removes another one, for a snapshot in use does not see it.
 */
static bool
unseen_version_has(PgColumnarUnseenMarks *unseen, int i, uint64 bit, bool *gone)
{
	PgColumnarUnseenVersion *v = &unseen->versions[i];
	DeleteVectorMetadata *rm = v->marks;
	bool		has;

	*gone = false;
	if (rm == NULL)
	{
		Relation	rel;
		MemoryContext oldcx;
		HeapTupleData tup;
		Buffer		buf;

		rel = open_columnar_table("delete_vector", AccessShareLock);
		oldcx = MemoryContextSwitchTo(unseen->cx);
		tup.t_self = v->at.tid;
		if (heap_fetch(rel, SnapshotAny, &tup, &buf, false))
		{
			if (HeapTupleHeaderGetXmin(tup.t_data) == v->at.xmin)
				rm = dv_tuple_meta(&tup, RelationGetDescr(rel), 0);
			ReleaseBuffer(buf);
		}
		MemoryContextSwitchTo(oldcx);
		table_close(rel, AccessShareLock);
		if (rm == NULL)
		{
			*gone = true;
			return false;
		}
		if (unseen->kept + rm->bitmapLen <= (Size) work_mem * 1024)
		{
			v->marks = rm;
			unseen->kept += rm->bitmapLen;
		}
	}
	has = dv_has_bit(rm, bit);
	if (v->marks == NULL)
	{
		if (rm->bitmap != NULL)
			pfree(rm->bitmap);
		pfree(rm);
	}
	return has;
}

/*
 * The first version that holds the mark of row bit, or -1. A version whose writer
 * rolled back says nothing: it also held the marks of the writers before it, so it
 * goes from the list, and the search starts again. One transaction can have left
 * several (jdatcmd, review of #2748).
 */
static int
unseen_version_find(PgColumnarUnseenMarks *unseen, uint64 bit)
{
	while (unseen->nversions > 0)
	{
		int			lo = 0;
		int			hi = unseen->nversions - 1;
		int			at = hi;
		bool		gone;

		if (!unseen_version_has(unseen, hi, bit, &gone) && !gone)
			return -1;
		while (!gone && lo < hi)
		{
			at = lo + (hi - lo) / 2;
			if (unseen_version_has(unseen, at, bit, &gone))
				hi = at;
			else
				lo = at + 1;
		}
		if (!gone)
			return lo;
		unseen->nversions--;
		memmove(&unseen->versions[at], &unseen->versions[at + 1],
				(unseen->nversions - at) * sizeof(PgColumnarUnseenVersion));
	}
	return -1;
}

/*
 * PgColumnarReportUnseenMark
 *		Report to SSI who marked row bit of the group, if anyone did, or who marked
 *		any row with PGCOLUMNAR_EVERY_ROW.
 */
void
PgColumnarReportUnseenMark(Relation rel, PgColumnarUnseenMarks *unseen,
						   uint64 bit, Snapshot snapshot)
{
	ListCell   *lc;
	int			i;

	foreach(lc, unseen->everyRow)
		CheckForSerializableConflictOut(rel, (TransactionId) lfirst_oid(lc), snapshot);
	if (bit == PGCOLUMNAR_EVERY_ROW)
	{
		for (i = 0; i < unseen->nversions; i++)
			CheckForSerializableConflictOut(rel, unseen->versions[i].xid, snapshot);
		return;
	}
	if (unseen->seen != NULL && dv_has_bit(unseen->seen, bit))
		return;
	i = unseen_version_find(unseen, bit);
	if (i >= 0)
		CheckForSerializableConflictOut(rel, unseen->versions[i].xid, snapshot);
}

/*
 * PgColumnarMarksNewest
 *		Find the version of a group's marks that nobody has replaced, for
 *		PgColumnarMarksUnchanged (#2724). False when there is none, or when its
 *		writer or its replacement has not ended. *any says whether the group has
 *		any version at all.
 */
bool
PgColumnarMarksNewest(uint64 storageId, uint64 groupNumber, PgColumnarMarksVersion *newest,
					  bool *any)
{
	Relation	rel = open_columnar_table("delete_vector", AccessShareLock);
	Oid			dvIdx = pgcolumnar_index_oid("delete_vector_pkey");
	ScanKeyData key[2];
	SysScanDesc scan;
	HeapTuple	tuple;
	bool		found = false;

	ScanKeyInit(&key[0], Anum_delete_vector_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_delete_vector_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) groupNumber));
	scan = systable_beginscan(rel, dvIdx, OidIsValid(dvIdx), SnapshotAny, 2, key);
	*any = false;
	while (HeapTupleIsValid(tuple = systable_getnext(scan)))
	{
		Buffer		buffer = ((BufferHeapTupleTableSlot *) scan->slot)->buffer;
		bool		replaced;
		TransactionId xmin;

		*any = true;
		LockBuffer(buffer, BUFFER_LOCK_SHARE);
		replaced = !(tuple->t_data->t_infomask & HEAP_XMAX_INVALID) &&
			!HEAP_XMAX_IS_LOCKED_ONLY(tuple->t_data->t_infomask);
		xmin = HeapTupleHeaderGetXmin(tuple->t_data);
		LockBuffer(buffer, BUFFER_LOCK_UNLOCK);
		if (replaced ||
			(!TransactionIdIsCurrentTransactionId(xmin) && !TransactionIdDidCommit(xmin)))
			continue;
		newest->tid = tuple->t_self;
		newest->xmin = xmin;
		found = true;
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return found;
}

/*
 * PgColumnarMarksUnchanged
 *		Is that version still the newest? A group has one delete_vector row, and
 *		a writer of marks replaces it, so an untouched version says that nobody
 *		has written marks since. The caller's snapshot is older than any
 *		replacement, so no vacuum can have removed a replaced version.
 */
bool
PgColumnarMarksUnchanged(const PgColumnarMarksVersion *newest)
{
	Relation	rel = open_columnar_table("delete_vector", AccessShareLock);
	HeapTupleData tup;
	Buffer		buf;
	bool		unchanged = false;

	tup.t_self = newest->tid;
	if (heap_fetch(rel, SnapshotAny, &tup, &buf, false))
	{
		LockBuffer(buf, BUFFER_LOCK_SHARE);
		unchanged = HeapTupleHeaderGetXmin(tup.t_data) == newest->xmin &&
			((tup.t_data->t_infomask & HEAP_XMAX_INVALID) ||
			 HEAP_XMAX_IS_LOCKED_ONLY(tup.t_data->t_infomask));
		LockBuffer(buf, BUFFER_LOCK_UNLOCK);
		ReleaseBuffer(buf);
	}
	table_close(rel, AccessShareLock);
	return unchanged;
}

/*
 * PgColumnarStorageHasDeleteVector
 *		True when the storage has any delete_vector row, i.e. at least one delete has
 *		been recorded. Used to decide whether the native zone-map-only aggregate
 *		is valid (it is only correct when no rows are deleted) or must fall back to
 *		a delete-applying scan (D6b).
 */
bool
PgColumnarStorageHasDeleteVector(uint64 storageId, Snapshot snapshot)
{
	Relation	rel = open_columnar_table("delete_vector", AccessShareLock);
	ScanKeyData key[1];
	SysScanDesc scan;
	bool		found;
	Oid			dvIdx = pgcolumnar_index_oid("delete_vector_pkey");

	ScanKeyInit(&key[0], Anum_delete_vector_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	scan = catalog_beginscan(rel, dvIdx, OidIsValid(dvIdx), snapshot, 1, key);
	found = HeapTupleIsValid(catalog_getnext(scan));
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return found;
}

/*
 * PgColumnarStorageDeletedCount
 *		Total rows marked deleted across the whole storage, read from
 *		delete_vector.deleted_count.
 *
 *		One index scan over the storage's delete_vector rows, summing a stored
 *		integer, rather than one scan and a bitmap walk per row group. The
 *		planner calls this on every plan of a columnar relation, so the cost is
 *		paid per plan and not per query.
 *
 *		deleted_count is the number of set bits in that row's bitmap, maintained
 *		where the bitmap is written, so summing it is exact rather than an
 *		approximation -- the unique index on (storage_id, group_number) means
 *		one row per group, so no two summands can count the same row.
 */
uint64
PgColumnarStorageDeletedCount(uint64 storageId, Snapshot snapshot)
{
	Relation	rel = open_columnar_table("delete_vector", AccessShareLock);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tup;
	TupleDesc	tupdesc = RelationGetDescr(rel);
	uint64		total = 0;
	Oid			dvIdx = pgcolumnar_index_oid("delete_vector_pkey");

	ScanKeyInit(&key[0], Anum_delete_vector_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	scan = catalog_beginscan(rel, dvIdx, OidIsValid(dvIdx), snapshot, 1, key);
	while (HeapTupleIsValid(tup = catalog_getnext(scan)))
	{
		bool		isnull;
		Datum		d = heap_getattr(tup, Anum_delete_vector_deleted_count,
									 tupdesc, &isnull);

		if (!isnull)
		{
			int32		n = DatumGetInt32(d);

			if (n > 0)
				total += (uint64) n;
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return total;
}

/*
 * delete_vector_chunk_lock_key
 *		Mix the identity of a chunk group into a 64-bit advisory-lock key. The
 *		triple (storage_id, stripe_id, chunk_id) uniquely names a chunk group
 *		(start_row_number is a function of the stripe and chunk), so it is the
 *		full key. A finalizing avalanche spreads the bits so distinct chunk
 *		groups almost never share a key; a collision only makes two unrelated
 *		chunk groups serialize needlessly, it never affects correctness.
 */
static uint64
delete_vector_chunk_lock_key(uint64 storageId, uint64 stripeId, int chunkId)
{
	uint64		h = 1469598103934665603UL;	/* FNV-1a 64-bit offset basis */

	h = (h ^ storageId) * 1099511628211UL;
	h = (h ^ stripeId) * 1099511628211UL;
	h = (h ^ (uint64) (uint32) chunkId) * 1099511628211UL;

	/* splitmix64/murmur3 finalizer for a good avalanche */
	h ^= h >> 33;
	h *= 0xff51afd7ed558ccdUL;
	h ^= h >> 33;
	h *= 0xc4ceb9fe1a85ec53UL;
	h ^= h >> 33;

	return h;
}

/*
 * delete_vector_lock_chunk_group
 *		Take a transaction-scoped exclusive lock covering one chunk group's
 *		delete_vector tuple, so that the read-modify-write in PgColumnarUpsertDeleteVector
 *		serializes against any concurrent deleter or updater touching the SAME
 *		chunk group, while deletes to different chunk groups still proceed
 *		concurrently. The lock is held until this transaction ends (commit or
 *		abort), which is required: a concurrent deleter that acquires the lock
 *		after us must not run its SnapshotSelf read until our merged tuple is
 *		committed and therefore visible to it.
 *
 *		An advisory lock tag is used because the delete_vector heap tuple to protect
 *		may not exist yet on the first delete of a chunk group; the key names
 *		the chunk group itself, so the first-insert race is serialized too. The
 *		lock is taken with a plain wait (deadlock-detector armed); callers must
 *		acquire chunk-group locks in a consistent global order (see
 *		delete_vector_flush_buffer) so two transactions cannot form an AB-BA cycle.
 */
/* -------------------------------------------------------------------------
 * The rewrite turnstile (#2185)
 *
 * recluster and compact_rewrite take every row-group lock (class 101) they need,
 * and the storage-row lock (class 102), without ever waiting while they hold one
 * (#2074; see lock_rewrite_groups in columnar_vacuum.c). Nothing kept their
 * place, so under a steady stream of short deletes new deleters took a group's
 * lock ahead of them at every try, and they stopped with 55P03 at
 * rewrite_lock_timeout.
 *
 * The turnstile gives the rewrite its place. The rewrite takes it, in
 * ExclusiveLock, before it takes its other locks, and keeps it to commit. A
 * DELETE, UPDATE or MERGE on a columnar table, in a transaction that holds no
 * 101 or 102 lock yet, waits for the turnstile while it is planned
 * (PgColumnarRewriteTurnstileBeforeWrite, from the planner hook). So the
 * writers that start after the rewrite hold off, the ones already in flight
 * finish, and the rewrite gets every lock within about the longest of those.
 *
 * WHEN THE WRITER WAITS (review of #2253 at 815dce06). The wait used to sit at
 * the delete-vector flush, after the statement had chosen and marked its rows.
 * A writer held there let the rewrite retire the very group it had marked, and
 * then failed with 40001 ("row group was compacted concurrently"), where on
 * main it would have taken the group's lock first and committed. Waiting while
 * the statement is planned comes before the statement takes the snapshot it
 * scans with: at READ COMMITTED, PortalStart takes a fresh one after planning.
 * The rewrite keeps the turnstile to commit, so a writer that waited reads the
 * rewritten groups and marks rows that are still there. Giving the turnstile
 * back once the rewrite had its locks let the writer read the old groups again,
 * and its flush then waited for the rewrite and failed the same way.
 *
 * NOT AT REPEATABLE READ OR SERIALIZABLE (review of #2253 at 3de3537e). There
 * the transaction snapshot is taken when the first statement is parsed, so it
 * exists before the planner hook polls, even for the transaction's first
 * statement. A writer held until the rewrite commits then reads the retired
 * groups through it and fails with 40001, where on main it would have taken
 * its group's lock first and committed. So such a writer does not wait at all
 * and behaves as on main; it gives up #2185's queueing, and steady deletes at
 * those levels can still keep a rewrite from its locks until
 * rewrite_lock_timeout.
 *
 * What still fails: a statement whose plan is reused without planning (a
 * generic plan of a prepared statement or of PL/pgSQL) does not wait, and a
 * READ COMMITTED writer whose wait ended at deadlock_timeout goes on before the
 * rewrite committed. Either can fail with 40001 when it deletes in a group the
 * rewrite then retires, as such a writer can on main.
 *
 * Two rules keep the wait from adding a deadlock or a stall:
 *
 *   - It is a poll (a conditional try every 10 ms), not a lock wait. The
 *     waiter adds no edge to the lock manager's wait-for graph, so no cycle
 *     passes through it, and the maintenance daemon, which a blocked backend
 *     would cancel after deadlock_timeout, is not cancelled by it.
 *   - It lasts at most deadlock_timeout, the time PostgreSQL itself lets a lock
 *     wait run before it looks for a cycle. Then the writer goes on as before.
 *
 * A transaction that already holds a 101 or 102 lock skips the turnstile: the
 * rewrite may be waiting for that very lock. It is noted per transaction, for
 * every table, because a lock on one table can be what another table's rewrite
 * waits for through a third session. The rewrite's own flush notes it too.
 * An INSERT does not wait: it retires nothing, and the storage-row lock it
 * needs is one the rewrite waits for in the lock manager, so it queues there.
 * ------------------------------------------------------------------------- */

/*
 * Has this transaction taken, or set out to take, a 101 or 102 lock? Set before
 * the delete path's 101 (delete_vector_lock_chunk_group) and the insert path's
 * 102 (PgColumnarInsertNativeStorageRow).
 */
static bool rewrite_turnstile_passed = false;

static void
rewrite_turnstile_tag(LOCKTAG *tag, uint64 storageId)
{
	SET_LOCKTAG_ADVISORY(*tag, MyDatabaseId,
						 (uint32) (storageId >> 32),
						 (uint32) (storageId & 0xFFFFFFFF),
						 PGCOLUMNAR_LOCKCLASS_REWRITE_TURNSTILE);
}

/*
 * PgColumnarRewriteTurnstileBeforeWrite
 *		Wait, until `deadline` at the latest, while a rewrite of storageId holds
 *		its turnstile. Returns at once when this transaction holds a 101 or 102
 *		lock already. A rewrite passes its own turnstile at once: a backend's own
 *		lock never conflicts with its request.
 */
void
PgColumnarRewriteTurnstileBeforeWrite(uint64 storageId, TimestampTz deadline)
{
	LOCKTAG		tag;

	if (rewrite_turnstile_passed)
		return;
	rewrite_turnstile_tag(&tag, storageId);
	for (;;)
	{
		if (LockAcquire(&tag, ShareLock, false, true) != LOCKACQUIRE_NOT_AVAIL)
		{
			LockRelease(&tag, ShareLock, false);
			return;
		}
		if (GetCurrentTimestamp() >= deadline)
			return;
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 10L, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();
	}
}

/*
 * PgColumnarLockRewriteTurnstile
 *		A rewrite takes the turnstile before its other locks
 *		(lock_rewrite_groups) and keeps it to commit, as a transaction lock, so
 *		an error or a cancel gives it back with the rest. Writers hold it only
 *		for an instant, so the wait is short.
 */
void
PgColumnarLockRewriteTurnstile(uint64 storageId)
{
	LOCKTAG		tag;

	rewrite_turnstile_tag(&tag, storageId);
	(void) LockAcquire(&tag, ExclusiveLock, false, false);
}

/*
 * At commit and abort: the next transaction holds no lock yet. PREPARE does not
 * reach here, so the transaction after one skips the turnstile, which costs
 * that transaction's place behind a rewrite and nothing else.
 */
void
PgColumnarRewriteTurnstileAtXactEnd(void)
{
	rewrite_turnstile_passed = false;
}

static void
delete_vector_lock_chunk_group(uint64 storageId, uint64 stripeId, int chunkId)
{
	LOCKTAG		tag;
	uint64		key = delete_vector_chunk_lock_key(storageId, stripeId, chunkId);

	/* this transaction now holds a 101 lock: see PgColumnarRewriteTurnstileBeforeWrite */
	rewrite_turnstile_passed = true;

	SET_LOCKTAG_ADVISORY(tag, MyDatabaseId,
						 (uint32) (key >> 32), (uint32) (key & 0xFFFFFFFF),
						 PGCOLUMNAR_LOCKCLASS_DELETE_VECTOR);

	(void) LockAcquire(&tag, ExclusiveLock, false /* transaction lock */ ,
					   false /* wait */ );
}

/*
 * PgColumnarUpsertDeleteVector
 *		Insert or replace the delete_vector row for one chunk group, identified by
 *		(storage_id, group_number). If a row already exists it is replaced with the
 *		merged bitmap carried in rm; otherwise a fresh row is inserted. Used at
 *		flush of the in-memory delete buffer (pgcolumnar_delete_vector.c), at most
 *		once per chunk group per flush, so a single heap tuple is never updated
 *		twice in the same command.
 *
 *		Concurrency (issue #4): the whole read-modify-write is guarded by a
 *		transaction-scoped chunk-group lock (delete_vector_lock_chunk_group), so two
 *		transactions deleting different rows in the same chunk group serialize
 *		instead of overwriting each other's delete bits. Once the lock is held,
 *		any earlier writer to this chunk group has committed, so the existing
 *		row is located with SnapshotSelf (which also sees this transaction's own
 *		prior modifications) and its bits are merged (bitwise OR) into rm->bitmap.
 *		Because no concurrent writer can touch the tuple while we hold the lock,
 *		the CatalogTupleUpdate cannot lose an update and the CatalogTupleInsert
 *		on the first-delete path cannot hit a duplicate-key race.
 */
/* does a row_group row for (storageId, groupNumber) exist under `snapshot`? */
static bool
row_group_exists(uint64 storageId, uint64 groupNumber, Snapshot snapshot)
{
	Oid			scanIdx;
	Relation	rel = open_columnar_table("row_group", AccessShareLock);
	ScanKeyData key[2];
	SysScanDesc scan;
	bool		found;

	ScanKeyInit(&key[0], Anum_row_group_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_row_group_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) groupNumber));
	scanIdx = pgcolumnar_scan_index_oid(rel, "row_group_pkey");
	scan = catalog_beginscan(rel, scanIdx, OidIsValid(scanIdx), snapshot, 2, key);
	found = HeapTupleIsValid(catalog_getnext(scan));
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return found;
}

/*
 * PgColumnarLockChunkGroup
 *		Take the transaction-scoped advisory lock for one chunk group (the whole
 *		row group, chunk id 0), the same lock PgColumnarUpsertDeleteVector takes. Used by
 *		online compaction (Phase F3b) so a rewrite of a group serializes with
 *		concurrent deletes to that group.
 */
void
PgColumnarLockChunkGroup(uint64 storageId, uint64 groupNumber)
{
	delete_vector_lock_chunk_group(storageId, groupNumber, 0);
}

/* the advisory tag of one chunk group's lock (class 101), as delete_vector_lock_chunk_group sets it */
static void
chunk_group_lock_tag(LOCKTAG *tag, uint64 storageId, uint64 groupNumber)
{
	uint64		key = delete_vector_chunk_lock_key(storageId, groupNumber, 0);

	SET_LOCKTAG_ADVISORY(*tag, MyDatabaseId,
						 (uint32) (key >> 32), (uint32) (key & 0xFFFFFFFF),
						 PGCOLUMNAR_LOCKCLASS_DELETE_VECTOR);
}

/*
 * PgColumnarChunkGroupBusy
 *		Does another transaction hold, or wait for, one chunk group's lock
 *		(class 101)? Tested without waiting, and left as it was: taken here only
 *		to be released at once, or already held by this transaction.
 */
bool
PgColumnarChunkGroupBusy(uint64 storageId, uint64 groupNumber)
{
	LOCKTAG		tag;

	chunk_group_lock_tag(&tag, storageId, groupNumber);
	if (LockAcquire(&tag, ExclusiveLock, false /* transaction lock */ ,
					true /* dontWait */ ) == LOCKACQUIRE_NOT_AVAIL)
		return true;
	LockRelease(&tag, ExclusiveLock, false);
	return false;
}

/* the advisory tag of a storage's storage-row lock (class 102), as PgColumnarInsertNativeStorageRow sets it */
static void
storage_row_lock_tag(LOCKTAG *tag, uint64 storageId)
{
	SET_LOCKTAG_ADVISORY(*tag, MyDatabaseId,
						 (uint32) (storageId >> 32),
						 (uint32) (storageId & 0xFFFFFFFF),
						 PGCOLUMNAR_LOCKCLASS_STORAGE_ROW);
}

/*
 * PgColumnarConditionalLockChunkGroup / PgColumnarUnlockChunkGroup
 * PgColumnarLockStorageRow / PgColumnarUnlockStorageRow
 *		The two lock classes an online rewrite needs, taken without waiting or
 *		given back, so the rewrite never waits for one while it holds the other
 *		(#2074; see lock_rewrite_groups in columnar_vacuum.c). An unlock undoes
 *		one lock call only: a lock this transaction already held before stays
 *		held to commit, as PostgreSQL counts each acquisition.
 */
bool
PgColumnarConditionalLockChunkGroup(uint64 storageId, uint64 groupNumber)
{
	LOCKTAG		tag;

	chunk_group_lock_tag(&tag, storageId, groupNumber);
	return LockAcquire(&tag, ExclusiveLock, false, true) != LOCKACQUIRE_NOT_AVAIL;
}

void
PgColumnarUnlockChunkGroup(uint64 storageId, uint64 groupNumber)
{
	LOCKTAG		tag;

	chunk_group_lock_tag(&tag, storageId, groupNumber);
	LockRelease(&tag, ExclusiveLock, false);
}

void
PgColumnarLockStorageRow(uint64 storageId)
{
	LOCKTAG		tag;

	storage_row_lock_tag(&tag, storageId);
	(void) LockAcquire(&tag, ExclusiveLock, false, false);
}

void
PgColumnarUnlockStorageRow(uint64 storageId)
{
	LOCKTAG		tag;

	storage_row_lock_tag(&tag, storageId);
	LockRelease(&tag, ExclusiveLock, false);
}

/*
 * PgColumnarConditionalLockStorageRow / PgColumnarStorageRowShareHeldByMe
 *		For a rewrite in a transaction that has written to the table: it holds
 *		the storage-row lock in ShareLock, and must not wait for ExclusiveLock
 *		(see lock_rewrite_groups in columnar_vacuum.c, #2184).
 */
bool
PgColumnarConditionalLockStorageRow(uint64 storageId)
{
	LOCKTAG		tag;

	storage_row_lock_tag(&tag, storageId);
	return LockAcquire(&tag, ExclusiveLock, false, true) != LOCKACQUIRE_NOT_AVAIL;
}

bool
PgColumnarStorageRowShareHeldByMe(uint64 storageId)
{
	LOCKTAG		tag;

	storage_row_lock_tag(&tag, storageId);
#if PG_VERSION_NUM >= 170000
	return LockHeldByMe(&tag, ShareLock, false);
#else
	return LockHeldByMe(&tag, ShareLock);
#endif
}

/*
 * A KIND MASK (#2095, section 7). delete_vector.updated and .moved are aligned
 * with bitmap: a row set in bitmap is an UPDATE's when set in updated, a move
 * to another partition's when set in moved, and a DELETE's when set in
 * neither. key_updated marks the UPDATEs that changed a key column; an UPDATE
 * not set there changed none, and a KeyShare locker need not wait for it (K2).
 * A row written before the columns existed reads as a DELETE.
 * dv_merge_kind ORs the stored mask into *mask, allocating it when needed, as
 * the upsert merges the stored bitmap; dv_kind_datum writes NULL for no mask.
 */
static void
dv_merge_kind(HeapTuple existing, AttrNumber attno, TupleDesc tupdesc,
			  char **mask, uint32 len)
{
	bool		isnull;
	Datum		d;
	bytea	   *b;
	uint32		elen;
	uint32		i;

	/*
	 * A 1.0-alpha6 column, absent from a catalog the upgrade has not reached
	 * yet: heap_getattr past natts crashes (see the note at the top), and a
	 * missing column means no kind, which reads as a DELETE (#2095 review).
	 */
	if (attno > tupdesc->natts)
		return;
	d = heap_getattr(existing, attno, tupdesc, &isnull);
	if (isnull)
		return;
	b = DatumGetByteaP(d);
	elen = VARSIZE(b) >= VARHDRSZ ? (uint32) (VARSIZE(b) - VARHDRSZ) : 0;
	if (*mask == NULL)
		*mask = palloc0(len > 0 ? len : 1);
	for (i = 0; i < len && i < elen; i++)
		(*mask)[i] |= VARDATA(b)[i];
}

static Datum
dv_kind_datum(const char *mask, uint32 len, bool *isnull)
{
	bytea	   *b;

	*isnull = (mask == NULL);
	if (mask == NULL)
		return (Datum) 0;
	b = (bytea *) palloc(VARHDRSZ + len);
	SET_VARSIZE(b, VARHDRSZ + len);
	memcpy(VARDATA(b), mask, len);
	return PointerGetDatum(b);
}

/*
 * PgColumnarDeleteVectorRowKind
 *		The kind of the delete that marked bit bitIndex of the group, under
 *		snapshot: PGCOLUMNAR_ROW_MARK_DELETE, _UPDATE (a key UPDATE), _NOKEY
 *		(an UPDATE of non-key columns only) or _MOVE, or _UNKNOWN when
 *		no delete_vector row marks it. For a row locker that reaches a row whose
 *		writer committed and flushed (#2095, section 1).
 */
uint8
PgColumnarDeleteVectorRowKind(uint64 storageId, uint64 groupNumber,
							  uint64 bitIndex, Snapshot snapshot)
{
	Relation	rel = open_columnar_table("delete_vector", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[2];
	SysScanDesc scan;
	HeapTuple	tuple;
	uint8		kind = PGCOLUMNAR_ROW_MARK_UNKNOWN;
	Oid			dvIdx = pgcolumnar_index_oid("delete_vector_pkey");

	ScanKeyInit(&key[0], Anum_delete_vector_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_delete_vector_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) groupNumber));
	scan = catalog_beginscan(rel, dvIdx, OidIsValid(dvIdx), snapshot, 2, key);

	/*
	 * An MVCC snapshot sees one version of the row. A dirty snapshot can see
	 * the committed one and an open writer's newer one: take the version that
	 * marks the row.
	 */
	while (kind == PGCOLUMNAR_ROW_MARK_UNKNOWN &&
		   HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		static const AttrNumber attnos[4] = {Anum_delete_vector_bitmap,
			Anum_delete_vector_updated, Anum_delete_vector_moved,
			Anum_delete_vector_key_updated};
		static const uint8 kinds[3] = {PGCOLUMNAR_ROW_MARK_DELETE,
			PGCOLUMNAR_ROW_MARK_NOKEY, PGCOLUMNAR_ROW_MARK_MOVE};
		int			i;

		for (i = 0; i < 4; i++)
		{
			bool		isnull = true;
			Datum		d = (Datum) 0;
			bytea	   *b;
			uint32		len;

			/* a column the catalog does not have yet: no kind (#2095 review) */
			if (attnos[i] <= tupdesc->natts)
				d = heap_getattr(tuple, attnos[i], tupdesc, &isnull);
			if (isnull)
			{
				if (i == 0)
					break;		/* no bitmap: nothing is marked */
				continue;
			}
			b = dv_mask(tuple, d, false);
			if (b == NULL)
			{
				/* its writer rolled back meanwhile: no mark of it counts (#2753) */
				kind = PGCOLUMNAR_ROW_MARK_UNKNOWN;
				break;
			}
			len = VARSIZE(b) >= VARHDRSZ ? (uint32) (VARSIZE(b) - VARHDRSZ) : 0;
			if (!dv_row_deleted(VARDATA(b), len, bitIndex))
			{
				if (i == 0)
					break;		/* the bitmap does not mark the row */
				continue;
			}
			if (i == 3)
			{
				/* an UPDATE's row whose key changed (K2) */
				if (kind == PGCOLUMNAR_ROW_MARK_NOKEY)
					kind = PGCOLUMNAR_ROW_MARK_UPDATE;
			}
			else
				kind = kinds[i];
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return kind;
}

void
PgColumnarUpsertDeleteVector(uint64 storageId, DeleteVectorMetadata *rm)
{
	Relation	rel;
	TupleDesc	tupdesc;
	ScanKeyData key[2];
	SysScanDesc scan = NULL;
	Oid			dvIdx = pgcolumnar_index_oid("delete_vector_pkey");
	DvOwnRow   *ownRow;
	HeapTuple	existing;
	HeapTuple	tuple;
	Datum		values[Natts_delete_vector];
	bool		nulls[Natts_delete_vector];
	bytea	   *bitmapb;
	int			deletedCount = rm->deletedCount;
	ItemPointerData replaceTid;
	bool		haveReplace = false;
	bool		writtenThisCommand = false;

	/* no other transaction can see a group of our own, so none can write to it (#2694) */
	if (!rm->ownGroup)
		delete_vector_lock_chunk_group(storageId, rm->groupNumber, 0);

	/*
	 * Phase F3b conflict detection. Having taken the chunk-group advisory lock,
	 * we have serialized with any concurrent online rewrite of this group. If that
	 * rewrite retired the group, its row_group row is gone in the latest committed
	 * state (our own snapshot may still show it, but the row now lives at a new
	 * number in the new group). Applying this delete to the retired group would
	 * lose it, so abort with a serialization failure; the transaction retries and
	 * re-resolves the row at its new location. A group that was never rewritten
	 * still exists, so normal deletes are unaffected.
	 */
	{
		Snapshot	latest;
		bool		exists;

		/*
		 * Latest committed state, with curcid advanced (PgColumnarCatalogSnapshot)
		 * so a group this same transaction just flushed (pending writes flush
		 * before delete vectors at pre-commit) is visible and does not look retired.
		 * A group retired by a concurrent COMMITTED rewrite is gone here.
		 */
		PushActiveSnapshot(GetLatestSnapshot());
		latest = PgColumnarCatalogSnapshot(GetActiveSnapshot());
		exists = row_group_exists(storageId, rm->groupNumber, latest);
		PopActiveSnapshot();
		if (!exists)
			ereport(ERROR,
					(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("row group was compacted concurrently"),
					 errhint("Retry the transaction.")));
	}

	rel = open_columnar_table("delete_vector", RowExclusiveLock);
	tupdesc = RelationGetDescr(rel);

	ScanKeyInit(&key[0], Anum_delete_vector_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_delete_vector_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) rm->groupNumber));

	/*
	 * THE INDEX, like every sibling catalog read. This ran once per row
	 * group with InvalidOid, so a DELETE touching twenty groups took twenty
	 * sequential scans of delete_vector -- the cost the index switch existed
	 * to remove, still being paid by the session that did the writing.
	 *
	 * Attributed with an elog probe at every delete_vector scan site (#1146):
	 * 20 here, 40 at ReadDeleteVectorList, 1 at ReadDeleteVectorsForStorage,
	 * against seq_scan=20 idx_scan=41. Afterwards seq_scan=0 idx_scan=61.
	 *
	 * SnapshotSelf is unchanged: the upsert has to see its own uncommitted
	 * row, and systable_beginscan applies the same snapshot to an index scan.
	 */
	ownRow = dv_own_find(rel, storageId, rm->groupNumber);
	existing = ownRow == NULL ? NULL :
		dv_own_fetch(rel, &ownRow->tid, storageId, rm->groupNumber, SnapshotSelf);
	if (existing == NULL)
	{
		scan = catalog_beginscan(rel, dvIdx, OidIsValid(dvIdx),
								  SnapshotSelf, 2, key);
		existing = catalog_getnext(scan);
	}
	if (HeapTupleIsValid(existing))
	{
		bool		isnull;
		Datum		existingBitmap;

		/* merge the existing bitmap bits into rm->bitmap and recount */
		existingBitmap = heap_getattr(existing, Anum_delete_vector_bitmap, tupdesc, &isnull);
		if (!isnull)
		{
			bytea	   *eb = DatumGetByteaP(existingBitmap);
			uint32		elen = VARSIZE(eb) >= VARHDRSZ ?
				(uint32) (VARSIZE(eb) - VARHDRSZ) : 0;
			char	   *ebytes = VARDATA(eb);
			uint32		i;

			for (i = 0; i < Min(rm->bitmapLen, elen); i++)
				rm->bitmap[i] |= ebytes[i];
			deletedCount = (int) pg_popcount(rm->bitmap, (int) rm->bitmapLen);
		}

		/* and the stored kinds, which the same rows keep (#2095, section 7) */
		dv_merge_kind(existing, Anum_delete_vector_updated, tupdesc,
					  &rm->updated, rm->bitmapLen);
		dv_merge_kind(existing, Anum_delete_vector_moved, tupdesc,
					  &rm->moved, rm->bitmapLen);
		dv_merge_kind(existing, Anum_delete_vector_key_updated, tupdesc,
					  &rm->key_updated, rm->bitmapLen);

		replaceTid = existing->t_self;
		haveReplace = true;

		/*
		 * TWO WRITES OF ONE GROUP IN ONE COMMAND (#1394). A statement that starts a
		 * scan inside another -- a DELETE in a function the outer DELETE's qual calls
		 * -- writes the outer marks at its scan start and its own at its end, in the
		 * same command. heap_update refuses a version written by the current command
		 * ("attempted to update invisible tuple"), so advance the command first.
		 */
		writtenThisCommand =
			TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetXmin(existing->t_data)) &&
			HeapTupleHeaderGetCmin(existing->t_data) >= GetCurrentCommandId(false);
	}
	if (scan != NULL)
		systable_endscan(scan);

	memset(nulls, false, sizeof(nulls));
	values[Anum_delete_vector_storage_id - 1] = Int64GetDatum((int64) storageId);
	values[Anum_delete_vector_group_number - 1] = Int64GetDatum((int64) rm->groupNumber);
	values[Anum_delete_vector_deleted_count - 1] = Int32GetDatum(deletedCount);

	bitmapb = (bytea *) palloc(VARHDRSZ + rm->bitmapLen);
	SET_VARSIZE(bitmapb, VARHDRSZ + rm->bitmapLen);
	memcpy(VARDATA(bitmapb), rm->bitmap, rm->bitmapLen);
	values[Anum_delete_vector_bitmap - 1] = PointerGetDatum(bitmapb);
	values[Anum_delete_vector_updated - 1] = dv_kind_datum(rm->updated, rm->bitmapLen,
														   &nulls[Anum_delete_vector_updated - 1]);
	values[Anum_delete_vector_moved - 1] = dv_kind_datum(rm->moved, rm->bitmapLen,
														 &nulls[Anum_delete_vector_moved - 1]);
	values[Anum_delete_vector_key_updated - 1] =
		dv_kind_datum(rm->key_updated, rm->bitmapLen,
					  &nulls[Anum_delete_vector_key_updated - 1]);

	tuple = heap_form_tuple(tupdesc, values, nulls);

	if (haveReplace)
	{
		if (writtenThisCommand)
			CommandCounterIncrement();
		tuple->t_self = replaceTid;
		CatalogTupleUpdate(rel, &replaceTid, tuple);
	}
	else
		CatalogTupleInsert(rel, tuple);

	dv_own_note(rel, dvIdx, key, storageId, rm->groupNumber, &tuple->t_self);
	heap_freetuple(tuple);
	table_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarDeleteMetadata
 *		Remove every metadata row for a storage id. Used when a columnar
 *		table is dropped or truncated.
 */
static void
delete_rows_by_storage_id(const char *tableName, AttrNumber storageAttno,
						  uint64 storageId)
{
	Relation	rel = open_columnar_table(tableName, RowExclusiveLock);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Oid			idx;

	ScanKeyInit(&key[0], storageAttno, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));

	/*
	 * ONE LINE THAT IS SEVEN SITES (#1207). The catalog name and the key
	 * attnum both arrive as parameters, so the issue's stated method -- trace
	 * the handle to its own open_columnar_table -- cannot classify this scan,
	 * and it was left out of the population. Its call sites resolve it:
	 * delete_vector, column_chunk, zone_map, bloom, free_space, row_group,
	 * storage and retired_group (#1294), every one keyed on storage_id and every
	 * one with a primary key whose first column is storage_id. Each catalog's
	 * index follows the <name>_pkey convention, checked for all eight.
	 *
	 * Size-aware like every other converted site: below the threshold this
	 * resolves to InvalidOid and the scan stays sequential, which is what
	 * keeps a small catalog from paying for a probe it cannot use (#1213).
	 */
	idx = pgcolumnar_scan_index_oid(rel, psprintf("%s_pkey", tableName));

	scan = catalog_beginscan(rel, idx, OidIsValid(idx), NULL, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
		CatalogTupleDelete(rel, &tuple->t_self);
	systable_endscan(scan);

	table_close(rel, RowExclusiveLock);
}

/* -------------------------------------------------------------------------
 * pgcolumnar.row_forward: the forward pointer (#2095, section 6, step 4c)
 *
 * For each row an UPDATE deleted, the new version's row number, so a KeyShare
 * locker that skips the wait for a non-key UPDATE can lock the new version too,
 * and a READ COMMITTED writer or locker that waited for any UPDATE follows it, as
 * heap follows t_ctid (#2425 B). One row per group per flush, with the flush's
 * pointers sorted by offset. A flush only appends: rewriting one growing array
 * per group would cost each single-row UPDATE statement in proportion to the
 * earlier ones (P1).
 *
 * An online rewrite adds its map of each group it retires (#2425 M1, M4): one
 * row, with map_row_count the group's row count, in runs (see
 * PgColumnarRowForwardWriteMap). Every row is keyed by the group's first row
 * number (M2), so it is found by row number after its group is retired, and a
 * retirement leaves it (M3). Lazy VACUUM prunes a row once its writer precedes
 * OldestXmin; DROP and TRUNCATE remove the storage's rows.
 * ------------------------------------------------------------------------- */
bool
PgColumnarRowForwardPresent(void)
{
	return OidIsValid(get_relname_relid("row_forward", pgcolumnar_schema_oid()));
}

static int
row_forward_cmp(const void *a, const void *b)
{
	const int64 *x = (const int64 *) a;
	const int64 *y = (const int64 *) b;

	return x[0] < y[0] ? -1 : x[0] > y[0] ? 1 : 0;
}

/*
 * row_forward_array
 *		The one-dimensional array, without nulls, of the first (offsets, int4)
 *		or second (rows, int8) member of each of n pairs, written in place: the
 *		bytes construct_array_builtin gives, without its Datum array and its
 *		per-element copy, which cost a rewrite's map of a million runs about
 *		12 ms (#2524). n == 0 gives construct_array_builtin's empty array.
 */
static ArrayType *
row_forward_array(const int64 *pairs, int n, bool rows)
{
	Size		elen = rows ? sizeof(int64) : sizeof(int32);
	Size		nbytes;
	ArrayType  *a;
	int			i;

	if (n == 0)
		return construct_empty_array(rows ? INT8OID : INT4OID);
	nbytes = ARR_OVERHEAD_NONULLS(1) + elen * (Size) n;
	a = (ArrayType *) palloc0(nbytes);
	SET_VARSIZE(a, nbytes);
	a->ndim = 1;
	a->dataoffset = 0;
	a->elemtype = rows ? INT8OID : INT4OID;
	ARR_DIMS(a)[0] = n;
	ARR_LBOUND(a)[0] = 1;
	if (rows)
	{
		int64	   *d = (int64 *) ARR_DATA_PTR(a);

		for (i = 0; i < n; i++)
			d[i] = pairs[2 * i + 1];
	}
	else
	{
		int32	   *d = (int32 *) ARR_DATA_PTR(a);

		for (i = 0; i < n; i++)
			d[i] = (int32) pairs[2 * i];
	}
	return a;
}

/*
 * row_forward_store
 *		Append one row_forward row. mapRowCount < 0: a user's pointers.
 */
static void
row_forward_store(uint64 storageId, uint64 groupNumber, uint64 firstRow,
				  const int64 *pairs, int n, int64 mapRowCount)
{
	Relation	rel;
	Datum		values[Natts_row_forward];
	bool		nulls[Natts_row_forward];
	ArrayType  *offs;
	ArrayType  *rows;
	HeapTuple	tuple;

	offs = row_forward_array(pairs, n, false);
	rows = row_forward_array(pairs, n, true);
	rel = open_columnar_table("row_forward", RowExclusiveLock);
	memset(nulls, false, sizeof(nulls));
	values[Anum_row_forward_storage_id - 1] = Int64GetDatum((int64) storageId);
	values[Anum_row_forward_group_number - 1] = Int64GetDatum((int64) groupNumber);
	values[Anum_row_forward_first_row - 1] = Int64GetDatum((int64) firstRow);
	values[Anum_row_forward_offsets - 1] = PointerGetDatum(offs);
	values[Anum_row_forward_rows - 1] = PointerGetDatum(rows);
	if (mapRowCount < 0)
	{
		values[Anum_row_forward_map_row_count - 1] = (Datum) 0;
		nulls[Anum_row_forward_map_row_count - 1] = true;
	}
	else
		values[Anum_row_forward_map_row_count - 1] = Int64GetDatum(mapRowCount);
	tuple = heap_form_tuple(RelationGetDescr(rel), values, nulls);
	CatalogTupleInsert(rel, tuple);
	heap_freetuple(tuple);
	table_close(rel, RowExclusiveLock);
	pfree(offs);
	pfree(rows);
}

/*
 * PgColumnarRowForwardInsert
 *		Store n pointers of one group, whose first row number is firstRow:
 *		pairs[2i] is the old row's offset in the group, pairs[2i + 1] the new
 *		version's row number. Sorts pairs.
 */
void
PgColumnarRowForwardInsert(uint64 storageId, uint64 groupNumber, uint64 firstRow,
						   int64 *pairs, int n)
{
	if (n <= 0 || !PgColumnarRowForwardPresent())
		return;
	qsort(pairs, n, sizeof(int64) * 2, row_forward_cmp);
	row_forward_store(storageId, groupNumber, firstRow, pairs, n, -1);
}

/*
 * PgColumnarDeleteVectorKinds
 *		The kind of the mark of each of a group's rowCount rows under snapshot,
 *		as PgColumnarDeleteVectorRowKind gives one row's, in one read: an array
 *		of rowCount kinds, PGCOLUMNAR_ROW_MARK_UNKNOWN where nothing marks a row.
 */
static uint8 *
PgColumnarDeleteVectorKinds(uint64 storageId, uint64 groupNumber, uint64 rowCount,
							Snapshot snapshot)
{
	Relation	rel = open_columnar_table("delete_vector", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[2];
	SysScanDesc scan;
	HeapTuple	tuple;
	uint8	   *kinds = palloc0(Max(rowCount, 1));
	Oid			dvIdx = pgcolumnar_index_oid("delete_vector_pkey");

	ScanKeyInit(&key[0], Anum_delete_vector_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_delete_vector_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) groupNumber));
	scan = catalog_beginscan(rel, dvIdx, OidIsValid(dvIdx), snapshot, 2, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		static const AttrNumber attnos[4] = {Anum_delete_vector_bitmap,
			Anum_delete_vector_updated, Anum_delete_vector_moved,
			Anum_delete_vector_key_updated};
		char	   *bits[4] = {NULL, NULL, NULL, NULL};
		uint32		lens[4] = {0, 0, 0, 0};
		uint64		r;
		int			i;

		for (i = 0; i < 4; i++)
		{
			bool		isnull = true;
			Datum		d = (Datum) 0;
			bytea	   *b;

			if (attnos[i] <= tupdesc->natts)
				d = heap_getattr(tuple, attnos[i], tupdesc, &isnull);
			if (isnull)
				continue;
			b = DatumGetByteaP(d);
			lens[i] = VARSIZE(b) >= VARHDRSZ ? (uint32) (VARSIZE(b) - VARHDRSZ) : 0;
			bits[i] = VARDATA(b);
		}
		if (bits[0] == NULL)
			continue;
		for (r = 0; r < rowCount; r++)
		{
			uint8		kind;

			if (!dv_row_deleted(bits[0], lens[0], r))
				continue;
			kind = PGCOLUMNAR_ROW_MARK_DELETE;
			if (dv_row_deleted(bits[1], lens[1], r))
				kind = dv_row_deleted(bits[3], lens[3], r)
					? PGCOLUMNAR_ROW_MARK_UPDATE : PGCOLUMNAR_ROW_MARK_NOKEY;
			if (dv_row_deleted(bits[2], lens[2], r))
				kind = PGCOLUMNAR_ROW_MARK_MOVE;
			kinds[r] = kind;
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return kinds;
}

/*
 * PgColumnarRowForwardWriteMap
 *		#2425 M1: an online rewrite's map of one group it is about to retire,
 *		while the group's delete_vector row is still there. pairs holds n pairs
 *		(old row number, new row number) of the rows it moved out of the group,
 *		the group's first row number firstRow and its row count rowCount,
 *		sorted by old row number (rewrite_map_write sorts them once for every
 *		group, so sorting each group's slice again here was waste, #2524).
 *
 *		The map covers every offset of the group, in runs. A run of rows that
 *		moved to consecutive new row numbers is one entry, its first offset and
 *		its first new row number: new numbers are consecutive only within one
 *		reservation, so a run ends where the numbers jump. A run of rows the
 *		rewrite did not move, because a committed mark removed them, is one
 *		entry too, with no new row and the mark's kind as -kind (#2425 G2): a
 *		READ COMMITTED writer that reaches a row deleted and then compacted gets
 *		TM_Deleted, as on heap, not 40001; a row moved to another partition
 *		keeps heap's 40001; an UPDATE's row is followed by its own pointer.
 */
void
PgColumnarRowForwardWriteMap(uint64 storageId, uint64 groupNumber, uint64 firstRow,
							 uint64 rowCount, int64 *pairs, int n, Snapshot snapshot)
{
	uint8	   *kinds;
	int64	   *runs;
	int			nruns = 0;
	int			maxruns;
	int			p = 0;
	uint64		off = 0;

	if (rowCount == 0 || !PgColumnarRowForwardPresent())
		return;
#ifdef USE_ASSERT_CHECKING
	for (p = 1; p < n; p++)
		Assert(pairs[2 * p] > pairs[2 * (p - 1)]);
	p = 0;
#endif
	kinds = PgColumnarDeleteVectorKinds(storageId, groupNumber, rowCount, snapshot);
	maxruns = 2 * n + 16;
	runs = palloc(sizeof(int64) * 2 * maxruns);
	while (off < rowCount)
	{
		if (nruns == maxruns)
		{
			maxruns *= 2;
			runs = repalloc(runs, sizeof(int64) * 2 * maxruns);
		}
		runs[2 * nruns] = (int64) off;
		if (p < n && (uint64) pairs[2 * p] - firstRow == off)
		{
			/* moved: as far as both numbers stay consecutive */
			int64		newRow = pairs[2 * p + 1];

			runs[2 * nruns + 1] = newRow;
			do
			{
				off++;
				p++;
				newRow++;
			} while (off < rowCount && p < n &&
					 (uint64) pairs[2 * p] - firstRow == off &&
					 pairs[2 * p + 1] == newRow);
		}
		else
		{
			/* not moved: as far as the next moved row or another kind */
			uint8		kind = kinds[off] != PGCOLUMNAR_ROW_MARK_UNKNOWN
				? kinds[off] : PGCOLUMNAR_ROW_MARK_DELETE;
			uint64		stop = p < n ? (uint64) pairs[2 * p] - firstRow : rowCount;

			runs[2 * nruns + 1] = -(int64) kind;
			do
				off++;
			while (off < stop &&
				   (kinds[off] != PGCOLUMNAR_ROW_MARK_UNKNOWN
					? kinds[off] : PGCOLUMNAR_ROW_MARK_DELETE) == kind);
		}
		nruns++;
	}
	row_forward_store(storageId, groupNumber, firstRow, runs, nruns, (int64) rowCount);
	pfree(runs);
	pfree(kinds);
}

/*
 * row_forward_entry
 *		Read one row_forward row for offset. A user's pointer sets
 *		fate->updateNext; a rewrite's map that covers the offset sets
 *		fate->mapped and either fate->rewriteNext or fate->mapKind.
 */
static void
row_forward_entry(HeapTuple tuple, TupleDesc desc, uint64 offset,
				  PgColumnarRowForwardFate *fate)
{
	bool		n1;
	bool		n2;
	bool		n3;
	Datum		od = heap_getattr(tuple, Anum_row_forward_offsets, desc, &n1);
	Datum		rd = heap_getattr(tuple, Anum_row_forward_rows, desc, &n2);
	Datum		md = heap_getattr(tuple, Anum_row_forward_map_row_count, desc, &n3);
	ArrayType  *oa;
	ArrayType  *ra;
	int32	   *o;
	int64	   *r;
	int			n;
	int			lo;
	int			hi;

	if (n1 || n2)
		return;
	oa = DatumGetArrayTypeP(od);
	ra = DatumGetArrayTypeP(rd);
	n = ArrayGetNItems(ARR_NDIM(oa), ARR_DIMS(oa));
	if (n == 0 || n != ArrayGetNItems(ARR_NDIM(ra), ARR_DIMS(ra)) ||
		ARR_HASNULL(oa) || ARR_HASNULL(ra))
		return;
	o = (int32 *) ARR_DATA_PTR(oa);
	r = (int64 *) ARR_DATA_PTR(ra);

	if (n3)
	{
		/* a user's pointers: the offset itself */
		lo = 0;
		hi = n - 1;
		while (lo <= hi)
		{
			int			mid = lo + (hi - lo) / 2;

			if ((uint64) (uint32) o[mid] == offset)
			{
				fate->updateNext = (uint64) r[mid];
				return;
			}
			if ((uint64) (uint32) o[mid] < offset)
				lo = mid + 1;
			else
				hi = mid - 1;
		}
		return;
	}

	/* a rewrite's map: the last run that starts at or before the offset */
	if (offset >= (uint64) DatumGetInt64(md) || (uint64) (uint32) o[0] > offset)
		return;
	lo = 0;
	hi = n - 1;
	while (lo < hi)
	{
		int			mid = lo + (hi - lo + 1) / 2;

		if ((uint64) (uint32) o[mid] <= offset)
			lo = mid;
		else
			hi = mid - 1;
	}
	fate->mapped = true;
	if (r[lo] > 0)
		fate->rewriteNext = (uint64) r[lo] + (offset - (uint64) (uint32) o[lo]);
	else
		fate->mapKind = (uint8) (-r[lo]);
}

/*
 * PgColumnarRowForwardFind
 *		#2425 M2: what row_forward says of row, under snapshot, found by row
 *		number, so it serves a row whose group is retired. The rows with the
 *		greatest first_row at or below row are its group's, if it has any: row
 *		numbers are never reused within a storage, so groups' ranges never
 *		overlap. Their user pointers and their map then answer for the offset;
 *		a map that does not cover it says nothing. False when nothing does.
 */
bool
PgColumnarRowForwardFind(uint64 storageId, uint64 row, Snapshot snapshot,
						 PgColumnarRowForwardFate *fate)
{
	Relation	rel;
	Relation	idx;
	Oid			idxOid;
	ScanKeyData key[2];
	HeapTuple	tuple;
	int64		best = -1;

	memset(fate, 0, sizeof(*fate));
	if (!PgColumnarRowForwardPresent())
		return false;
	rel = open_columnar_table("row_forward", AccessShareLock);
	idxOid = pgcolumnar_index_oid("row_forward_idx");
	if (OidIsValid(idxOid))
	{
		/* backward from row: the first first_row met is the greatest */
		SysScanDesc scan;

		idx = index_open(idxOid, AccessShareLock);
		ScanKeyInit(&key[0], Anum_row_forward_storage_id, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum((int64) storageId));
		ScanKeyInit(&key[1], Anum_row_forward_first_row, BTLessEqualStrategyNumber,
					F_INT8LE, Int64GetDatum((int64) row));
		scan = systable_beginscan_ordered(rel, idx, snapshot, 2, key);
		while (HeapTupleIsValid(tuple = systable_getnext_ordered(scan, BackwardScanDirection)))
		{
			bool		isnull;
			int64		fr = DatumGetInt64(heap_getattr(tuple, Anum_row_forward_first_row,
														RelationGetDescr(rel), &isnull));

			if (isnull)
				continue;
			if (best >= 0 && fr != best)
				break;
			best = fr;
			row_forward_entry(tuple, RelationGetDescr(rel), row - (uint64) fr, fate);
		}
		systable_endscan_ordered(scan);
		index_close(idx, AccessShareLock);
	}
	else
	{
		SysScanDesc scan;
		PgColumnarRowForwardFate cur;

		memset(&cur, 0, sizeof(cur));
		ScanKeyInit(&key[0], Anum_row_forward_storage_id, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum((int64) storageId));
		scan = catalog_beginscan(rel, InvalidOid, false, snapshot, 1, key);
		while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
		{
			bool		isnull;
			int64		fr = DatumGetInt64(heap_getattr(tuple, Anum_row_forward_first_row,
														RelationGetDescr(rel), &isnull));

			if (isnull || fr > (int64) row || fr < best)
				continue;
			if (fr > best)
			{
				memset(&cur, 0, sizeof(cur));
				best = fr;
			}
			row_forward_entry(tuple, RelationGetDescr(rel), row - (uint64) fr, &cur);
		}
		systable_endscan(scan);
		*fate = cur;
	}
	table_close(rel, AccessShareLock);
	return fate->updateNext != 0 || fate->mapped;
}

/* -------------------------------------------------------------------------
 * pgcolumnar.row_lock_record: the carried record (#2095, section 6, K1)
 *
 * A columnar UPDATE writes the new version under a new row number, and row
 * lock tags are keyed by row number, so a KeyShare lock on the old row does not
 * cover the new one. Heap carries KeyShare lockers forward in the new version's
 * xmax. Here a non-key UPDATE stores the old row's KeyShare holders as the new
 * row's record, and a DELETE or key UPDATE of the new row waits for those still
 * in progress. A row gets a record only when the UPDATE found a holder.
 *
 * Read and written under the caller's snapshot. A writer of the new row can see
 * it only once the UPDATE that made it has committed, or is its own, and the
 * record commits with that UPDATE. So the same snapshot that shows the row
 * shows its record.
 * ------------------------------------------------------------------------- */
#define Natts_row_lock_record 3
#define Anum_row_lock_record_storage_id 1
#define Anum_row_lock_record_row_number 2
#define Anum_row_lock_record_holders 3

/* the table exists only once the SQL is at 1.0-alpha6 with #2095 */
bool
PgColumnarRowLockRecordPresent(void)
{
	return OidIsValid(get_relname_relid("row_lock_record", pgcolumnar_schema_oid()));
}

/*
 * PgColumnarRowLockRecordWrite
 *		Store xids, n of them, as the record of (storageId, rowNumber).
 */
void
PgColumnarRowLockRecordWrite(uint64 storageId, uint64 rowNumber,
							 const TransactionId *xids, int n)
{
	Relation	rel = open_columnar_table("row_lock_record", RowExclusiveLock);
	Datum		values[Natts_row_lock_record];
	bool		nulls[Natts_row_lock_record];
	Datum	   *elems = palloc(sizeof(Datum) * Max(n, 1));
	int16		typlen;
	bool		typbyval;
	char		typalign;
	ArrayType  *arr;
	HeapTuple	tuple;
	int			i;

	for (i = 0; i < n; i++)
		elems[i] = FullTransactionIdGetDatum(PgColumnarFullXid(xids[i]));
	get_typlenbyvalalign(XID8OID, &typlen, &typbyval, &typalign);

	memset(nulls, false, sizeof(nulls));
	values[Anum_row_lock_record_storage_id - 1] = Int64GetDatum((int64) storageId);
	values[Anum_row_lock_record_row_number - 1] = Int64GetDatum((int64) rowNumber);
	arr = construct_array(elems, n, XID8OID, typlen, typbyval, typalign);
	values[Anum_row_lock_record_holders - 1] = PointerGetDatum(arr);
	tuple = heap_form_tuple(RelationGetDescr(rel), values, nulls);
	CatalogTupleInsert(rel, tuple);
	heap_freetuple(tuple);
	pfree(arr);
	pfree(elems);
	table_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarRowLockRecordRead
 *		The record of (storageId, rowNumber) under snapshot: how many xids, in
 *		*xids (palloc'd). 0 when the row has none.
 */
int
PgColumnarRowLockRecordRead(uint64 storageId, uint64 rowNumber,
							Snapshot snapshot, TransactionId **xids)
{
	Relation	rel = open_columnar_table("row_lock_record", AccessShareLock);
	Oid			idx = pgcolumnar_index_oid("row_lock_record_pkey");
	ScanKeyData key[2];
	SysScanDesc scan;
	HeapTuple	tuple;
	int			count = 0;

	*xids = NULL;
	ScanKeyInit(&key[0], Anum_row_lock_record_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_row_lock_record_row_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) rowNumber));
	scan = catalog_beginscan(rel, idx, OidIsValid(idx), snapshot, 2, key);
	if (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, Anum_row_lock_record_holders,
									 RelationGetDescr(rel), &isnull);

		if (!isnull)
		{
			Datum	   *elems;
			int			n;
			int16		typlen;
			bool		typbyval;
			char		typalign;
			int			i;

			get_typlenbyvalalign(XID8OID, &typlen, &typbyval, &typalign);
			deconstruct_array(DatumGetArrayTypeP(d), XID8OID, typlen, typbyval,
							  typalign, &elems, NULL, &n);
			*xids = palloc(sizeof(TransactionId) * Max(n, 1));
			for (i = 0; i < n; i++)
				(*xids)[count++] = XidFromFullTransactionId(DatumGetFullTransactionId(elems[i]));
			pfree(elems);
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return count;
}

/*
 * PgColumnarRowLockRecordLiveRows
 *		The rows of storageId whose record, under snapshot, names a holder
 *		still in progress, in *rows (palloc'd, ascending). An online rewrite
 *		must not move them (#2095 step 5, finding 10): the record is keyed by
 *		the row number, and its holders hold the old version's pin, not this
 *		row's. Records are rare, so the whole storage is read.
 */
int
PgColumnarRowLockRecordLiveRows(uint64 storageId, Snapshot snapshot, uint64 **rows)
{
	Relation	rel;
	Oid			idx;
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	int			n = 0;
	int			max = 0;
	int16		typlen;
	bool		typbyval;
	char		typalign;

	*rows = NULL;
	if (!PgColumnarRowLockRecordPresent())
		return 0;
	get_typlenbyvalalign(XID8OID, &typlen, &typbyval, &typalign);
	rel = open_columnar_table("row_lock_record", AccessShareLock);
	idx = pgcolumnar_index_oid("row_lock_record_pkey");
	ScanKeyInit(&key[0], Anum_row_lock_record_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	scan = catalog_beginscan(rel, idx, OidIsValid(idx), snapshot, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, Anum_row_lock_record_holders,
									 RelationGetDescr(rel), &isnull);
		Datum	   *elems;
		int			ne;
		int			i;
		bool		live = false;

		if (isnull)
			continue;
		deconstruct_array(DatumGetArrayTypeP(d), XID8OID, typlen, typbyval,
						  typalign, &elems, NULL, &ne);
		for (i = 0; i < ne && !live; i++)
		{
			TransactionId x = XidFromFullTransactionId(DatumGetFullTransactionId(elems[i]));

			live = TransactionIdIsCurrentTransactionId(x) || TransactionIdIsInProgress(x);
		}
		if (!live)
			continue;
		if (n == max)
		{
			max = Max(8, max * 2);
			*rows = *rows == NULL ? palloc(sizeof(uint64) * max)
				: repalloc(*rows, sizeof(uint64) * max);
		}
		(*rows)[n++] = (uint64) DatumGetInt64(heap_getattr(tuple, Anum_row_lock_record_row_number,
														   RelationGetDescr(rel), &isnull));
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return n;
}

/*
 * PgColumnarRowLockRecordAny
 *		Does any row of storageId have a record, under snapshot?
 */
bool
PgColumnarRowLockRecordAny(uint64 storageId, Snapshot snapshot)
{
	Relation	rel = open_columnar_table("row_lock_record", AccessShareLock);
	Oid			idx = pgcolumnar_index_oid("row_lock_record_pkey");
	ScanKeyData key[1];
	SysScanDesc scan;
	bool		any;

	ScanKeyInit(&key[0], Anum_row_lock_record_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	scan = catalog_beginscan(rel, idx, OidIsValid(idx), snapshot, 1, key);
	any = HeapTupleIsValid(catalog_getnext(scan));
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return any;
}

/*
 * PgColumnarPruneRowLockCatalog
 *		Lazy VACUUM (#2095 step 4 review, finding 5): delete the records of
 *		storageId whose holders all precede oldestXmin, and its forward pointers
 *		and rewrite maps whose writer does. A record is read only for holders
 *		still in progress. A pointer or a map is read by a transaction whose
 *		snapshot still saw the row it starts from, so its writer had not
 *		committed when that snapshot was taken, and the snapshot holds
 *		oldestXmin at or below the writer (#2425 M3). Neither can be needed once
 *		no transaction that old runs. Returns how many rows went.
 */
int64
PgColumnarPruneRowLockCatalog(uint64 storageId, TransactionId oldestXmin)
{
	FullTransactionId oldest;
	Relation	rel;
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	int64		pruned = 0;
	Oid			idx;

	if (!TransactionIdIsNormal(oldestXmin) ||
		!PgColumnarRowLockRecordPresent() || !PgColumnarRowForwardPresent())
		return 0;
	oldest = PgColumnarFullXid(oldestXmin);

	rel = open_columnar_table("row_lock_record", RowExclusiveLock);
	ScanKeyInit(&key[0], Anum_row_lock_record_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	idx = pgcolumnar_scan_index_oid(rel, "row_lock_record_pkey");
	scan = catalog_beginscan(rel, idx, OidIsValid(idx), NULL, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, Anum_row_lock_record_holders,
									 RelationGetDescr(rel), &isnull);
		bool		ended = true;

		if (!isnull)
		{
			Datum	   *elems;
			bool	   *enulls;
			int			n;
			int			i;
			int16		typlen;
			bool		typbyval;
			char		typalign;

			get_typlenbyvalalign(XID8OID, &typlen, &typbyval, &typalign);
			deconstruct_array(DatumGetArrayTypeP(d), XID8OID, typlen, typbyval,
							  typalign, &elems, &enulls, &n);
			for (i = 0; i < n && ended; i++)
				ended = enulls[i] ||
					FullTransactionIdPrecedes(DatumGetFullTransactionId(elems[i]), oldest);
		}
		if (ended)
		{
			CatalogTupleDelete(rel, &tuple->t_self);
			pruned++;
		}
	}
	systable_endscan(scan);
	table_close(rel, RowExclusiveLock);

	rel = open_columnar_table("row_forward", RowExclusiveLock);
	ScanKeyInit(&key[0], Anum_row_forward_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	idx = pgcolumnar_scan_index_oid(rel, "row_forward_idx");
	scan = catalog_beginscan(rel, idx, OidIsValid(idx), NULL, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		if (TransactionIdPrecedes(HeapTupleHeaderGetXmin(tuple->t_data), oldestXmin))
		{
			CatalogTupleDelete(rel, &tuple->t_self);
			pruned++;
		}
	}
	systable_endscan(scan);
	table_close(rel, RowExclusiveLock);
	return pruned;
}

void
PgColumnarDeleteMetadata(uint64 storageId)
{
	delete_rows_by_storage_id("delete_vector", Anum_delete_vector_storage_id, storageId);
	/* native format catalog (PGCN v1); no-op rows for 2.2-line tables */
	delete_rows_by_storage_id("column_chunk", Anum_column_chunk_storage_id, storageId);
	delete_rows_by_storage_id("zone_map", Anum_zone_map_storage_id, storageId);
	delete_rows_by_storage_id("bloom", Anum_bloom_storage_id, storageId);
	/* #1309, present only once the SQL is at 1.0-alpha6, as column_extent below */
	if (PgColumnarSketchCatalogPresent())
		delete_rows_by_storage_id("sketch", Anum_sketch_storage_id, storageId);
	delete_rows_by_storage_id("free_space", Anum_free_space_storage_id, storageId);
	delete_rows_by_storage_id("retired_group", Anum_retired_group_storage_id, storageId);
	/* #2095, present only once the SQL has the carried record */
	if (PgColumnarRowLockRecordPresent())
		delete_rows_by_storage_id("row_lock_record", Anum_row_lock_record_storage_id, storageId);
	if (PgColumnarRowForwardPresent())
		delete_rows_by_storage_id("row_forward", Anum_row_forward_storage_id, storageId);
	/*
	 * #1304 option 5. Present only once the extension's SQL is at 1.0-alpha6; a
	 * library ahead of its SQL must still be able to drop and truncate.
	 */
	if (PgColumnarExtentCatalogPresent())
		delete_rows_by_storage_id("column_extent", Anum_column_extent_storage_id, storageId);
	delete_rows_by_storage_id("row_group", Anum_row_group_storage_id, storageId);
	delete_rows_by_storage_id("storage", Anum_native_storage_storage_id, storageId);

	/*
	 * The third row-group loss path (#709, #721 review). The vacuum-family
	 * callers pass an OLD storage id a memo cannot be keyed on, but the
	 * TRUNCATE path (pgcolumnar_relation_nontransactional_truncate) wipes
	 * the metadata of the SAME storage id a memo may hold. Today a stale HIT
	 * is additionally masked by TRUNCATE marking the command id used, so the
	 * next fetch's cid differs -- but that is a cid accident of the current
	 * truncate path, exactly the class of unstated invariant the retirement
	 * reset above was once wrongly rested on (it held on PG17 and broke on
	 * PG18). Reset here so the memo's correctness does not depend on it.
	 */
	PgColumnarGroupMemoReset(true);

	/*
	 * The decoded-group cache is scoped to the top-level statement, not to the
	 * command (#2369), so no command id masks a stale hit for it either. After
	 * the TRUNCATE path's wipe the metapage hands out the same offsets again, and
	 * past half of the row numbers the same group and row numbers too (#2714). A
	 * group of the same shape would then match an entry decoded from the old one.
	 */
	PgColumnarFetchCacheInvalidate();
}

/*
 * Opt-in, default off. Set for its own session by a pgcolumnar.parallel_copy
 * loader (backing the pgcolumnar.bulk_parallel_writer GUC, registered in
 * _PG_init) so PgColumnarInsertNativeStorageRow can skip the storage-row creation
 * advisory lock when the row already exists committed. Ordinary writes never set
 * it, so the default write path is unchanged.
 */
bool		pgcolumnar_bulk_parallel_writer = false;

/*
 * The target of a single-table pgcolumnar.parallel_copy load, set only by its
 * loaders and never by the GUC above (#2161); InvalidOid everywhere else. The
 * coordinator has created and committed the storage row of the target and of
 * each of its projections before the loaders started, so a row of the target's
 * that is absent (or not yet at this build's stamp) can only mean DDL that
 * committed during the load, such as add_projection. Creating it would take the
 * transaction-scoped storage-row lock, which the loader's PREPARE TRANSACTION
 * keeps, and the next loader would wait on it until the statement is
 * cancelled. Such a loader fails instead, and the coordinator rolls every range
 * back. Only the target's storages are refused: a trigger may write another
 * columnar table, whose row nobody pre-created. A session that sets
 * bulk_parallel_writer by hand keeps the locked path.
 */
Oid			pgcolumnar_parallel_copy_target = InvalidOid;

/*
 * PgColumnarInsertNativeStorageRow, PgColumnarInsertRowGroupRow,
 * PgColumnarInsertColumnChunkRow
 *		Record the native-format catalog rows (PGCN v1, native spec 11). Called
 *		by the native writer's flush. The 2.2-line writer does not use these.
 */
/*
 * columnar_relation_is_new_in_xact
 *		Was this relation created by the transaction that is now writing to it?
 *
 *		rd_createSubid is set while a relation's creating (sub)transaction is
 *		still uncommitted and cleared at commit, so a true answer means no other
 *		session can see the relation yet. That is the exact condition under which
 *		the first-writer race below cannot happen: there is no second writer.
 *
 *		Deliberately NOT rd_newRelfilelocatorSubid. A relation rewritten by this
 *		transaction (TRUNCATE, CLUSTER, ALTER TABLE) is still visible to other
 *		sessions in its previous form, so another backend can be writing to it and
 *		the race is live. Only creation makes a relation invisible.
 *
 *		Opened with NoLock: the caller is mid-write and already holds a lock on
 *		this relation, and taking another here would be lock traffic on the hot
 *		flush path for a relcache field.
 */
static bool
columnar_relation_is_new_in_xact(Oid relid)
{
	Relation	rel;
	bool		isNew;

	if (!OidIsValid(relid))
		return false;

	rel = RelationIdGetRelation(relid);
	if (!RelationIsValid(rel))
		return false;
	isNew = (rel->rd_createSubid != InvalidSubTransactionId);
	RelationClose(rel);
	return isNew;
}

/*
 * storage_row_probe
 *		Read the storage row the scan positioned on, if any (#1137).
 *
 *		Returns STORAGE_ROW_ABSENT, STORAGE_ROW_CURRENT, or STORAGE_ROW_OLDER when
 *		the row's format_version is below `formatVersion` -- a table an earlier
 *		build wrote. With `raise`, an older row is first updated to
 *		`formatVersion`.
 *
 *		THE STAMP MUST MOVE WHEN THIS BUILD APPENDS TO AN OLDER TABLE. The stamp
 *		is what lets an older binary refuse bytes it cannot read, and this build
 *		writes chunks with no validity bitmap (#1130). A table stamped 1 that this
 *		build has appended to holds those chunks, and an alpha4 binary would accept
 *		the stamp and read a row that holds a value as NULL. Raising the stamp on
 *		the first flush closes that: the whole table becomes one this build can
 *		read (every version from COLUMNAR_NATIVE_FORMAT_MIN_READABLE up) and an
 *		older one refuses. A table this build only READS keeps its stamp, so
 *		reading alone never locks an older binary out.
 */
#define STORAGE_ROW_ABSENT	0
#define STORAGE_ROW_CURRENT	1
#define STORAGE_ROW_OLDER	2

static int
storage_row_probe(Relation rel, SysScanDesc scan, int32 formatVersion, bool raise)
{
	HeapTuple	tuple = catalog_getnext(scan);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	bool		isnull;
	Datum		d;

	if (!HeapTupleIsValid(tuple))
		return STORAGE_ROW_ABSENT;

	d = heap_getattr(tuple, Anum_native_storage_format_version, tupdesc, &isnull);
	if (isnull || DatumGetInt32(d) >= formatVersion)
		return STORAGE_ROW_CURRENT;

	if (raise)
	{
		Datum		values[Natts_native_storage];
		bool		nulls[Natts_native_storage];
		bool		replace[Natts_native_storage];
		HeapTuple	newTuple;

		memset(values, 0, sizeof(values));
		memset(nulls, false, sizeof(nulls));
		memset(replace, false, sizeof(replace));
		values[Anum_native_storage_format_version - 1] = Int32GetDatum(formatVersion);
		replace[Anum_native_storage_format_version - 1] = true;
		newTuple = heap_modify_tuple(tuple, tupdesc, values, nulls, replace);
		CatalogTupleUpdate(rel, &newTuple->t_self, newTuple);
		heap_freetuple(newTuple);
	}
	return STORAGE_ROW_OLDER;
}

/*
 * storage_row_latest
 *		storage_row_probe against the latest committed state.
 *
 * GetLatestSnapshot, so a writer that waited on the storage-row lock sees the
 * row the holder just committed, with curcid advanced
 * (PgColumnarCatalogSnapshot), so a second flush in this same transaction still
 * sees the row this transaction already inserted. The latest snapshot must be
 * pushed active before it drives a heap visibility check: PostgreSQL 18
 * asserts a scan snapshot is registered or active (heapam_visibility.c), and
 * the catalog-snapshot copy inherits the active count.
 */
static int
storage_row_latest(Relation rel, uint64 storageId, int32 formatVersion, bool raise)
{
	ScanKeyData key[1];
	SysScanDesc scan;
	Oid			scanIdx;
	int			state;

	PushActiveSnapshot(GetLatestSnapshot());
	ScanKeyInit(&key[0], Anum_native_storage_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	scanIdx = pgcolumnar_scan_index_oid(rel, "storage_pkey");
	scan = catalog_beginscan(rel, scanIdx, OidIsValid(scanIdx),
							  PgColumnarCatalogSnapshot(GetActiveSnapshot()), 1, key);
	state = storage_row_probe(rel, scan, formatVersion, raise);
	systable_endscan(scan);
	PopActiveSnapshot();
	return state;
}

/*
 * storage_row_lock_for_write
 *		Take the storage-row lock (class 102) a write to storageId needs, and
 *		raise the row if an earlier build stamped it (#2184). Returns the state
 *		seen under the lock; STORAGE_ROW_ABSENT means the caller inserts the row,
 *		holding ExclusiveLock.
 *
 * Two modes of one lock. A row already at this build's stamp needs nothing
 * written, so an inserting writer holds the lock in ShareLock only, to
 * transaction end: writers do not exclude each other, while a rewrite, which
 * takes ExclusiveLock (lock_rewrite_groups), still waits for every open writer
 * and makes new writers wait for it. A deleting writer (`deleting`) takes no
 * lock on such a row, so deletes wait neither for each other nor for a rewrite
 * of other row groups.
 *
 * Writers must not exclude each other here because a writer also holds the
 * chunk-group lock (class 101) of each row group it deletes from, to commit,
 * and takes the two classes in whatever order its statements run. With this
 * lock exclusive, one transaction that flushed rows and then deleted in group
 * g, and another that deleted in g and then flushed rows, each waited for the
 * other: deadlock_detected (40P01). Taking this lock before every group lock
 * would instead serialize every DELETE on the table.
 *
 * Only a writer that inserts or raises the row keeps ExclusiveLock to commit,
 * so a writer that waited for it re-checks after that write has committed. A
 * delete raises too, before its flush takes any group lock: a raiser holds
 * ExclusiveLock to commit, and a delete that had taken a group lock first could
 * be waited for by the raiser while the delete's own later insert waited for
 * the raiser. So a writer waits on this lock only before it holds a group lock
 * of the storage, and no cycle passes through the two classes. A writer that
 * waited and then finds the row current keeps no more than the others do.
 */
static int
storage_row_lock_for_write(Relation rel, uint64 storageId, int32 formatVersion,
						   bool deleting)
{
	LOCKTAG		tag;
	int			state;

	storage_row_lock_tag(&tag, storageId);
	state = storage_row_latest(rel, storageId, formatVersion, false);
	if (state == STORAGE_ROW_CURRENT)
	{
		/* current stays current: nothing is written, so no re-check */
		if (!deleting)
			(void) LockAcquire(&tag, ShareLock, false, false);
		return state;
	}

	/* this transaction may keep 102 to commit: see PgColumnarRewriteTurnstileBeforeWrite */
	rewrite_turnstile_passed = true;
	(void) LockAcquire(&tag, ExclusiveLock, false, false);
	state = storage_row_latest(rel, storageId, formatVersion, true);
	if (state == STORAGE_ROW_CURRENT)
	{
		/* another writer inserted or raised it while this one waited */
		if (!deleting)
			(void) LockAcquire(&tag, ShareLock, false, false);
		LockRelease(&tag, ExclusiveLock, false);
	}
	return state;
}

/*
 * refuse_reset_storage_id (#2105)
 *		Storage 0 is what the metapage of every unlogged table a crash reset
 *		names until its first writer moves it (PgColumnarPrepareUnloggedWrite).
 *		A row filed under it would be read by every such table, so a writer
 *		that reaches a catalog insert with it is a bug, and fails loudly.
 *
 *		Defence in depth: no write path is known to reach a catalog insert
 *		with storage id 0. Every one found (INSERT, COPY, parallel_copy's
 *		coordinator, the projection build, the vacuum-family rewrites) calls
 *		PgColumnarPrepareUnloggedWrite first, so no test can make this fire;
 *		jdatcmd's review of #2314 probed eleven such paths on a reset table.
 */
static void
refuse_reset_storage_id(uint64 storageId, const char *catalog)
{
	if (storageId == 0)
		elog(ERROR, "pgcolumnar: refusing to record a %s row under storage id 0, the storage of an unlogged table reset by crash recovery",
			 catalog);
}

void
PgColumnarInsertNativeStorageRow(const NativeStorageMetadata *s)
{
	Oid			scanIdx;
	Relation	rel = open_columnar_table("storage", RowExclusiveLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	Datum		values[Natts_native_storage];
	bool		nulls[Natts_native_storage];
	HeapTuple	tuple;
	Snapshot	snapshot;
	ScanKeyData key[1];
	SysScanDesc scan;
	bool		exists;

	refuse_reset_storage_id(s->storageId, "storage");

	/*
	 * The storage row is written once per storage id, but the native writer
	 * calls this on every row-group flush, so it must be idempotent. Under
	 * concurrent first-writes to the same table both backends' inserts are
	 * invisible to each other's snapshot, so a plain check-then-insert would let
	 * both insert and the second would fail on storage_pkey (issue seen by the
	 * concurrent differential suite in native mode). Serialize creators with a
	 * transaction-scoped advisory lock keyed by the storage id (discriminator 2,
	 * distinct from the delete_vector lock's 1), then re-check against the latest
	 * committed state: the loser of the race sees the winner's committed row and
	 * skips the insert. The lock is held to transaction end so the winner's row
	 * is committed and visible before the loser proceeds.
	 */
	/*
	 * Bulk-parallel fast path (opt-in, default off). A pgcolumnar.parallel_copy
	 * loader sets pgcolumnar_bulk_parallel_writer for its own session; when the
	 * storage row already exists in the latest committed state we skip the advisory
	 * lock entirely and return. That lock exists ONLY to serialize the first-writer
	 * creation race -- once the row is committed there is nothing to wait for -- and
	 * holding it exclusively to transaction end, as every writer did before #2184,
	 * made concurrent writers to one storage serialize and, under two-phase commit,
	 * deadlock. (An ordinary writer now holds it in ShareLock; see
	 * storage_row_lock_for_write.) Skipping it (only
	 * when the row provably exists, and only for an opting-in loader whose
	 * coordinator pre-created and committed that row) lets N loaders write one
	 * table's storage concurrently and 2PC-safely. Every ordinary write leaves the
	 * flag false and takes the unchanged path below.
	 */
	if (pgcolumnar_bulk_parallel_writer)
	{
		PushActiveSnapshot(GetLatestSnapshot());
		snapshot = PgColumnarCatalogSnapshot(GetActiveSnapshot());
		ScanKeyInit(&key[0], Anum_native_storage_storage_id, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum((int64) s->storageId));
		scanIdx = pgcolumnar_scan_index_oid(rel, "storage_pkey");
		scan = catalog_beginscan(rel, scanIdx, OidIsValid(scanIdx), snapshot, 1, key);
		/*
		 * Only a row already at this build's stamp lets the loader skip the
		 * lock. An older one has to be raised, and raising is an UPDATE that two
		 * unserialized loaders would race on, so it falls through to the locked
		 * path below. The coordinator's PgColumnarEnsureStorageRow takes that
		 * path first, so in practice the loaders find it raised. A parallel_copy
		 * loader that finds a row of its target absent or older fails below
		 * instead (#2161): its coordinator wrote every row of the target it knew
		 * of, so such a row is DDL that committed during the load, and taking the
		 * lock would hang the load.
		 */
		exists = storage_row_probe(rel, scan, s->formatVersion, false) ==
			STORAGE_ROW_CURRENT;
		systable_endscan(scan);
		PopActiveSnapshot();
		if (exists)
		{
			table_close(rel, RowExclusiveLock);
			return;
		}
		if (OidIsValid(pgcolumnar_parallel_copy_target) &&
			s->relationOid == pgcolumnar_parallel_copy_target)
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("storage %llu of \"%s\" has no storage row that was committed before the load started; a projection added during the load cannot be loaded in parallel, so run the load again",
							(unsigned long long) s->storageId,
							get_rel_name(s->relationOid))));
	}

	/*
	 * A relation this transaction created cannot be seen by anyone else, so the
	 * first-writer race the lock below defends against cannot happen, and the
	 * fresh snapshot that detects it is not needed either (issue #387).
	 *
	 * That matters beyond saving work: GetLatestSnapshot() raises "cannot update
	 * SecondarySnapshot during a parallel operation" under IsInParallelMode(),
	 * and CREATE TABLE ... USING pgcolumnar AS SELECT runs the whole executor in
	 * parallel mode whenever the source plan is parallel, which is the default at
	 * any size worth loading. So this path failed outright on every major.
	 *
	 * The condition is creation, NOT parallel mode. Being in parallel mode says
	 * nothing about whether a second writer exists; a committed, empty columnar
	 * table can be first-written by two sessions at once, and skipping the lock
	 * there would restore the storage_pkey failure the concurrent differential
	 * suite found. Invisibility is what makes it safe.
	 *
	 * The existence check is still needed, because the writer calls this on every
	 * row-group flush and it must stay idempotent. It reads the active snapshot
	 * with curcid advanced, which sees this transaction's own earlier insert and
	 * touches no global snapshot state.
	 */
	if (columnar_relation_is_new_in_xact(s->relationOid) && ActiveSnapshotSet())
	{
		snapshot = PgColumnarCatalogSnapshot(GetActiveSnapshot());
		ScanKeyInit(&key[0], Anum_native_storage_storage_id, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum((int64) s->storageId));
		scanIdx = pgcolumnar_scan_index_oid(rel, "storage_pkey");
		scan = catalog_beginscan(rel, scanIdx, OidIsValid(scanIdx), snapshot, 1, key);
		/* Invisible to every other backend, so the raise cannot race. */
		exists = storage_row_probe(rel, scan, s->formatVersion, true) !=
			STORAGE_ROW_ABSENT;
		systable_endscan(scan);
		if (exists)
		{
			table_close(rel, RowExclusiveLock);
			return;
		}
		goto insert_row;
	}
	/* the storage-row lock below: see PgColumnarRewriteTurnstileBeforeWrite (#2185) */
	rewrite_turnstile_passed = true;

	/* see storage_row_lock_for_write (#2184) */
	if (storage_row_lock_for_write(rel, s->storageId, s->formatVersion, false) !=
		STORAGE_ROW_ABSENT)
	{
		table_close(rel, RowExclusiveLock);
		return;
	}

insert_row:
	memset(nulls, false, sizeof(nulls));
	values[Anum_native_storage_storage_id - 1] = Int64GetDatum((int64) s->storageId);
	values[Anum_native_storage_relation_oid - 1] = ObjectIdGetDatum(s->relationOid);
	values[Anum_native_storage_format_version - 1] = Int32GetDatum(s->formatVersion);
	values[Anum_native_storage_vector_length - 1] = Int32GetDatum(s->vectorLength);
	values[Anum_native_storage_row_group_limit - 1] = Int32GetDatum(s->rowGroupLimit);
	/*
	 * A new storage starts unordered. An ordering rewrite sets this afterwards
	 * (PgColumnarSetSortedThrough); an unsorted one leaves it NULL, which is what
	 * makes a rewrite reset the sort state with no invalidation step.
	 */
	nulls[Anum_native_storage_sorted_through - 1] = true;
	nulls[Anum_native_storage_sorted_from - 1] = true;
	nulls[Anum_native_storage_sorted_by - 1] = true;
	nulls[Anum_native_storage_sorted_kind - 1] = true;

	tuple = heap_form_tuple(tupdesc, values, nulls);
	metadata_flush_insert(rel, tuple);
	heap_freetuple(tuple);
	metadata_flush_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarStorageRowLockHeldByMe
 *		True when this transaction holds the storage-row lock that
 *		PgColumnarInsertNativeStorageRow takes for storageId (#2211).
 *
 * The writer takes it on every row-group flush, whether or not the storage row
 * is committed already, and holds it to transaction end; only a relation
 * created in this transaction, and a bulk loader that finds the row committed,
 * skip it. parallel_copy's coordinator and loaders take it in their own
 * transactions, so a caller holding it would leave them waiting on it while
 * the caller waits on them. Reads this backend's local lock table only.
 */
bool
PgColumnarStorageRowLockHeldByMe(uint64 storageId)
{
	LOCKTAG		tag;

	SET_LOCKTAG_ADVISORY(tag, MyDatabaseId,
						 (uint32) (storageId >> 32),
						 (uint32) (storageId & 0xFFFFFFFF),
						 PGCOLUMNAR_LOCKCLASS_STORAGE_ROW);
#if PG_VERSION_NUM >= 170000
	return LockHeldByMe(&tag, ExclusiveLock, false) ||
		LockHeldByMe(&tag, ShareLock, false);
#else
	return LockHeldByMe(&tag, ExclusiveLock) || LockHeldByMe(&tag, ShareLock);
#endif
}

/*
 * PgColumnarRaiseStorageRowBeforeDelete
 *		Before a delete flush takes its first chunk-group lock (class 101), raise
 *		a storage row an earlier build stamped, as an insert's flush would, and
 *		otherwise take nothing (#2184; see storage_row_lock_for_write).
 */
void
PgColumnarRaiseStorageRowBeforeDelete(uint64 storageId)
{
	Relation	rel = open_columnar_table("storage", RowExclusiveLock);

	(void) storage_row_lock_for_write(rel, storageId, COLUMNAR_NATIVE_FORMAT_VERSION,
									  true);
	table_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarRetargetStorageRelation
 *		Point this relation's storage row at the OID that survived the rewrite.
 *
 *		ALTER COLUMN TYPE rewrites through the transient relation make_new_heap
 *		builds. The flush records that transient's OID (columnar_write_state.c,
 *		RelationGetRelid of the relation it was handed). The swap keeps the
 *		user's OID and drops the transient, so pgcolumnar.storage.relation_oid
 *		names a relation that no longer exists. The written-geometry lookup is
 *		keyed on that column and finds nothing. The rows are still readable:
 *		the metapage on the surviving relation already names the storage id
 *		the rewrite wrote.
 *
 *		A no-op when the row already names this relation, which is TRUNCATE
 *		and any statement that did not rewrite, and when the relation has no
 *		storage row yet.
 */
void
PgColumnarRetargetStorageRelation(Oid relid)
{
	Relation	userRel;
	uint64		storageId;

	if (!OidIsValid(relid) || !PgColumnarIsColumnarRelation(relid))
		return;

	/*
	 * ONLY A RELATION THIS STATEMENT ALREADY HOLDS (#1297 probe). The repair
	 * gate calls this for every inheritor of the ALTER's target, and an ALTER
	 * that does not recurse -- DETACH, DETACH CONCURRENTLY, ATTACH, ALTER TABLE
	 * ONLY -- locks none of the OTHER partitions. Opening them with NoLock was
	 * an Assert in relation_open on every assert-enabled build, and on a release
	 * build an unlocked open racing a concurrent DROP.
	 *
	 * Taking AccessShareLock instead would be correct and would cost one lock
	 * per partition on every such ALTER, which on a table of thousands of
	 * partitions can exhaust the shared lock table where the statement itself
	 * needed one lock. It is also unnecessary: a relation this statement
	 * rewrote is locked by it until commit, so a relation this transaction
	 * holds no lock on cannot be one whose storage row needs repointing.
	 */
	if (!CheckRelationOidLockedByMe(relid, AccessShareLock, true))
		return;

	userRel = table_open(relid, NoLock);
	storageId = PgColumnarStorageId(userRel);
	table_close(userRel, NoLock);
	if (storageId == 0)
		return;

	PgColumnarSetStorageRelation(storageId, relid);
}

/*
 * PgColumnarSetStorageRelation
 *		Make the storage row of storageId name relid, when it names another
 *		relation. A no-op when there is no storage row yet.
 *
 *		CLUSTER and VACUUM FULL (#2103) call it directly: they write the new
 *		storage through the transient make_new_heap builds, as ALTER COLUMN TYPE
 *		does, but in a callback that knows both relations, and CLUSTER of every
 *		clustered table runs each table in a transaction of its own, which the
 *		statement-end repair of PgColumnarRetargetStorageRelation cannot reach.
 */
void
PgColumnarSetStorageRelation(uint64 storageId, Oid relid)
{
	Relation	rel;
	TupleDesc	tupdesc;
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Oid			storIdx;

	/*
	 * The storage row was inserted earlier in this statement. Advance the
	 * command counter so this scan sees it.
	 */
	CommandCounterIncrement();

	rel = open_columnar_table("storage", RowExclusiveLock);
	tupdesc = RelationGetDescr(rel);
	ScanKeyInit(&key[0], Anum_native_storage_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	storIdx = pgcolumnar_index_oid("storage_pkey");
	scan = catalog_beginscan(rel, storIdx, OidIsValid(storIdx), NULL, 1, key);
	tuple = catalog_getnext(scan);
	if (HeapTupleIsValid(tuple))
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, Anum_native_storage_relation_oid,
									 tupdesc, &isnull);
		Oid			stored = isnull ? InvalidOid : DatumGetObjectId(d);

		if (stored != relid)
		{
			Datum		values[Natts_native_storage];
			bool		nulls[Natts_native_storage];
			bool		replace[Natts_native_storage];
			HeapTuple	newTuple;

			memset(values, 0, sizeof(values));
			memset(nulls, false, sizeof(nulls));
			memset(replace, false, sizeof(replace));
			values[Anum_native_storage_relation_oid - 1] = ObjectIdGetDatum(relid);
			replace[Anum_native_storage_relation_oid - 1] = true;
			newTuple = heap_modify_tuple(tuple, tupdesc, values, nulls, replace);
			CatalogTupleUpdate(rel, &newTuple->t_self, newTuple);
			heap_freetuple(newTuple);
		}
	}
	systable_endscan(scan);
	table_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarRenameDeclaredSortByColumn
 *		Follow a column rename through the DECLARED sort key in
 *		pgcolumnar.options (#778).
 *
 *		options.sort_by is what pgcolumnar.vacuum_sorted(t) resolves when it is
 *		called with no explicit columns, and it holds NAMES for a deliberate
 *		reason the catalog comment gives: options is the one pgcolumnar catalog
 *		carried through pg_dump and restore, where attnums renumber and names do
 *		not. So names are correct there, and maintaining them across a rename is
 *		the only correction available.
 *
 *		Maintaining it here is not optional once the ordering mark is
 *		maintained. Before, both were consistently stale and a bare
 *		vacuum_sorted(t) at least agreed with the mark. Renaming only the mark
 *		makes the two catalogs point at DIFFERENT columns, so the same call with
 *		the same declared intent silently rewrites on a different physical key
 *		than it did yesterday.
 */
void
PgColumnarRenameDeclaredSortByColumn(Oid relid, const char *oldName,
									 const char *newName)
{
	Relation	rel;
	TupleDesc	tupdesc;
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;

	CommandCounterIncrement();

	rel = open_columnar_table("options", RowExclusiveLock);
	tupdesc = RelationGetDescr(rel);
	ScanKeyInit(&key[0], Anum_options_regclass, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(relid));

	/*
	 * options_pkey, like every other scan whose key is that column. The sixth
	 * site: five moved when the others did and this one did not, and the
	 * population was a list of function names rather than the property
	 * "the key column IS the index's column" -- which is what a list silently
	 * regrows past.
	 *
	 * AND THE PROPERTY IS WIDER THAN THIS CHANGE. Counted on both trees rather
	 * than on one:
	 *
	 *     main        44 systable_beginscan calls, 31 InvalidOid, 13 indexed
	 *     this branch 44                         , 24            , 20
	 *
	 * so this change resolves SEVEN sites, and 21 of the remaining 24 have a scan
	 * key that is a prefix of an existing index. None of the 21 is called a defect
	 * here, because none has been measured the way these seven were. #1207 carries
	 * them, with line numbers.
	 *
	 * NO PER-CATALOG TABLE HERE, DELIBERATELY. Three independent sweeps agreed on
	 * 21 and disagreed on how it splits, because a sweep that searches BACKWARDS
	 * for the nearest ScanKeyInit mis-assigns any function that scans two
	 * catalogs -- PgColumnarCheckFreeSpaceNoOverlap scans row_group at 1020 and
	 * free_space at 1041, and a backward search gives both to whichever key it
	 * meets first. The relation HANDLE passed to systable_beginscan is the ground
	 * truth; tracing it to its open_columnar_table("<name>") settles it. A table
	 * of counts in a comment is the thing this comment is warning about.
	 *
	 * THE COUNTS ABOVE ARE OF CALLS, NOT OF THE STRING. A first draft said 46 and
	 * "six", from a `grep -c systable_beginscan` that counted this very
	 * paragraph's own sentence about systable_beginscan. A comment describing a
	 * sweep is input to that sweep, which is the same trap one level down from the
	 * one it is describing.
	 *
	 * NO MEASUREMENT WILL SHOW THIS ONE. It runs on ALTER TABLE ... RENAME
	 * COLUMN, not on a plan, so the planner-path probe that found the others
	 * cannot reach it. That is the reason to fix it rather than a reason not to.
	 */
	{
		Oid			optIdx = pgcolumnar_scan_index_oid(rel, "options_pkey");

		scan = catalog_beginscan(rel, optIdx, OidIsValid(optIdx), NULL, 1, key);
	}
	if (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		/*
		 * #1309: sketch_columns holds names for the same reason sort_by does, so
		 * a rename follows into it too, or the writer would stop sketching the
		 * column without a word. Both arrays change in the one tuple update.
		 */
		int			attnos[2] = {Anum_options_sort_by, Anum_options_sketch_columns};
		int			nattnos = (tupdesc->natts >= Anum_options_sketch_columns) ? 2 : 1;
		Datum		values[Natts_options];
		bool		nulls[Natts_options];
		bool		replace[Natts_options];
		bool		any = false;
		int			a;

		memset(values, 0, sizeof(values));
		memset(nulls, false, sizeof(nulls));
		memset(replace, false, sizeof(replace));
		for (a = 0; a < nattnos; a++)
		{
			bool		isnull;
			Datum		d = heap_getattr(tuple, attnos[a], tupdesc, &isnull);
			Datum	   *elems;
			bool	   *elnulls;
			int			n;
			int			i;
			bool		hit = false;

			if (isnull)
				continue;
			deconstruct_array(DatumGetArrayTypeP(d), NAMEOID, NAMEDATALEN, false, 'c',
							  &elems, &elnulls, &n);
			for (i = 0; i < n; i++)
			{
				if (elnulls[i])
					continue;
				if (strcmp(NameStr(*DatumGetName(elems[i])), oldName) == 0)
				{
					elems[i] = DirectFunctionCall1(namein,
												   CStringGetDatum((char *) newName));
					hit = true;
				}
			}
			if (hit)
			{
				values[attnos[a] - 1] =
					PointerGetDatum(construct_array(elems, n, NAMEOID,
													NAMEDATALEN, false,
													TYPALIGN_CHAR));
				replace[attnos[a] - 1] = true;
				any = true;
			}
		}

		/*
		 * #2070: ttl_column is a single NAME, held by name for the same reason,
		 * and expire() resolves it on every run. Left stale, expire() fails, and
		 * once another time column takes the old name it cuts on that column and
		 * retires rows still inside the retention.
		 */
		if (tupdesc->natts >= Anum_options_ttl_column)
		{
			bool		isnull;
			Datum		d = heap_getattr(tuple, Anum_options_ttl_column, tupdesc,
										 &isnull);

			if (!isnull && strcmp(NameStr(*DatumGetName(d)), oldName) == 0)
			{
				values[Anum_options_ttl_column - 1] =
					DirectFunctionCall1(namein, CStringGetDatum((char *) newName));
				replace[Anum_options_ttl_column - 1] = true;
				any = true;
			}
		}

		/* a rename touching no declared column must not rewrite the row */
		if (any)
		{
			HeapTuple	newTuple = heap_modify_tuple(tuple, tupdesc, values, nulls, replace);

			CatalogTupleUpdate(rel, &newTuple->t_self, newTuple);
			heap_freetuple(newTuple);
		}
	}
	systable_endscan(scan);
	metadata_flush_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarRenameSortKeyColumn
 *		Follow an ALTER TABLE ... RENAME COLUMN through the ordering mark (#778).
 *
 *		pgcolumnar.storage records the applied sort key as a list of column
 *		NAMES, and both ordering self-gates compare that list against the
 *		CURRENT attname of the columns they were asked about -- vacuum_sorted's
 *		gate (#760) and the online recluster's (#415). Column names are not
 *		stable, and nothing else maintains the mark.
 *
 *		A three-statement swap (a->tmp, b->a, tmp->b) therefore leaves the
 *		stored name resolving to a DIFFERENT column: the gate reports "already
 *		in this order" about a column that was never sorted and skips the
 *		rewrite. For vacuum_sorted that is the failure #760 exists to prevent,
 *		reached through another door, and the table ends up neither ordered nor
 *		reclaimed with no error raised.
 *
 *		Renaming the entry rather than clearing the mark is deliberate. The
 *		DATA has not moved, so the ordering is still true of whichever column
 *		now carries the name, and following the rename keeps that fact instead
 *		of throwing away a real optimisation on every rename. It composes
 *		correctly through the swap above: {a} -> {tmp} -> {tmp} -> {b}, which is
 *		the column the rows are actually ordered by.
 *
 *		Called after the rename has executed, so a rename that ERRORS leaves the
 *		mark untouched.
 */
void
PgColumnarRenameSortKeyColumn(uint64 storageId, const char *oldName,
							  const char *newName)
{
	int64		sfrom,
				sthrough;
	List	   *skey;
	char	   *skind;
	List	   *renamed = NIL;
	ListCell   *lc;
	bool		hit = false;

	PgColumnarGetSortedInfo(storageId, &sfrom, &sthrough, &skey, &skind);
	if (skey == NIL || skind == NULL)
		return;					/* no mark to maintain */

	/*
	 * A key entry that already holds the NEW name is stale (#2175). The rename
	 * succeeded, so no live column had that name: the entry names a dropped
	 * column. A build older than #2135 left such marks, because its drop did
	 * not clear them. Followed, the rename would hand that dropped column's
	 * order to the column taking its name, and ORDER BY on it would skip the
	 * Sort. So the whole mark goes, run included, as a drop clears it
	 * (PgColumnarForgetSortKeyColumn). This is tested before the renaming
	 * loop on purpose: after it, the renamed entry also holds the new name.
	 */
	foreach(lc, skey)
	{
		if (strcmp((char *) lfirst(lc), newName) == 0)
		{
			PgColumnarSetSortedExtent(storageId, -1, -1, NIL, NULL);
			return;
		}
	}

	foreach(lc, skey)
	{
		char	   *nm = (char *) lfirst(lc);

		if (strcmp(nm, oldName) == 0)
		{
			renamed = lappend(renamed, pstrdup(newName));
			hit = true;
		}
		else
			renamed = lappend(renamed, pstrdup(nm));
	}

	/* a rename that touches no sort-key column must not rewrite the row */
	if (!hit)
		return;

	PgColumnarSetSortedExtent(storageId, sfrom, sthrough, renamed, skind);
}

/*
 * PgColumnarForgetSortKeyColumn
 *		Clear the ordering mark when one of its key columns is dropped (#2069).
 *
 *		PostgreSQL renames a dropped column to "........pg.dropped.N........",
 *		so its old name comes free. A later RENAME, which writes no rows, can
 *		give that name to another column. The mark records its key by name, so
 *		a mark left in place would then claim that other column is ordered: the
 *		planner would leave out the Sort for ORDER BY on it, and vacuum_sorted's
 *		gate would skip the rewrite.
 *
 *		The key, the kind and the run extent are all cleared, so the storage
 *		row reads as never ordered. The key and kind alone were enough for the
 *		planner and the gates, which take a NULL kind as "order unknown", but
 *		sort_status and maintenance_due count the run from the extent alone, and
 *		a kept extent made sort_status report every group of an unordered table
 *		as sorted (#2174). A dropped key column leaves no column the run is
 *		ordered on, so there is no run left to report. Clearing the whole mark,
 *		not just the dropped name, is deliberate: a Z-order or Hilbert run is
 *		not ordered on any subset of its key, and a fail-safe clear costs only
 *		an optimisation until the next ordering rewrite.
 */
void
PgColumnarForgetSortKeyColumn(uint64 storageId, const char *dropped)
{
	int64		sfrom,
				sthrough;
	List	   *skey;
	char	   *skind;
	ListCell   *lc;

	PgColumnarGetSortedInfo(storageId, &sfrom, &sthrough, &skey, &skind);
	foreach(lc, skey)
	{
		if (strcmp((char *) lfirst(lc), dropped) == 0)
		{
			PgColumnarSetSortedExtent(storageId, -1, -1, NIL, NULL);
			return;
		}
	}
	/* a drop that touches no sort-key column must not rewrite the row */
}

/*
 * PgColumnarForgetRetentionColumn
 *		Clear the declared retention when its column is dropped (#2070).
 *
 *		options.ttl_column holds a NAME, and expire() resolves it on every run.
 *		A drop frees that name. Left in place, expire() failed with 42703 until
 *		another time column took the name, and from then on it cut on that
 *		column and retired rows still inside the retention. ttl_column and
 *		ttl_interval are cleared together: they were declared as a pair, and
 *		expire() then refuses with "has no declared retention" (55000) until
 *		set_options declares a new one. A drop of any other column writes
 *		nothing.
 */
void
PgColumnarForgetRetentionColumn(Oid relid, const char *dropped)
{
	Relation	rel;
	TupleDesc	tupdesc;
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;

	CommandCounterIncrement();

	rel = open_columnar_table("options", RowExclusiveLock);
	tupdesc = RelationGetDescr(rel);
	if (tupdesc->natts < Anum_options_ttl_interval)
	{
		table_close(rel, RowExclusiveLock);
		return;					/* a catalog older than retention has none */
	}
	ScanKeyInit(&key[0], Anum_options_regclass, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(relid));
	{
		Oid			optIdx = pgcolumnar_scan_index_oid(rel, "options_pkey");

		scan = catalog_beginscan(rel, optIdx, OidIsValid(optIdx), NULL, 1, key);
	}
	if (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, Anum_options_ttl_column, tupdesc, &isnull);

		if (!isnull && strcmp(NameStr(*DatumGetName(d)), dropped) == 0)
		{
			Datum		values[Natts_options];
			bool		nulls[Natts_options];
			bool		replace[Natts_options];
			HeapTuple	newTuple;

			memset(values, 0, sizeof(values));
			memset(nulls, false, sizeof(nulls));
			memset(replace, false, sizeof(replace));
			nulls[Anum_options_ttl_column - 1] = true;
			replace[Anum_options_ttl_column - 1] = true;
			nulls[Anum_options_ttl_interval - 1] = true;
			replace[Anum_options_ttl_interval - 1] = true;
			newTuple = heap_modify_tuple(tuple, tupdesc, values, nulls, replace);
			CatalogTupleUpdate(rel, &newTuple->t_self, newTuple);
			heap_freetuple(newTuple);
		}
	}
	systable_endscan(scan);
	metadata_flush_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarSetSortedThrough
 *		Record the row group number the last ordering rewrite ended at, so a
 *		reader can tell how much of the layout is still ordered (issue #301).
 *
 *		Called at the end of an ordering rewrite, after the write state is
 *		flushed, so every group it covers exists in pgcolumnar.row_group. Groups
 *		written after that point get higher numbers and are the unsorted tail.
 *
 *		A boundary, not a count, because the online maintenance paths retire a
 *		group and write its survivors back with a fresh, higher number. Those
 *		replacements sit above the mark, which is where they belong: their rows
 *		are no longer in the run's order. A count would slide down onto them as
 *		the run shrank and report an order that is not there.
 *
 *		A storage with no row, which happens only when the rewrite wrote nothing
 *		at all, has nothing to update and is left alone. The reader then sees no
 *		groups and reports no decay.
 */
void
PgColumnarSetSortedExtent(uint64 storageId, int64 firstGroup, int64 lastGroup,
						  List *sortByNames, const char *sortedKind)
{
	Oid			scanIdx;
	Relation	rel;
	TupleDesc	tupdesc;
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Datum		byDatum = (Datum) 0;
	bool		byNull = (sortByNames == NIL);

	/* build the name[] once, before opening the catalog */
	if (!byNull)
	{
		Datum	   *elems = (Datum *) palloc(sizeof(Datum) * list_length(sortByNames));
		int			ne = 0;
		ListCell   *lc;

		foreach(lc, sortByNames)
			elems[ne++] = DirectFunctionCall1(namein,
											  CStringGetDatum((char *) lfirst(lc)));
		byDatum = PointerGetDatum(construct_array(elems, ne, NAMEOID,
												  NAMEDATALEN, false, TYPALIGN_CHAR));
	}

	/*
	 * The storage row was inserted by this same transaction, in the same command
	 * that flushed the rewrite's first group. heap_update refuses to update a
	 * tuple whose cmin is the current command ("attempted to update invisible
	 * tuple"), and no choice of scan snapshot avoids that: advancing curcid only
	 * makes the row visible to the scan, not to the update. Closing the command
	 * makes the insert a completed one, which is what the update requires.
	 */
	CommandCounterIncrement();

	rel = open_columnar_table("storage", RowExclusiveLock);
	tupdesc = RelationGetDescr(rel);

	ScanKeyInit(&key[0], Anum_native_storage_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));

	/* NULL snapshot -> catalog snapshot, as the other read-side scans use. */
	scanIdx = pgcolumnar_scan_index_oid(rel, "storage_pkey");
	scan = catalog_beginscan(rel, scanIdx, OidIsValid(scanIdx), NULL, 1, key);
	tuple = catalog_getnext(scan);
	if (HeapTupleIsValid(tuple))
	{
		Datum		values[Natts_native_storage];
		bool		nulls[Natts_native_storage];
		bool		replace[Natts_native_storage];
		HeapTuple	newTuple;

		memset(values, 0, sizeof(values));
		memset(nulls, false, sizeof(nulls));
		memset(replace, false, sizeof(replace));
		/*
		 * A negative bound is written as NULL (#2174). It is what
		 * PgColumnarGetSortedInfo returns for NULL, so a caller that reads the
		 * mark and writes it back keeps a NULL bound NULL, and a caller that
		 * passes -1 clears the run.
		 */
		if (lastGroup < 0)
			nulls[Anum_native_storage_sorted_through - 1] = true;
		else
			values[Anum_native_storage_sorted_through - 1] = Int64GetDatum(lastGroup);
		replace[Anum_native_storage_sorted_through - 1] = true;
		if (firstGroup < 0)
			nulls[Anum_native_storage_sorted_from - 1] = true;
		else
			values[Anum_native_storage_sorted_from - 1] = Int64GetDatum(firstGroup);
		replace[Anum_native_storage_sorted_from - 1] = true;
		/*
		 * The new columns exist only after the base script (fresh install) or
		 * the dev->alpha upgrade ALTERs. A new .so on an un-upgraded 7-column
		 * storage table must not touch attnums 8/9 -- heap_modify_tuple would
		 * index past the tuple descriptor. Guard on the live natts: with the
		 * columns absent this records nothing (the run's key stays unknown, so
		 * recluster never self-gates), exactly the pre-#415 behavior.
		 */
		if (tupdesc->natts >= Anum_native_storage_sorted_kind)
		{
			replace[Anum_native_storage_sorted_by - 1] = true;
			if (byNull)
				nulls[Anum_native_storage_sorted_by - 1] = true;
			else
				values[Anum_native_storage_sorted_by - 1] = byDatum;
			replace[Anum_native_storage_sorted_kind - 1] = true;
			if (sortedKind == NULL)
				nulls[Anum_native_storage_sorted_kind - 1] = true;
			else
				values[Anum_native_storage_sorted_kind - 1] =
					DirectFunctionCall1(textin, CStringGetDatum((char *) sortedKind));
		}

		newTuple = heap_modify_tuple(tuple, tupdesc, values, nulls, replace);
		CatalogTupleUpdate(rel, &newTuple->t_self, newTuple);
		heap_freetuple(newTuple);
	}
	systable_endscan(scan);
	table_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarGetSortedInfo
 *		Read the run bounds, clustering key and kind for a storage (#415).
 *		*firstGroup and *lastGroup are -1 when unordered; *sortByNames is NIL and
 *		*sortedKind is NULL when unknown. Used by recluster's self-gate.
 */
void
PgColumnarGetSortedInfo(uint64 storageId, int64 *firstGroup, int64 *lastGroup,
						List **sortByNames, char **sortedKind)
{
	Relation	rel;
	TupleDesc	tupdesc;
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Oid			storIdx;

	*firstGroup = -1;
	*lastGroup = -1;
	*sortByNames = NIL;
	*sortedKind = NULL;

	rel = open_columnar_table("storage", AccessShareLock);
	tupdesc = RelationGetDescr(rel);
	ScanKeyInit(&key[0], Anum_native_storage_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));

	/*
	 * NAME THE INDEX (#1237). The key is storage_id, which storage_pkey is a
	 * UNIQUE btree on, so this was a sequential scan of the catalog on the one
	 * column it is indexed by -- 2 * pages per call, growing with the number of
	 * columnar relations in the database.
	 *
	 * It matters because this is on the PLANNING path, not a maintenance one:
	 * pgcolumnar_sorted_pathkeys reaches it at columnar_customscan.c:1542. The
	 * comment above says "used by recluster's self-gate", which was true when
	 * it was written and is no longer the whole truth.
	 *
	 * Unlike #1210's lookup on relation_oid, nothing has to be built and no
	 * decision about #1211 is involved: the index exists and the key is exact.
	 */
	storIdx = pgcolumnar_index_oid("storage_pkey");
	scan = catalog_beginscan(rel, storIdx, OidIsValid(storIdx), NULL, 1, key);
	tuple = catalog_getnext(scan);
	if (HeapTupleIsValid(tuple))
	{
		Datum		d;
		bool		isnull;

		d = heap_getattr(tuple, Anum_native_storage_sorted_through, tupdesc, &isnull);
		if (!isnull)
			*lastGroup = DatumGetInt64(d);
		d = heap_getattr(tuple, Anum_native_storage_sorted_from, tupdesc, &isnull);
		if (!isnull)
			*firstGroup = DatumGetInt64(d);
		/*
		 * attnums 8/9 exist only after the base script or the upgrade ALTERs
		 * (#614): on an un-upgraded 7-column storage table reading them would
		 * index past the descriptor. Absent -> leave key/kind unknown, so the
		 * caller (recluster) never self-gates -- the safe pre-#415 default.
		 */
		if (tupdesc->natts >= Anum_native_storage_sorted_kind)
		{
			d = heap_getattr(tuple, Anum_native_storage_sorted_by, tupdesc, &isnull);
			if (!isnull)
			{
				Datum	   *elems;
				int			n;
				int			i;

				deconstruct_array(DatumGetArrayTypeP(d), NAMEOID, NAMEDATALEN,
								  false, TYPALIGN_CHAR, &elems, NULL, &n);
				for (i = 0; i < n; i++)
					*sortByNames = lappend(*sortByNames,
										   pstrdup(NameStr(*DatumGetName(elems[i]))));
			}
			d = heap_getattr(tuple, Anum_native_storage_sorted_kind, tupdesc, &isnull);
			if (!isnull)
				*sortedKind = text_to_cstring(DatumGetTextPP(d));
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
}

/*
 * PgColumnarCheckNativeFormatVersion
 *		Reject a native data format version this build does not understand, before
 *		any bytes are decoded (issue #240). The physical metapage version is checked
 *		separately when the metapage is read (PgColumnarReadMetapage); this is the
 *		independent data-format stamp (pgcolumnar.storage.format_version), so a
 *		future PGCN version that changes the encoding while keeping the metapage
 *		layout is caught here rather than silently misread.
 *
 *		A table with no storage row -- the 2.2-line writer never wrote one, or a
 *		native table before its first flush -- has nothing to check and is
 *		accepted. The value is read out and the scan closed before any ereport, so
 *		nothing is left open across the error.
 */
void
PgColumnarCheckNativeFormatVersion(uint64 storageId, const char *relName)
{
	Relation	rel = open_columnar_table("storage", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	bool		found = false;
	int32		formatVersion = 0;
	Oid			storIdx;

	ScanKeyInit(&key[0], Anum_native_storage_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	/* NULL snapshot -> catalog snapshot, same as the other read-side scans. */
	/*
	 * NAME THE INDEX (#1237), for the same reason as PgColumnarGetSortedInfo
	 * above: storage_pkey is a UNIQUE btree on storage_id. This one is NOT on
	 * the planning path -- measured by @OffgridwithJD, fmtver=0 in all five
	 * planned shapes -- but it is reached ONCE PER COLUMNAR RELATION SCANNED at
	 * execution, from columnar_reader.c:644, and a `count(*)` that pays nothing
	 * at planning still pays this.
	 *
	 * Whether that cost MATTERS against actually reading the relation's data is
	 * not claimed here and has not been measured. The scan is wrong either way:
	 * it is sequential on an indexed primary key.
	 */
	storIdx = pgcolumnar_index_oid("storage_pkey");
	scan = catalog_beginscan(rel, storIdx, OidIsValid(storIdx), NULL, 1, key);

	tuple = catalog_getnext(scan);
	if (HeapTupleIsValid(tuple))
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, Anum_native_storage_format_version,
									 tupdesc, &isnull);

		if (!isnull)
		{
			found = true;
			formatVersion = DatumGetInt32(d);
		}
	}

	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	/*
	 * A RANGE, NOT AN EQUALITY (#1137). An equality made the stamp unable to
	 * move: raising it for a new layout would also have refused every table the
	 * previous build wrote. This build reads every version from
	 * COLUMNAR_NATIVE_FORMAT_MIN_READABLE to the one it writes.
	 */
	if (found && (formatVersion < COLUMNAR_NATIVE_FORMAT_MIN_READABLE ||
				  formatVersion > COLUMNAR_NATIVE_FORMAT_VERSION))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("unsupported columnar native format version %d",
						formatVersion),
				 errdetail("Relation \"%s\" was written with native format version %d; this build reads versions %d to %d.",
						   relName, formatVersion,
						   COLUMNAR_NATIVE_FORMAT_MIN_READABLE,
						   COLUMNAR_NATIVE_FORMAT_VERSION)));
}

/*
 * The rewrite stamp (#2166). An online rewrite verb sets it before it writes the
 * groups that hold the rows it moves, and clears it once they are flushed. Every
 * row_group row inserted for that storage meanwhile records `sourceXmin`, the
 * newest xmin among the rows the rewrite copied, in row_group.source_xmin.
 *
 * It applies only in the transaction that set it, so a stamp an error left behind
 * can never mark a later transaction's new group as moved. The verbs clear it in
 * PG_FINALLY, so a caught error does not leave it on within the transaction either.
 */
static struct
{
	bool		active;
	uint64		storageId;
	FullTransactionId xact;
	FullTransactionId sourceXmin;
}			rewriteStamp;

void
PgColumnarSetRewriteStamp(uint64 storageId, FullTransactionId sourceXmin)
{
	rewriteStamp.active = true;
	rewriteStamp.storageId = storageId;
	rewriteStamp.xact = GetTopFullTransactionId();
	rewriteStamp.sourceXmin = sourceXmin;
}

void
PgColumnarClearRewriteStamp(void)
{
	rewriteStamp.active = false;
}

/*
 * PgColumnarFullXid
 *		Widen a normal xid that is not in the future to a FullTransactionId, with
 *		the epoch of the next xid: FullXidRelativeTo in PG 15 and 16's procarray.c,
 *		which is static there, and FullTransactionIdFromAllowableAt from PG 17.
 */
FullTransactionId
PgColumnarFullXid(TransactionId xid)
{
	FullTransactionId next = ReadNextFullTransactionId();
	TransactionId nextXid = XidFromFullTransactionId(next);

	Assert(TransactionIdIsNormal(xid));
	return FullTransactionIdFromU64(U64FromFullTransactionId(next) +
									(int64) (int32) (xid - nextXid));
}

/*
 * PgColumnarRowGroupXmins
 *		Every row group of storageId that `snapshot` sees, sorted by first row,
 *		each with the xmin its rows report as a system column (#2101). That is
 *		the group's source_xmin when one is set: the newest xmin among the rows
 *		a rewrite copied (#2166), or the writer of a kept flush's rows (#1360).
 *		Else it is the group row's own raw xmin: the
 *		transaction, or subtransaction, whose statement flushed the group. Raw,
 *		as heap reports a frozen tuple's xmin.
 *
 *		The snapshot is the scan's, never the catalog snapshot: a REPEATABLE READ
 *		scan that began before a rewrite reads its rows from the old groups, and
 *		must find the old groups' xmins (#2319's lesson). A snapshot that is not
 *		MVCC could see a retired group and its successor both; the active
 *		snapshot answers then, or the catalog snapshot when none is active. The
 *		snapshot must be registered or active (heapam asserts it): the scan's
 *		is. With ownOnly, only the groups this transaction's own row_group rows
 *		describe, read under SnapshotSelf. Returns the count; *out is allocated
 *		in cxt.
 */
static int
group_xmin_cmp(const void *a, const void *b)
{
	uint64		x = ((const PgColumnarGroupXmin *) a)->firstRow;
	uint64		y = ((const PgColumnarGroupXmin *) b)->firstRow;

	return x < y ? -1 : x > y ? 1 : 0;
}

int
PgColumnarRowGroupXmins(uint64 storageId, Snapshot snapshot, bool ownOnly,
						MemoryContext cxt, PgColumnarGroupXmin **out)
{
	Relation	rel = open_columnar_table("row_group", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Oid			rgIdx = pgcolumnar_index_oid("row_group_pkey");
	int			n = 0;
	int			cap = 16;
	PgColumnarGroupXmin *g = MemoryContextAlloc(cxt, sizeof(PgColumnarGroupXmin) * cap);

	/*
	 * ownOnly: this transaction's own groups, under SnapshotSelf, so a group
	 * flushed under the current command counts (OffgridwithJD's B2). Only rows
	 * this transaction wrote can be in them, so their xmin is exactly heap's.
	 */
	if (ownOnly)
		snapshot = SnapshotSelf;
	/* NULL: systable_beginscan registers the catalog snapshot for the scan */
	else if (snapshot == NULL || !IsMVCCSnapshot(snapshot))
		snapshot = ActiveSnapshotSet() ? GetActiveSnapshot() : NULL;
	ScanKeyInit(&key[0], Anum_row_group_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	scan = catalog_beginscan(rel, rgIdx, OidIsValid(rgIdx), snapshot, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		Datum		d;

		if (ownOnly &&
			!TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetRawXmin(tuple->t_data)))
			continue;
		if (n == cap)
		{
			cap *= 2;
			g = repalloc(g, sizeof(PgColumnarGroupXmin) * cap);
		}
		g[n].firstRow = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_row_group_first_row_number, tupdesc, &isnull));
		g[n].rowCount = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_row_group_row_count, tupdesc, &isnull));
		d = heap_getattr(tuple, Anum_row_group_source_xmin, tupdesc, &isnull);
		g[n].xmin = isnull ? HeapTupleHeaderGetRawXmin(tuple->t_data)
			: XidFromFullTransactionId(DatumGetFullTransactionId(d));
		n++;
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	qsort(g, n, sizeof(PgColumnarGroupXmin), group_xmin_cmp);
	*out = g;
	return n;
}

/* a row_group tuple's own source: its source_xmin, else its xmin (#2166) */
static FullTransactionId
row_group_tuple_source(HeapTuple tuple, TupleDesc tupdesc)
{
	bool		isnull;
	Datum		d = heap_getattr(tuple, Anum_row_group_source_xmin, tupdesc, &isnull);

	if (!isnull)
		return DatumGetFullTransactionId(d);
	/* frozen: committed before every snapshot that can exist */
	if (HeapTupleHeaderXminFrozen(tuple->t_data) ||
		!TransactionIdIsNormal(HeapTupleHeaderGetRawXmin(tuple->t_data)))
		return FirstNormalFullTransactionId;
	return PgColumnarFullXid(HeapTupleHeaderGetRawXmin(tuple->t_data));
}

/*
 * PgColumnarGroupsSourceXmin
 *		The newest source among `groups` (#2166): for each, its source_xmin when
 *		one is set (by a rewrite, or by a kept flush, #1360), else the xmin of
 *		its row_group row, a frozen one counting
 *		as older than any snapshot. Read under SnapshotSelf, so this transaction's
 *		own groups count with this transaction's xids, the newest there can be.
 */
FullTransactionId
PgColumnarGroupsSourceXmin(uint64 storageId, const uint64 *groups, int nGroups)
{
	Relation	rel = open_columnar_table("row_group", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	FullTransactionId newest = FirstNormalFullTransactionId;
	Oid			rgIdx = pgcolumnar_index_oid("row_group_pkey");
	int			i;

	for (i = 0; i < nGroups; i++)
	{
		ScanKeyData key[2];
		SysScanDesc scan;
		HeapTuple	tuple;

		ScanKeyInit(&key[0], Anum_row_group_storage_id, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum((int64) storageId));
		ScanKeyInit(&key[1], Anum_row_group_group_number, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum((int64) groups[i]));
		scan = catalog_beginscan(rel, rgIdx, OidIsValid(rgIdx), SnapshotSelf, 2, key);
		while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
		{
			FullTransactionId src = row_group_tuple_source(tuple, tupdesc);

			if (FullTransactionIdFollows(src, newest))
				newest = src;
		}
		systable_endscan(scan);
	}
	table_close(rel, AccessShareLock);
	return newest;
}

static void row_group_hint_add(uint64 storageId, uint64 groupNumber,
							   uint64 firstRowNumber, uint64 rowCount);

/*
 * PgColumnarInsertRowGroupRow
 *		Insert the row_group row of a group just written. writerXid is the
 *		(sub)transaction whose appends filled the buffer, or invalid when not
 *		known. A buffer never holds rows of two subtransactions.
 *
 *		source_xmin is set when the rows' writer is not the transaction that
 *		inserts this row, so that the rows' xmin (#2101) is still their writer:
 *		- an online rewrite (#2166) records the newest xmin among the rows it
 *		  copied;
 *		- a kept flush (#1360) runs under a child subtransaction, such as an
 *		  EXCEPTION block in a trigger that reads the table, so this row's own
 *		  xmin is the block's. It records the writer's id (OffgridwithJD's B4
 *		  on #2354). That cannot change pgcolumnar_moved_row_visible's answer:
 *		  the writer and the block commit together, so no snapshot sees one
 *		  committed and not the other, and a source that does not precede the
 *		  snapshot's xmin answers no, as the group's own xmin would.
 */
void
PgColumnarInsertRowGroupRow(const NativeRowGroupMetadata *rg, TransactionId writerXid)
{
	Relation	rel = open_columnar_table("row_group", RowExclusiveLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	Datum		values[Natts_row_group];
	bool		nulls[Natts_row_group];
	HeapTuple	tuple;

	memset(nulls, false, sizeof(nulls));
	values[Anum_row_group_storage_id - 1] = Int64GetDatum((int64) rg->storageId);
	values[Anum_row_group_group_number - 1] = Int64GetDatum((int64) rg->groupNumber);
	values[Anum_row_group_file_offset - 1] = Int64GetDatum((int64) rg->fileOffset);
	values[Anum_row_group_row_count - 1] = Int64GetDatum((int64) rg->rowCount);
	values[Anum_row_group_byte_length - 1] = Int64GetDatum((int64) rg->byteLength);
	values[Anum_row_group_first_row_number - 1] = Int64GetDatum((int64) rg->firstRowNumber);
	values[Anum_row_group_sort_key - 1] =
		PointerGetDatum(construct_empty_array(INT2OID));
	if (rewriteStamp.active && rewriteStamp.storageId == rg->storageId &&
		FullTransactionIdEquals(rewriteStamp.xact, GetTopFullTransactionIdIfAny()))
		values[Anum_row_group_source_xmin - 1] =
			FullTransactionIdGetDatum(rewriteStamp.sourceXmin);
	else if (TransactionIdIsNormal(writerXid) &&
			 !TransactionIdEquals(writerXid, GetCurrentTransactionIdIfAny()))
		values[Anum_row_group_source_xmin - 1] =
			FullTransactionIdGetDatum(PgColumnarFullXid(writerXid));
	else
		nulls[Anum_row_group_source_xmin - 1] = true;

	tuple = heap_form_tuple(tupdesc, values, nulls);
	metadata_flush_insert(rel, tuple);
	heap_freetuple(tuple);
	metadata_flush_close(rel, RowExclusiveLock);
	row_group_hint_add(rg->storageId, rg->groupNumber, rg->firstRowNumber, rg->rowCount);
}

void
PgColumnarInsertColumnChunkRow(const NativeColumnChunkMetadata *cc)
{
	Relation	rel = open_columnar_table("column_chunk", RowExclusiveLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	Datum		values[Natts_column_chunk];
	bool		nulls[Natts_column_chunk];
	HeapTuple	tuple;
	bytea	   *desc;

	memset(nulls, false, sizeof(nulls));
	desc = (bytea *) palloc(VARHDRSZ + cc->encodingDescriptorLen);
	SET_VARSIZE(desc, VARHDRSZ + cc->encodingDescriptorLen);
	if (cc->encodingDescriptorLen > 0)
		memcpy(VARDATA(desc), cc->encodingDescriptor, cc->encodingDescriptorLen);

	values[Anum_column_chunk_storage_id - 1] = Int64GetDatum((int64) cc->storageId);
	values[Anum_column_chunk_group_number - 1] = Int64GetDatum((int64) cc->groupNumber);
	values[Anum_column_chunk_column_index - 1] = Int16GetDatum((int16) cc->columnIndex);
	values[Anum_column_chunk_value_count - 1] = Int64GetDatum((int64) cc->valueCount);
	values[Anum_column_chunk_encoding_descriptor - 1] = PointerGetDatum(desc);
	values[Anum_column_chunk_block_codec - 1] = Int16GetDatum((int16) cc->blockCodec);
	values[Anum_column_chunk_page_offset - 1] = Int64GetDatum((int64) cc->pageOffset);
	values[Anum_column_chunk_page_length - 1] = Int64GetDatum((int64) cc->pageLength);

	tuple = heap_form_tuple(tupdesc, values, nulls);
	metadata_flush_insert(rel, tuple);
	heap_freetuple(tuple);
	metadata_flush_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarInsertZoneMapRow
 *		Record one native zone-map row (Small Materialized Aggregate) for a vector
 *		or for a whole column chunk (native spec 7.1, Phase D5). Called by the
 *		native writer's flush.
 */
void
PgColumnarInsertZoneMapRow(const NativeZoneMapMetadata *z)
{
	Relation	rel = open_columnar_table("zone_map", RowExclusiveLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	Datum		values[Natts_zone_map];
	bool		nulls[Natts_zone_map];
	HeapTuple	tuple;

	memset(nulls, false, sizeof(nulls));

	values[Anum_zone_map_storage_id - 1] = Int64GetDatum((int64) z->storageId);
	values[Anum_zone_map_group_number - 1] = Int64GetDatum((int64) z->groupNumber);
	values[Anum_zone_map_column_index - 1] = Int16GetDatum((int16) z->columnIndex);
	values[Anum_zone_map_vector_index - 1] = Int32GetDatum((int32) z->vectorIndex);

	if (z->hasMinMax)
	{
		bytea	   *mn = (bytea *) palloc(VARHDRSZ + z->minimumLen);
		bytea	   *mx = (bytea *) palloc(VARHDRSZ + z->maximumLen);

		SET_VARSIZE(mn, VARHDRSZ + z->minimumLen);
		SET_VARSIZE(mx, VARHDRSZ + z->maximumLen);
		if (z->minimumLen > 0)
			memcpy(VARDATA(mn), z->minimum, z->minimumLen);
		if (z->maximumLen > 0)
			memcpy(VARDATA(mx), z->maximum, z->maximumLen);
		values[Anum_zone_map_minimum - 1] = PointerGetDatum(mn);
		values[Anum_zone_map_maximum - 1] = PointerGetDatum(mx);
	}
	else
	{
		nulls[Anum_zone_map_minimum - 1] = true;
		nulls[Anum_zone_map_maximum - 1] = true;
	}

	if (z->hasSum)
		values[Anum_zone_map_sum - 1] = z->sum;
	else
		nulls[Anum_zone_map_sum - 1] = true;

	values[Anum_zone_map_value_count - 1] = Int64GetDatum((int64) z->valueCount);
	values[Anum_zone_map_null_count - 1] = Int64GetDatum((int64) z->nullCount);

	/*
	 * The range upper-bound summary (#1144), in its three states. NULL means no
	 * summary and the reader must never prune above; a zero-length value means
	 * the unit holds a range that is unbounded above, which also means never
	 * prune -- but it is a DIFFERENT fact, and the reader is entitled to say
	 * which. Absent-versus-unbounded matters because the field is PRESENT and
	 * understated in the unbounded case, which is exactly what a two-state
	 * design cannot express.
	 *
	 * Guarded by natts: on a catalog that predates the alpha6 upgrade this
	 * attribute does not exist, and writing past the descriptor is a corruption
	 * rather than an error.
	 */
	if (tupdesc->natts >= Anum_zone_map_max_upper)
	{
		if (!z->hasMaxUpper)
			nulls[Anum_zone_map_max_upper - 1] = true;
		else
		{
			uint32		len = z->upperUnbounded ? 0 : z->maxUpperLen;
			bytea	   *up = (bytea *) palloc(VARHDRSZ + len);

			SET_VARSIZE(up, VARHDRSZ + len);
			if (len > 0)
				memcpy(VARDATA(up), z->maxUpper, len);
			values[Anum_zone_map_max_upper - 1] = PointerGetDatum(up);
		}
	}

	tuple = heap_form_tuple(tupdesc, values, nulls);
	metadata_flush_insert(rel, tuple);
	heap_freetuple(tuple);
	metadata_flush_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarInsertBloomRow
 *		Record one per-column-chunk bloom filter (native spec 7.2, Phase D5b).
 */
void
PgColumnarInsertBloomRow(const NativeBloomMetadata *b)
{
	Relation	rel = open_columnar_table("bloom", RowExclusiveLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	Datum		values[Natts_bloom];
	bool		nulls[Natts_bloom];
	HeapTuple	tuple;
	bytea	   *filt;

	memset(nulls, false, sizeof(nulls));
	filt = (bytea *) palloc(VARHDRSZ + b->filterLen);
	SET_VARSIZE(filt, VARHDRSZ + b->filterLen);
	if (b->filterLen > 0)
		memcpy(VARDATA(filt), b->filter, b->filterLen);

	values[Anum_bloom_storage_id - 1] = Int64GetDatum((int64) b->storageId);
	values[Anum_bloom_group_number - 1] = Int64GetDatum((int64) b->groupNumber);
	values[Anum_bloom_column_index - 1] = Int16GetDatum((int16) b->columnIndex);
	values[Anum_bloom_filter - 1] = PointerGetDatum(filt);

	tuple = heap_form_tuple(tupdesc, values, nulls);
	metadata_flush_insert(rel, tuple);
	heap_freetuple(tuple);
	metadata_flush_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarInsertSketchRow
 *		Record one row group's HyperLogLog registers for one column (#1309).
 */
void
PgColumnarInsertSketchRow(uint64 storageId, uint64 groupNumber, int columnIndex,
						  const uint8 *registers, int nregisters)
{
	Relation	rel = open_columnar_table("sketch", RowExclusiveLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	Datum		values[Natts_sketch];
	bool		nulls[Natts_sketch];
	HeapTuple	tuple;
	bytea	   *regs;

	memset(nulls, false, sizeof(nulls));
	regs = (bytea *) palloc(VARHDRSZ + nregisters);
	SET_VARSIZE(regs, VARHDRSZ + nregisters);
	memcpy(VARDATA(regs), registers, nregisters);

	values[Anum_sketch_storage_id - 1] = Int64GetDatum((int64) storageId);
	values[Anum_sketch_group_number - 1] = Int64GetDatum((int64) groupNumber);
	values[Anum_sketch_column_index - 1] = Int16GetDatum((int16) columnIndex);
	values[Anum_sketch_registers - 1] = PointerGetDatum(regs);

	tuple = heap_form_tuple(tupdesc, values, nulls);
	metadata_flush_insert(rel, tuple);
	heap_freetuple(tuple);
	metadata_flush_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarLoadFingerprintSeen
 *		Has this exact file already been loaded into this table by a committed
 *		pgcolumnar.parallel_copy (#403 item 7)?
 *
 *		Keyed by (relation_oid, fingerprint), which is load_fingerprint_idx, so
 *		this is an exact index lookup. The fingerprint is the SHA-256 of the
 *		file's bytes: a file that changed at the same path is a different load.
 */
bool
PgColumnarLoadFingerprintSeen(Oid relationOid, const uint8 *fingerprint,
							  int fingerprintLen, Snapshot snapshot)
{
	Relation	rel = open_columnar_table("load_fingerprint", AccessShareLock);
	ScanKeyData key[2];
	SysScanDesc scan;
	Oid			idxOid;
	HeapTuple	tuple;
	bytea	   *fp;
	bool		found;

	fp = (bytea *) palloc(VARHDRSZ + fingerprintLen);
	SET_VARSIZE(fp, VARHDRSZ + fingerprintLen);
	memcpy(VARDATA(fp), fingerprint, fingerprintLen);

	ScanKeyInit(&key[0], Anum_load_fingerprint_relation_oid, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(relationOid));
	ScanKeyInit(&key[1], Anum_load_fingerprint_fingerprint, BTEqualStrategyNumber,
				F_BYTEAEQ, PointerGetDatum(fp));

	idxOid = pgcolumnar_index_oid("load_fingerprint_idx");
	scan = catalog_beginscan(rel, idxOid, OidIsValid(idxOid), snapshot, 2, key);
	tuple = catalog_getnext(scan);
	found = HeapTupleIsValid(tuple);
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	pfree(fp);

	return found;
}

/*
 * PgColumnarRecordLoadFingerprint
 *		Record that this file has been loaded into this table (#403 item 7).
 *
 *		Called AFTER the data commits, never before. A crash between the two
 *		leaves data with no fingerprint, so a retry loads again -- the behaviour
 *		without this feature, and the safe direction. The reverse order would
 *		leave a fingerprint with no data and refuse rows that were never stored.
 */
void
PgColumnarRecordLoadFingerprint(Oid relationOid, const uint8 *fingerprint,
								int fingerprintLen, int64 rows)
{
	Relation	rel = open_columnar_table("load_fingerprint", RowExclusiveLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	Datum		values[Natts_load_fingerprint];
	bool		nulls[Natts_load_fingerprint];
	HeapTuple	tuple;
	bytea	   *fp;

	memset(nulls, false, sizeof(nulls));
	fp = (bytea *) palloc(VARHDRSZ + fingerprintLen);
	SET_VARSIZE(fp, VARHDRSZ + fingerprintLen);
	memcpy(VARDATA(fp), fingerprint, fingerprintLen);

	values[Anum_load_fingerprint_relation_oid - 1] = ObjectIdGetDatum(relationOid);
	values[Anum_load_fingerprint_fingerprint - 1] = PointerGetDatum(fp);
	values[Anum_load_fingerprint_rows - 1] = Int64GetDatum(rows);
	values[Anum_load_fingerprint_loaded_at - 1] =
		TimestampTzGetDatum(GetCurrentTimestamp());

	tuple = heap_form_tuple(tupdesc, values, nulls);
	metadata_flush_insert(rel, tuple);
	heap_freetuple(tuple);
	metadata_flush_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarReadBloomForColumn
 *		One column's bloom filter for one row group, or NULL when it has none
 *		(issue #314).
 *
 *		bloom_pkey is (storage_id, group_number, column_index), so naming all
 *		three makes this an exact index lookup rather than a range scan whose
 *		unwanted rows are discarded by the caller. That matters because a bloom
 *		filter is one of the larger things in this catalog: it is sized by the
 *		group's distinct values, so reading a whole group's worth to probe one
 *		column reads most of what it fetches for nothing.
 */
NativeBloomMetadata *
PgColumnarReadBloomForColumn(uint64 storageId, uint64 groupNumber,
						   int columnIndex, Snapshot snapshot)
{
	Relation	rel = open_columnar_table("bloom", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[3];
	SysScanDesc scan;
	Oid			idxOid;
	HeapTuple	tuple;
	NativeBloomMetadata *b = NULL;

	ScanKeyInit(&key[0], Anum_bloom_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_bloom_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) groupNumber));
	ScanKeyInit(&key[2], Anum_bloom_column_index, BTEqualStrategyNumber,
				F_INT2EQ, Int16GetDatum((int16) columnIndex));
	idxOid = pgcolumnar_index_oid("bloom_pkey");
	scan = catalog_beginscan(rel, idxOid, OidIsValid(idxOid), snapshot,
							  3, key);
	tuple = catalog_getnext(scan);
	if (HeapTupleIsValid(tuple))
	{
		bool		isnull;
		Datum		d;

		b = palloc0(sizeof(NativeBloomMetadata));
		b->storageId = storageId;
		b->groupNumber = groupNumber;
		b->columnIndex = (int16) columnIndex;
		d = heap_getattr(tuple, Anum_bloom_filter, tupdesc, &isnull);
		if (!isnull)
		{
			bytea	   *bf = DatumGetByteaPP(d);

			b->filterLen = VARSIZE_ANY_EXHDR(bf);
			b->filter = (const char *) memcpy(palloc(b->filterLen + 1),
											  VARDATA_ANY(bf), b->filterLen);
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return b;
}

/*
 * PgColumnarReadSketch
 *		Copy one row group's sketch registers for one column into out (exactly
 *		PGC_SKETCH_REGISTERS bytes), and return true; false when the group has no
 *		sketch for the column, or the catalog predates sketches (#1309). A row of
 *		the wrong length is refused rather than folded.
 */
bool
PgColumnarReadSketch(uint64 storageId, uint64 groupNumber, int columnIndex,
					 Snapshot snapshot, uint8 *out)
{
	Relation	rel;
	TupleDesc	tupdesc;
	ScanKeyData key[3];
	SysScanDesc scan;
	Oid			idxOid;
	HeapTuple	tuple;
	bool		found = false;

	if (!PgColumnarSketchCatalogPresent())
		return false;
	rel = open_columnar_table("sketch", AccessShareLock);
	tupdesc = RelationGetDescr(rel);
	ScanKeyInit(&key[0], Anum_sketch_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_sketch_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) groupNumber));
	ScanKeyInit(&key[2], Anum_sketch_column_index, BTEqualStrategyNumber,
				F_INT2EQ, Int16GetDatum((int16) columnIndex));
	idxOid = pgcolumnar_index_oid("sketch_pkey");
	scan = catalog_beginscan(rel, idxOid, OidIsValid(idxOid), snapshot, 3, key);
	tuple = catalog_getnext(scan);
	if (HeapTupleIsValid(tuple))
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, Anum_sketch_registers, tupdesc, &isnull);

		if (!isnull)
		{
			bytea	   *r = DatumGetByteaPP(d);

			if (VARSIZE_ANY_EXHDR(r) != PGC_SKETCH_REGISTERS)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("pgcolumnar sketch of row group %llu column %d is %zu bytes, want %d",
								(unsigned long long) groupNumber, columnIndex,
								(size_t) VARSIZE_ANY_EXHDR(r), PGC_SKETCH_REGISTERS)));
			memcpy(out, VARDATA_ANY(r), PGC_SKETCH_REGISTERS);
			found = true;
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return found;
}

static NativeZoneMapMetadata *zonemap_from_tuple(HeapTuple tuple,
					TupleDesc tupdesc, uint64 storageId,
					uint64 groupNumber, int32 vecIndex);

/*
 * PgColumnarReadZoneMapVectors
 *		The per-vector zone maps (vector_index >= 0) of one row group, for
 *		per-vector skipping (native spec 7.1, Phase D5b). Only min/max and the
 *		vector/column indices are needed by the caller. The min/max bytes are
 *		copied into the current memory context.
 */
List *
PgColumnarReadZoneMapVectors(uint64 storageId, uint64 groupNumber, Snapshot snapshot)
{
	Relation	rel = open_columnar_table("zone_map", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[2];
	SysScanDesc scan;
	Oid			idxOid;
	HeapTuple	tuple;
	List	   *result = NIL;

	ScanKeyInit(&key[0], Anum_zone_map_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_zone_map_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) groupNumber));
	idxOid = pgcolumnar_index_oid("zone_map_pkey");
	scan = catalog_beginscan(rel, idxOid, OidIsValid(idxOid), snapshot,
							  2, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		int32		vecIndex = DatumGetInt32(
			heap_getattr(tuple, Anum_zone_map_vector_index, tupdesc, &isnull));

		if (vecIndex < 0)
			continue;			/* per-vector rows only */

		result = lappend(result,
						 zonemap_from_tuple(tuple, tupdesc, storageId,
											groupNumber, vecIndex));
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return result;
}

/*
 * PgColumnarReadZoneMapVectorsForColumn
 *		The per-vector zone maps of ONE column of a row group. Mirrors
 *		PgColumnarReadZoneMapForColumn: per-vector skipping consults only the
 *		predicate columns, and every column's per-vector rows carry the same
 *		value/null counts, so a scan reads the predicate columns' rows plus one
 *		column's for the vector spans, not every attribute's. Probes zone_map_pkey
 *		on (storage_id, group_number, column_index).
 */
List *
PgColumnarReadZoneMapVectorsForColumn(uint64 storageId, uint64 groupNumber,
									  int columnIndex, Snapshot snapshot)
{
	Relation	rel = open_columnar_table("zone_map", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[3];
	SysScanDesc scan;
	Oid			idxOid;
	HeapTuple	tuple;
	List	   *result = NIL;

	ScanKeyInit(&key[0], Anum_zone_map_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_zone_map_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) groupNumber));
	ScanKeyInit(&key[2], Anum_zone_map_column_index, BTEqualStrategyNumber,
				F_INT2EQ, Int16GetDatum((int16) columnIndex));
	idxOid = pgcolumnar_index_oid("zone_map_pkey");
	scan = catalog_beginscan(rel, idxOid, OidIsValid(idxOid), snapshot, 3, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		int32		vecIndex = DatumGetInt32(
			heap_getattr(tuple, Anum_zone_map_vector_index, tupdesc, &isnull));

		if (vecIndex < 0)
			continue;			/* per-vector rows only */
		result = lappend(result,
						 zonemap_from_tuple(tuple, tupdesc, storageId,
											groupNumber, vecIndex));
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return result;
}

/* order native row groups by group_number */
static int
row_group_cmp(const ListCell *a, const ListCell *b)
{
	const NativeRowGroupMetadata *ra = lfirst(a);
	const NativeRowGroupMetadata *rb = lfirst(b);

	if (ra->groupNumber < rb->groupNumber)
		return -1;
	if (ra->groupNumber > rb->groupNumber)
		return 1;
	return 0;
}

/* the fields of one row_group tuple, palloc'd */
static NativeRowGroupMetadata *
row_group_from_tuple(HeapTuple tuple, TupleDesc tupdesc, uint64 storageId)
{
	NativeRowGroupMetadata *rg = palloc0(sizeof(NativeRowGroupMetadata));
	bool		isnull;

	rg->storageId = storageId;
	rg->groupNumber = (uint64) DatumGetInt64(
		heap_getattr(tuple, Anum_row_group_group_number, tupdesc, &isnull));
	rg->fileOffset = (uint64) DatumGetInt64(
		heap_getattr(tuple, Anum_row_group_file_offset, tupdesc, &isnull));
	rg->rowCount = (uint64) DatumGetInt64(
		heap_getattr(tuple, Anum_row_group_row_count, tupdesc, &isnull));
	rg->byteLength = (uint64) DatumGetInt64(
		heap_getattr(tuple, Anum_row_group_byte_length, tupdesc, &isnull));
	rg->firstRowNumber = (uint64) DatumGetInt64(
		heap_getattr(tuple, Anum_row_group_first_row_number, tupdesc, &isnull));
	rg->own = TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetXmin(tuple->t_data));
	rg->tid = tuple->t_self;
	return rg;
}

/*
 * PgColumnarRowGroupStillThere
 *		Is the catalog row that rg was read from still there? Under a dirty
 *		snapshot two reads can fall on either side of another session's commit
 *		(#2721), so a caller that read the group and then its delete marks asks
 *		this last. It fetches by address, with no index scan. The address still
 *		holds the same row: the caller's statement has held a snapshot since it
 *		read rg, so no vacuum can have removed that version.
 */
bool
PgColumnarRowGroupStillThere(const NativeRowGroupMetadata *rg)
{
	SnapshotData dirty;
	Relation	rel = open_columnar_table("row_group", AccessShareLock);
	HeapTupleData tup;
	Buffer		buf;
	bool		found = false;

	InitDirtySnapshot(dirty);
	tup.t_self = rg->tid;
	if (heap_fetch(rel, &dirty, &tup, &buf, false))
	{
		found = true;
		ReleaseBuffer(buf);
	}
	table_close(rel, AccessShareLock);
	return found;
}

/* -------------------------------------------------------------------------
 * Row group hints (#2599).
 *
 * Which group holds row N? The catalog's index is on the group number, so the
 * answer took a read of every group of the storage, three or four times in a
 * one-row UPDATE. Each such UPDATE adds a group.
 *
 * A group's row range never changes once it is written, and a rewrite gives its
 * copies new numbers. So the ranges of the last list read are kept here, across
 * statements and transactions, and point at one group.
 *
 * A HINT, NEVER AN ANSWER. PgColumnarFindRowGroup reads that group's own catalog
 * row under the caller's snapshot, and returns it only when the row is visible
 * and its range holds N. A stale or wrong hint, or a storage id that was given
 * out again, finds nothing, and the caller reads the list as before. So nothing
 * here is ever invalidated.
 *
 * The limit is on the memory and not on the number of storages. With 4 of them, a
 * statement that went round more partitions than that read a list for each row. Over
 * the limit, the storage used least recently goes.
 * ------------------------------------------------------------------------- */
#define ROW_GROUP_HINT_MAX		65536	/* groups; a longer list is not kept */
#define ROW_GROUP_HINT_MIN		64		/* room made for a storage's first list */
#define ROW_GROUP_HINT_TOTAL	(4 * ROW_GROUP_HINT_MAX)	/* groups, all storages: 6 MB */

typedef struct RowGroupHint
{
	uint64		firstRowNumber;
	uint64		rowCount;
	uint64		groupNumber;
} RowGroupHint;

typedef struct RowGroupHints
{
	uint64		storageId;		/* hash key */
	int			n;
	int			allocated;
	RowGroupHint *h;			/* by firstRowNumber, in CacheMemoryContext */
	uint64		lastUsed;
	LocalTransactionId lxid;	/* the transaction that read a list, or invalid, */
	TransactionId xmin;			/* and its last MVCC snapshot */
	TransactionId xmax;
	uint32		xcnt;
	CommandId	curcid;
} RowGroupHints;

static HTAB *rowGroupHints = NULL;
static RowGroupHints *rowGroupHintLast = NULL;	/* the one used last, or NULL */
static int	rowGroupHintRoom = 0;	/* sum of allocated */
static uint64 rowGroupHintClock = 0;

static int
row_group_hint_cmp(const void *a, const void *b)
{
	uint64		fa = ((const RowGroupHint *) a)->firstRowNumber;
	uint64		fb = ((const RowGroupHint *) b)->firstRowNumber;

	return fa < fb ? -1 : fa > fb ? 1 : 0;
}

/* what is kept of the storage; NULL without create when that is nothing */
static RowGroupHints *
row_group_hint_slot(uint64 storageId, bool create)
{
	RowGroupHints *s = rowGroupHintLast;

	if (s == NULL || s->storageId != storageId)
	{
		bool		found;

		if (rowGroupHints == NULL)
		{
			HASHCTL		ctl = {0};

			if (!create)
				return NULL;
			ctl.keysize = sizeof(uint64);
			ctl.entrysize = sizeof(RowGroupHints);
			ctl.hcxt = CacheMemoryContext;
			rowGroupHints = hash_create("columnar row group hints", 64, &ctl,
										HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
		}
		s = hash_search(rowGroupHints, &storageId, create ? HASH_ENTER : HASH_FIND, &found);
		if (s == NULL)
			return NULL;
		if (!found)
		{
			s->n = s->allocated = 0;
			s->h = NULL;
			s->lxid = InvalidLocalTransactionId;
		}
		rowGroupHintLast = s;
	}
	s->lastUsed = ++rowGroupHintClock;
	return s;
}

/* drop the storages used least recently, but not keep, until more entries fit */
static void
row_group_hint_evict(RowGroupHints *keep, int more)
{
	while (rowGroupHintRoom + more > ROW_GROUP_HINT_TOTAL)
	{
		HASH_SEQ_STATUS seq;
		RowGroupHints *s;
		RowGroupHints *victim = NULL;

		hash_seq_init(&seq, rowGroupHints);
		while ((s = hash_seq_search(&seq)) != NULL)
			if (s != keep && (victim == NULL || s->lastUsed < victim->lastUsed))
				victim = s;
		if (victim == NULL)
			return;
		rowGroupHintRoom -= victim->allocated;
		if (victim->h != NULL)
			pfree(victim->h);
		hash_search(rowGroupHints, &victim->storageId, HASH_REMOVE, NULL);
	}
}

/* room for n entries; false when that is more than is kept */
static bool
row_group_hint_room(RowGroupHints *s, int n)
{
	if (n > ROW_GROUP_HINT_MAX)
		return false;
	if (n > s->allocated)
	{
		int			want = Min(ROW_GROUP_HINT_MAX, Max(ROW_GROUP_HINT_MIN, n * 2));

		row_group_hint_evict(s, want - s->allocated);
		if (s->h == NULL)
			s->h = MemoryContextAlloc(CacheMemoryContext, want * sizeof(RowGroupHint));
		else
			s->h = repalloc(s->h, want * sizeof(RowGroupHint));
		rowGroupHintRoom += want - s->allocated;
		s->allocated = want;
	}
	return true;
}

/* the one of n hints whose range holds rowNumber, or NULL */
static const RowGroupHint *
row_group_hint_among(const RowGroupHint *h, int n, uint64 rowNumber)
{
	int			lo = 0;
	int			hi = n;

	while (lo < hi)				/* the first entry that starts after rowNumber */
	{
		int			mid = lo + (hi - lo) / 2;

		if (h[mid].firstRowNumber <= rowNumber)
			lo = mid + 1;
		else
			hi = mid;
	}
	if (lo == 0 || rowNumber - h[lo - 1].firstRowNumber >= h[lo - 1].rowCount)
		return NULL;
	return &h[lo - 1];
}

/* does what is kept hold a list read under this snapshot, in this transaction? */
static bool
row_group_hint_is_from(const RowGroupHints *s, Snapshot snapshot)
{
	return s->lxid == PGC_MY_LXID && s->xmin == snapshot->xmin &&
		s->xmax == snapshot->xmax && s->xcnt == snapshot->xcnt &&
		s->curcid == snapshot->curcid;
}

/*
 * Is this group, by its number, among the n hints? *at is where to look first: a list and
 * the hints are in the same order, so that is right for nearly all.
 */
static bool
row_group_hint_has(const RowGroupHint *h, int n, const NativeRowGroupMetadata *rg, int *at)
{
	const RowGroupHint *old;

	if (*at >= n || h[*at].groupNumber != rg->groupNumber)
	{
		old = row_group_hint_among(h, n, rg->firstRowNumber);
		if (old == NULL || old->groupNumber != rg->groupNumber)
			return false;
		*at = old - h;
	}
	(*at)++;
	return true;
}

/*
 * Keep the ranges of a list just read under snapshot. In one transaction they are added to
 * what is there. A unique check reads the list under a dirty snapshot between two lookups
 * of the statement, and each would otherwise undo what the other kept (#2775).
 */
static void
row_group_hint_learn(uint64 storageId, List *groups, Snapshot snapshot)
{
	RowGroupHints *s;
	ListCell   *lc;
	bool		sorted = true;
	int			known;
	int			more = 0;
	int			at = 0;
	int			i;

	if (groups == NIL)
		return;
	s = row_group_hint_slot(storageId, true);
	if (s->lxid != PGC_MY_LXID)
	{
		s->n = 0;
		s->lxid = InvalidLocalTransactionId;
	}
	if (snapshot != NULL && snapshot->snapshot_type == SNAPSHOT_MVCC)
	{
		s->lxid = PGC_MY_LXID;
		s->xmin = snapshot->xmin;
		s->xmax = snapshot->xmax;
		s->xcnt = snapshot->xcnt;
		s->curcid = snapshot->curcid;
	}
	known = s->n;
	foreach(lc, groups)
		if (!row_group_hint_has(s->h, known, (NativeRowGroupMetadata *) lfirst(lc), &at))
			more++;
	if (more == 0)
		return;
	if (!row_group_hint_room(s, known + more))
	{
		s->n = 0;
		return;
	}
	at = 0;
	foreach(lc, groups)
	{
		NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);
		RowGroupHint *h;

		if (row_group_hint_has(s->h, known, rg, &at))
			continue;
		h = &s->h[s->n];
		h->firstRowNumber = rg->firstRowNumber;
		h->rowCount = rg->rowCount;
		h->groupNumber = rg->groupNumber;
		if (s->n > 0 && h[-1].firstRowNumber > h->firstRowNumber)
			sorted = false;
		s->n++;
	}
	if (!sorted)
		qsort(s->h, s->n, sizeof(RowGroupHint), row_group_hint_cmp);

	/* no two groups hold one row: keep nothing of a list where two do (#2391) */
	for (i = 1; i < s->n; i++)
		if (s->h[i].firstRowNumber - s->h[i - 1].firstRowNumber < s->h[i - 1].rowCount)
		{
			s->n = 0;
			return;
		}
}

/* add a group this backend wrote, when it follows the ones known */
static void
row_group_hint_add(uint64 storageId, uint64 groupNumber, uint64 firstRowNumber,
				   uint64 rowCount)
{
	RowGroupHints *s = row_group_hint_slot(storageId, false);

	if (s == NULL || s->n == 0 ||
		s->h[s->n - 1].firstRowNumber + s->h[s->n - 1].rowCount > firstRowNumber ||
		!row_group_hint_room(s, s->n + 1))
		return;
	s->h[s->n].firstRowNumber = firstRowNumber;
	s->h[s->n].rowCount = rowCount;
	s->h[s->n].groupNumber = groupNumber;
	s->n++;
}

/* the storage's hint whose range holds rowNumber, or NULL */
static const RowGroupHint *
row_group_hint_find(uint64 storageId, uint64 rowNumber)
{
	RowGroupHints *s = row_group_hint_slot(storageId, false);

	return s == NULL ? NULL : row_group_hint_among(s->h, s->n, rowNumber);
}

/*
 * Learn the storage's groups, and report nothing of that read to SSI. Not when what is
 * kept already holds a list of this snapshot: each index entry of a rolled back row asks for a
 * group that is not there. To skip the read is always safe, because the caller then reads
 * the list itself. But that read reports every writer, so what another snapshot saw is
 * not enough (#2775).
 */
static void
row_group_hint_refresh(uint64 storageId, Snapshot snapshot)
{
	RowGroupHints *s = row_group_hint_slot(storageId, false);
	MemoryContext cx;
	MemoryContext oldcx;
	bool		before;

	if (s != NULL && row_group_hint_is_from(s, snapshot))
		return;
	cx = AllocSetContextCreate(CurrentMemoryContext, "columnar row group list",
							   ALLOCSET_DEFAULT_SIZES);
	oldcx = MemoryContextSwitchTo(cx);
	before = PgColumnarCatalogQuiet(true);
	PG_TRY();
	{
		(void) read_row_groups(storageId, NULL, snapshot);
	}
	PG_FINALLY();
	{
		PgColumnarCatalogQuiet(before);
	}
	PG_END_TRY();
	MemoryContextSwitchTo(oldcx);
	MemoryContextDelete(cx);
}

/*
 * PgColumnarFindRowGroup
 *		The group holding rowNumber, visible to snapshot, found through a hint and
 *		one catalog row. NULL means only that there is no usable hint: the caller
 *		must then read the list.
 *
 *		Under a dirty snapshot the group carries its own inserter and deleter, as
 *		in the list (#2390). The hints hold no overlapping ranges, so a row that two
 *		groups cover is still found by the caller's read of the list, which reports
 *		it (#2391).
 */
NativeRowGroupMetadata *
PgColumnarFindRowGroup(uint64 storageId, uint64 rowNumber, Snapshot snapshot)
{
	const RowGroupHint *h = row_group_hint_find(storageId, rowNumber);
	NativeRowGroupMetadata *rg = NULL;
	Relation	rel;
	ScanKeyData key[2];
	SysScanDesc scan;
	HeapTuple	tuple;
	Oid			rgIdx;

	/*
	 * The caller's read of the list would report every writer that the snapshot
	 * does not see. So learn the groups with a read that reports nothing. The one
	 * row read below reports for the group. A row in no group that the snapshot
	 * sees still gets the caller's read (#2766). A caller that reports nothing anyway,
	 * such as the look at a dead index entry under the horizon, needs none of this.
	 */
	if (h == NULL && !catalogQuiet && IsolationIsSerializable() && snapshot != NULL &&
		snapshot->snapshot_type == SNAPSHOT_MVCC &&
		!PgColumnarStorageRowIsBuffered(storageId, rowNumber))
	{
		row_group_hint_refresh(storageId, snapshot);
		h = row_group_hint_find(storageId, rowNumber);
	}
	if (h == NULL)
		return NULL;

	ScanKeyInit(&key[0], Anum_row_group_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_row_group_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) h->groupNumber));
	rel = open_columnar_table("row_group", AccessShareLock);
	rgIdx = pgcolumnar_index_oid("row_group_pkey");
	catalogReplacedSeen = false;
	scan = catalog_beginscan(rel, rgIdx, OidIsValid(rgIdx), snapshot, 2, key);
	if (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		rg = row_group_from_tuple(tuple, RelationGetDescr(rel), storageId);
		if (snapshot != NULL && snapshot->snapshot_type == SNAPSHOT_DIRTY)
		{
			rg->dirtyXmin = snapshot->xmin;
			rg->dirtyXmax = snapshot->xmax;
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	if (catalogReplacedSeen)
		report_all_writers(storageId, snapshot);

	if (rg != NULL && (rowNumber < rg->firstRowNumber ||
					   rowNumber - rg->firstRowNumber >= rg->rowCount))
	{
		pfree(rg);
		return NULL;
	}
	return rg;
}

uint64		PgColumnarRowLookupSteps = 0;

/* how many groups of the list start at rowNumber or before it */
static int
row_groups_up_to(List *groups, uint64 rowNumber)
{
	int			lo = 0;
	int			hi = list_length(groups);

	while (lo < hi)
	{
		int			mid = lo + (hi - lo) / 2;

		PgColumnarRowLookupSteps++;
		if (((NativeRowGroupMetadata *) list_nth(groups, mid))->firstRowNumber <= rowNumber)
			lo = mid + 1;
		else
			hi = mid;
	}
	return lo;
}

/*
 * PgColumnarRowGroupAmong
 *		The group in the list that covers rowNumber, or NULL.
 *
 *		The list is in the order of the group numbers, which is also the order of
 *		the rows: PgColumnarReserveRowNumbers hands out a group's number and its
 *		row numbers together, and both only go up. So this searches, where a walk
 *		made a statement cost its rows times the table's groups (#2664).
 */
NativeRowGroupMetadata *
PgColumnarRowGroupAmong(List *groups, uint64 rowNumber)
{
	int			at = row_groups_up_to(groups, rowNumber);
	NativeRowGroupMetadata *g;

	if (at > 0)
	{
		g = (NativeRowGroupMetadata *) list_nth(groups, at - 1);
		if (rowNumber - g->firstRowNumber < g->rowCount)
			return g;
	}
#ifdef USE_ASSERT_CHECKING
	{
		ListCell   *lc;

		foreach(lc, groups)
		{
			g = (NativeRowGroupMetadata *) lfirst(lc);
			Assert(rowNumber < g->firstRowNumber ||
				   rowNumber - g->firstRowNumber >= g->rowCount);
		}
	}
#endif
	return NULL;
}

/* add one group to such a list, in its place */
List *
PgColumnarRowGroupAdd(List *groups, NativeRowGroupMetadata *rg)
{
	return list_insert_nth(groups, row_groups_up_to(groups, rg->firstRowNumber), rg);
}

/* the storage's row groups, or only the one numbered *groupNumber */
static List *
read_row_groups(uint64 storageId, const uint64 *groupNumber, Snapshot snapshot)
{
	Relation	rel = open_columnar_table("row_group", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[2];
	SysScanDesc scan;
	HeapTuple	tuple;
	List	   *result = NIL;
	Oid			rgIdx = pgcolumnar_index_oid("row_group_pkey");

	ScanKeyInit(&key[0], Anum_row_group_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	if (groupNumber != NULL)
		ScanKeyInit(&key[1], Anum_row_group_group_number, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum((int64) *groupNumber));
	/*
	 * Index scan on row_group_pkey, so a fetch reads this storage's groups
	 * rather than a heap scan of every storage's row groups in the database.
	 *
	 * This read is on the unique-check path: _bt_check_unique() reaches it
	 * through pgcolumnar_index_fetch_tuple() under its own on-stack SnapshotDirty
	 * and reads xmin/xmax back out afterwards. A bare index scan here once
	 * spun the check forever (test/unique_conc.sh scenario 7): when this storage
	 * has nothing flushed the scan matches no rows, HeapTupleSatisfiesDirty()
	 * never runs, and the uninitialised out-fields are read as a phantom xact to
	 * wait on. pgcolumnar_index_fetch_tuple() now resets those fields before the
	 * fetch, the way HeapTupleSatisfiesDirty() does for a heap row, so the index
	 * scan is safe.
	 *
	 * The scan judges EVERY group of the storage, and each judgement overwrites
	 * the snapshot's xmin/xmax, so what is left there afterwards belongs to the
	 * last group read, whoever wrote it. Each group records its own pair below,
	 * and pgcolumnar_fetch_row reports the pair of the row it fetched (#2390).
	 */
	catalogReplacedSeen = false;
	scan = catalog_beginscan(rel, rgIdx, OidIsValid(rgIdx), snapshot,
							  groupNumber != NULL ? 2 : 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		NativeRowGroupMetadata *rg = row_group_from_tuple(tuple, tupdesc, storageId);

		/*
		 * Under a dirty snapshot, HeapTupleSatisfiesDirty has just judged this
		 * tuple and left in the snapshot the transactions still inserting and
		 * deleting it. The next tuple resets them, so they are this group's
		 * alone only now (#2390).
		 */
		if (snapshot != NULL && snapshot->snapshot_type == SNAPSHOT_DIRTY)
		{
			rg->dirtyXmin = snapshot->xmin;
			rg->dirtyXmax = snapshot->xmax;
		}
		result = lappend(result, rg);
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	if (catalogReplacedSeen && !catalogReportAll)
		report_all_writers(storageId, snapshot);

	list_sort(result, row_group_cmp);
	if (groupNumber == NULL)
		row_group_hint_learn(storageId, result, snapshot);
	return result;
}

/* a table whose writers report_all_writers has reported, and for which snapshot */
typedef struct ReportedTable
{
	uint64		storageId;
	TransactionId xmin;
	TransactionId xmax;
	uint32		xcnt;
} ReportedTable;

/*
 * report_all_writers
 *		Report to SSI every writer of the storage that snapshot does not see
 *		(#2742). For a SERIALIZABLE read that met a row group which a rewrite
 *		retired after the snapshot. The rows have new addresses then, and a
 *		writer that marked one there, or dropped its new group, is in no catalog
 *		row that the read of the old group looks at.
 *
 *		A transaction that had read the table before the rewrite does not depend on
 *		this: the rewrite turned its locks into one on the table (rewrite_map_end),
 *		and the writer finds that.
 *
 *		One report for each storage and snapshot is enough in a transaction, for a
 *		nested loop can come here for each of its lookups. So lock the whole table
 *		first. A writer then marks its row before this looks, and is reported, or it
 *		checks for readers later and finds the lock.
 */
static void
report_all_writers(uint64 storageId, Snapshot snapshot)
{
	static ReportedTable done[8];
	static int	ndone = 0;		/* how many were ever added in this transaction */
	static LocalTransactionId doneLxid = InvalidLocalTransactionId;
	ReportedTable *t;
	bool		locked;
	int			i;

	if (doneLxid != PGC_MY_LXID)
		ndone = 0;
	doneLxid = PGC_MY_LXID;
	for (i = 0; i < Min(ndone, (int) lengthof(done)); i++)
		if (done[i].storageId == storageId && done[i].xmin == snapshot->xmin &&
			done[i].xmax == snapshot->xmax && done[i].xcnt == snapshot->xcnt)
			return;
	locked = lock_whole_table(storageId, snapshot);
	report_all_writers_now(storageId, snapshot);
	if (!locked)
		return;
	t = &done[ndone++ % lengthof(done)];
	t->storageId = storageId;
	t->xmin = snapshot->xmin;
	t->xmax = snapshot->xmax;
	t->xcnt = snapshot->xcnt;
}

/* take the predicate lock on the table of storageId; false if there is no table */
static bool
lock_whole_table(uint64 storageId, Snapshot snapshot)
{
	Oid			relid;
	Relation	rel;
	bool		before = catalogQuiet;

	catalogQuiet = true;		/* the table's name is no read of the query */
	PG_TRY();
	{
		relid = PgColumnarStorageRelationOid(storageId, snapshot);
	}
	PG_FINALLY();
	{
		catalogQuiet = before;
	}
	PG_END_TRY();
	rel = OidIsValid(relid) ? try_table_open(relid, AccessShareLock) : NULL;
	if (rel == NULL)
		return false;
	PredicateLockRelation(rel, snapshot);
	table_close(rel, AccessShareLock);
	return true;
}

static void
report_all_writers_now(uint64 storageId, Snapshot snapshot)
{
	MemoryContext cx = AllocSetContextCreate(CurrentMemoryContext,
											 "columnar writer report",
											 ALLOCSET_SMALL_SIZES);
	MemoryContext oldcx = MemoryContextSwitchTo(cx);

	catalogReportAll = true;
	PG_TRY();
	{
		(void) read_row_groups(storageId, NULL, snapshot);
		(void) PgColumnarStorageDeletedCount(storageId, snapshot);
	}
	PG_FINALLY();
	{
		catalogReportAll = false;
	}
	PG_END_TRY();
	MemoryContextSwitchTo(oldcx);
	MemoryContextDelete(cx);
}

/*
 * PgColumnarReadRowGroupList
 *		The native row groups of a storage, ordered by group number.
 */
List *
PgColumnarReadRowGroupList(uint64 storageId, Snapshot snapshot)
{
	return read_row_groups(storageId, NULL, snapshot);
}

/*
 * PgColumnarReadOneRowGroup
 *		The list with only this row group, or an empty one when the snapshot does
 *		not see it. A reader of one group need not read them all (#2661).
 */
List *
PgColumnarReadOneRowGroup(uint64 storageId, uint64 groupNumber, Snapshot snapshot)
{
	return read_row_groups(storageId, &groupNumber, snapshot);
}

/*
 * PgColumnarRowGroupXmin
 *		The transaction that inserted the row group holding rowNumber, or
 *		InvalidTransactionId when no row group holds it.
 *
 *		This is the row's xmin: a row group is written whole by one transaction,
 *		and its catalog row is inserted by that transaction. Core reads xmin from
 *		a conflicting row at REPEATABLE READ and SERIALIZABLE, to tell a row this
 *		transaction inserted from one another transaction did (#2060).
 *
 *		Read under SnapshotSelf, so the answer covers committed groups and this
 *		transaction's own, including groups flushed by the current command.
 *		No tested path reaches it for an own group today: the snapshot check
 *		finds this transaction's rows live first, and returns before asking.
 */
/*
 * PgColumnarRowGroupMoveInfo
 *		For the group holding `rowNumber`, read under SnapshotSelf: its row_group
 *		row's raw xmin, and, when a rewrite wrote it, its source_xmin (#2166).
 *		Returns false when no committed or own group holds the row.
 */
bool
PgColumnarRowGroupMoveInfo(uint64 storageId, uint64 rowNumber, TransactionId *xmin,
						   bool *hasSource, FullTransactionId *sourceXmin)
{
	Relation	rel = open_columnar_table("row_group", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	bool		found = false;
	Oid			rgIdx = pgcolumnar_index_oid("row_group_pkey");

	*xmin = InvalidTransactionId;
	*hasSource = false;
	ScanKeyInit(&key[0], Anum_row_group_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	scan = catalog_beginscan(rel, rgIdx, OidIsValid(rgIdx), SnapshotSelf, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		uint64		firstRow = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_row_group_first_row_number, tupdesc, &isnull));
		uint64		rowCount = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_row_group_row_count, tupdesc, &isnull));

		if (rowNumber >= firstRow && rowNumber - firstRow < rowCount)
		{
			Datum		d = heap_getattr(tuple, Anum_row_group_source_xmin, tupdesc, &isnull);

			*xmin = HeapTupleHeaderGetXmin(tuple->t_data);
			if (!isnull)
			{
				*hasSource = true;
				*sourceXmin = DatumGetFullTransactionId(d);
			}
			found = true;
			break;
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return found;
}

TransactionId
PgColumnarRowGroupXmin(uint64 storageId, uint64 rowNumber)
{
	Relation	rel = open_columnar_table("row_group", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	TransactionId result = InvalidTransactionId;
	Oid			rgIdx = pgcolumnar_index_oid("row_group_pkey");

	ScanKeyInit(&key[0], Anum_row_group_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	scan = catalog_beginscan(rel, rgIdx, OidIsValid(rgIdx), SnapshotSelf, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		uint64		firstRow = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_row_group_first_row_number, tupdesc, &isnull));
		uint64		rowCount = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_row_group_row_count, tupdesc, &isnull));

		if (rowNumber >= firstRow && rowNumber - firstRow < rowCount)
		{
			result = HeapTupleHeaderGetXmin(tuple->t_data);
			break;
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return result;
}

/*
 * PgColumnarReadColumnChunkList
 *		The native column chunks of one row group. The caller indexes the result
 *		by column_index; the encoding descriptor bytes are copied into the
 *		current memory context.
 */
List *
PgColumnarReadColumnChunkList(uint64 storageId, uint64 groupNumber, Snapshot snapshot)
{
	Relation	rel = open_columnar_table("column_chunk", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[2];
	SysScanDesc scan;
	Oid			idxOid;
	HeapTuple	tuple;
	List	   *result = NIL;

	ScanKeyInit(&key[0], Anum_column_chunk_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_column_chunk_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) groupNumber));
	idxOid = pgcolumnar_index_oid("column_chunk_pkey");
	scan = catalog_beginscan(rel, idxOid, OidIsValid(idxOid), snapshot,
							  2, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		NativeColumnChunkMetadata *cc = palloc0(sizeof(NativeColumnChunkMetadata));
		bool		isnull;
		Datum		d;

		cc->storageId = storageId;
		cc->groupNumber = groupNumber;
		cc->columnIndex = DatumGetInt16(
			heap_getattr(tuple, Anum_column_chunk_column_index, tupdesc, &isnull));
		cc->valueCount = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_column_chunk_value_count, tupdesc, &isnull));
		d = heap_getattr(tuple, Anum_column_chunk_encoding_descriptor, tupdesc, &isnull);
		if (!isnull)
		{
			bytea	   *b = DatumGetByteaPP(d);

			cc->encodingDescriptorLen = VARSIZE_ANY_EXHDR(b);
			cc->encodingDescriptor = (const char *)
				memcpy(palloc(cc->encodingDescriptorLen + 1),
					   VARDATA_ANY(b), cc->encodingDescriptorLen);
		}
		cc->blockCodec = DatumGetInt16(
			heap_getattr(tuple, Anum_column_chunk_block_codec, tupdesc, &isnull));
		cc->pageOffset = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_column_chunk_page_offset, tupdesc, &isnull));
		cc->pageLength = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_column_chunk_page_length, tupdesc, &isnull));
		result = lappend(result, cc);
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return result;
}

/*
 * zonemap_from_tuple
 *		Build a NativeZoneMapMetadata from one whole-chunk zone_map tuple. Shared
 *		by the whole-group reader and the per-column probe; the caller has
 *		confirmed vector_index == -1 and holds the relation open. min/max/sum are
 *		copied into the current memory context.
 */
static NativeZoneMapMetadata *
zonemap_from_tuple(HeapTuple tuple, TupleDesc tupdesc,
				   uint64 storageId, uint64 groupNumber, int32 vecIndex)
{
	NativeZoneMapMetadata *z = palloc0(sizeof(NativeZoneMapMetadata));
	bool		isnull;
	Datum		d;

	z->storageId = storageId;
	z->groupNumber = groupNumber;
	z->columnIndex = DatumGetInt16(
		heap_getattr(tuple, Anum_zone_map_column_index, tupdesc, &isnull));
	z->vectorIndex = vecIndex;

	d = heap_getattr(tuple, Anum_zone_map_minimum, tupdesc, &isnull);
	if (!isnull)
	{
		bytea	   *bmin = DatumGetByteaPP(d);
		Datum		dmax = heap_getattr(tuple, Anum_zone_map_maximum, tupdesc, &isnull);

		if (!isnull)
		{
			bytea	   *bmax = DatumGetByteaPP(dmax);

			z->minimumLen = VARSIZE_ANY_EXHDR(bmin);
			z->minimum = (const char *) memcpy(palloc(z->minimumLen + 1),
											   VARDATA_ANY(bmin), z->minimumLen);
			z->maximumLen = VARSIZE_ANY_EXHDR(bmax);
			z->maximum = (const char *) memcpy(palloc(z->maximumLen + 1),
											   VARDATA_ANY(bmax), z->maximumLen);
			z->hasMinMax = true;
		}
	}

	d = heap_getattr(tuple, Anum_zone_map_sum, tupdesc, &isnull);
	if (!isnull)
	{
		z->sum = datumCopy(d, false, -1);	/* numeric is varlena */
		z->hasSum = true;
	}

	/*
	 * The range upper-bound summary (#1144), read ONLY when the catalog has the
	 * column. A pgcolumnar installed before the alpha6 upgrade has nine
	 * attributes here, and heap_getattr past natts CRASHES rather than returning
	 * NULL, so the guard is the difference between "this table predates the
	 * feature" and a backend that dies reading an old table.
	 *
	 * NULL and zero-length are different answers and both mean "do not prune
	 * above": NULL is no summary at all, zero length is a unit that holds a
	 * range with no upper bound. Keeping them apart is what lets a reader say
	 * WHY it could not prune.
	 */
	if (tupdesc->natts >= Anum_zone_map_max_upper)
	{
		d = heap_getattr(tuple, Anum_zone_map_max_upper, tupdesc, &isnull);
		if (!isnull)
		{
			bytea	   *bup = DatumGetByteaPP(d);

			z->hasMaxUpper = true;
			z->maxUpperLen = VARSIZE_ANY_EXHDR(bup);
			if (z->maxUpperLen > 0)
				z->maxUpper = (const char *) memcpy(palloc(z->maxUpperLen + 1),
													VARDATA_ANY(bup),
													z->maxUpperLen);
			else
			{
				z->maxUpper = NULL;
				z->upperUnbounded = true;
			}
		}
	}

	z->valueCount = (uint64) DatumGetInt64(
		heap_getattr(tuple, Anum_zone_map_value_count, tupdesc, &isnull));
	z->nullCount = (uint64) DatumGetInt64(
		heap_getattr(tuple, Anum_zone_map_null_count, tupdesc, &isnull));
	return z;
}

/*
 * PgColumnarReadZoneMapList
 *		The whole-chunk zone maps (vector_index -1) of one row group, for group
 *		skipping (native spec 7.1, Phase D5b). The caller indexes the result by
 *		column_index; the minimum/maximum bytes are copied into the current memory
 *		context. Per-vector rows (vector_index >= 0) are skipped by this reader.
 */
List *
PgColumnarReadZoneMapList(uint64 storageId, uint64 groupNumber, Snapshot snapshot)
{
	Relation	rel = open_columnar_table("zone_map", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[2];
	SysScanDesc scan;
	Oid			idxOid;
	HeapTuple	tuple;
	List	   *result = NIL;

	ScanKeyInit(&key[0], Anum_zone_map_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_zone_map_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) groupNumber));
	idxOid = pgcolumnar_index_oid("zone_map_pkey");
	scan = catalog_beginscan(rel, idxOid, OidIsValid(idxOid), snapshot,
							  2, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		int32		vecIndex = DatumGetInt32(
			heap_getattr(tuple, Anum_zone_map_vector_index, tupdesc, &isnull));

		if (vecIndex != -1)
			continue;			/* whole-chunk rows only, for group skipping */

		result = lappend(result,
						 zonemap_from_tuple(tuple, tupdesc, storageId, groupNumber, -1));
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return result;
}

/*
 * PgColumnarReadZoneMapForColumn
 *		The whole-chunk zone map of ONE column of a row group, for group skipping.
 *		Mirrors PgColumnarReadBloomForColumn: a scan wants the zone maps of only
 *		the columns carrying predicates, so reading a whole group's worth (all
 *		attributes) is wasted work and buffer traffic on a wide table. zone_map_pkey
 *		is (storage_id, group_number, column_index, vector_index), so this probes
 *		the exact column. Returns NULL when the column has no whole-chunk zone map.
 */
/*
 * PgColumnarReadWholeChunkZoneMapsForColumn
 *		Every row group's whole-chunk zone map for one column, in ONE catalog scan
 *		keyed on the storage id (#1304 review). The planner's time-bucket bound needs
 *		all of them, and one probe per group cost about three buffers per group on
 *		every plan. Groups come back in zone_map_pkey order; a group with no row for
 *		the column is simply absent, so a caller needing all groups compares counts.
 */
List *
PgColumnarReadWholeChunkZoneMapsForColumn(uint64 storageId, int columnIndex,
										  Snapshot snapshot)
{
	Relation	rel = open_columnar_table("zone_map", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[1];
	SysScanDesc scan;
	Oid			idxOid;
	HeapTuple	tuple;
	List	   *result = NIL;

	ScanKeyInit(&key[0], Anum_zone_map_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	idxOid = pgcolumnar_scan_index_oid(rel, "zone_map_pkey");
	scan = catalog_beginscan(rel, idxOid, OidIsValid(idxOid), snapshot, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		int16		col = DatumGetInt16(
			heap_getattr(tuple, Anum_zone_map_column_index, tupdesc, &isnull));
		int32		vecIndex = DatumGetInt32(
			heap_getattr(tuple, Anum_zone_map_vector_index, tupdesc, &isnull));
		uint64		groupNumber;

		if (col != columnIndex || vecIndex != -1)
			continue;			/* this column's whole-chunk rows only */
		groupNumber = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_zone_map_group_number, tupdesc, &isnull));
		result = lappend(result,
						 zonemap_from_tuple(tuple, tupdesc, storageId, groupNumber, -1));
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return result;
}

NativeZoneMapMetadata *
PgColumnarReadZoneMapForColumn(uint64 storageId, uint64 groupNumber,
							   int columnIndex, Snapshot snapshot,
							   PgColumnarZoneMapSession *sess)
{
	Relation	rel;
	TupleDesc	tupdesc;
	ScanKeyData key[3];
	SysScanDesc scan;
	Oid			idxOid;
	HeapTuple	tuple;
	NativeZoneMapMetadata *result = NULL;

	/*
	 * #744. Inside a read session the relation and the index oid are resolved
	 * once and held for the scan; outside one this behaves exactly as before.
	 */
	if (sess != NULL)
	{
		sess->probes++;
		if (sess->rel == NULL)
		{
			sess->rel = open_columnar_table("zone_map", AccessShareLock);
			sess->idxOid = pgcolumnar_index_oid("zone_map_pkey");
			sess->opens++;
		}
		rel = sess->rel;
		idxOid = sess->idxOid;
	}
	else
	{
		rel = open_columnar_table("zone_map", AccessShareLock);
		idxOid = pgcolumnar_index_oid("zone_map_pkey");
	}
	tupdesc = RelationGetDescr(rel);

	ScanKeyInit(&key[0], Anum_zone_map_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_zone_map_group_number, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) groupNumber));
	ScanKeyInit(&key[2], Anum_zone_map_column_index, BTEqualStrategyNumber,
				F_INT2EQ, Int16GetDatum((int16) columnIndex));
	/*
	 * idxOid is already resolved above -- from the session when there is one,
	 * by lookup when there is not. A second unconditional
	 * pgcolumnar_index_oid("zone_map_pkey") stood here and overwrote both, so
	 * #744's cache stored an index oid that every probe discarded and
	 * re-derived. The `opens` counter never noticed, because it counts relation
	 * opens, which the session really did save; the cache read as wholly
	 * effective while half of what it cached was thrown away. A dead store
	 * draws no compiler warning, which is how it survived.
	 *
	 * The sibling PgColumnarReadZoneMapVectorsForColumn was checked and has one
	 * lookup, not two.
	 */
	scan = catalog_beginscan(rel, idxOid, OidIsValid(idxOid), snapshot, 3, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		int32		vecIndex = DatumGetInt32(
			heap_getattr(tuple, Anum_zone_map_vector_index, tupdesc, &isnull));

		if (vecIndex != -1)
			continue;			/* whole-chunk row only */
		result = zonemap_from_tuple(tuple, tupdesc, storageId, groupNumber, -1);
		break;
	}
	systable_endscan(scan);
	if (sess == NULL)
		table_close(rel, AccessShareLock);

	return result;
}

/* -------------------------------------------------------------------------
 * per-table options (spec 7.4)
 * ------------------------------------------------------------------------- */

/*
 * pgcolumnar_compression_from_name
 *		Map a compression codec name to its code (spec 5). Returns -1 for an
 *		unrecognized name so the caller can fall back to the instance default.
 */
static int
pgcolumnar_compression_from_name(const char *name)
{
	if (strcmp(name, "none") == 0)
		return COLUMNAR_COMPRESSION_NONE;
	if (strcmp(name, "pglz") == 0)
		return COLUMNAR_COMPRESSION_PGLZ;
	if (strcmp(name, "lz4") == 0)
		return COLUMNAR_COMPRESSION_LZ4;
	if (strcmp(name, "zstd") == 0)
		return COLUMNAR_COMPRESSION_ZSTD;
	return -1;
}

/*
 * pgcolumnar_options_relid
 *		The relation whose options row governs writes into relid: relid itself, or,
 *		for the transient relation a rewriting statement fills, the relation it is
 *		rewriting (#1309 phase 4).
 *
 *		A rewriting ALTER TABLE (a type change, ADD COLUMN with a volatile default,
 *		SET ACCESS METHOD) and REFRESH MATERIALIZED VIEW write the new contents into
 *		a transient that make_new_heap builds, named pg_temp_<OID of the old heap>,
 *		then swap its storage in under the old OID. Options are keyed by that old
 *		OID, so a writer that looked up the transient's own OID found none, and the
 *		rewritten rows fell back to every default: measured on 3,334 live rows
 *		under a stripe_row_limit of 1,000, one row group instead of four, and no
 *		sketch for any of them.
 *
 *		The name is core's own convention (cluster.c, "pg_temp_%u" of OIDOldHeap,
 *		the same on 15 through 19). It is taken only when all of these hold:
 *		- the name is exactly pg_temp_<oid>, and that OID is an existing relation
 *		  other than relid;
 *		- relid was created in this transaction;
 *		- this transaction holds at least ExclusiveLock on that relation. Every
 *		  caller of make_new_heap does: ALTER TABLE and REFRESH hold
 *		  AccessExclusiveLock, and REFRESH CONCURRENTLY holds ExclusiveLock.
 *
 *		A user table named pg_temp_<oid> therefore borrows nothing unless its
 *		creator also holds that lock on the other relation. Without the lock check
 *		it did: CREATE TABLE pg_temp_<oid> AS SELECT took the other table's stripe
 *		limit, compression and sketches for the rows it wrote (@jdatcmd, #1775
 *		review).
 */
static Oid
pgcolumnar_options_relid(Oid relid)
{
	char	   *name = get_rel_name(relid);
	unsigned int old;
	char		tail;
	Relation	r;
	bool		transient = false;

	if (name == NULL)
		return relid;
	if (sscanf(name, "pg_temp_%u%c", &old, &tail) == 1 &&
		OidIsValid((Oid) old) && (Oid) old != relid &&
		get_rel_relkind((Oid) old) != '\0')
	{
		r = RelationIdGetRelation(relid);
		if (RelationIsValid(r))
		{
			transient = (r->rd_createSubid != InvalidSubTransactionId);
			RelationClose(r);
		}
		if (transient)
		{
			Relation	o = RelationIdGetRelation((Oid) old);

			transient = RelationIsValid(o) &&
				CheckRelationLockedByMe(o, ExclusiveLock, true);
			if (RelationIsValid(o))
				RelationClose(o);
		}
	}
	pfree(name);
	return transient ? (Oid) old : relid;
}

/*
 * PgColumnarReadOptions
 *		Load the per-table options row for a relation (spec 7.4) into *opts,
 *		setting a per-field "set" flag for each column that is present (not
 *		SQL NULL). Returns true when a row exists. The catalog is read with a
 *		command-id-advanced snapshot so options set earlier in this transaction
 *		take effect for subsequent writes (spec 9).
 */
bool
PgColumnarReadOptions(Oid relid, PgColumnarOptions *opts)
{
	Relation	rel = open_columnar_table("options", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Snapshot	base;
	Snapshot	snapshot;
	bool		found = false;

	memset(opts, 0, sizeof(PgColumnarOptions));
	relid = pgcolumnar_options_relid(relid);

	base = ActiveSnapshotSet() ? GetActiveSnapshot() : GetTransactionSnapshot();
	snapshot = PgColumnarCatalogSnapshot(base);

	ScanKeyInit(&key[0], Anum_options_regclass, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(relid));

	/*
	 * options_pkey is (regclass), the same column this key names. Passing
	 * InvalidOid walked every columnar table's options row on a plan that
	 * asked about one of them.
	 */
	{
		Oid			optIdx = pgcolumnar_scan_index_oid(rel, "options_pkey");

		scan = catalog_beginscan(rel, optIdx, OidIsValid(optIdx), snapshot, 1, key);
	}
	if (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		Datum		d;

		found = true;

		d = heap_getattr(tuple, Anum_options_chunk_group_row_limit, tupdesc, &isnull);
		if (!isnull)
		{
			opts->chunkGroupRowLimitSet = true;
			opts->chunkGroupRowLimit = DatumGetInt32(d);
		}

		d = heap_getattr(tuple, Anum_options_stripe_row_limit, tupdesc, &isnull);
		if (!isnull)
		{
			opts->stripeRowLimitSet = true;
			opts->stripeRowLimit = DatumGetInt32(d);
		}

		d = heap_getattr(tuple, Anum_options_compression_level, tupdesc, &isnull);
		if (!isnull)
		{
			opts->compressionLevelSet = true;
			opts->compressionLevel = DatumGetInt32(d);
		}

		d = heap_getattr(tuple, Anum_options_compression, tupdesc, &isnull);
		if (!isnull)
		{
			int			code = pgcolumnar_compression_from_name(NameStr(*DatumGetName(d)));

			if (code >= 0)
			{
				opts->compressionSet = true;
				opts->compressionType = code;
			}
		}

		d = heap_getattr(tuple, Anum_options_encode_effort, tupdesc, &isnull);
		if (!isnull)
		{
			const char *name = NameStr(*DatumGetName(d));

			/*
			 * An unrecognised value is ignored rather than raised on. set_options
			 * rejects anything but "full" and "fast", so reaching this with
			 * something else means the catalog was edited directly, and a write
			 * path is the wrong place to fail for that.
			 */
			if (strcmp(name, "fast") == 0)
			{
				opts->encodeEffortSet = true;
				opts->encodeEffort = COLUMNAR_ENCODE_EFFORT_FAST;
			}
			else if (strcmp(name, "full") == 0)
			{
				opts->encodeEffortSet = true;
				opts->encodeEffort = COLUMNAR_ENCODE_EFFORT_FULL;
			}
		}

	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return found;
}

/*
 * The stripe (row group) row limit in force for a relation: the per-table
 * `stripe_row_limit` option when set, else the GUC default. The writer honors
 * the per-table override, so every consumer that reasons about how many row
 * groups a table has (the writer, the zone-map survival estimate, the index-
 * fetch cost penalty) must read the same effective value. Reading only the GUC
 * mis-sizes the group count for a table that set the option (#7 / #11).
 */
int
pgcolumnar_effective_stripe_row_limit(Oid relid)
{
	PgColumnarOptions opts;

	if (PgColumnarReadOptions(relid, &opts) &&
		opts.stripeRowLimitSet && opts.stripeRowLimit > 0)
		return opts.stripeRowLimit;
	return pgcolumnar_stripe_row_limit;
}

/*
 * PgColumnarGroupsWritten
 *		How many row groups were ever written to this relation's storage, for the
 *		planner (#2599). It is one block to read, where counting the live groups is
 *		a scan of them. It is never below the live count, and it is above it once a
 *		group was rolled back, or was merged by an online rewrite. 0 for a relation
 *		that is not columnar.
 */
uint64
PgColumnarGroupsWritten(Oid relid)
{
	Relation	rel;
	PgColumnarMetapage meta;

	if (!PgColumnarIsColumnarRelation(relid))
		return 0;
	rel = table_open(relid, AccessShareLock);
	PgColumnarReadMetapage(rel, &meta);
	table_close(rel, AccessShareLock);
	return (meta.reservedStripeId > 0) ? meta.reservedStripeId - 1 : 0;
}

/*
 * pgcolumnar_written_stripe_row_limit
 *		The row-group limit the table was actually WRITTEN with, read back from
 *		pgcolumnar.storage.row_group_limit (#806).
 *
 *		The planner must ask this and not pgcolumnar_effective_stripe_row_limit.
 *		That function answers "what limit would a write in THIS session use",
 *		which is the right question for the writer -- columnar_write_state.c is
 *		deciding the geometry it is about to lay down -- and the wrong one for a
 *		cost model, which is describing geometry that already exists. A table
 *		written while pgcolumnar.stripe_row_limit differed from the planning
 *		session's value is otherwise costed against a shape it does not have:
 *		measured at 20 groups of 20,000 rows being costed as 3 of 150,000.
 *
 *		Falls back to the session answer only when there is neither an explicit
 *		per-table option nor a storage row -- a table that has never been
 *		written. There is no written geometry to prefer then, and the next write
 *		will use the session value anyway.
 *
 *		This is ONE number, the last writer's. A table whose groups were laid
 *		down under changing limits is still approximated. The exact quantity is
 *		the real group count, and reading it is a scan proportional to the number
 *		of groups on every plan, which is too much to spend refining a term that
 *		is approximate by construction.
 *
 *		Resolved through the relation's own metapage rather than by
 *		relation_oid (#1210). See the comment at the lookup below.
 */
int
pgcolumnar_written_stripe_row_limit(Oid relid)
{
	PgColumnarOptions opts;
	Relation	rel;
	TupleDesc	tupdesc;
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	int32		limit = 0;

	/*
	 * An explicit per-table option still wins, and deliberately so. #806 is
	 * about the PLANNING SESSION's GUC leaking into the cost of a table it has
	 * nothing to do with. A per-table stripe_row_limit is the opposite: a
	 * durable statement by the table's owner about that table, which
	 * native_index_fetch_stripe_cost asserts the cost model can see.
	 *
	 * It is worth naming what this leaves unresolved. Setting the option does
	 * not rewrite the table, so between the option and the next rewrite the
	 * model describes the geometry the owner asked for rather than the one on
	 * disk. That is a real gap, it predates this change, and narrowing #806 to
	 * the session GUC is not the place to decide it.
	 */
	if (PgColumnarReadOptions(relid, &opts) &&
		opts.stripeRowLimitSet && opts.stripeRowLimit > 0)
		return opts.stripeRowLimit;

	/*
	 * THROUGH THE METAPAGE, NOT relation_oid (#1210). This keyed on
	 * relation_oid, which has NO index, so every planned query over a columnar
	 * relation swept the catalog. A sequential scan stops at the first match,
	 * so the cost was the row's POSITION: measured at 2513 rows over 37 pages,
	 * 37 blocks for the newest relation and 5 for the oldest, and the tables a
	 * working database is actively querying are the recent ones.
	 *
	 * AN INDEX ON relation_oid WOULD NOT HAVE FIXED IT, and that is why this
	 * does not add one. The column is not unique -- storage_pkey, on
	 * storage_id, is the only unique index on the table -- because a covering
	 * projection gets its OWN storage row carrying the BASE table's
	 * relation_oid. Measured: a table written at stripe_row_limit 150000 with a
	 * projection added at 7000 resolved to 150000 with the base row physically
	 * first and 7000 with it second, no value altered in between. A non-unique
	 * index returns the same ambiguous pair in index order instead of heap
	 * order, so it would only have made the wrong answer arrive faster.
	 *
	 * The metapage carries the relation's own storage id, and storage_pkey is a
	 * UNIQUE btree over exactly that, so this resolves one row and the right
	 * one. It also costs nothing to build and touches no upgrade script.
	 *
	 * THE GUARD IS NOT DECORATION. PgColumnarReadMetapage raises ERROR on a
	 * version mismatch, and block 0 of a heap relation is a heap page, so a
	 * non-columnar relid here would turn a cost estimate into a query failure
	 * -- where the old scan simply found no row and returned the GUC. Measured
	 * over a corpus holding a heap table, a heap partition beside a columnar
	 * one, a partitioned parent, a view and a matview: 20 arrivals, all
	 * columnar. So the guard is currently unnecessary, which is not the same as
	 * safe, and it is two syscache probes.
	 *
	 * THE ARGUMENT IS THE ASYMMETRY, NOT THE PROBABILITY, and neither of us can
	 * bound the probability. Without the guard a non-columnar arrival turns a
	 * query that used to plan into one that fails; with it, the cost is two
	 * catcache lookups on a path that already opens a relation.
	 *
	 * NOTHING IN THE SUITE CAN REDDEN THIS BRANCH, and that is worth saying so
	 * it does not rot into folklore: every caller reaches here through
	 * PgColumnarSetRelPathlist or a cost function below it, and all of them are
	 * columnar by construction. An unnecessary guard with no arm looks exactly
	 * like covered code, so the next person to touch it cannot tell by testing
	 * whether removing it breaks anything. It is reachable only from a C-level
	 * call with a heap relid, and a public seam opened purely to reach it would
	 * cost more than it proves.
	 *
	 * It costs one extra block, the metapage, and cold that is a real read:
	 * measured r=1 h=3 against the old route's r=0 h=3.
	 *
	 * WHAT THE AMBIGUITY COSTS A USER. All three call sites turn the limit into
	 * a GROUP COUNT that feeds a cost term, so resolving the projection's row
	 * misprices the plan. Measured over 300,000 rows with a covering projection,
	 * same query, same data, only the base row's physical position changed:
	 * 2078.84 against 1134.84 on an index scan and 2300.00 against 91.23 on a
	 * qual over the projected column. Four of nine shapes moved; the ones that
	 * did not never reach a group-sensitive term.
	 */
	{
		Relation	userrel;
		uint64		storageId;
		Oid			storIdx;

		if (!PgColumnarIsColumnarRelation(relid))
			return pgcolumnar_stripe_row_limit;

		userrel = table_open(relid, AccessShareLock);
		storageId = PgColumnarStorageId(userrel);
		table_close(userrel, AccessShareLock);

		rel = open_columnar_table("storage", AccessShareLock);
		tupdesc = RelationGetDescr(rel);

		ScanKeyInit(&key[0], Anum_native_storage_storage_id, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum((int64) storageId));
		storIdx = pgcolumnar_index_oid("storage_pkey");
		scan = catalog_beginscan(rel, storIdx, OidIsValid(storIdx), NULL, 1, key);
	}

	if (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, Anum_native_storage_row_group_limit,
									 tupdesc, &isnull);

		if (!isnull)
			limit = DatumGetInt32(d);
	}

	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	if (limit > 0)
		return (int) limit;

	/* never written and no option: the session's value is all there is */
	return pgcolumnar_stripe_row_limit;
}


/*
 * PgColumnarReadSortBy
 *		Load the declared sort_by column names for a relation (#288) from
 *		pgcolumnar.options. Returns a List of pstrdup'd column-name strings in
 *		the caller's memory context, or NIL when no sort key is declared (no
 *		options row, or sort_by is SQL NULL, or the array is empty). Stored as
 *		column NAMES, not attnums, so it survives dump/restore; the caller
 *		resolves the names to attnums and validates them each apply. Read with
 *		the same command-id-advanced snapshot as PgColumnarReadOptions so a
 *		sort_by set earlier in this transaction is visible.
 */
/*
 * PgColumnarReadTtl
 *		The retention declared for this table by set_options (#403 item 5a), or
 *		false when it has none. Read with the same command-id-advanced snapshot
 *		as PgColumnarReadOptions, so a retention set earlier in this transaction
 *		is visible.
 *
 *		Both halves must be present to mean anything: a column with no interval
 *		names nothing to compare against, and an interval with no column has
 *		nothing to compare. Either alone reads as "no retention", so a half
 *		declaration cannot drop rows.
 */
bool
PgColumnarReadTtl(Oid relid, char **column, Interval **interval)
{
	Relation	rel = open_columnar_table("options", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Snapshot	base;
	Snapshot	snapshot;
	bool		found = false;

	*column = NULL;
	*interval = NULL;

	base = ActiveSnapshotSet() ? GetActiveSnapshot() : GetTransactionSnapshot();
	snapshot = PgColumnarCatalogSnapshot(base);

	ScanKeyInit(&key[0], Anum_options_regclass, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(relid));
	{
		Oid			optIdx = pgcolumnar_scan_index_oid(rel, "options_pkey");

		scan = catalog_beginscan(rel, optIdx, OidIsValid(optIdx), snapshot, 1, key);
	}
	tuple = catalog_getnext(scan);
	if (HeapTupleIsValid(tuple))
	{
		bool		colnull;
		bool		ivnull;
		Datum		cold = heap_getattr(tuple, Anum_options_ttl_column,
										tupdesc, &colnull);
		Datum		ivd = heap_getattr(tuple, Anum_options_ttl_interval,
									   tupdesc, &ivnull);

		if (!colnull && !ivnull)
		{
			*column = pstrdup(NameStr(*DatumGetName(cold)));
			*interval = (Interval *) palloc(sizeof(Interval));
			memcpy(*interval, DatumGetIntervalP(ivd), sizeof(Interval));
			found = true;
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return found;
}

/*
 * PgColumnarSketchCatalogPresent
 *		Whether pgcolumnar.sketch exists (#1309): a library ahead of its SQL, at
 *		1.0-alpha4, must still write, drop and truncate.
 */
bool
PgColumnarSketchCatalogPresent(void)
{
	return OidIsValid(get_relname_relid("sketch", pgcolumnar_schema_oid()));
}

/*
 * PgColumnarReadSketchColumns
 *		The column names a relation's options row names in sketch_columns
 *		(#1309), or NIL. NIL too when the options catalog predates the column.
 */
List *
PgColumnarReadSketchColumns(Oid relid)
{
	Relation	rel = open_columnar_table("options", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Snapshot	base;
	Snapshot	snapshot;
	List	   *names = NIL;

	relid = pgcolumnar_options_relid(relid);
	if (tupdesc->natts < Anum_options_sketch_columns)
	{
		table_close(rel, AccessShareLock);
		return NIL;
	}

	base = ActiveSnapshotSet() ? GetActiveSnapshot() : GetTransactionSnapshot();
	snapshot = PgColumnarCatalogSnapshot(base);

	ScanKeyInit(&key[0], Anum_options_regclass, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(relid));
	{
		Oid			optIdx = pgcolumnar_scan_index_oid(rel, "options_pkey");

		scan = catalog_beginscan(rel, optIdx, OidIsValid(optIdx), snapshot, 1, key);
	}
	if (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, Anum_options_sketch_columns, tupdesc, &isnull);

		if (!isnull)
		{
			Datum	   *elems;
			bool	   *elnulls;
			int			n;
			int			i;

			deconstruct_array(DatumGetArrayTypeP(d), NAMEOID, NAMEDATALEN, false, 'c',
							  &elems, &elnulls, &n);
			for (i = 0; i < n; i++)
				if (!elnulls[i])
					names = lappend(names, pstrdup(NameStr(*DatumGetName(elems[i]))));
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return names;
}

List *
PgColumnarReadSortBy(Oid relid)
{
	Relation	rel = open_columnar_table("options", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Snapshot	base;
	Snapshot	snapshot;
	List	   *names = NIL;

	base = ActiveSnapshotSet() ? GetActiveSnapshot() : GetTransactionSnapshot();
	snapshot = PgColumnarCatalogSnapshot(base);

	ScanKeyInit(&key[0], Anum_options_regclass, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(relid));

	{
		Oid			optIdx = pgcolumnar_scan_index_oid(rel, "options_pkey");

		scan = catalog_beginscan(rel, optIdx, OidIsValid(optIdx), snapshot, 1, key);
	}
	if (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, Anum_options_sort_by, tupdesc, &isnull);

		if (!isnull)
		{
			ArrayType  *arr = DatumGetArrayTypeP(d);
			Datum	   *elems;
			bool	   *elnulls;
			int			n;
			int			i;

			deconstruct_array(arr, NAMEOID, NAMEDATALEN, false, 'c',
							  &elems, &elnulls, &n);
			for (i = 0; i < n; i++)
			{
				/* set_options rejects NULL names; guard defensively anyway */
				if (elnulls[i])
					continue;
				names = lappend(names,
								pstrdup(NameStr(*DatumGetName(elems[i]))));
			}
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return names;
}


/*
 * PgColumnarDeleteOptions
 *		Remove a relation's per-table options row, called when the table is
 *		dropped. The options table is keyed by regclass (relation oid), not by
 *		storage id, so it is cleaned up separately from PgColumnarDeleteMetadata.
 */
void
PgColumnarDeleteOptions(Oid relid)
{
	Relation	rel = open_columnar_table("options", RowExclusiveLock);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;

	ScanKeyInit(&key[0], Anum_options_regclass, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(relid));

	{
		Oid			optIdx = pgcolumnar_scan_index_oid(rel, "options_pkey");

		scan = catalog_beginscan(rel, optIdx, OidIsValid(optIdx), NULL, 1, key);
	}
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
		CatalogTupleDelete(rel, &tuple->t_self);
	systable_endscan(scan);

	table_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarForgetRollup
 *		Delete a dropped rollup view's rows from pgcolumnar.rollup,
 *		pgcolumnar.rollup_group (#1376) and pgcolumnar.rollup_leaf (#2112). All
 *		are keyed by the view's OID in their first column. Before this, DROP VIEW left both behind, keyed to a dead OID
 *		that nothing could reach.
 */
void
PgColumnarForgetRollup(Oid viewOid)
{
	static const char *const catalogs[] = {"rollup", "rollup_group", "rollup_leaf"};
	int			i;

	for (i = 0; i < lengthof(catalogs); i++)
	{
		Relation	rel = open_columnar_table(catalogs[i], RowExclusiveLock);
		ScanKeyData key[1];
		SysScanDesc scan;
		HeapTuple	tuple;

		ScanKeyInit(&key[0], 1, BTEqualStrategyNumber, F_OIDEQ,
					ObjectIdGetDatum(viewOid));
		scan = catalog_beginscan(rel, InvalidOid, false, NULL, 1, key);
		while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
			CatalogTupleDelete(rel, &tuple->t_self);
		systable_endscan(scan);
		table_close(rel, RowExclusiveLock);
	}
}

/*
 * PgColumnarAmOid
 *		Oid of the pgcolumnar table access method, or InvalidOid while the
 *		extension is not installed in this database.
 *
 *		CACHED, AND THE CACHE IS DROPPED WHENEVER pg_am CHANGES (#2176). The
 *		library outlives the extension: it is preloaded, and DROP EXTENSION
 *		does not unload it. So DROP EXTENSION + CREATE EXTENSION gives the
 *		access method a new oid while every backend that had already looked it
 *		up keeps the old one. Before this cache was invalidated, that backend
 *		stopped recognising every columnar table made afterwards: no custom
 *		scan, get_storage_id and the maintenance functions refused with 42809
 *		"is not a columnar table", and the DROP COLUMN and RENAME COLUMN hooks
 *		skipped the table. The backend that ran the reinstall had the bug, and
 *		so did every other backend that had cached the oid before it.
 *
 *		The syscache callback on AMOID resets the cache. A pg_am insert or
 *		delete queues an invalidation for every catcache on pg_am, which this
 *		backend applies at its next CommandCounterIncrement and other backends
 *		at their next AcceptInvalidationMessages (transaction start, lock
 *		acquisition). A sinval queue overflow calls every callback, so a
 *		missed message cannot leave the cache stale either. The callback only
 *		clears the oid. The next caller looks it up again, in a transaction,
 *		where the catalog lookup is allowed.
 *
 *		The index-only-scan planner hook in columnar_tableam.c had a second
 *		copy of the same cache with the same bug. It calls this function now,
 *		so there is one cache to invalidate.
 */
static Oid	pgcolumnar_am_oid_cache = InvalidOid;

#if PG_VERSION_NUM >= 190000
static void
pgcolumnar_am_oid_invalidate(Datum arg, SysCacheIdentifier cacheid,
							 uint32 hashvalue)
#else
static void
pgcolumnar_am_oid_invalidate(Datum arg, int cacheid, uint32 hashvalue)
#endif
{
	pgcolumnar_am_oid_cache = InvalidOid;
}

/*
 * PgColumnarAmOidCacheInit
 *		Register the pg_am invalidation callback. Called once from _PG_init.
 */
void
PgColumnarAmOidCacheInit(void)
{
	CacheRegisterSyscacheCallback(AMOID, pgcolumnar_am_oid_invalidate, (Datum) 0);
}

Oid
PgColumnarAmOid(void)
{
	if (!OidIsValid(pgcolumnar_am_oid_cache))
		pgcolumnar_am_oid_cache = get_am_oid("pgcolumnar", true);
	return pgcolumnar_am_oid_cache;
}

/*
 * PgColumnarIsColumnarRelation
 *		Whether a relation uses the columnar table access method AND has
 *		storage of its own. The access method oid comes from PgColumnarAmOid(),
 *		which caches it until pg_am changes.
 *
 *		THE RELKIND TEST IS NOT DECORATION (#1259). From PostgreSQL 17 a
 *		PARTITIONED table may carry relam = pgcolumnar, as the default access
 *		method for its future partitions, and it has no storage: relfilenode is
 *		0. Every caller that took the true branch and then read storage handed
 *		smgropen a zero relfilenumber, which on an assert build aborts the
 *		backend and restarts the cluster:
 *
 *		    TRAP: failed Assert("RelFileNumberIsValid(rlocator.relNumber)"),
 *		          File: "smgr.c", Line: 204
 *
 *		Ten entry points were measured reaching it. On a production build it
 *		does not crash, it answers wrong -- get_storage_id returns NULL and
 *		stats and sort_status build on that -- which is the harder half to
 *		notice.
 *
 *		RELKIND_HAS_STORAGE RATHER THAN == RELKIND_RELATION, and the difference
 *		is load-bearing: a MATERIALIZED VIEW can be columnar. Measured --
 *		`CREATE MATERIALIZED VIEW mv USING pgcolumnar AS ...` succeeds, and the
 *		result has relkind 'm', relam 'pgcolumnar' and readable rows. Narrowing
 *		to RELKIND_RELATION would have stopped recognising it at all 31 call
 *		sites, silently. The macro admits it and excludes the partitioned
 *		parent, which is exactly the property the callers need.
 */
bool
PgColumnarIsColumnarRelation(Oid relid)
{
	Oid			columnarAmOid = PgColumnarAmOid();

	if (!OidIsValid(columnarAmOid) || get_rel_relam(relid) != columnarAmOid)
		return false;

	return RELKIND_HAS_STORAGE(get_rel_relkind(relid));
}

/* -------------------------------------------------------------------------
 * projection catalog (gap 26, format 2.2)
 * ------------------------------------------------------------------------- */

/* build a smallint[] Datum from a C int16 array (empty array when n <= 0) */
static Datum
int16_array_datum(const int16 *vals, int n)
{
	ArrayType  *arr;

	if (n <= 0)
		arr = construct_empty_array(INT2OID);
	else
	{
		Datum	   *elems = palloc(sizeof(Datum) * n);
		int			i;

		for (i = 0; i < n; i++)
			elems[i] = Int16GetDatum(vals[i]);
		arr = construct_array(elems, n, INT2OID, 2, true, TYPALIGN_SHORT);
		pfree(elems);
	}
	return PointerGetDatum(arr);
}

/* read a smallint[] Datum into a palloc'd C int16 array; *len set to count */
static int16 *
int16_array_from_datum(Datum d, int *len)
{
	ArrayType  *arr = DatumGetArrayTypeP(d);
	Datum	   *elems;
	bool	   *nulls;
	int			n;
	int16	   *out;
	int			i;

	deconstruct_array(arr, INT2OID, 2, true, TYPALIGN_SHORT, &elems, &nulls, &n);
	out = (n > 0) ? palloc(sizeof(int16) * n) : NULL;
	for (i = 0; i < n; i++)
		out[i] = DatumGetInt16(elems[i]);
	*len = n;
	return out;
}

/* order a projection list by projection_id ascending (base first) */
static int
projection_cmp(const ListCell *a, const ListCell *b)
{
	const PgColumnarProjection *pa = (const PgColumnarProjection *) lfirst(a);
	const PgColumnarProjection *pb = (const PgColumnarProjection *) lfirst(b);

	if (pa->projectionId < pb->projectionId)
		return -1;
	if (pa->projectionId > pb->projectionId)
		return 1;
	return 0;
}

void
PgColumnarInsertProjectionRow(const PgColumnarProjection *proj)
{
	Relation	rel;
	TupleDesc	tupdesc;
	Datum		values[Natts_projection];
	bool		nulls[Natts_projection];
	HeapTuple	tuple;

	refuse_reset_storage_id(proj->storageId, "projection");
	rel = open_columnar_table("projection", RowExclusiveLock);
	tupdesc = RelationGetDescr(rel);

	memset(nulls, false, sizeof(nulls));
	values[Anum_projection_storage_id - 1] = Int64GetDatum((int64) proj->storageId);
	values[Anum_projection_projection_id - 1] = Int32GetDatum(proj->projectionId);
	values[Anum_projection_name - 1] =
		DirectFunctionCall1(namein, CStringGetDatum(proj->name));
	values[Anum_projection_proj_storage_id - 1] =
		Int64GetDatum((int64) proj->projStorageId);
	values[Anum_projection_sort_key - 1] =
		int16_array_datum(proj->sortKey, proj->sortKeyLen);
	values[Anum_projection_columns - 1] =
		int16_array_datum(proj->columns, proj->columnsLen);

	tuple = heap_form_tuple(tupdesc, values, nulls);
	CatalogTupleInsert(rel, tuple);
	heap_freetuple(tuple);

	table_close(rel, RowExclusiveLock);
	CommandCounterIncrement();		/* make the row visible to later reads */
}

/*
 * PgColumnarListProjectionDeclarations
 *		Every declared projection for one relation, by column NAME.
 *
 * The declaration is keyed by relation, not by storage id, so it is the only
 * record of a projection that survives a rewrite -- which is what makes it the
 * source a post-rewrite re-record must read from (#876, #887). The storage-id
 * keyed pgcolumnar.projection rows are gone by then.
 *
 * Names rather than attnums, deliberately: that is what the declaration holds,
 * because a dump and restore cannot carry attnums (#266). The caller resolves
 * them against the relation as it is NOW, which is the behaviour a type change
 * or an added column needs.
 */
List *
PgColumnarListProjectionDeclarations(Oid relid)
{
	Oid			scanIdx;
	Relation	rel = open_columnar_table("projection_declaration",
										  AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	List	   *result = NIL;

	ScanKeyInit(&key[0], Anum_projection_declaration_rel, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(relid));

	scanIdx = pgcolumnar_scan_index_oid(rel, "projection_declaration_pkey");
	scan = catalog_beginscan(rel, scanIdx, OidIsValid(scanIdx), NULL, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		PgColumnarProjectionDeclaration *d =
			palloc0(sizeof(PgColumnarProjectionDeclaration));
		bool		isnull;
		Datum		v;

		d->relid = relid;
		v = heap_getattr(tuple, Anum_projection_declaration_name, tupdesc,
						 &isnull);
		d->name = pstrdup(NameStr(*DatumGetName(v)));
		v = heap_getattr(tuple, Anum_projection_declaration_columns, tupdesc,
						 &isnull);
		/* Copied out of the scan: the tuple is not ours past systable_getnext. */
		d->columns = isnull ? NULL : DatumGetArrayTypePCopy(v);
		v = heap_getattr(tuple, Anum_projection_declaration_sort_key, tupdesc,
						 &isnull);
		d->sortKey = isnull ? NULL : DatumGetArrayTypePCopy(v);

		result = lappend(result, d);
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	return result;
}

/*
 * PgColumnarRecordProjectionDeclaration
 *		Record the intent behind a projection: which relation, which name, and
 *		which columns by NAME rather than by attnum (#266).
 *
 *		This is written on the same path that creates the projection, so a
 *		projection cannot exist without its declaration. pgcolumnar.projection
 *		records the result and cannot survive a dump, because its key is a
 *		storage id that a restore reassigns; this table can, for the same reason
 *		pgcolumnar.options can.
 *
 *		Replaces any existing row for the pair, so re-declaring a projection does
 *		not leave two declarations behind.
 */
void
PgColumnarRecordProjectionDeclaration(Oid relid, const char *name,
									ArrayType *columns, ArrayType *sortKey)
{
	Relation	rel;
	TupleDesc	tupdesc;
	Datum		values[Natts_projection_declaration];
	bool		nulls[Natts_projection_declaration];
	HeapTuple	tuple;

	PgColumnarDeleteProjectionDeclaration(relid, name);

	rel = open_columnar_table("projection_declaration", RowExclusiveLock);
	tupdesc = RelationGetDescr(rel);

	memset(nulls, false, sizeof(nulls));
	values[Anum_projection_declaration_rel - 1] = ObjectIdGetDatum(relid);
	values[Anum_projection_declaration_name - 1] =
		DirectFunctionCall1(namein, CStringGetDatum(name));
	values[Anum_projection_declaration_columns - 1] = PointerGetDatum(columns);
	values[Anum_projection_declaration_sort_key - 1] = PointerGetDatum(sortKey);

	tuple = heap_form_tuple(tupdesc, values, nulls);
	CatalogTupleInsert(rel, tuple);
	heap_freetuple(tuple);

	table_close(rel, RowExclusiveLock);
	CommandCounterIncrement();
}

/*
 * rename_projection_declaration_array
 *		Replace oldName in one text[] declaration field.
 */
static Datum
rename_projection_declaration_array(Datum value, const char *oldName,
									const char *newName, bool *changed)
{
	ArrayType  *arr = DatumGetArrayTypeP(value);
	Datum	   *elems;
	bool	   *nulls;
	int			nelems;
	int			i;

	deconstruct_array(arr, TEXTOID, -1, false, TYPALIGN_INT,
					  &elems, &nulls, &nelems);

	for (i = 0; i < nelems; i++)
	{
		char	   *name;

		if (nulls[i])
			continue;

		name = TextDatumGetCString(elems[i]);
		if (strcmp(name, oldName) == 0)
		{
			elems[i] = CStringGetTextDatum(newName);
			*changed = true;
		}
	}

	/*
	 * resolve_columns() rejects NULL elements before add_projection() records a
	 * declaration. Preserve the bitmap anyway, so this helper remains safe if a
	 * catalog row created outside that path contains one.
	 */
	return PointerGetDatum(construct_md_array(elems, nulls,
											 ARR_NDIM(arr),
											 ARR_DIMS(arr),
											 ARR_LBOUND(arr),
											 TEXTOID, -1, false,
											 TYPALIGN_INT));
}

/*
 * PgColumnarRenameProjectionDeclarationColumn
 *		Carry ALTER TABLE ... RENAME COLUMN through dumpable declarations.
 *
 * The materialized projection stores attnums, so it follows a rename without
 * any catalog change. The declaration deliberately stores names because
 * pg_dump restores a table with newly assigned attnums. Leaving its old name
 * behind therefore breaks rebuild_projections() after restore even though the
 * live projection continued to work before the backup.
 */
void
PgColumnarRenameProjectionDeclarationColumn(Oid relid, const char *oldName,
											 const char *newName)
{
	Oid			scanIdx;
	Relation	rel;
	TupleDesc	tupdesc;
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;

	rel = open_columnar_table("projection_declaration", RowExclusiveLock);
	tupdesc = RelationGetDescr(rel);
	ScanKeyInit(&key[0], Anum_projection_declaration_rel, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(relid));
	scanIdx = pgcolumnar_scan_index_oid(rel, "projection_declaration_pkey");
	scan = catalog_beginscan(rel, scanIdx, OidIsValid(scanIdx), NULL, 1, key);

	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		Datum		values[Natts_projection_declaration];
		bool		nulls[Natts_projection_declaration];
		bool		replace[Natts_projection_declaration];
		bool		changed = false;
		bool		isnull;
		Datum		d;
		HeapTuple	newTuple;

		memset(values, 0, sizeof(values));
		memset(nulls, false, sizeof(nulls));
		memset(replace, false, sizeof(replace));

		d = heap_getattr(tuple, Anum_projection_declaration_columns,
						 tupdesc, &isnull);
		if (!isnull)
		{
			values[Anum_projection_declaration_columns - 1] =
				rename_projection_declaration_array(d, oldName, newName,
													&changed);
			replace[Anum_projection_declaration_columns - 1] = changed;
		}

		d = heap_getattr(tuple, Anum_projection_declaration_sort_key,
						 tupdesc, &isnull);
		if (!isnull)
		{
			bool		sortChanged = false;

			values[Anum_projection_declaration_sort_key - 1] =
				rename_projection_declaration_array(d, oldName, newName,
													&sortChanged);
			replace[Anum_projection_declaration_sort_key - 1] = sortChanged;
			changed = changed || sortChanged;
		}

		/*
		 * This is an unindexed catalog seqscan updated in place. If it encounters
		 * its updated tuple again, the old name is absent and this idempotent arm
		 * prevents a second CatalogTupleUpdate.
		 */
		if (!changed)
			continue;

		newTuple = heap_modify_tuple(tuple, tupdesc, values, nulls, replace);
		CatalogTupleUpdate(rel, &newTuple->t_self, newTuple);
		heap_freetuple(newTuple);
	}

	systable_endscan(scan);
	table_close(rel, RowExclusiveLock);
	CommandCounterIncrement();
}

/*
 * PgColumnarDeleteProjectionDeclaration
 *		Forget the declaration for one projection. Called when it is dropped, and
 *		before recording a replacement.
 */
void
PgColumnarDeleteProjectionDeclaration(Oid relid, const char *name)
{
	Oid			scanIdx;
	Relation	rel = open_columnar_table("projection_declaration",
										  RowExclusiveLock);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	TupleDesc	tupdesc = RelationGetDescr(rel);

	ScanKeyInit(&key[0], Anum_projection_declaration_rel, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(relid));

	scanIdx = pgcolumnar_scan_index_oid(rel, "projection_declaration_pkey");
	scan = catalog_beginscan(rel, scanIdx, OidIsValid(scanIdx), NULL, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, Anum_projection_declaration_name,
									 tupdesc, &isnull);

		if (!isnull &&
			strcmp(NameStr(*DatumGetName(d)), name) == 0)
			CatalogTupleDelete(rel, &tuple->t_self);
	}
	systable_endscan(scan);
	table_close(rel, RowExclusiveLock);
	CommandCounterIncrement();
}

/*
 * PgColumnarDeleteProjectionDeclarationsForRel
 *		Forget every declaration for a relation. Called when the relation is
 *		dropped (#304).
 *
 *		Without this a dropped table leaves declaration rows whose regclass no
 *		longer resolves, and the damage is not confined to that table: the
 *		orphan is dumped by config_dump as a bare OID pointing at nothing, and
 *		rebuild_projections() aborts on it, which stops every other table in the
 *		database being rebuilt. pgcolumnar.options avoids this by being cleaned in
 *		the same hook; this catalog needs the same treatment.
 */
void
PgColumnarDeleteProjectionDeclarationsForRel(Oid relid)
{
	Oid			scanIdx;
	Relation	rel = open_columnar_table("projection_declaration",
										  RowExclusiveLock);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;

	ScanKeyInit(&key[0], Anum_projection_declaration_rel, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(relid));

	scanIdx = pgcolumnar_scan_index_oid(rel, "projection_declaration_pkey");
	scan = catalog_beginscan(rel, scanIdx, OidIsValid(scanIdx), NULL, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
		CatalogTupleDelete(rel, &tuple->t_self);
	systable_endscan(scan);

	table_close(rel, RowExclusiveLock);
	CommandCounterIncrement();
}

List *
PgColumnarListProjections(uint64 storageId)
{
	Relation	rel = open_columnar_table("projection", AccessShareLock);
	TupleDesc	tupdesc = RelationGetDescr(rel);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	List	   *result = NIL;

	ScanKeyInit(&key[0], Anum_projection_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));

	/*
	 * NULL snapshot -> catalog snapshot: sees committed rows plus this
	 * transaction's own writes after a CommandCounterIncrement (DDL
	 * semantics). projection_pkey leads with storage_id, so the index
	 * answers this key. The snapshot is what makes the index scan see
	 * those writes; dropping it would not.
	 */
	{
		Oid			projIdx = pgcolumnar_scan_index_oid(rel, "projection_pkey");

		scan = catalog_beginscan(rel, projIdx, OidIsValid(projIdx), NULL, 1, key);
	}
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		PgColumnarProjection *p = palloc0(sizeof(PgColumnarProjection));
		bool		isnull;
		Datum		d;

		p->storageId = storageId;
		p->projectionId = DatumGetInt32(
			heap_getattr(tuple, Anum_projection_projection_id, tupdesc, &isnull));
		d = heap_getattr(tuple, Anum_projection_name, tupdesc, &isnull);
		p->name = pstrdup(NameStr(*DatumGetName(d)));
		p->projStorageId = (uint64) DatumGetInt64(
			heap_getattr(tuple, Anum_projection_proj_storage_id, tupdesc, &isnull));
		d = heap_getattr(tuple, Anum_projection_sort_key, tupdesc, &isnull);
		p->sortKey = int16_array_from_datum(d, &p->sortKeyLen);
		d = heap_getattr(tuple, Anum_projection_columns, tupdesc, &isnull);
		p->columns = int16_array_from_datum(d, &p->columnsLen);
		/* who wrote the storage this row names; see PgColumnarProjection */
		p->writerXmin = HeapTupleHeaderGetXmin(tuple->t_data);

		result = lappend(result, p);
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);

	list_sort(result, projection_cmp);
	return result;
}

void
PgColumnarDeleteProjectionRow(uint64 storageId, int projectionId)
{
	Relation	rel = open_columnar_table("projection", RowExclusiveLock);
	ScanKeyData key[2];
	SysScanDesc scan;
	HeapTuple	tuple;

	ScanKeyInit(&key[0], Anum_projection_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_projection_projection_id, BTEqualStrategyNumber,
				F_INT4EQ, Int32GetDatum(projectionId));

	{
		Oid			projIdx = pgcolumnar_scan_index_oid(rel, "projection_pkey");

		scan = catalog_beginscan(rel, projIdx, OidIsValid(projIdx), NULL, 2, key);
	}
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
		CatalogTupleDelete(rel, &tuple->t_self);
	systable_endscan(scan);

	table_close(rel, RowExclusiveLock);
	CommandCounterIncrement();
}

/* -------------------------------------------------------------------------
 * pgcolumnar.column_extent (#1304 option 5)
 *
 * Rows are only inserted and deleted, never updated in place: each committing
 * writer inserts its own row, and a recompute replaces the rows it folded with
 * one complete row. So two backends never touch the same tuple.
 * ------------------------------------------------------------------------- */

bool
PgColumnarExtentCatalogPresent(void)
{
	return OidIsValid(get_relname_relid("column_extent", pgcolumnar_schema_oid()));
}

static bytea *
extent_bytea(const char *bytes, int len)
{
	bytea	   *b = (bytea *) palloc(VARHDRSZ + len);

	SET_VARSIZE(b, VARHDRSZ + len);
	if (len > 0)
		memcpy(VARDATA(b), bytes, len);
	return b;
}

void
PgColumnarInsertExtentRow(uint64 storageId, int columnIndex, bool complete,
						  const char *minimum, int minimumLen,
						  const char *maximum, int maximumLen)
{
	Relation	rel = open_columnar_table("column_extent", RowExclusiveLock);
	Datum		values[Natts_column_extent];
	bool		nulls[Natts_column_extent] = {false};
	HeapTuple	tuple;

	values[Anum_column_extent_storage_id - 1] = Int64GetDatum((int64) storageId);
	values[Anum_column_extent_column_index - 1] = Int16GetDatum((int16) columnIndex);
	values[Anum_column_extent_complete - 1] = BoolGetDatum(complete);
	if (minimum == NULL)
	{
		/* a column with no values yet: no bound, and nothing for a fold to take */
		nulls[Anum_column_extent_minimum - 1] = true;
		nulls[Anum_column_extent_maximum - 1] = true;
	}
	else
	{
		values[Anum_column_extent_minimum - 1] = PointerGetDatum(extent_bytea(minimum, minimumLen));
		values[Anum_column_extent_maximum - 1] = PointerGetDatum(extent_bytea(maximum, maximumLen));
	}
	tuple = heap_form_tuple(RelationGetDescr(rel), values, nulls);
	CatalogTupleInsert(rel, tuple);
	heap_freetuple(tuple);
	table_close(rel, RowExclusiveLock);
}

/*
 * The extent rows of one column visible to the snapshot, as NativeExtentRow *.
 * A NULL snapshot is the catalog snapshot.
 */
List *
PgColumnarReadExtentRows(uint64 storageId, int columnIndex, Snapshot snapshot)
{
	Relation	rel = open_columnar_table("column_extent", AccessShareLock);
	TupleDesc	td = RelationGetDescr(rel);
	ScanKeyData key[2];
	SysScanDesc scan;
	HeapTuple	tuple;
	Oid			idx;
	List	   *rows = NIL;

	ScanKeyInit(&key[0], Anum_column_extent_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	ScanKeyInit(&key[1], Anum_column_extent_column_index, BTEqualStrategyNumber,
				F_INT2EQ, Int16GetDatum((int16) columnIndex));
	idx = pgcolumnar_scan_index_oid(rel, "column_extent_pkey");
	scan = catalog_beginscan(rel, idx, OidIsValid(idx), snapshot, 2, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		NativeExtentRow *r = (NativeExtentRow *) palloc0(sizeof(NativeExtentRow));
		bool		isnull;
		Datum		d;

		r->tid = tuple->t_self;
		r->complete = DatumGetBool(heap_getattr(tuple, Anum_column_extent_complete, td, &isnull));
		d = heap_getattr(tuple, Anum_column_extent_minimum, td, &isnull);
		if (!isnull)
		{
			bytea	   *mn = DatumGetByteaPCopy(d);
			bytea	   *mx = DatumGetByteaPCopy(heap_getattr(tuple, Anum_column_extent_maximum, td, &isnull));

			r->hasValues = true;
			r->minimum = VARDATA(mn);
			r->minimumLen = VARSIZE(mn) - VARHDRSZ;
			r->maximum = VARDATA(mx);
			r->maximumLen = VARSIZE(mx) - VARHDRSZ;
		}
		rows = lappend(rows, r);
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return rows;
}

void
PgColumnarDeleteExtentRow(ItemPointer tid)
{
	Relation	rel = open_columnar_table("column_extent", RowExclusiveLock);

	CatalogTupleDelete(rel, tid);
	table_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarForgetColumnOrdering
 *		The column's stored minima and maxima were computed under an ordering that
 *		no longer holds: its collation changed and nothing was rewritten (#1327).
 *
 * Every zone-map row of the column, whole-chunk and per-vector, loses its
 * minimum and maximum, and the column's extent rows are deleted. The rows stay,
 * with their counts and sums, which no ordering decides. A zone map with values
 * and no minimum and maximum is the state a type with no ordering already
 * writes, and every reader already treats it as "nothing is known": no group is
 * pruned, min() and max() decode, expire keeps the group, and a recompute of the
 * extent refuses, so the extent stays absent until a rewrite builds new zone
 * maps.
 *
 * Forgetting rather than recomputing: a recompute decodes the column in every
 * group, inside the ALTER and under its ACCESS EXCLUSIVE lock, which is the cost
 * the collation change was spared by not rewriting.
 */
void
PgColumnarForgetColumnOrdering(uint64 storageId, int columnIndex)
{
	Relation	rel = open_columnar_table("zone_map", RowExclusiveLock);
	TupleDesc	td = RelationGetDescr(rel);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Oid			idx;
	Datum		values[Natts_zone_map];
	bool		nulls[Natts_zone_map];
	bool		replace[Natts_zone_map];

	memset(values, 0, sizeof(values));
	memset(nulls, 0, sizeof(nulls));
	memset(replace, 0, sizeof(replace));
	nulls[Anum_zone_map_minimum - 1] = replace[Anum_zone_map_minimum - 1] = true;
	nulls[Anum_zone_map_maximum - 1] = replace[Anum_zone_map_maximum - 1] = true;

	ScanKeyInit(&key[0], Anum_zone_map_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	idx = pgcolumnar_scan_index_oid(rel, "zone_map_pkey");
	scan = catalog_beginscan(rel, idx, OidIsValid(idx), NULL, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		HeapTuple	updated;

		if (DatumGetInt16(heap_getattr(tuple, Anum_zone_map_column_index, td,
									   &isnull)) != columnIndex)
			continue;
		(void) heap_getattr(tuple, Anum_zone_map_minimum, td, &isnull);
		if (isnull)
			continue;			/* already no bound: an all-NULL unit */
		updated = heap_modify_tuple(tuple, td, values, nulls, replace);
		CatalogTupleUpdate(rel, &updated->t_self, updated);
		heap_freetuple(updated);
	}
	systable_endscan(scan);
	table_close(rel, RowExclusiveLock);

	if (PgColumnarExtentCatalogPresent())
	{
		ListCell   *lc;
		Snapshot	snap;

		/*
		 * Registered: PG18 asserts that a snapshot used for a heap scan is
		 * registered or active, and an assert build aborts on an unregistered
		 * one (measured: every collation change crashed on 18 and 19).
		 */
		CommandCounterIncrement();
		snap = RegisterSnapshot(GetLatestSnapshot());
		foreach(lc, PgColumnarReadExtentRows(storageId, columnIndex, snap))
			PgColumnarDeleteExtentRow(&((NativeExtentRow *) lfirst(lc))->tid);
		UnregisterSnapshot(snap);
	}
	CommandCounterIncrement();
}

/*
 * PgColumnarStorageIdsOfRelation (#2105)
 *		Every storage id pgcolumnar.storage records for relid: its base storage
 *		and each projection's, which name the base relation too.
 *
 * relation_oid has no index, so this is a sequential scan of the catalog. Its
 * callers are rare: once per crash per unlogged table, under the table's reset
 * lock (PgColumnarPrepareUnloggedWrite), and the drop of another backend's temp
 * table, whose metapage cannot be read (#2497, pgcolumnar_object_access).
 */
List *
PgColumnarStorageIdsOfRelation(Oid relid)
{
	Relation	rel = open_columnar_table("storage", AccessShareLock);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Snapshot	snap;
	List	   *ids = NIL;

	CommandCounterIncrement();
	snap = RegisterSnapshot(GetLatestSnapshot());
	ScanKeyInit(&key[0], Anum_native_storage_relation_oid, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(relid));
	scan = catalog_beginscan(rel, InvalidOid, false, snap, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, Anum_native_storage_storage_id,
									 RelationGetDescr(rel), &isnull);
		uint64	   *id;

		if (isnull)
			continue;
		id = palloc(sizeof(uint64));
		*id = (uint64) DatumGetInt64(d);
		ids = lappend(ids, id);
	}
	systable_endscan(scan);
	UnregisterSnapshot(snap);
	table_close(rel, AccessShareLock);
	return ids;
}

/*
 * PgColumnarStorageRowState (#2105)
 *		Whether pgcolumnar.storage holds a row for storageId: absent, inserted
 *		by this transaction, or committed by another one.
 *
 * Read with SnapshotSelf, which sees every committed row and this
 * transaction's own, from every command. A row another transaction has
 * inserted and not yet committed reads as absent; the caller holds a lock that
 * makes that impossible for the storage it asks about.
 */
PgColumnarStorageRowStateKind
PgColumnarStorageRowState(uint64 storageId)
{
	Relation	rel = open_columnar_table("storage", AccessShareLock);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Oid			idx;
	PgColumnarStorageRowStateKind state = PGCOLUMNAR_STORAGE_ROW_ABSENT;

	ScanKeyInit(&key[0], Anum_native_storage_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	idx = pgcolumnar_scan_index_oid(rel, "storage_pkey");
	scan = catalog_beginscan(rel, idx, OidIsValid(idx), SnapshotSelf, 1, key);
	if (HeapTupleIsValid(tuple = catalog_getnext(scan)))
		state = TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetXmin(tuple->t_data))
			? PGCOLUMNAR_STORAGE_ROW_OWN : PGCOLUMNAR_STORAGE_ROW_COMMITTED;
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return state;
}

/*
 * PgColumnarDeleteLoadFingerprints (#2105)
 *		Forget every file pgcolumnar.parallel_copy recorded as loaded into
 *		relid. A crash empties an unlogged table, so a fingerprint that said a
 *		file's rows are there would make a dedup load skip rows that are gone.
 */
void
PgColumnarDeleteLoadFingerprints(Oid relid)
{
	Relation	rel = open_columnar_table("load_fingerprint", RowExclusiveLock);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Oid			idx = pgcolumnar_index_oid("load_fingerprint_idx");

	ScanKeyInit(&key[0], Anum_load_fingerprint_relation_oid, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(relid));
	scan = catalog_beginscan(rel, idx, OidIsValid(idx), NULL, 1, key);
	while (HeapTupleIsValid(tuple = catalog_getnext(scan)))
		CatalogTupleDelete(rel, &tuple->t_self);
	systable_endscan(scan);
	table_close(rel, RowExclusiveLock);
}

/*
 * PgColumnarForgetLoadFingerprints (#2318)
 *		A TRUNCATE or DROP removed relid's rows, so no file is loaded into it any
 *		more. Delete its load fingerprints, and its partition ancestors' too: a
 *		load into a partitioned table records the fingerprint on that table, and
 *		this partition held some of the rows it claims. Siblings keep theirs.
 *
 *		A catalog delete, so it is undone with the statement that called it: a
 *		TRUNCATE or DROP that rolls back keeps the rows and keeps the claim.
 *
 *		Nothing to do where the catalog does not resolve: a database without the
 *		extension (the object-access hook runs in every database), and DROP
 *		EXTENSION ... CASCADE once it has dropped the catalog itself.
 */
void
PgColumnarForgetLoadFingerprints(Oid relid)
{
	Oid			nsp = get_namespace_oid(COLUMNAR_SCHEMA_NAME, true);
	List	   *ancestors = NIL;
	ListCell   *lc;

	if (!OidIsValid(nsp) || !OidIsValid(get_relname_relid("load_fingerprint", nsp)))
		return;

	PgColumnarDeleteLoadFingerprints(relid);

	if (get_rel_relispartition(relid))
		ancestors = get_partition_ancestors(relid);
	foreach(lc, ancestors)
		PgColumnarDeleteLoadFingerprints(lfirst_oid(lc));
	list_free(ancestors);
}

/*
 * The relation a storage id belongs to, from pgcolumnar.storage, or InvalidOid.
 * A projection's storage names its base relation too; callers that need the
 * base storage compare PgColumnarStorageId of the opened relation. Pass a
 * snapshot taken after the caller's own writes: the catalog snapshot can
 * predate a storage row this transaction inserted.
 */
Oid
PgColumnarStorageRelationOid(uint64 storageId, Snapshot snapshot)
{
	Relation	rel = open_columnar_table("storage", AccessShareLock);
	ScanKeyData key[1];
	SysScanDesc scan;
	HeapTuple	tuple;
	Oid			idx;
	Oid			relid = InvalidOid;

	ScanKeyInit(&key[0], Anum_native_storage_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum((int64) storageId));
	idx = pgcolumnar_scan_index_oid(rel, "storage_pkey");
	scan = catalog_beginscan(rel, idx, OidIsValid(idx), snapshot, 1, key);
	if (HeapTupleIsValid(tuple = catalog_getnext(scan)))
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, Anum_native_storage_relation_oid,
									 RelationGetDescr(rel), &isnull);

		if (!isnull)
			relid = DatumGetObjectId(d);
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return relid;
}
