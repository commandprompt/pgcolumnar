/*-------------------------------------------------------------------------
 *
 * pgcolumnar_parallel_export.c
 *		pgcolumnar.parallel_export_parquet: parallel Parquet export.
 *
 * N read-only background workers each write a disjoint slice of the source to
 * its own part-NNNN.parquet file under one output directory, which
 * pgcolumnar.read_parquet and the parquet FDW read back as a single relation.
 * Export is read-only, so unlike parallel_copy there is no coordinator and no
 * two-phase commit -- the SQL function is itself the dispatcher.
 *
 * Consistency: the dispatcher ExportSnapshot()s its MVCC snapshot and each worker
 * ImportSnapshot()s it (the pg_dump parallel-dump mechanism), so every worker
 * sees the identical committed image. This is the cross-transaction mechanism;
 * the parallel-query SerializeSnapshot/RestoreSnapshot pair is NOT sound here,
 * because these workers are independent backends rather than members of the
 * dispatcher's parallel group. Rows the caller has written but not committed are
 * not part of that committed image and are not exported.
 *
 * Two target kinds mirror parallel_copy:
 *	 - a partitioned table with columnar partitions: one file per leaf partition;
 *	   the dispatcher ships the oid-sorted leaf list so workers do not re-derive
 *	   it from the live catalog (which a concurrent ATTACH could desynchronise);
 *	 - a single columnar table: split by row-group index ranges; each worker
 *	   restricts its read to its slice via PgColumnarReadRestrictToGroups.
 *
 * Cleanroom: public PostgreSQL APIs and this project's own code only.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include "columnar.h"
#include "columnar_objstore.h"
#include "columnar_sink.h"

#include "access/relation.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/pg_authid_d.h"
#include "catalog/pg_class.h"
#include "catalog/pg_inherits.h"
#include "fmgr.h"
#include "libpq/pqsignal.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "storage/dsm.h"
#include "storage/fd.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lock.h"
#include "storage/shm_toc.h"
#include "tcop/tcopprot.h"
#if PG_VERSION_NUM >= 160000
#include "utils/wait_event.h"	/* PG_WAIT_EXTENSION */
#else
#include "pgstat.h"
#endif
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "storage/lmgr.h"

#define PEXPORT_MAGIC		0x50455850	/* 'PEXP' */
#define PEXPORT_KEY_HEADER	0
#define PEXPORT_KEY_SLOTS	1
#define PEXPORT_KEY_LEAVES	2
#define PEXPORT_KEY_GUCS	3
#define PEXPORT_MAX_WORKERS 32

typedef enum PexportState
{
	PEXPORT_PENDING = 0,		/* not finished (also: worker crashed) */
	PEXPORT_DONE,				/* slice written; rows is valid */
	PEXPORT_FAILED				/* worker caught an error; see errmsg */
} PexportState;

typedef struct PexportWorkerSlot
{
	int32		startIdx;		/* [startIdx, endIdx): leaf-partition indices  */
	int32		endIdx;			/*   for !single_table; single-table workers   */
								/*   partition their imported-snapshot groups  */
	pg_atomic_uint32 state;		/* PexportState */
	int64		rows;			/* rows written (valid when state == PEXPORT_DONE) */
	int			sqlerrcode;
	char		errmsg[512];
	char		errdetail[512];	/* passed on to the caller (#2245) */
	char		errhint[256];	/* passed on to the caller (#2245) */
	char		filepath[MAXPGPATH];	/* single-table: the one output file */
	pg_atomic_uint32 running;	/* 1 once the worker holds its run lock (#2245) */
} PexportWorkerSlot;

typedef struct PexportHeader
{
	Oid			dbid;
	Oid			roleid;			/* the caller's user id, with secContext */
	int			secContext;
	Oid			authid;			/* the authenticated user, which workers connect as below 17 (#1585) */
	bool		roleIsSuperuser;	/* roleid's superuser flag, for the worker's session user */
	Oid			relid;			/* single columnar table, or partitioned parent */
	uint64		storageId;		/* single-table storage id (0 when partitioned) */
	int			nworkers;
	int			npart;			/* leaf-partition count (0 when single-table) */
	bool		single_table;
	char		dirpath[MAXPGPATH];		/* output directory */
	char		snapname[64];	/* ExportSnapshot() name workers ImportSnapshot() */
	uint32		run_lock_key;	/* names this export's run locks (#2245) */
	PgColumnarParquetWriteOptions opts;	/* codec, level, dictionary (#2116) */
} PexportHeader;

/* handles + output dir for the error-cleanup callback */
typedef struct PexportSpawn
{
	BackgroundWorkerHandle **handles;
	int			n;
	const char *dirpath;
	int			nkeys;			/* part-NNNN.parquet count, for remote cleanup */
} PexportSpawn;

PGDLLEXPORT void pgcolumnar_parallel_export_worker(Datum main_arg);

/*
 * The caller's settings a worker needs: the ones the object-store module
 * reads by name (#1780), and the Parquet writer's byte cap (#1811). A background
 * worker gets postgresql.conf, ALTER SYSTEM, and the ALTER ROLE and ALTER
 * DATABASE settings applied when it connects, but never the caller's SET, so
 * without these a worker ignored the caller's SET: it uploaded to an endpoint the session
 * had refused, and ignored its part size and addressing. The dispatcher copies
 * the caller's values into the segment, in this order, each ending in a NUL,
 * and every worker applies them before it writes.
 */
static const char *const pexport_session_gucs[] = {
	"pgcolumnar.objstore_allowed_endpoints",
	"pgcolumnar.objstore_s3_addressing",
	"pgcolumnar.objstore_part_size",
	"pgcolumnar.export_group_bytes",	/* the Parquet writer's byte cap (#1811) */
};
#define PEXPORT_NGUCS lengthof(pexport_session_gucs)

/* ------------------------------------------------------------------------- */

static int
pexport_oid_cmp(const void *a, const void *b)
{
	Oid			oa = *(const Oid *) a;
	Oid			ob = *(const Oid *) b;

	if (oa < ob)
		return -1;
	if (oa > ob)
		return 1;
	return 0;
}

/*
 * pexport_leaf_partitions
 *		The oid-sorted leaf partitions of `parent`, palloc'd into *out; returns
 *		the count. The dispatcher computes this once and ships the array, so the
 *		exact set is fixed for the whole export even if the catalog changes.
 */
static int
pexport_leaf_partitions(Oid parent, Oid **out)
{
	List	   *inh = find_all_inheritors(parent, AccessShareLock, NULL);
	ListCell   *lc;
	Oid		   *arr = palloc(sizeof(Oid) * Max(list_length(inh), 1));
	int			n = 0;

	foreach(lc, inh)
	{
		Oid			oid = lfirst_oid(lc);

		if (oid == parent)
			continue;
		if (get_rel_relkind(oid) == RELKIND_PARTITIONED_TABLE)
			continue;			/* intermediate partitioned table, not a leaf */
		arr[n++] = oid;
	}
	list_free(inh);
	if (n > 1)
		qsort(arr, n, sizeof(Oid), pexport_oid_cmp);
	*out = arr;
	return n;
}

/*
 * pexport_auto_workers
 *		Worker count when the caller passes none: half the admin's
 *		max_parallel_workers budget, at least one, capped at PEXPORT_MAX_WORKERS.
 */
static int
pexport_auto_workers(void)
{
	const char *s = GetConfigOption("max_parallel_workers", true, false);
	int			budget = (s != NULL) ? atoi(s) : 8;
	int			n = budget / 2;

	if (n < 1)
		n = 1;
	if (n > PEXPORT_MAX_WORKERS)
		n = PEXPORT_MAX_WORKERS;
	return n;
}

/*
 * pexport_prepare_dir
 *		Create the output directory if absent; require it empty if it exists.
 *		read_parquet and the FDW union every *.parquet in the directory, so a
 *		stale file from an earlier, larger export would be silently folded into a
 *		read-back. Only absent-then-created, or already-empty, is allowed.
 */
static void
pexport_prepare_dir(const char *dir)
{
	struct stat st;
	DIR		   *d;
	struct dirent *de;

	/*
	 * A remote prefix (#623) has no directory to create, so this branch runs
	 * the checks that must fail once, in the dispatcher, before any worker
	 * starts, rather than once per worker:
	 *   - the object-store module is installed;
	 *   - the scheme is s3://. The module also writes gs:// and http(s)://,
	 *     but the stale-part reconcile below lists the prefix, and only an
	 *     s3:// prefix can be listed. Such an export used to upload every part
	 *     and then fail at the listing (#1832);
	 *   - this session's pgcolumnar.objstore_allowed_endpoints lists the
	 *     endpoint (#1780). The module checks the list without a request.
	 * It does not require the prefix to be empty. A stale part from a larger
	 * earlier export into the same prefix is removed after the workers finish
	 * (pexport_remove_stale_remote_parts), before the _SUCCESS marker.
	 */
	if (PgColumnarPathIsRemote(dir))
	{
		const PgColumnarObjStoreApi *api = PgColumnarObjStoreGet();

		if (api == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("columnar: writing to \"%s\" requires the object-store module",
							dir),
					 errdetail("Object storage support is a separate library, "
							   "pgcolumnar_objstore, which is not installed.")));
		if (pg_strncasecmp(dir, "s3://", 5) != 0 || !api->handles_url(dir))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("columnar: parallel_export_parquet cannot write to \"%s\"",
							dir),
					 errhint("The export lists its prefix to delete stale parts "
							 "that an earlier, larger export left, and only an "
							 "s3:// prefix can be listed. Use an s3:// prefix or "
							 "a local directory.")));

		/*
		 * The workers apply this session's allow-list too (see
		 * pexport_session_gucs), but each would refuse on its own, and the
		 * error would arrive as "worker N failed".
		 */
		api->check_endpoint(dir, NULL);
		return;
	}

	if (stat(dir, &st) != 0)
	{
		if (errno != ENOENT)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not stat \"%s\": %m", dir)));
		if (MakePGDirectory(dir) != 0)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not create directory \"%s\": %m", dir)));
		return;
	}
	if (!S_ISDIR(st.st_mode))
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("\"%s\" exists and is not a directory", dir)));

	d = AllocateDir(dir);
	if (d == NULL)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not open directory \"%s\": %m", dir)));
	while ((de = ReadDir(d, dir)) != NULL)
	{
		if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0)
			continue;
		FreeDir(d);
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("output directory \"%s\" is not empty", dir),
				 errhint("pgcolumnar.parallel_export_parquet writes into a new or empty directory.")));
	}
	FreeDir(d);
}

/*
 * pexport_remove_outputs
 *		Best-effort removal of everything this export wrote. A failed or
 *		cancelled run must not leave part files behind: read_parquet unions
 *		whatever is present (so a partial set reads as a complete export), and the
 *		require-empty-directory guard would block a retry. The output directory was
 *		created or required empty at entry, so every *.parquet in it is ours.
 *
 *		Since #394 the workers write through the sink, so an in-flight part is
 *		part-NNNN.parquet.tmp.<pid>. A worker that ERRORs unlinks its own temp
 *		through the sink's abort. A worker the dispatcher TERMINATES dies FATAL,
 *		which does not unwind through PG_CATCH; since #2075 the sink's exit
 *		callback unlinks that worker's temp instead. This sweep removes any
 *		temp a worker's own cleanup missed; every such temp is ours by
 *		construction. It does not cover a worker killed by SIGKILL or a crash:
 *		the postmaster then ends every backend, this leader too, so the sweep
 *		never runs and those temp files stay on disk.
 */
static void
pexport_remove_outputs(const char *dir, int nkeys)
{
	DIR		   *d;
	struct dirent *de;
	char		fp[MAXPGPATH];

	if (dir == NULL || dir[0] == '\0')
		return;

	/*
	 * Remote (#623): the dispatcher knows its own key set exactly, so no
	 * listing is needed. The keys are dir/part-0000.parquet through
	 * dir/part-(nkeys-1).parquet; delete each through the module, best-effort
	 * like the local unlink. delete_object removes a completed key, not an
	 * upload in progress: a worker that ended FATAL leaves its upload open,
	 * and pexport_abort_own_uploads aborts those (#1743).
	 */
	if (PgColumnarPathIsRemote(dir))
	{
		const PgColumnarObjStoreApi *api = PgColumnarObjStoreGet();
		int			i;

		if (api == NULL)
			return;
		for (i = 0; i < nkeys; i++)
		{
			snprintf(fp, sizeof(fp), "%s/part-%04d.parquet", dir, i);
			api->delete_object(fp, NULL);
		}
		/* also drop any _SUCCESS marker (#394): a failed or cancelled run must
		 * not leave a stale completion marker from an earlier run at the prefix */
		snprintf(fp, sizeof(fp), "%s/_SUCCESS", dir);
		api->delete_object(fp, NULL);
		return;
	}

	d = AllocateDir(dir);
	if (d == NULL)
		return;
	while ((de = ReadDir(d, dir)) != NULL)
	{
		size_t		len = strlen(de->d_name);
		bool		ours = false;

		if (len >= 8 && strcmp(de->d_name + len - 8, ".parquet") == 0)
			ours = true;
		else if (strstr(de->d_name, ".parquet.tmp.") != NULL)
			ours = true;
		if (!ours)
			continue;
		snprintf(fp, sizeof(fp), "%s/%s", dir, de->d_name);
		(void) unlink(fp);
	}
	FreeDir(d);
	/* the completion marker (#394) is not a *.parquet name; drop it explicitly */
	snprintf(fp, sizeof(fp), "%s/_SUCCESS", dir);
	(void) unlink(fp);
}

/* match exactly "part-<digits>.parquet"; on success set *idx to the index */
static bool
pexport_part_index(const char *base, int *idx)
{
	const char *p = base;
	const char *digits;

	if (strncmp(p, "part-", 5) != 0)
		return false;
	p += 5;
	digits = p;
	while (*p >= '0' && *p <= '9')
		p++;
	if (p == digits || strcmp(p, ".parquet") != 0)
		return false;
	*idx = atoi(digits);
	return true;
}

/*
 * Reconcile a remote prefix before stamping the completion marker (#394, #632
 * review). The remote path allows an overwrite re-run into a used prefix
 * (#619's require-empty is deferred), so a smaller run leaves the stale
 * higher-numbered parts of a larger prior run behind: run A writes
 * part-0000..0007, run B with fewer workers overwrites part-0000..0003 and
 * leaves 0004..0007. Writing _SUCCESS on top would certify a mixed set as one
 * complete run. Now that listing exists (#619), the dispatcher deletes any
 * part-NNNN.parquet at the prefix whose index is >= this run's key count -- the
 * stale tail -- so the marker means what it says: the prefix holds exactly this
 * run's parts. The local path needs none of this: prepare_dir require-empty
 * already refuses a non-empty directory before any worker spawns.
 */
static void
pexport_remove_stale_remote_parts(const char *dir, int nkeys)
{
	const PgColumnarObjStoreApi *api = PgColumnarObjStoreGet();
	char	   *prefix;
	size_t		plen;
	char	  **keys;
	int			n = 0;
	int			i;

	if (api == NULL || api->list_objects == NULL)
		return;
	/*
	 * List "<dir>/", not "<dir>": a listing matches leading characters, so
	 * "out" would also return "outer/..." and "out2/...", and their parts would
	 * be deleted (#1782). The listing has no delimiter, so it also returns
	 * keys below the prefix, such as "out/sub/part-0009.parquet", which belong
	 * to another export. So the name is taken as the whole key after the
	 * prefix, not as the text after the key's last '/': pexport_part_index
	 * accepts only "part-NNNN.parquet", so a name with a further '/' is never
	 * one of this export's parts.
	 */
	prefix = psprintf("%s/", dir);	/* never truncated, so always ends in '/' */
	plen = strlen(prefix);
	keys = api->list_objects(prefix, NULL, &n);
	for (i = 0; i < n; i++)
	{
		const char *base;
		int			idx;

		if (strncmp(keys[i], prefix, plen) != 0)
			continue;
		base = keys[i] + plen;
		if (pexport_part_index(base, &idx) && idx >= nkeys)
			api->delete_object(keys[i], NULL);
	}
}

/*
 * Write the _SUCCESS completion marker (#394). parallel_export_parquet writes a
 * directory or prefix of part-NNNN.parquet objects, and a bucket (or a directory)
 * carries no record of which run produced which objects, nor whether the run
 * finished. This is the Hadoop/Spark convention a consumer already recognizes: an
 * empty _SUCCESS object at the destination, written ONLY after every worker
 * completed. Its presence means "a complete run's output is here"; its absence
 * (a failed or cancelled run, whose parts the cleanup removes) means it is not.
 * The read path already skips '_'-prefixed names, so the marker is never folded
 * into a read. Written through the same sink seam as the data, so it is
 * temp-and-rename locally and a single object remotely.
 */
static void
pexport_write_success_marker(const char *dir)
{
	char		fp[MAXPGPATH];
	PqSink	   *snk;

	snprintf(fp, sizeof(fp), "%s/_SUCCESS", dir);
	snk = PgColumnarSinkOpen(fp);
	PG_TRY();
	{
		PgColumnarSinkFinish(snk);	/* empty marker */
	}
	PG_CATCH();
	{
		PgColumnarSinkAbortAndRethrow(snk);	/* never returns (#1741) */
	}
	PG_END_TRY();
}

/*
 * How long the dispatcher's upload cleanup may take (#1743): first for the
 * terminated workers to stop, then for the listing and the aborts together.
 * Interrupts are held across both, so both are bounded.
 */
#define PEXPORT_STOP_WAIT_MS		5000
#define PEXPORT_UPLOAD_CLEANUP_MS	10000

/*
 * Wait, bounded by PEXPORT_STOP_WAIT_MS, for the terminated workers to stop.
 * It raises nothing and does not check for interrupts, so it is safe in a
 * cleanup callback and with interrupts held.
 */
static void
pexport_wait_workers_stopped(BackgroundWorkerHandle **handles, int nhandles)
{
	TimestampTz start = GetCurrentTimestamp();

	for (;;)
	{
		int			running = 0;
		int			i;

		for (i = 0; i < nhandles; i++)
		{
			pid_t		pid;

			if (handles != NULL && handles[i] != NULL &&
				GetBackgroundWorkerPid(handles[i], &pid) != BGWH_STOPPED)
				running++;
		}
		if (running == 0 ||
			TimestampDifferenceExceeds(start, GetCurrentTimestamp(),
									   PEXPORT_STOP_WAIT_MS))
			break;
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 100L, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
	}
}

/*
 * pexport_abort_own_uploads
 *		Abort every multipart upload this export left open on a remote prefix
 *		(#1743). A worker learns its upload id only from the answer to
 *		CreateMultipartUpload, and the store creates the upload when the request
 *		arrives. A worker that ends while it waits for that answer (a cancel
 *		terminates it, or it is terminated directly) leaves an upload nobody
 *		holds the id of, and a worker that ends FATAL never runs its own abort.
 *		So the dispatcher lists the uploads under the prefix and aborts each one
 *		whose key is one of this export's part names, dir/part-0000.parquet to
 *		dir/part-(nkeys-1).parquet, exactly. Any other key under the prefix is
 *		someone else's upload and is left alone.
 *
 *		The workers must have stopped first, so none starts an upload after the
 *		listing. A caller that has already waited for them passes no handles.
 *		Interrupts are held from the wait to the last abort, and every
 *		wait is bounded: the worker wait by PEXPORT_STOP_WAIT_MS on a timed
 *		latch, the store's answers by the module's timeout_ms, which ends each
 *		wait at PEXPORT_UPLOAD_CLEANUP_MS after the listing starts.
 *
 *		Best effort, and never raises: anything the listing or an abort raises
 *		ends the cleanup and is discarded. The caller must have an empty error
 *		stack, so discarding it discards nothing else. What was discarded is
 *		LOGged first (#1869): the uploads it leaves open are billed until
 *		someone aborts them, and the log is the only place that says why.
 */
static void
pexport_abort_own_uploads(const char *dir, int nkeys,
						  BackgroundWorkerHandle **handles, int nhandles)
{
	const PgColumnarObjStoreApi *api;
	TimestampTz start;
	MemoryContext cxt = CurrentMemoryContext;
	uint32		held;
	uint32		cancelHeld;

	if (dir == NULL || !PgColumnarPathIsRemote(dir) || nkeys <= 0)
		return;
	api = PgColumnarObjStoreGet();
	if (api == NULL || api->list_uploads == NULL || api->abort_upload == NULL)
		return;

	HOLD_INTERRUPTS();
	held = InterruptHoldoffCount;
	cancelHeld = QueryCancelHoldoffCount;

	/* wait, bounded, for the terminated workers to stop */
	pexport_wait_workers_stopped(handles, nhandles);

	start = GetCurrentTimestamp();
	PG_TRY();
	{
		char	   *prefix;
		size_t		plen;
		char	  **keys;
		char	  **ids = NULL;
		int			n = 0;
		int			i;

		/*
		 * psprintf, as in the reconcile (#1799), so the prefix always ends in
		 * '/' and never matches a sibling prefix (#1849). The dispatcher's
		 * length probe already refuses a dir this long, so this is defence in
		 * depth, not a reachable truncation.
		 */
		prefix = psprintf("%s/", dir);
		plen = strlen(prefix);
		keys = api->list_uploads(prefix, NULL, PEXPORT_UPLOAD_CLEANUP_MS,
								 &ids, &n);
		for (i = 0; i < n; i++)
		{
			const char *base = keys[i] + plen;
			int			idx;
			long		left;
			char	   *own;
			bool		mine;

			/* this export's own part name, character for character */
			if (strncmp(keys[i], prefix, plen) != 0 ||
				!pexport_part_index(base, &idx) || idx < 0 || idx >= nkeys)
				continue;
			own = psprintf("%s/part-%04d.parquet", dir, idx);
			mine = strcmp(keys[i], own) == 0;
			pfree(own);
			if (!mine)
				continue;

			left = PEXPORT_UPLOAD_CLEANUP_MS -
				TimestampDifferenceMilliseconds(start, GetCurrentTimestamp());
			if (left <= 0)
				break;
			(void) api->abort_upload(keys[i], ids[i], NULL, (int) left);
		}
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		/*
		 * errfinish zeroed the holdoff counts before the longjmp; put back what
		 * this function held, so the RESUME below balances the HOLD above.
		 */
		InterruptHoldoffCount = held;
		QueryCancelHoldoffCount = cancelHeld;
		MemoryContextSwitchTo(cxt);
		edata = CopyErrorData();
		FlushErrorState();		/* the caller's stack was empty: only ours */
		ereport(LOG,
				(errmsg("columnar: parallel_export_parquet could not clean up "
						"the open uploads under \"%s\": %s",
						dir, edata->message)));
		FreeErrorData(edata);
	}
	PG_END_TRY();

	RESUME_INTERRUPTS();
}

/*
 * error-cleanup: stop every worker so a dispatcher FATAL cannot leave them
 * reading after the exported snapshot is gone, and remove any partial output.
 *
 * Wait, bounded, for the workers to exit before removing the parts (#1864). A
 * terminated worker that has sent its commit request (the PUT of a small part,
 * or CompleteMultipartUpload) waits for the answer before it exits (#1813), and
 * the store can apply that request after a DELETE of the same key sent
 * meanwhile. The part would then appear after the DELETE and stay. Once the
 * worker has exited, its commit has been answered, so the DELETE comes after.
 * A worker still running when the wait ends can still leave its part.
 *
 * A local directory needs the same wait. A terminated worker stops only at its
 * next CHECK_FOR_INTERRUPTS, and PgColumnarSinkFinish has none between its fsync
 * and its rename to the final name. Without the wait, that rename could land
 * between the directory listing below and the unlink of the temporary name, and
 * the final part would stay.
 */
static void
pexport_cleanup(int code, Datum arg)
{
	PexportSpawn *s = (PexportSpawn *) DatumGetPointer(arg);
	int			i;

	for (i = 0; i < s->n; i++)
		if (s->handles[i] != NULL)
			TerminateBackgroundWorker(s->handles[i]);
	pexport_wait_workers_stopped(s->handles, s->n);
	pexport_remove_outputs(s->dirpath, s->nkeys);
}

/*
 * The ERROR path's form of pexport_cleanup, for PgColumnarCleanupAndRethrow,
 * which has copied the handled error out and emptied the error stack. On a
 * remote prefix, the uploads the workers left open are then aborted (#1743):
 * a second cancel that lands in a part DELETE cuts short only that DELETE.
 */
static void
pexport_cleanup_in_catch(void *arg)
{
	PexportSpawn *s = (PexportSpawn *) arg;

	pexport_cleanup(0, PointerGetDatum(s));
	/*
	 * pexport_cleanup has already waited for the workers. No handles, so the
	 * abort does not wait a second PEXPORT_STOP_WAIT_MS for a worker that the
	 * first wait could not see stop.
	 */
	pexport_abort_own_uploads(s->dirpath, s->nkeys, NULL, 0);
}

/*
 * For PgColumnarCleanupAndRethrow once every worker has stopped (#1781): remove
 * the run's parts and any marker, as the failed-worker branch does.
 */
static void
pexport_remove_outputs_in_catch(void *arg)
{
	PexportSpawn *s = (PexportSpawn *) arg;

	pexport_remove_outputs(s->dirpath, s->nkeys);
}

/*
 * The caller waits in the lock manager (#2245).
 *
 * The dispatcher holds ACCESS SHARE on the target for the whole export, and a
 * worker opens it, or each leaf, with ACCESS SHARE in a transaction of its
 * own. The lock manager queues a request behind a waiting request it conflicts
 * with. So when another session asks for ACCESS EXCLUSIVE (LOCK TABLE,
 * TRUNCATE, ALTER TABLE, VACUUM FULL, DROP) after the dispatcher's lock and
 * before a worker's, that request waits for the caller, and the worker queues
 * behind it. The caller used to wait for its workers on a latch, which the
 * deadlock detector does not follow, so it saw two waits ending at the caller
 * and no cycle, and the export waited until statement_timeout.
 *
 * So each worker takes an exclusive lock of class
 * PGCOLUMNAR_LOCKCLASS_PEXPORT_RUN on (export, its index) as soon as it has
 * connected, before it asks for any lock on a relation, and says so in shared
 * memory. The calling backend waits for each of those in SHARE mode in turn,
 * until the worker exits. The wait-for graph then has an edge from the caller
 * to the worker it is waiting for. A worker queued behind a request that waits
 * for the caller closes a cycle with one soft edge, and the deadlock detector
 * moves the worker ahead of the request, since its ACCESS SHARE does not
 * conflict with the locks granted; the export then goes on. The dispatcher
 * already holds ACCESS SHARE on the target and on every leaf
 * (find_all_inheritors keeps the leaf locks) before any worker starts, so a
 * session that holds a lock a worker's ACCESS SHARE conflicts with makes the
 * dispatcher wait first, in the lock manager, as before.
 *
 * The run lock is a session lock, so it goes with the process if the process
 * dies. The caller's waits on it are waits for the export, not lock
 * contention, so lock_timeout does not apply to them and log_lock_waits does
 * not report them. A wait for a worker that has not taken its lock yet is a
 * latch wait, but a worker takes it before it asks for anything a lock cycle
 * could hold up.
 *
 * parallel_copy does the same with its own class (#2229); the two share no
 * code, and a different class keeps their lock tags apart.
 */
static void
pexport_run_locktag(LOCKTAG *tag, const PexportHeader *hdr, int idx)
{
	SET_LOCKTAG_ADVISORY(*tag, hdr->dbid, hdr->run_lock_key, (uint32) idx,
						 PGCOLUMNAR_LOCKCLASS_PEXPORT_RUN);
}

/*
 * pexport_wait_for_workers
 *		The calling backend: for each worker in turn, wait until it has taken its
 *		run lock, or has stopped without it, then wait in the lock manager until
 *		it releases it. See above.
 */
static void
pexport_wait_for_workers(PexportHeader *hdr, PexportWorkerSlot *slots,
						 BackgroundWorkerHandle **handles, int nworkers)
{
	int			nest = NewGUCNestLevel();
	int			i;

	(void) set_config_option("lock_timeout", "0", PGC_SUSET, PGC_S_SESSION,
							 GUC_ACTION_SAVE, true, 0, false);
	(void) set_config_option("log_lock_waits", "off", PGC_SUSET, PGC_S_SESSION,
							 GUC_ACTION_SAVE, true, 0, false);
	for (i = 0; i < nworkers; i++)
	{
		LOCKTAG		tag;
		bool		running = true;

		while (pg_atomic_read_u32(&slots[i].running) == 0)
		{
			pid_t		pid;

			if (pg_atomic_read_u32(&slots[i].state) != PEXPORT_PENDING ||
				handles[i] == NULL ||
				GetBackgroundWorkerPid(handles[i], &pid) == BGWH_STOPPED)
			{
				running = false;
				break;
			}
			(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
							 10L, PG_WAIT_EXTENSION);
			ResetLatch(MyLatch);
			CHECK_FOR_INTERRUPTS();
		}
		if (!running)
			continue;
		pexport_run_locktag(&tag, hdr, i);
		(void) LockAcquire(&tag, ShareLock, false, false);
		LockRelease(&tag, ShareLock, false);
	}
	AtEOXact_GUC(true, nest);
}

/*
 * pgcolumnar_parallel_export_worker
 *		Background-worker entry: attach the DSM, connect, import the dispatcher's
 *		snapshot, and write this worker's slice to its Parquet file(s). Read-only,
 *		so there is nothing to commit and no 2PC.
 */
PGDLLEXPORT void
pgcolumnar_parallel_export_worker(Datum main_arg)
{
	dsm_segment *seg;
	shm_toc    *toc;
	PexportHeader *hdr;
	PexportWorkerSlot *slots;
	Oid		   *leaves;
	PexportWorkerSlot *me;
	int			widx;

	memcpy(&widx, MyBgworkerEntry->bgw_extra, sizeof(int));

	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	seg = dsm_attach(DatumGetUInt32(main_arg));
	if (seg == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("pgcolumnar parallel_export worker could not attach to the shared segment")));
	toc = shm_toc_attach(PEXPORT_MAGIC, dsm_segment_address(seg));
	if (toc == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("pgcolumnar parallel_export worker found a bad shared segment")));
	hdr = (PexportHeader *) shm_toc_lookup(toc, PEXPORT_KEY_HEADER, false);
	slots = (PexportWorkerSlot *) shm_toc_lookup(toc, PEXPORT_KEY_SLOTS, false);
	leaves = (Oid *) shm_toc_lookup(toc, PEXPORT_KEY_LEAVES, false);
	me = &slots[widx];

	columnar_worker_connect_as(hdr->dbid, hdr->authid, hdr->roleid,
							   hdr->roleIsSuperuser);

	/*
	 * Everything from here on reports its error to the caller, which re-raises
	 * it with its SQLSTATE, detail and hint (#2245). A deadlock in which this
	 * worker is the victim then reaches the caller as 40P01, not as "exited
	 * without reporting a result".
	 */
	PG_TRY();
	{
		int64		rows = 0;
		Snapshot	snap;

		/*
		 * The run lock, before any lock on a relation (#2245); see "The caller
		 * waits in the lock manager". Held until this worker has reported.
		 */
		{
			LOCKTAG		tag;

			pexport_run_locktag(&tag, hdr, widx);
			(void) LockAcquire(&tag, ExclusiveLock, true, false);
			pg_atomic_write_u32(&me->running, 1);
		}

		/* the caller's object-store settings (#1780); the caller could SET each */
		{
			const char *v = (const char *) shm_toc_lookup(toc, PEXPORT_KEY_GUCS, false);
			int			g;

			for (g = 0; g < (int) PEXPORT_NGUCS; g++)
			{
				SetConfigOption(pexport_session_gucs[g], v, PGC_SUSET, PGC_S_SESSION);
				v += strlen(v) + 1;
			}
		}

		/*
		 * Adopt the dispatcher's exact snapshot. ImportSnapshot requires a
		 * repeatable-read (or serializable) transaction with no snapshot taken
		 * yet, exactly as SET TRANSACTION SNAPSHOT does.
		 */
		StartTransactionCommand();
		/* the caller's security context, now that a transaction is open (#1612) */
		columnar_worker_take_context(hdr->roleid, hdr->secContext);
		XactIsoLevel = XACT_REPEATABLE_READ;
		ImportSnapshot(hdr->snapname);
		snap = GetTransactionSnapshot();
		PushActiveSnapshot(snap);

		if (hdr->single_table)
		{
			Relation	rel = table_open(hdr->relid, AccessShareLock);
			List	   *groups = PgColumnarReadRowGroupList(hdr->storageId,
														  PgColumnarCatalogSnapshot(snap));
			/*
			 * Partition the imported snapshot's committed row-group list here
			 * rather than using indices sliced in the dispatcher (#2613). The
			 * dispatcher's PgColumnarReadRowGroupList sees its own transaction's
			 * uncommitted row-group retirements and insertions (e.g. recluster,
			 * compact_rewrite, expire under ShareUpdateExclusiveLock), whereas
			 * ImportSnapshot sees only the committed row groups. Every worker
			 * imports the identical snapshot and PgColumnarReadRowGroupList
			 * returns the same group-number-sorted list, so partitioning by
			 * widx covers [0, ntotal) completely and disjointly.
			 */
			int			ntotal = list_length(groups);
			int			per = ntotal / hdr->nworkers;
			int			rem = ntotal % hdr->nworkers;
			int			startIdx = widx * per + Min(widx, rem);
			int			ntake = per + (widx < rem ? 1 : 0);
			int			endIdx = startIdx + ntake;
			/* always non-NULL, so an empty slice restricts to nothing (not all) */
			uint64	   *gnos = palloc(sizeof(uint64) * Max(ntake, 1));
			int			k = 0;
			int			idx = 0;
			ListCell   *lc;

			foreach(lc, groups)
			{
				if (idx >= startIdx && idx < endIdx)
				{
					NativeRowGroupMetadata *rg = (NativeRowGroupMetadata *) lfirst(lc);

					gnos[k++] = rg->groupNumber;
				}
				idx++;
			}
			rows = PgColumnarWriteParquetFile(rel, snap, me->filepath, gnos, k,
											  &hdr->opts);
			table_close(rel, AccessShareLock);
		}
		else
		{
			int			i;

			for (i = me->startIdx; i < me->endIdx && i < hdr->npart; i++)
			{
				/* a fresh context per partition, so buffers do not accumulate */
				MemoryContext pctx = AllocSetContextCreate(CurrentMemoryContext,
														   "pgcolumnar parallel_export partition",
														   ALLOCSET_DEFAULT_SIZES);
				MemoryContext old = MemoryContextSwitchTo(pctx);
				Relation	part = table_open(leaves[i], AccessShareLock);
				char		fp[MAXPGPATH];

				snprintf(fp, sizeof(fp), "%s/part-%04d.parquet", hdr->dirpath, i);
				rows += PgColumnarWriteParquetFile(part, snap, fp, NULL, 0, &hdr->opts);
				table_close(part, AccessShareLock);
				MemoryContextSwitchTo(old);
				MemoryContextDelete(pctx);
			}
		}

		me->rows = rows;
		PopActiveSnapshot();
		CommitTransactionCommand();
		pg_atomic_write_u32(&me->state, PEXPORT_DONE);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(TopMemoryContext);
		edata = CopyErrorData();
		me->sqlerrcode = edata->sqlerrcode;
		strlcpy(me->errmsg,
				edata->message ? edata->message : "parallel_export worker failed",
				sizeof(me->errmsg));
		strlcpy(me->errdetail, edata->detail ? edata->detail : "", sizeof(me->errdetail));
		strlcpy(me->errhint, edata->hint ? edata->hint : "", sizeof(me->errhint));
		FlushErrorState();
		FreeErrorData(edata);
		AbortOutOfAnyTransaction();
		pg_atomic_write_u32(&me->state, PEXPORT_FAILED);
	}
	PG_END_TRY();

	if (pg_atomic_read_u32(&me->running) != 0)
	{
		LOCKTAG		tag;

		pexport_run_locktag(&tag, hdr, widx);
		LockRelease(&tag, ExclusiveLock, true);
	}
	dsm_detach(seg);
	proc_exit(0);
}

/*
 * pgcolumnar_parallel_export_parquet
 *		SQL: pgcolumnar.parallel_export_parquet(target regclass, path text,
 *											    workers int DEFAULT NULL,
 *											    compression text DEFAULT 'snappy',
 *											    compression_level int DEFAULT NULL,
 *											    dictionary bool DEFAULT true) -> bigint.
 *		The options are export_parquet's (#2116); each worker writes its parts
 *		with them.
 */
PG_FUNCTION_INFO_V1(pgcolumnar_parallel_export_parquet);
Datum
pgcolumnar_parallel_export_parquet(PG_FUNCTION_ARGS)
{
	Oid			relid;
	char	   *dir;
	int			workers;
	Relation	rel;
	bool		single_table = false;
	int			ntasks = 0;		/* row-group count, or leaf-partition count */
	int			npart = 0;
	Oid		   *leafoids = NULL;
	uint64		storageId = 0;
	Snapshot	snap;
	bool		pushed = false;
	char	   *snapname;
	shm_toc_estimator est;
	Size		segsize;
	dsm_segment *seg;
	shm_toc    *toc;
	PexportHeader *hdr;
	PexportWorkerSlot *slots;
	Oid		   *leafchunk;
	char	   *gucvals[PEXPORT_NGUCS];
	Size		gucsize;
	char	   *gucchunk;
	uint32		dsmh;
	BackgroundWorker bw;
	BackgroundWorkerHandle **handles;
	PexportSpawn spawn;
	int			i;
	int			per,
				rem,
				cur;
	int64		total = 0;
	int			failed = -1;
	char		pathProbe[MAXPGPATH];
	PgColumnarParquetWriteOptions opts;

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("target and path must not be null")));
	relid = PG_GETARG_OID(0);
	dir = text_to_cstring(PG_GETARG_TEXT_PP(1));
	PgColumnarRefuseS3AliasWrite("parallel_export_parquet", dir);

	/* the codec and the level, refused before any worker starts (#2116) */
	PgColumnarParquetOptionsFromArgs(fcinfo, 3, &opts);

	/*
	 * Every key below is built as "<dir>/...", and every listing of the prefix
	 * as "<dir>/". A remote prefix written in the documented
	 * "s3://bucket/prefix/" form would otherwise give keys such as
	 * "prefix//part-0000.parquet", which S3 stores as a different key and the
	 * documented glob never matches (#1782). So strip every trailing slash,
	 * down to the first '/' after "scheme://" and never past it.
	 *
	 * What is left must name a prefix under the bucket. "s3://bucket/" and
	 * "s3://bucket" name none: the parts would go to the bucket root and the
	 * reconcile would list the whole bucket. Refuse them here, before any
	 * worker starts. A local path is left as given, since the filesystem
	 * already collapses "//".
	 *
	 * Both rules treat the first segment after "scheme://" as the bucket,
	 * which holds for s3:// and gs:// style URLs. For a path-style
	 * http(s)://host/bucket/ URL the first segment is the host, so the strip
	 * may remove the slash after the bucket, and "http://host/bucket/" is not
	 * refused as naming no prefix.
	 */
	if (PgColumnarPathIsRemote(dir))
	{
		const char *sep;
		const char *slash;
		size_t		len;

		/*
		 * The scheme is matched in any case, but a listing returns every key
		 * spelled "s3://". Spell the scheme that way here, so the reconcile and
		 * the upload cleanup, which compare listed keys with "<dir>/", match
		 * them for "S3://bucket/prefix" too (#1782).
		 */
		if (pg_strncasecmp(dir, "s3://", 5) == 0)
			memcpy(dir, "s3", 2);
		sep = strstr(dir, "://");
		slash = sep ? strchr(sep + 3, '/') : NULL;
		len = strlen(dir);

		if (slash != NULL)
			while (len > (size_t) (slash - dir) + 1 && dir[len - 1] == '/')
				dir[--len] = '\0';
		if (slash == NULL || slash[1] == '\0')
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("columnar: \"%s\" names no prefix under the bucket",
							dir),
					 errhint("parallel_export_parquet writes its parts under a "
							 "prefix, as in s3://bucket/prefix/.")));
	}

	workers = PG_ARGISNULL(2) ? pexport_auto_workers() : PG_GETARG_INT32(2);
	if (workers < 1)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("workers must be at least 1")));
	if (workers > PEXPORT_MAX_WORKERS)
		workers = PEXPORT_MAX_WORKERS;

	/*
	 * The workers write a server-side path and read the table. Require the
	 * write-server-files role (the write-side analog of parallel_copy's
	 * read-server-files check) plus SELECT on the target -- the workers do not
	 * run the executor permission check, so enforce it here before spawning.
	 */
	if (!has_privs_of_role(GetUserId(), ROLE_PG_WRITE_SERVER_FILES))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be superuser or a member of the pg_write_server_files role to export to server files")));

	/*
	 * The lock before the checks (#2476). Taking it accepts what committed while
	 * it waited, so a REVOKE or a policy that commits during the wait is seen.
	 * table_open below takes it again.
	 */
	LockRelationOid(relid, AccessShareLock);

	{
		AclResult	ac = pg_class_aclcheck(relid, GetUserId(), ACL_SELECT);

		if (ac != ACLCHECK_OK)
			aclcheck_error(ac, OBJECT_TABLE, get_rel_name(relid));
	}

	/* RLS after the ACL check, matching core's ordering (#563). */
	PgColumnarRequireNoRowSecurity(relid);

	rel = table_open(relid, AccessShareLock);

	/* an MVCC snapshot to export; a SQL function normally has one active */
	if (!ActiveSnapshotSet())
	{
		PushActiveSnapshot(GetTransactionSnapshot());
		pushed = true;
	}
	snap = GetActiveSnapshot();

	if (rel->rd_rel->relkind == RELKIND_PARTITIONED_TABLE)
	{
		npart = pexport_leaf_partitions(relid, &leafoids);

		/*
		 * SELECT and row-level security on the parent again, now that every
		 * leaf is locked (#2476). pexport_leaf_partitions took each leaf's
		 * ACCESS SHARE, held to the end of the transaction, and could wait for
		 * it; the checks above ran under the parent's lock alone, so a REVOKE
		 * on the parent that committed during that wait was not seen. Core's
		 * SELECT on a partitioned table judges it after the leaf locks too.
		 */
		{
			AclResult	ac = pg_class_aclcheck(relid, GetUserId(), ACL_SELECT);

			if (ac != ACLCHECK_OK)
				aclcheck_error(ac, OBJECT_TABLE, get_rel_name(relid));
		}
		PgColumnarRequireNoRowSecurity(relid);

		if (npart == 0)
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("partitioned table \"%s\" has no partitions to export",
							RelationGetRelationName(rel))));
		/* validate every leaf we will actually write, not just the parent */
		for (i = 0; i < npart; i++)
		{
			Relation	part = table_open(leafoids[i], AccessShareLock);

			if (!PgColumnarIsColumnarRelation(leafoids[i]))
			{
				char		nm[NAMEDATALEN];

				strlcpy(nm, RelationGetRelationName(part), NAMEDATALEN);
				table_close(part, AccessShareLock);
				ereport(ERROR,
						(errcode(ERRCODE_WRONG_OBJECT_TYPE),
						 errmsg("partition \"%s\" is not a columnar table", nm)));
			}
			PgColumnarParquetCheckExportable(part);
			table_close(part, AccessShareLock);
			/*
			 * A worker opens each leaf with ACCESS SHARE (#2183). Not in a
			 * subtransaction: ExportSnapshot below refuses that with 25001
			 * before any worker starts, and that error says what to change.
			 */
			if (!IsSubTransaction())
				PgColumnarRefuseOwnLockConflict("pgcolumnar.parallel_export_parquet",
												leafoids[i], AccessShareLock);
		}
		single_table = false;
		ntasks = npart;
		if (workers > npart)
			workers = npart;
	}
	else if (PgColumnarIsColumnarRelation(relid))
	{
		List	   *groups;

		PgColumnarParquetCheckExportable(rel);
		/* a worker opens the table with ACCESS SHARE (#2183); see the leaf case */
		if (!IsSubTransaction())
			PgColumnarRefuseOwnLockConflict("pgcolumnar.parallel_export_parquet",
											relid, AccessShareLock);
		storageId = PgColumnarStorageId(rel);
		groups = PgColumnarReadRowGroupList(storageId, PgColumnarCatalogSnapshot(snap));
		ntasks = list_length(groups);
		single_table = true;
		if (workers > Max(ntasks, 1))
			workers = Max(ntasks, 1);
	}
	else
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table or a partitioned table with columnar partitions",
						RelationGetRelationName(rel))));

	/*
	 * Worker paths cross DSM in MAXPGPATH buffers and add a generated part
	 * name. Refuse a destination that cannot hold the longest possible name;
	 * truncating it would publish a differently named object and still stamp
	 * _SUCCESS over an unreadable export.
	 *
	 * The longest such name is NOT the final part name. pexport_remove_outputs()
	 * composes "%s/%s" from this directory and a directory entry into a
	 * MAXPGPATH buffer, and the entries it acts on include the sink's in-flight
	 * form part-NNNN.parquet.tmp.<pid>. Measured: "/part-0000.parquet.tmp.PID"
	 * with a 7-digit pid (this platform's pid_max is 4194304) is dir + 30, while
	 * the final part name "/part-2147483647.parquet" is only dir + 24, so
	 * probing the part name alone left a window -- dir lengths 994..999 at
	 * MAXPGPATH 1024 -- where the destination was accepted and the cleanup scan
	 * then truncated a path it unlinks. Probe the longest form this file
	 * constructs instead. The part index and the pid are both ints, so INT_MAX
	 * bounds each, and the probe is 39 bytes wide against the part name's 24.
	 */
	if (snprintf(pathProbe, sizeof(pathProbe), "%s/part-%04d.parquet.tmp.%d",
				 dir, INT_MAX, INT_MAX) >= (int) sizeof(pathProbe))
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("parallel export destination is too long"),
				 errdetail("The destination, the generated part name and the "
						   "in-flight temporary suffix must fit in %d bytes.",
						   MAXPGPATH)));

	pexport_prepare_dir(dir);

	/*
	 * Export the snapshot for the workers to import. It stays valid until this
	 * transaction ends, and this function holds the transaction open across the
	 * whole wait, so every worker's import resolves against a live source.
	 */
	snapname = ExportSnapshot(snap);

	/* lay out one DSM segment: header + slots + the leaf-oid array */
	shm_toc_initialize_estimator(&est);
	shm_toc_estimate_chunk(&est, sizeof(PexportHeader));
	shm_toc_estimate_chunk(&est, mul_size(sizeof(PexportWorkerSlot), workers));
	shm_toc_estimate_chunk(&est, mul_size(sizeof(Oid), Max(npart, 1)));
	gucsize = 0;
	for (i = 0; i < (int) PEXPORT_NGUCS; i++)
	{
		gucvals[i] = pstrdup(GetConfigOption(pexport_session_gucs[i], false, false));
		gucsize = add_size(gucsize, strlen(gucvals[i]) + 1);
	}
	shm_toc_estimate_chunk(&est, gucsize);
	shm_toc_estimate_keys(&est, 4);
	segsize = shm_toc_estimate(&est);

	seg = dsm_create(segsize, 0);
	toc = shm_toc_create(PEXPORT_MAGIC, dsm_segment_address(seg), segsize);
	hdr = (PexportHeader *) shm_toc_allocate(toc, sizeof(PexportHeader));
	shm_toc_insert(toc, PEXPORT_KEY_HEADER, hdr);
	slots = (PexportWorkerSlot *) shm_toc_allocate(toc,
												   mul_size(sizeof(PexportWorkerSlot), workers));
	shm_toc_insert(toc, PEXPORT_KEY_SLOTS, slots);
	leafchunk = (Oid *) shm_toc_allocate(toc, mul_size(sizeof(Oid), Max(npart, 1)));
	shm_toc_insert(toc, PEXPORT_KEY_LEAVES, leafchunk);
	for (i = 0; i < npart; i++)
		leafchunk[i] = leafoids[i];
	gucchunk = (char *) shm_toc_allocate(toc, gucsize);
	shm_toc_insert(toc, PEXPORT_KEY_GUCS, gucchunk);
	for (i = 0; i < (int) PEXPORT_NGUCS; i++)
	{
		size_t		len = strlen(gucvals[i]) + 1;

		memcpy(gucchunk, gucvals[i], len);
		gucchunk += len;
	}
	dsmh = dsm_segment_handle(seg);

	hdr->dbid = MyDatabaseId;
	GetUserIdAndSecContext(&hdr->roleid, &hdr->secContext);
	hdr->authid = GetAuthenticatedUserId();
	hdr->roleIsSuperuser = superuser_arg(hdr->roleid);
	hdr->relid = relid;
	hdr->storageId = storageId;
	hdr->nworkers = workers;
	hdr->npart = npart;
	hdr->single_table = single_table;
	strlcpy(hdr->dirpath, dir, sizeof(hdr->dirpath));
	strlcpy(hdr->snapname, snapname, sizeof(hdr->snapname));
	hdr->opts = opts;
	hdr->run_lock_key = (uint32) dsmh;	/* unique among live segments */

	/*
	 * Even-ish contiguous [startIdx, endIdx) leaf-partition ranges for
	 * partitioned tables. Single-table workers partition their own
	 * imported-snapshot row-group list by worker index (#2613).
	 */
	per = single_table ? 0 : ntasks / workers;
	rem = single_table ? 0 : ntasks % workers;
	cur = 0;
	for (i = 0; i < workers; i++)
	{
		if (single_table)
		{
			slots[i].startIdx = 0;
			slots[i].endIdx = 0;
		}
		else
		{
			int			take = per + (i < rem ? 1 : 0);

			slots[i].startIdx = cur;
			slots[i].endIdx = cur + take;
			cur += take;
		}
		slots[i].rows = 0;
		slots[i].sqlerrcode = 0;
		slots[i].errmsg[0] = '\0';
		slots[i].errdetail[0] = '\0';
		slots[i].errhint[0] = '\0';
		pg_atomic_init_u32(&slots[i].state, PEXPORT_PENDING);
		pg_atomic_init_u32(&slots[i].running, 0);
		if (single_table)
			snprintf(slots[i].filepath, sizeof(slots[i].filepath),
					 "%s/part-%04d.parquet", dir, i);
		else
			slots[i].filepath[0] = '\0';	/* worker names files per partition */
	}

	handles = (BackgroundWorkerHandle **)
		palloc0(sizeof(BackgroundWorkerHandle *) * workers);
	spawn.handles = handles;
	spawn.n = workers;
	spawn.dirpath = dir;
	/* one part-NNNN.parquet per worker (single table) or per partition */
	spawn.nkeys = single_table ? workers : npart;

	memset(&bw, 0, sizeof(bw));
	bw.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	/* read-only, so it may run once a standby has reached a consistent state */
	bw.bgw_start_time = BgWorkerStart_ConsistentState;
	bw.bgw_restart_time = BGW_NEVER_RESTART;
	strlcpy(bw.bgw_library_name, "pgcolumnar", BGW_MAXLEN);
	strlcpy(bw.bgw_function_name, "pgcolumnar_parallel_export_worker", BGW_MAXLEN);
	snprintf(bw.bgw_name, BGW_MAXLEN, "pgcolumnar parallel_export worker");
	snprintf(bw.bgw_type, BGW_MAXLEN, "pgcolumnar parallel_export worker");
	bw.bgw_main_arg = UInt32GetDatum(dsmh);
	bw.bgw_notify_pid = MyProcPid;

	/*
	 * PG_ENSURE_ERROR_CLEANUP's shape, spelled out: before_shmem_exit so a FATAL
	 * in this backend still terminates the workers before it exits, rather than
	 * orphaning them to read on after the exported snapshot is gone. The ERROR
	 * path runs the same cleanup through PgColumnarCleanupAndRethrow, not the
	 * macro's PG_CATCH (#1741): the cleanup's remote DELETEs wait on the store,
	 * a second cancel lands there, and swallowing it with the cancel being
	 * handled still on the error stack lost that error ("errstart was not
	 * called"). On a remote prefix that cleanup then aborts the uploads the
	 * workers left open (#1743), so a second cancel cannot skip the aborts
	 * either.
	 */
	before_shmem_exit(pexport_cleanup, PointerGetDatum(&spawn));
	PG_TRY();
	{
		for (i = 0; i < workers; i++)
		{
			memcpy(bw.bgw_extra, &i, sizeof(int));
			if (!RegisterDynamicBackgroundWorker(&bw, &handles[i]))
				ereport(ERROR,
						(errcode(ERRCODE_INSUFFICIENT_RESOURCES),
						 errmsg("could not register pgcolumnar parallel_export worker %d of %d",
								i + 1, workers),
						 errhint("Increase max_worker_processes; parallel_export_parquet needs %d worker slots.",
								 workers)));
		}

		/*
		 * Wait for each worker in the lock manager (#2245), then for every
		 * worker to stop, staying responsive to cancellation.
		 */
		pexport_wait_for_workers(hdr, slots, handles, workers);
		for (;;)
		{
			int			running = 0;

			CHECK_FOR_INTERRUPTS();
			for (i = 0; i < workers; i++)
			{
				pid_t		pid;

				if (handles[i] != NULL &&
					GetBackgroundWorkerPid(handles[i], &pid) != BGWH_STOPPED)
					running++;
			}
			if (running == 0)
				break;
			(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
							 1000L, PG_WAIT_EXTENSION);
			ResetLatch(MyLatch);
		}
	}
	PG_CATCH();
	{
		cancel_before_shmem_exit(pexport_cleanup, PointerGetDatum(&spawn));
		PgColumnarCleanupAndRethrow(pexport_cleanup_in_catch, &spawn);
	}
	PG_END_TRY();
	cancel_before_shmem_exit(pexport_cleanup, PointerGetDatum(&spawn));

	for (i = 0; i < workers; i++)
	{
		if (pg_atomic_read_u32(&slots[i].state) == PEXPORT_DONE)
			total += slots[i].rows;
		else if (failed < 0)
			failed = i;
	}

	if (failed >= 0)
	{
		int			code = slots[failed].sqlerrcode;
		char		msg[512];
		char		detail[512];
		char		hint[256];

		strlcpy(msg, slots[failed].errmsg[0] ? slots[failed].errmsg
				: "worker exited without reporting a result", sizeof(msg));
		strlcpy(detail, slots[failed].errdetail, sizeof(detail));
		strlcpy(hint, slots[failed].errhint, sizeof(hint));
		/* all workers have stopped; drop any part files they wrote so the failed
		 * run leaves a clean directory and a retry is not half-read or blocked */
		pexport_remove_outputs(dir, single_table ? workers : npart);
		pexport_abort_own_uploads(dir, single_table ? workers : npart,
								  handles, workers);
		dsm_detach(seg);
		if (pushed)
			PopActiveSnapshot();
		table_close(rel, AccessShareLock);
		ereport(ERROR,
				(errcode(code ? code : ERRCODE_INTERNAL_ERROR),
				 errmsg("pgcolumnar.parallel_export_parquet worker %d failed: %s",
						failed, msg),
				 detail[0] ? errdetail("%s", detail) : 0,
				 hint[0] ? errhint("%s", hint) : 0));
	}

	dsm_detach(seg);
	if (pushed)
		PopActiveSnapshot();
	table_close(rel, AccessShareLock);

	/*
	 * Every worker completed. On a remote prefix, first drop any stale
	 * higher-numbered parts a larger prior run left (see
	 * pexport_remove_stale_remote_parts), so the marker certifies exactly this
	 * run's parts. Then write the _SUCCESS marker (#394). A failure in either
	 * (a key that may write but not list, a refused marker PUT) fails the run,
	 * and a failed run leaves no parts (#1781): the parts are removed, with any
	 * marker an earlier run left, before the error is re-thrown, as for a
	 * failed worker.
	 */
	PG_TRY();
	{
		if (PgColumnarPathIsRemote(dir))
			pexport_remove_stale_remote_parts(dir, single_table ? workers : npart);
		pexport_write_success_marker(dir);
	}
	PG_CATCH();
	{
		PgColumnarCleanupAndRethrow(pexport_remove_outputs_in_catch, &spawn);
	}
	PG_END_TRY();
	PG_RETURN_INT64(total);
}
