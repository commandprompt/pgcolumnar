/*-------------------------------------------------------------------------
 *
 * columnar_iceberg.c
 *		A read-only, filesystem-backed Apache Iceberg catalog reader
 *		(#388 phase 3). Two entry points:
 *
 *		iceberg_current_snapshot	resolves the metadata pointer: given a
 *									table's metadata.json, reports the current
 *									snapshot the table declares (phase 3a).
 *
 *		iceberg_data_files			chains that snapshot through its manifest
 *									list and manifests to the live data files at
 *									the current snapshot, rebasing the recorded
 *									absolute paths onto the table's actual
 *									location and refusing loudly if the snapshot
 *									carries any delete files (phase 3b).
 *
 *		Metadata is pure JSON, parsed through the server's jsonb reader (the
 *		same way columnar_avro.c reads the schema embedded in a manifest); the
 *		manifest list and manifests are Avro, decoded by columnar_avro.c.
 *
 * Written fresh for pgColumnar from the public Apache Iceberg table spec.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#ifdef PGC_HAVE_ZLIB
#include <zlib.h>
#endif

#include "catalog/pg_authid_d.h"
#include "catalog/pg_collation_d.h"
#include "catalog/pg_type_d.h"
#include "common/hashfn.h"
#include "common/jsonapi.h"
#include "mb/pg_wchar.h"
#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "storage/fd.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/datetime.h"
#include "utils/timestamp.h"
#include "executor/tuptable.h"
#include "utils/datum.h"
#include "utils/hsearch.h"
#include "utils/jsonb.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/tuplestore.h"
#include "utils/typcache.h"

#include "columnar_avro.h"
#include "columnar_puffin.h"
#include "columnar_iceberg.h"
#include "columnar_objstore.h"
#include "columnar_parquet_reader.h"

/*
 * A table metadata.json is small (schemas, snapshot log, partition specs). Cap
 * the read so a mis-pointed path cannot slurp an arbitrary large server file.
 */
#define ICE_MAX_METADATA ((int64) 64 * 1024 * 1024)

/* the current_snapshot result, kept in one place so the C and SQL agree */
#define ICE_SNAP_NCOLS 7
/* the data_files result columns */
#define ICE_FILE_NCOLS 4

/*
 * Slurp a whole object from object storage into a palloc'd buffer of *outlen
 * bytes (an extra NUL is always appended past the end, so a text caller can use
 * the buffer as a C string without copying). Used for the metadata.json,
 * manifest list, manifests, and Puffin files of a table in object storage. A
 * NULL config means endpoint and credentials come from the ambient environment,
 * matching the read_parquet function API, which is gated by pg_read_server_files
 * (the endpoint itself is checked against objstore_allowed_endpoints inside the
 * module). A REST scan passes the catalog's vended credentials, and the one for
 * this URL is chosen here. The metadata cap bounds the object as for a local file.
 */
static uint8 *
ice_slurp_remote(const char *url, int64 *outlen,
				 const PgColumnarObjStoreConfig *cfg)
{
	const PgColumnarObjStoreApi *api = PgColumnarObjStoreGet();
	PgColumnarObjHandle *h;
	int64		len;
	uint8	   *volatile buf = NULL;

	if (api == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("iceberg: reading \"%s\" requires the object-store module",
						url),
				 errdetail("Object storage support is a separate library, "
						   "pgcolumnar_objstore, which is not installed."),
				 errhint("Install the pgcolumnar object-store package, or use a "
						 "local filesystem path.")));
	if (!api->handles_url(url))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("iceberg: reading \"%s\" is not supported", url),
				 errdetail("The installed object-store module handles no such URL scheme.")));

	/* the vended credential for THIS object (#1820), or a refusal */
	cfg = PgColumnarObjStoreConfigFor(cfg, url);
	h = api->open(url, cfg, &len);	/* raises on failure; len is required */
	/* the handle is module-owned and not freed on transaction abort (the module
	 * uses explicit caller cleanup, like its sink API), so close it on any raise
	 * between open and the normal close -- a too-large check, palloc, or a
	 * read that raises on a short read / transport error -- or it leaks an fd */
	PG_TRY();
	{
		if (len < 0 || len > ICE_MAX_METADATA)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("columnar: Iceberg object \"%s\" is too large", url)));
		buf = (uint8 *) palloc(Max(len, 1) + 1);
		if (len > 0)
			api->read(h, 0, buf, (size_t) len);	/* short read raises */
	}
	PG_CATCH();
	{
		api->close(h);
		PG_RE_THROW();
	}
	PG_END_TRY();
	api->close(h);
	buf[len] = '\0';
	*outlen = len;
	return (uint8 *) buf;
}

/*
 * s3a:// and s3n:// are the Hadoop names for an S3 store, and Spark and Hive
 * write them into table metadata. Return the s3:// form of such a path, which
 * the object-store module reads, and any other path unchanged (#1825). The
 * Parquet readers share the rewrite (#1930).
 */
static const char *
ice_s3_alias(const char *path)
{
	return PgColumnarS3Alias(path);
}

#ifdef PGC_HAVE_ZLIB
/*
 * zlib's allocator, on palloc: an ERROR raised while the stream is open (a
 * cancel, or out of memory) then frees zlib's state with the memory context,
 * where malloc'd state would leak until the backend exits.
 */
static voidpf
ice_zalloc(voidpf opaque, uInt items, uInt size)
{
	return palloc((Size) items * size);
}

static void
ice_zfree(voidpf opaque, voidpf address)
{
	pfree(address);
}
#endif

/*
 * Inflate a gzip-compressed metadata.json (#1815). Iceberg writes one when the
 * table property write.metadata.compression-codec is gzip, and names it
 * *.gz.metadata.json (older writers: *.metadata.json.gz). The caller detects it
 * by the gzip magic bytes, not by the name, so a file of either name, or of a
 * name that does not say, reads the same. The inflated size is held to the same
 * cap as a plain file, so a small file cannot make the backend allocate without
 * bound. A gzip file may hold several members back to back, and the text is
 * all of them. Bytes after a member that do not start another one are padding,
 * and are ignored, as Java's GZIPInputStream ignores them. Returns a palloc'd,
 * NUL-terminated buffer.
 */
static char *
ice_gunzip(const char *path, const uint8 *in, int64 inlen)
{
#ifdef PGC_HAVE_ZLIB
	z_stream	zs;
	int64		cap = Min(Max(inlen * 8, (int64) 64 * 1024), ICE_MAX_METADATA);
	char	   *out = palloc(cap + 1);
	int64		used;
	int			rc;

	memset(&zs, 0, sizeof(zs));
	zs.zalloc = ice_zalloc;
	zs.zfree = ice_zfree;
	if (inflateInit2(&zs, 15 + 16) != Z_OK)	/* 15 + 16: the gzip wrapper */
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("iceberg: could not start inflating \"%s\"", path)));
	zs.next_in = (Bytef *) in;
	zs.avail_in = (uInt) inlen;
	zs.next_out = (Bytef *) out;
	zs.avail_out = (uInt) cap;
	for (;;)
	{
		CHECK_FOR_INTERRUPTS();
		rc = inflate(&zs, Z_NO_FLUSH);
		if (rc == Z_STREAM_END)
		{
			/* another member follows only where the gzip magic does */
			if (zs.avail_in < 2 || zs.next_in[0] != 0x1f || zs.next_in[1] != 0x8b)
				break;
			/* inflateReset zeroes total_out, so count output by next_out */
			if (inflateReset(&zs) != Z_OK)
				rc = Z_DATA_ERROR;
			else
				continue;
		}
		if (rc == Z_OK && zs.avail_out == 0)
		{
			used = (int64) ((char *) zs.next_out - out);
			if (cap >= ICE_MAX_METADATA)
			{
				inflateEnd(&zs);
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("iceberg: gzip-compressed metadata \"%s\" inflates past %d MiB",
								path, (int) (ICE_MAX_METADATA / (1024 * 1024))),
						 errdetail("pgcolumnar reads a metadata.json of at most %d MiB, compressed or not.",
								   (int) (ICE_MAX_METADATA / (1024 * 1024)))));
			}
			cap = Min(cap * 2, ICE_MAX_METADATA);
			out = repalloc(out, cap + 1);
			zs.next_out = (Bytef *) out + used;
			zs.avail_out = (uInt) (cap - used);
			continue;
		}
		if (rc == Z_OK && zs.avail_in > 0)
			continue;
		/* Z_OK with all input used and room left: the stream was cut short */
		inflateEnd(&zs);
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: \"%s\" starts as gzip but is not a complete gzip stream",
						path),
				 errdetail("zlib reported: %s.",
						   rc == Z_OK || rc == Z_BUF_ERROR ? "unexpected end of input" :
						   (zs.msg != NULL ? zs.msg : "invalid data"))));
	}
	used = (int64) ((char *) zs.next_out - out);
	out[used] = '\0';
	inflateEnd(&zs);
	return out;
#else
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("iceberg: \"%s\" is gzip-compressed metadata, and this build has no zlib",
					path),
			 errhint("Rebuild pgcolumnar with the zlib development files installed.")));
	return NULL;				/* keep the compiler quiet */
#endif
}

/*
 * slurp a whole (small) file into a palloc'd, NUL-terminated string so jsonb_in
 * can parse it. A local path is read with AllocateFile; a remote URL (s3://,
 * http(s)://) through the object-store module. A gzip-compressed file is
 * inflated first (#1815).
 */
static char *
ice_slurp_text(const char *path, const PgColumnarObjStoreConfig *cfg)
{
	int64		flen;
	char	   *buf;

	path = ice_s3_alias(path);
	if (PgColumnarPathIsRemote(path))
		buf = (char *) ice_slurp_remote(path, &flen, cfg);
	else
		/* Race-free local open (rejects a FIFO without a stat-before-open
		 * window), NUL-terminated so the JSON parser can treat it as a cstring. */
		buf = PgColumnarSlurpLocalRegularFile(path, ICE_MAX_METADATA,
											  "Iceberg metadata", &flen);
	/* the gzip magic, 1f 8b: no JSON text starts with either byte */
	if (flen >= 2 && (uint8) buf[0] == 0x1f && (uint8) buf[1] == 0x8b)
		return ice_gunzip(path, (const uint8 *) buf, flen);
	return buf;
}

/* slurp a whole binary file (a manifest list, manifest, or Puffin file) into a
 * palloc'd buffer. Local via AllocateFile; remote via the object-store module. */
static uint8 *
ice_slurp_bin(const char *path, int64 *outlen,
			  const PgColumnarObjStoreConfig *cfg)
{
	if (PgColumnarPathIsRemote(path))
		return ice_slurp_remote(path, outlen, cfg);

	/* Race-free local open; see PgColumnarOpenLocalRegularFile. */
	return (uint8 *) PgColumnarSlurpLocalRegularFile(path, ICE_MAX_METADATA,
													 "Iceberg manifest", outlen);
}

/*
 * the SRF preamble: privilege gate, result-set checks, tupdesc, and the
 * per-query-context tuplestore (created in the per-query, not per-call,
 * context; the per-call context frees before the executor drains the store).
 */
static Tuplestorestate *
ice_srf_begin(FunctionCallInfo fcinfo, TupleDesc *tupdesc)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	Tuplestorestate *tupstore;
	MemoryContext oldcxt;

	if (!has_privs_of_role(GetUserId(), ROLE_PG_READ_SERVER_FILES))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be superuser or a member of the pg_read_server_files role to read a server file")));
	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) ||
		(rsinfo->allowedModes & SFRM_Materialize) == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("set-valued function called in a context that cannot accept a set")));
	if (get_call_result_type(fcinfo, NULL, tupdesc) != TYPEFUNC_COMPOSITE)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("function returning record called in a context that cannot accept it")));

	oldcxt = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	tupstore = tuplestore_begin_heap(false, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = CreateTupleDescCopy(*tupdesc);
	MemoryContextSwitchTo(oldcxt);
	return tupstore;
}

/*
 * End a set-returning function with zero rows, as a STRICT function does for a
 * NULL argument: the non-STRICT time-travel overloads (#2113) return this for a
 * NULL path, before any privilege or metadata check.
 */
Datum
PgColumnarIcebergSrfNone(FunctionCallInfo fcinfo)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;

	if (rsinfo != NULL && IsA(rsinfo, ReturnSetInfo))
		rsinfo->isDone = ExprEndResult;
	PG_RETURN_NULL();
}
#define ice_srf_none PgColumnarIcebergSrfNone

/* a JSON object field by key, or NULL when the container is not an object or
 * has no such key */
static JsonbValue *
ice_field(JsonbContainer *c, const char *key)
{
	if (c == NULL || !JsonContainerIsObject(c))
		return NULL;
	return getKeyJsonValueFromContainer(c, key, (int) strlen(key),
										palloc(sizeof(JsonbValue)));
}

/*
 * Interpret a JSON number as an int64; false if v is not a (non-null) number.
 * Every number this reader takes from metadata.json is an integer in the
 * Iceberg spec. numeric_int8 rounds, so a fraction such as 1.4 used to read as
 * 1 and could name another field (#1824). Refuse a fraction instead. A number
 * outside int64 is refused by numeric_int8 itself.
 */
static bool
ice_num_int64(JsonbValue *v, int64 *out)
{
	Datum		num;

	if (v == NULL || v->type != jbvNumeric)
		return false;
	num = NumericGetDatum(v->val.numeric);
	*out = DatumGetInt64(DirectFunctionCall1(numeric_int8, num));
	if (DatumGetInt32(DirectFunctionCall2(numeric_cmp, num,
										  NumericGetDatum(int64_to_numeric(*out)))) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: metadata holds the non-integer number %s where an integer is required",
						DatumGetCString(DirectFunctionCall1(numeric_out, num)))));
	return true;
}

/*
 * The table's "default-spec-id", or 0 when it is absent. A spec id is an int in
 * the Iceberg spec. A larger one used to be cast to int32, so 4294967296 became
 * spec 0 (#1853). Refuse it instead.
 */
static int64
ice_default_spec_id(JsonbContainer *root, const char *path)
{
	int64		defspec = 0;

	if (ice_num_int64(ice_field(root, "default-spec-id"), &defspec) &&
		(defspec < PG_INT32_MIN || defspec > PG_INT32_MAX))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: \"%s\" has a default-spec-id out of range: " INT64_FORMAT,
						path, defspec)));
	return defspec;
}

/*
 * A schema field's "id" as an int, or -1 when it has none. A field id is an
 * int in the Iceberg spec. A larger one used to truncate, so 2^32 + 1 read as
 * field 1 and the column returned another field's values (#1824).
 */
static int64
ice_schema_field_id(JsonbContainer *f, const char *name, int namelen)
{
	int64		fid;

	if (!ice_num_int64(ice_field(f, "id"), &fid))
		return -1;
	if (fid < 0 || fid > PG_INT32_MAX)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: schema field \"%.*s\" has a field id out of range: " INT64_FORMAT,
						namelen, name, fid)));
	return fid;
}

/* a JSON string field as a palloc'd text Datum, or set the null flag */
static Datum
ice_str_field(JsonbContainer *c, const char *key, bool *isnull)
{
	JsonbValue *v = ice_field(c, key);

	if (v == NULL || v->type != jbvString)
	{
		*isnull = true;
		return (Datum) 0;
	}
	*isnull = false;
	return PointerGetDatum(cstring_to_text_with_len(v->val.string.val,
													v->val.string.len));
}

/* a required JSON string field as a palloc'd cstring; raises if absent */
static char *
ice_str_required(JsonbContainer *c, const char *key, const char *path)
{
	JsonbValue *v = ice_field(c, key);

	if (v == NULL || v->type != jbvString)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: \"%s\" is missing the required \"%s\" field",
						path, key)));
	return pnstrdup(v->val.string.val, v->val.string.len);
}

/*
 * Resolve the current snapshot object from a parsed metadata.json root. Returns
 * the snapshot's container, or NULL when the table declares no current snapshot
 * (a legal, empty table). Raises when the file is not Iceberg table metadata, or
 * when the declared current snapshot is absent from the snapshots array. On a
 * non-NULL return *cur holds the current-snapshot-id. Shared by both entry
 * points so they resolve identically.
 */
static JsonbContainer *
ice_current_snapshot(JsonbContainer *root, const char *path, int64 *cur)
{
	JsonbValue *fv;
	JsonbValue *csid;
	JsonbValue *snaps;
	JsonbContainer *arr;
	int64		fmtver;
	uint32		i,
				n;

	if (!JsonContainerIsObject(root))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("iceberg: metadata \"%s\" is not a JSON object", path)));
	/* a minimal is-this-Iceberg gate so a random JSON file is rejected, not
	 * silently read as an empty table */
	fv = ice_field(root, "format-version");
	if (fv == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("iceberg: \"%s\" has no format-version; not a table metadata file",
						path)));
	/* the spec says a reader must refuse a format-version it does not know */
	if (!ice_num_int64(fv, &fmtver))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: \"%s\" has a non-numeric format-version",
						path)));
	if (fmtver < 1 || fmtver > 3)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("iceberg: \"%s\" has an unsupported format-version " INT64_FORMAT,
						path, fmtver),
				 errdetail("This reader supports format-version 1, 2 and 3.")));

	csid = ice_field(root, "current-snapshot-id");
	/* absent, JSON null, or -1: a table with no current snapshot */
	if (csid == NULL || csid->type == jbvNull)
		return NULL;
	/* a string here used to read as "no snapshot": an empty table (#1824) */
	if (!ice_num_int64(csid, cur))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: \"%s\" has a current-snapshot-id that is not an integer",
						path)));
	if (*cur < 0)
		return NULL;

	snaps = ice_field(root, "snapshots");
	if (snaps == NULL || snaps->type != jbvBinary ||
		!JsonContainerIsArray(snaps->val.binary.data))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: \"%s\" declares a current snapshot but has no snapshots array",
						path)));

	arr = snaps->val.binary.data;
	n = JsonContainerSize(arr);
	for (i = 0; i < n; i++)
	{
		JsonbValue *s = getIthJsonbValueFromContainer(arr, i);
		JsonbContainer *sc;
		JsonbValue *v;
		int64		sid;

		/* cheap hygiene for a scan over an untrusted (if capped) snapshot list */
		CHECK_FOR_INTERRUPTS();

		if (s == NULL || s->type != jbvBinary)
			continue;
		sc = s->val.binary.data;
		v = ice_field(sc, "snapshot-id");
		/* the resolution: only the snapshot the table names as current */
		if (ice_num_int64(v, &sid) && sid == *cur)
			return sc;
	}

	/* the table named a current snapshot that its own snapshots list omits */
	ereport(ERROR,
			(errcode(ERRCODE_DATA_CORRUPTED),
			 errmsg("iceberg: current-snapshot-id " INT64_FORMAT " in \"%s\" is not present in the snapshots array",
					*cur, path)));
	return NULL;				/* unreachable */
}

/* ------------------------------------------------------------------------
 * Time travel (#2113): resolve a snapshot selector to a concrete snapshot and
 * the schema the read binds its columns through (the "bound schema").
 *
 * The bound schema follows Iceberg Java's SnapshotUtil.schemaFor and Spark: a
 * snapshot id, a point in time and a tag read through the snapshot's own
 * schema-id; a branch (main included) and the no-selector read through the
 * table's current schema. A snapshot with no schema-id (format v1) reads through
 * the current schema. Every resolution streams over the parsed metadata: one pass
 * over snapshot-log, one over snapshots, and a ref is looked up by key, so
 * nothing is allocated with a size taken from the metadata.
 * ------------------------------------------------------------------------ */

typedef struct IceBound
{
	bool		resolved;		/* false: CURRENT, the snapshot not looked up */
	JsonbContainer *snap;		/* NULL: no snapshot (an empty table) */
	int64		snapshot_id;
	bool		schema_current; /* bind the current schema */
	int64		schema_id;		/* otherwise this schema-id */
} IceBound;

/* the "snapshots" array, or NULL when absent */
static JsonbContainer *
ice_snapshots_array(JsonbContainer *root, const char *path)
{
	JsonbValue *snaps = ice_field(root, "snapshots");

	if (snaps == NULL || snaps->type == jbvNull)
		return NULL;
	if (snaps->type != jbvBinary || !JsonContainerIsArray(snaps->val.binary.data))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: \"%s\" has a snapshots field that is not an array",
						path)));
	return snaps->val.binary.data;
}

/*
 * The snapshot whose snapshot-id is `id`, or NULL. The whole array is walked: an
 * id that appears twice is corrupt metadata (two states under one id), so it is
 * refused rather than resolved to whichever comes first.
 */
static JsonbContainer *
ice_snapshot_by_id(JsonbContainer *root, const char *path, int64 id)
{
	JsonbContainer *arr = ice_snapshots_array(root, path);
	JsonbContainer *found = NULL;
	uint32		i,
				n;

	if (arr == NULL)
		return NULL;
	n = JsonContainerSize(arr);
	for (i = 0; i < n; i++)
	{
		JsonbValue *s = getIthJsonbValueFromContainer(arr, i);
		int64		sid;

		CHECK_FOR_INTERRUPTS();
		if (s == NULL || s->type != jbvBinary)
			continue;
		if (ice_num_int64(ice_field(s->val.binary.data, "snapshot-id"), &sid) &&
			sid == id)
		{
			if (found != NULL)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("iceberg: snapshot " INT64_FORMAT " appears more than once in the snapshots array of \"%s\"",
								id, path)));
			found = s->val.binary.data;
		}
	}
	return found;
}

/* the "schemas" entry with schema-id `id` (or the v1 top-level "schema" when it
 * carries that id), or NULL */
static JsonbContainer *
ice_schema_by_id(JsonbContainer *root, int64 id)
{
	JsonbValue *schemas = ice_field(root, "schemas");
	JsonbValue *sch;
	int64		sid;

	if (schemas != NULL && schemas->type == jbvBinary &&
		JsonContainerIsArray(schemas->val.binary.data))
	{
		JsonbContainer *arr = schemas->val.binary.data;
		uint32		n = JsonContainerSize(arr);
		uint32		k;

		for (k = 0; k < n; k++)
		{
			JsonbValue *s = getIthJsonbValueFromContainer(arr, k);

			CHECK_FOR_INTERRUPTS();
			if (s == NULL || s->type != jbvBinary)
				continue;
			if (ice_num_int64(ice_field(s->val.binary.data, "schema-id"), &sid) &&
				sid == id)
				return s->val.binary.data;
		}
		return NULL;
	}
	sch = ice_field(root, "schema");
	if (sch != NULL && sch->type == jbvBinary &&
		ice_num_int64(ice_field(sch->val.binary.data, "schema-id"), &sid) &&
		sid == id)
		return sch->val.binary.data;
	return NULL;
}

/* bind the snapshot's own schema-id, or the current schema when it has none */
static void
ice_bind_snapshot_schema(JsonbContainer *root, const char *path, IceBound *b)
{
	JsonbValue *v = ice_field(b->snap, "schema-id");
	int64		sid;

	if (v == NULL || v->type == jbvNull)
	{
		b->schema_current = true;
		return;
	}
	if (!ice_num_int64(v, &sid) || sid < PG_INT32_MIN || sid > PG_INT32_MAX)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: snapshot " INT64_FORMAT " in \"%s\" has a schema-id that is not an int",
						b->snapshot_id, path)));
	if (ice_schema_by_id(root, sid) == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: snapshot " INT64_FORMAT " in \"%s\" names schema-id " INT64_FORMAT ", which is not in the schemas array",
						b->snapshot_id, path, sid)));
	b->schema_current = false;
	b->schema_id = sid;
}

/* does snapshot-log name `id`? (for the "expired" detail only) */
static bool
ice_log_names(JsonbContainer *root, int64 id)
{
	JsonbValue *log = ice_field(root, "snapshot-log");
	uint32		i,
				n;

	if (log == NULL || log->type != jbvBinary ||
		!JsonContainerIsArray(log->val.binary.data))
		return false;
	n = JsonContainerSize(log->val.binary.data);
	for (i = 0; i < n; i++)
	{
		JsonbValue *e = getIthJsonbValueFromContainer(log->val.binary.data, i);
		int64		sid;

		CHECK_FOR_INTERRUPTS();
		if (e != NULL && e->type == jbvBinary &&
			ice_num_int64(ice_field(e->val.binary.data, "snapshot-id"), &sid) &&
			sid == id)
			return true;
	}
	return false;
}

/* a ref name that looks like what the caller meant as another selector: the D1
 * literal trap, where an untyped '5' or '2026-01-01' resolves to the ref
 * overload */
static const char *
ice_ref_hint(const char *ref)
{
	const char *p = ref;
	bool		digits = true;

	if (*p == '-')
		p++;
	if (*p == '\0')
		return NULL;
	for (; *p; p++)
		if (*p < '0' || *p > '9')
			digits = false;
	if (digits)
		return "To read a snapshot by id, write snapshot_id => or cast the value to bigint.";
	if (ref[0] >= '0' && ref[0] <= '9' &&
		(strchr(ref, '-') != NULL || strchr(ref, ':') != NULL || strchr(ref, '/') != NULL))
		return "To read the table as of a point in time, write as_of => or cast the value to timestamptz.";
	return NULL;
}

static char *
ice_ms_text(int64 ms)
{
	return psprintf(INT64_FORMAT " ms after the Unix epoch", ms);
}

/*
 * Resolve `sel` against `root` into *b. With need_snapshot false a CURRENT
 * selector only binds the current schema (the partition maps and type checks
 * need no snapshot, and keep their pre-#2113 behaviour exactly).
 */
static void
ice_resolve(JsonbContainer *root, const char *path,
			const PgColumnarIceSnapshotSel *sel, bool need_snapshot, IceBound *b)
{
	PgColumnarIceSelKind kind = sel ? sel->kind : PGC_ICE_SEL_CURRENT;
	int64		cur = -1;
	JsonbContainer *cursc;

	memset(b, 0, sizeof(*b));
	b->schema_current = true;
	if (kind == PGC_ICE_SEL_CURRENT && !need_snapshot)
		return;

	/* the format gate, and the current snapshot every kind may need */
	cursc = ice_current_snapshot(root, path, &cur);
	b->resolved = true;

	switch (kind)
	{
		case PGC_ICE_SEL_CURRENT:
			b->snap = cursc;
			b->snapshot_id = cur;
			return;

		case PGC_ICE_SEL_PINNED:
			if (!sel->has_snapshot)
				b->snap = NULL;
			else
			{
				b->snap = ice_snapshot_by_id(root, path, sel->snapshot_id);
				b->snapshot_id = sel->snapshot_id;
				if (b->snap == NULL)
					ereport(ERROR,
							(errcode(ERRCODE_UNDEFINED_OBJECT),
							 errmsg("iceberg: snapshot " INT64_FORMAT " not found in \"%s\"",
									sel->snapshot_id, path),
							 errdetail("The metadata file changed during the scan.")));
			}
			b->schema_current = sel->schema_current;
			b->schema_id = sel->schema_id;
			if (!b->schema_current && ice_schema_by_id(root, b->schema_id) == NULL)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("iceberg: schema-id " INT64_FORMAT " is not in the schemas array of \"%s\"",
								b->schema_id, path)));
			return;

		case PGC_ICE_SEL_SNAPSHOT_ID:
			b->snapshot_id = sel->snapshot_id;
			b->snap = ice_snapshot_by_id(root, path, sel->snapshot_id);
			if (b->snap == NULL)
			{
				if (ice_log_names(root, sel->snapshot_id))
					ereport(ERROR,
							(errcode(ERRCODE_UNDEFINED_OBJECT),
							 errmsg("iceberg: snapshot " INT64_FORMAT " not found in \"%s\"",
									sel->snapshot_id, path),
							 errdetail("The snapshot has expired: it is still in snapshot-log but no longer in snapshots.")));
				ereport(ERROR,
						(errcode(ERRCODE_UNDEFINED_OBJECT),
						 errmsg("iceberg: snapshot " INT64_FORMAT " not found in \"%s\"",
								sel->snapshot_id, path)));
			}
			ice_bind_snapshot_schema(root, path, b);
			return;

		case PGC_ICE_SEL_AS_OF:
			{
				JsonbValue *log;
				JsonbContainer *arr;
				uint32		i,
							n;
				int64		bound;
				bool		found = false;
				int64		best_ts = 0;
				int64		best_id = 0;

				if (TIMESTAMP_IS_NOBEGIN(sel->as_of))
					ereport(ERROR,
							(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							 errmsg("iceberg: no snapshot of \"%s\" is at or before -infinity",
									path)));
				if (TIMESTAMP_IS_NOEND(sel->as_of))
					bound = PG_INT64_MAX;
				else
				{
					/*
					 * Whole milliseconds since the Unix epoch, floored toward
					 * minus infinity: C's / truncates toward zero, which for an
					 * instant before 2000 (a negative TimestampTz) would round
					 * up by one millisecond. No multiplication, so no overflow.
					 */
					int64		q = sel->as_of / 1000;

					if (sel->as_of % 1000 < 0)
						q--;
					bound = q + ((int64) (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * SECS_PER_DAY * 1000);
				}

				log = ice_field(root, "snapshot-log");
				if (log != NULL && log->type == jbvBinary &&
					!JsonContainerIsArray(log->val.binary.data))
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("iceberg: \"%s\" has a snapshot-log that is not an array",
									path)));
				if (log == NULL || log->type != jbvBinary ||
					JsonContainerSize(log->val.binary.data) == 0)
					ereport(ERROR,
							(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							 errmsg("iceberg: \"%s\" has no snapshot history (snapshot-log is absent or empty)",
									path),
							 errhint("Read by snapshot_id or ref instead.")));
				arr = log->val.binary.data;
				n = JsonContainerSize(arr);
				for (i = 0; i < n; i++)
				{
					JsonbValue *e = getIthJsonbValueFromContainer(arr, i);
					int64		ts;
					int64		sid;

					CHECK_FOR_INTERRUPTS();
					if (e == NULL || e->type != jbvBinary ||
						!ice_num_int64(ice_field(e->val.binary.data, "timestamp-ms"), &ts) ||
						!ice_num_int64(ice_field(e->val.binary.data, "snapshot-id"), &sid))
						ereport(ERROR,
								(errcode(ERRCODE_DATA_CORRUPTED),
								 errmsg("iceberg: snapshot-log entry %u of \"%s\" lacks an integer timestamp-ms or snapshot-id",
										i, path)));

					/*
					 * The greatest timestamp at or before the bound; on a tie
					 * the first entry in log order (SnapshotUtil's strict >).
					 * Log order is not time order before format v4, so "the
					 * last entry <= bound" would be wrong. A repeated id is
					 * legal: a rollback appends one.
					 */
					if (ts <= bound && (!found || ts > best_ts))
					{
						found = true;
						best_ts = ts;
						best_id = sid;
					}
				}
				if (!found)
					ereport(ERROR,
							(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							 errmsg("iceberg: no snapshot of \"%s\" is at or before the requested time",
									path),
							 errdetail("The earliest snapshot-log entry is later than %s.",
									   ice_ms_text(bound))));
				b->snapshot_id = best_id;
				b->snap = ice_snapshot_by_id(root, path, best_id);
				if (b->snap == NULL)
					ereport(ERROR,
							(errcode(ERRCODE_UNDEFINED_OBJECT),
							 errmsg("iceberg: snapshot " INT64_FORMAT ", current at %s, has expired from \"%s\"",
									best_id, ice_ms_text(best_ts), path),
							 errdetail("It is in snapshot-log but no longer in snapshots; an older snapshot is not substituted.")));
				ice_bind_snapshot_schema(root, path, b);
				return;
			}

		case PGC_ICE_SEL_REF:
			{
				JsonbValue *refs = ice_field(root, "refs");
				JsonbValue *rv = NULL;
				JsonbValue *tv;
				bool		is_main = strcmp(sel->ref, "main") == 0;
				bool		branch;
				int64		rid;

				if (refs != NULL && refs->type != jbvNull &&
					(refs->type != jbvBinary || !JsonContainerIsObject(refs->val.binary.data)))
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("iceberg: \"%s\" has a refs field that is not an object",
									path)));
				if (refs != NULL && refs->type == jbvBinary)
					rv = ice_field(refs->val.binary.data, sel->ref);
				if (rv == NULL)
				{
					const char *hint;

					/*
					 * main always exists: the spec synthesizes it from
					 * current-snapshot-id when refs is absent (format v1).
					 * It is a branch, so it reads the current schema, and
					 * ref => 'main' equals a read with no selector.
					 */
					if (is_main)
					{
						b->snap = cursc;
						b->snapshot_id = cur;
						return;
					}
					hint = ice_ref_hint(sel->ref);
					ereport(ERROR,
							(errcode(ERRCODE_UNDEFINED_OBJECT),
							 errmsg("iceberg: ref \"%s\" not found in \"%s\"",
									sel->ref, path),
							 hint ? errhint("%s", hint) : 0));
				}
				if (rv->type != jbvBinary || !JsonContainerIsObject(rv->val.binary.data) ||
					!ice_num_int64(ice_field(rv->val.binary.data, "snapshot-id"), &rid))
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("iceberg: ref \"%s\" in \"%s\" has no integer snapshot-id",
									sel->ref, path)));
				tv = ice_field(rv->val.binary.data, "type");
				if (tv != NULL && tv->type == jbvString && tv->val.string.len == 6 &&
					strncmp(tv->val.string.val, "branch", 6) == 0)
					branch = true;
				else if (tv != NULL && tv->type == jbvString && tv->val.string.len == 3 &&
						 strncmp(tv->val.string.val, "tag", 3) == 0)
					branch = false;
				else
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("iceberg: ref \"%s\" in \"%s\" has a type other than branch or tag",
									sel->ref, path)));
				if (is_main && (cursc == NULL || rid != cur || !branch))
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("iceberg: refs.main in \"%s\" disagrees with current-snapshot-id",
									path)));
				b->snapshot_id = rid;
				b->snap = ice_snapshot_by_id(root, path, rid);
				if (b->snap == NULL)
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("iceberg: ref \"%s\" in \"%s\" points at snapshot " INT64_FORMAT ", which is not in the snapshots array",
									sel->ref, path, rid)));
				if (!branch)
					ice_bind_snapshot_schema(root, path, b);
				return;
			}
	}
}

/*
 * THE JSON A TABLE OR A CATALOG HANDS US IS PARSED UNDER A BUDGET (#2434).
 * Core's jsonb_in builds the whole document, with no check for interrupts, and
 * the document is the size of what it holds rather than of its text: a 63 MiB
 * metadata.json of 22 million empty arrays peaked at 5.6 GB, 60 MB of zeros
 * asked palloc for 1 GB and raised XX000, and a 500 ms statement_timeout took
 * effect after 5.1 s. So the text is first walked by core's own JSON parser
 * with no semantic actions but four counters: that walk keeps nothing, checks
 * for interrupts as it goes, and refuses with 54000 a document holding more
 * values or more containers than the limits below allow. Only a document
 * under both limits reaches jsonb_in, which then raises any syntax error the
 * walk passed over, as it always did.
 *
 * The limits are settings, pgcolumnar.iceberg_json_max_values and
 * pgcolumnar.iceberg_json_max_containers, because a real table can pass them:
 * each unexpired snapshot adds 3 containers and 21 values to a metadata file
 * pyiceberg 0.12.0 writes (the snapshot, its summary and its snapshot-log
 * entry; jdatcmd, review of #2438), so the defaults of 8,000,000 values and
 * 1,000,000 containers refuse a table with about 333,000 snapshots. Measured, a
 * document at the defaults costs jsonb_in a few hundred MB, where an unbounded
 * one cost 5.6 GB. They are superuser-only: the limit is the memory a table's
 * writer or a catalog can make this backend spend, which is not a user's to
 * raise.
 */
int			pgcolumnar_iceberg_json_max_values = PGC_ICE_JSON_MAX_VALUES_DEFAULT;
int			pgcolumnar_iceberg_json_max_containers = PGC_ICE_JSON_MAX_CONTAINERS_DEFAULT;

#if PG_VERSION_NUM >= 160000
#define ICE_JSON_ACTION JsonParseErrorType
#define ICE_JSON_DONE return JSON_SUCCESS
#else
#define ICE_JSON_ACTION void
#define ICE_JSON_DONE return
#endif

typedef struct IceJsonBudget
{
	int64		values;
	int64		containers;
	const char *what;
	const char *path;
}			IceJsonBudget;

static void
ice_json_count(IceJsonBudget *b, bool container)
{
	b->values++;
	if (container)
		b->containers++;
	if ((b->values & 0xFFFF) == 0)
		CHECK_FOR_INTERRUPTS();
	if (b->values > pgcolumnar_iceberg_json_max_values ||
		b->containers > pgcolumnar_iceberg_json_max_containers)
	{
		bool		vals = b->values > pgcolumnar_iceberg_json_max_values;
		long long	lim = vals ? pgcolumnar_iceberg_json_max_values
			: pgcolumnar_iceberg_json_max_containers;
		const char *unit = vals ? "values" : "objects and arrays";
		const char *guc = vals ? "pgcolumnar.iceberg_json_max_values"
			: "pgcolumnar.iceberg_json_max_containers";

		if (b->path != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("iceberg: the %s \"%s\" holds more than %lld JSON %s",
							b->what, b->path, lim, unit),
					 errdetail("The document is refused before it is built, which bounds the memory it can take."),
					 errhint("A superuser can raise %s to read it.", guc)));
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("iceberg: the %s holds more than %lld JSON %s",
						b->what, lim, unit),
				 errdetail("The document is refused before it is built, which bounds the memory it can take."),
				 errhint("A superuser can raise %s to read it.", guc)));
	}
}

/* a container counts as a value where it starts; its members count as they
 * start, so the root scalar of a scalar document is the one value not seen,
 * which no budget needs */
static ICE_JSON_ACTION
ice_json_container(void *state)
{
	ice_json_count((IceJsonBudget *) state, true);
	ICE_JSON_DONE;
}

static ICE_JSON_ACTION
ice_json_element(void *state, bool isnull)
{
	(void) isnull;
	ice_json_count((IceJsonBudget *) state, false);
	ICE_JSON_DONE;
}

static ICE_JSON_ACTION
ice_json_field(void *state, char *fname, bool isnull)
{
	(void) fname;
	(void) isnull;
	ice_json_count((IceJsonBudget *) state, false);
	ICE_JSON_DONE;
}

/*
 * Parse JSON text from a table or a catalog into jsonb, under the budget above.
 * `what` and `path` (NULL for none) name the document in a refusal.
 */
Jsonb *
PgColumnarIcebergParseJson(char *json, const char *what, const char *path)
{
	MemoryContext walkcxt;
	MemoryContext old;
	JsonLexContext *lex;
	JsonSemAction sem;
	IceJsonBudget b;

	memset(&b, 0, sizeof(b));
	b.what = what;
	b.path = path;
	memset(&sem, 0, sizeof(sem));
	sem.semstate = &b;
	sem.object_start = ice_json_container;
	sem.array_start = ice_json_container;
	sem.array_element_start = ice_json_element;
	sem.object_field_start = ice_json_field;

	/* the walk allocates only its lexer, without de-escaped strings (no
	 * semantic action asks for a string), and that is freed with it */
	walkcxt = AllocSetContextCreate(CurrentMemoryContext,
									"pgcolumnar iceberg json budget",
									ALLOCSET_SMALL_SIZES);
	old = MemoryContextSwitchTo(walkcxt);
#if PG_VERSION_NUM >= 170000
	lex = makeJsonLexContextCstringLen(NULL, json, strlen(json),
									   GetDatabaseEncoding(), false);
#else
	lex = makeJsonLexContextCstringLen(json, (int) strlen(json),
									   GetDatabaseEncoding(), false);
#endif
	/* a syntax error stops the walk; jsonb_in reports it below */
	(void) pg_parse_json(lex, &sem);
	MemoryContextSwitchTo(old);
	MemoryContextDelete(walkcxt);

	return DatumGetJsonbP(DirectFunctionCall1(jsonb_in, CStringGetDatum(json)));
}

/* read and parse the metadata at `path` */
static Jsonb *
ice_parse_metadata(const char *path, const PgColumnarObjStoreConfig *cfg)
{
	return PgColumnarIcebergParseJson(ice_slurp_text(path, cfg),
									  "metadata file", path);
}

/* read and parse the metadata at `path`, and resolve `sel` against it */
static JsonbContainer *
ice_load(const char *path, const PgColumnarObjStoreConfig *cfg,
		 const PgColumnarIceSnapshotSel *sel, bool need_snapshot, IceBound *b)
{
	Jsonb	   *jb = ice_parse_metadata(path, cfg);

	ice_resolve(&jb->root, path, sel, need_snapshot, b);
	return &jb->root;
}

void
PgColumnarIcebergPinSnapshot(const char *path, const PgColumnarObjStoreConfig *cfg,
							 const PgColumnarIceSnapshotSel *sel,
							 PgColumnarIceSnapshotSel *out)
{
	IceBound	b;
	JsonbContainer *root = ice_load(path, cfg, sel, true, &b);

	memset(out, 0, sizeof(*out));
	out->kind = PGC_ICE_SEL_PINNED;
	out->has_snapshot = (b.snap != NULL);
	out->snapshot_id = b.snapshot_id;
	out->schema_current = b.schema_current;
	out->schema_id = b.schema_id;

	/*
	 * Pin "the current schema" to its id too, so a later read of a file that
	 * gained a newer schema cannot bind through it. A v1 table with no
	 * current-schema-id keeps its single schema.
	 */
	if (b.schema_current)
	{
		int64		csid;

		if (ice_num_int64(ice_field(root, "current-schema-id"), &csid) &&
			ice_schema_by_id(root, csid) != NULL)
		{
			out->schema_current = false;
			out->schema_id = csid;
		}
	}
}

/* exactly `n` decimal digits at *p, advancing it; false otherwise */
static bool
ice_digits(const char **p, int n, int *out)
{
	int			v = 0;
	int			i;

	for (i = 0; i < n; i++)
	{
		char		c = (*p)[i];

		if (c < '0' || c > '9')
			return false;
		v = v * 10 + (c - '0');
	}
	*p += n;
	*out = v;
	return true;
}

bool
PgColumnarIcebergParseAsOf(const char *s, TimestampTz *out)
{
	static const int dim[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
	const char *p = s;
	int			y,
				mo,
				d,
				hh,
				mi,
				ss = 0,
				zh = 0,
				zm = 0;
	int64		frac = 0;
	int			zsign = 0;
	int			days_in_month;
	int64		days;
	int64		secs;

	if (strcmp(s, "infinity") == 0)
	{
		TIMESTAMP_NOEND(*out);
		return true;
	}
	if (!ice_digits(&p, 4, &y) || *p++ != '-' ||
		!ice_digits(&p, 2, &mo) || *p++ != '-' ||
		!ice_digits(&p, 2, &d))
		return false;
	if (*p != 'T' && *p != ' ')
		return false;
	p++;
	if (!ice_digits(&p, 2, &hh) || *p++ != ':' || !ice_digits(&p, 2, &mi))
		return false;
	if (*p == ':')
	{
		p++;
		if (!ice_digits(&p, 2, &ss))
			return false;
		if (*p == '.')
		{
			int			nd = 0;

			p++;
			while (*p >= '0' && *p <= '9')
			{
				if (++nd > 6)
					return false;
				frac = frac * 10 + (*p - '0');
				p++;
			}
			if (nd == 0)
				return false;
			for (; nd < 6; nd++)
				frac *= 10;
		}
	}
	if (*p == 'Z')
		p++;
	else if (*p == '+' || *p == '-')
	{
		zsign = (*p == '+') ? 1 : -1;
		p++;
		if (!ice_digits(&p, 2, &zh))
			return false;
		if (*p == ':')
		{
			p++;
			if (!ice_digits(&p, 2, &zm))
				return false;
		}
		else if (*p >= '0' && *p <= '9')
		{
			if (!ice_digits(&p, 2, &zm))
				return false;
		}
	}
	else
		return false;
	if (*p != '\0')
		return false;

	/* field ranges; the Gregorian calendar */
	if (y < 1 || mo < 1 || mo > 12)
		return false;
	days_in_month = dim[mo - 1];
	if (mo == 2 && y % 4 == 0 && (y % 100 != 0 || y % 400 == 0))
		days_in_month = 29;
	if (d < 1 || d > days_in_month || hh > 23 || mi > 59 || ss > 59 ||
		zm > 59 || zh * MINS_PER_HOUR + zm > 15 * MINS_PER_HOUR)
		return false;

	/* the instant: local fields minus the offset east of UTC; no GUC is read */
	days = (int64) date2j(y, mo, d) - POSTGRES_EPOCH_JDATE;
	secs = ((days * HOURS_PER_DAY + hh) * MINS_PER_HOUR + mi) * SECS_PER_MINUTE + ss;
	secs -= (int64) zsign * (zh * SECS_PER_HOUR + zm * SECS_PER_MINUTE);
	*out = secs * USECS_PER_SEC + frac;
	return true;
}

void
PgColumnarIcebergSelFromArg(FunctionCallInfo fcinfo, int argno,
							PgColumnarIceSelKind kind, PgColumnarIceSnapshotSel *sel)
{
	static const char *const names[] = {"", "snapshot_id", "as_of", "ref", ""};

	memset(sel, 0, sizeof(*sel));
	sel->kind = kind;
	if (PG_ARGISNULL(argno))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("iceberg: the %s selector must not be null", names[kind]),
				 errhint("Omit the selector to read the current snapshot.")));
	switch (kind)
	{
		case PGC_ICE_SEL_SNAPSHOT_ID:
			sel->snapshot_id = PG_GETARG_INT64(argno);
			break;
		case PGC_ICE_SEL_AS_OF:
			sel->as_of = PG_GETARG_TIMESTAMPTZ(argno);
			break;
		case PGC_ICE_SEL_REF:
			sel->ref = text_to_cstring(PG_GETARG_TEXT_PP(argno));
			break;
		default:
			elog(ERROR, "unexpected selector kind %d", (int) kind);
	}
}

/* errcontext for a read inside one resolved snapshot */
static void
ice_snapshot_errcontext(void *arg)
{
	errcontext("while reading Iceberg snapshot " INT64_FORMAT, *(int64 *) arg);
}

/* the directory portion of a path (everything before the last '/'), palloc'd */
static char *
ice_dirname(const char *path)
{
	const char *slash = strrchr(path, '/');

	if (slash == NULL)
		return pstrdup(".");
	if (slash == path)			/* the root "/" */
		return pstrdup("/");
	return pnstrdup(path, slash - path);
}

/*
 * The table's actual location on disk, derived from where its metadata.json
 * sits: Iceberg's filesystem layout puts metadata at <location>/metadata/<file>,
 * so the location is the parent of the directory holding metadata_path.
 */
static char *
ice_actual_location(const char *metadata_path)
{
	char	   *metadir = ice_dirname(ice_s3_alias(metadata_path));

	return ice_dirname(metadir);
}

/* strip a leading "file://" scheme from a recorded root, in place-ish. A remote
 * scheme (s3://, http(s)://) is left intact, so a recorded remote key keeps its
 * scheme and the same containment logic applies to its key portion. s3a:// and
 * s3n:// become s3://, so a table may record its location under one of the three
 * names and its files under another (#1825). */
static const char *
ice_strip_scheme(const char *path)
{
	if (strncmp(path, "file://", 7) == 0)
		return path + 7;
	return ice_s3_alias(path);
}

/*
 * Do two recorded paths name the same file, under ice_strip_scheme's rules?
 * The answer is strcmp(ice_strip_scheme(a), ice_strip_scheme(b)) == 0, found
 * without allocating: the delete-matching loops call this once per delete row
 * per data file, and one allocation each grew a scan's memory with files x
 * delete rows (#1825 review).
 */
static const char *
ice_path_tail(const char *path, bool *s3)
{
	*s3 = false;
	if (strncmp(path, "file://", 7) == 0)
		return path + 7;
	if (pg_strncasecmp(path, "s3a://", 6) == 0 ||
		pg_strncasecmp(path, "s3n://", 6) == 0)
	{
		*s3 = true;
		return path + 6;
	}
	if (strncmp(path, "s3://", 5) == 0)
	{
		*s3 = true;
		return path + 5;
	}
	return path;
}

static bool
ice_path_eq(const char *a, const char *b)
{
	bool		as3,
				bs3;
	const char *at = ice_path_tail(a, &as3);
	const char *bt = ice_path_tail(b, &bs3);

	return as3 == bs3 && strcmp(at, bt) == 0;
}

/* does a path segment sequence contain a ".." component? For object storage a
 * key is literal (no symlinks, no realpath), so a recorded ".." cannot be
 * collapsed the way canonicalize_path does for a local path; reject it, so a
 * recorded key cannot reference outside the table prefix on a server that
 * normalizes "..".
 *
 * The key is judged as the server behind the URL might read it, not only as
 * this reader does. A backslash is a separator to some origins, so it splits
 * segments here too. A ';' starts path parameters on others (Tomcat, Spring),
 * which serve "..;x" as "..". An http(s):// key is sent verbatim, so a '?'
 * starts the query and a '#' the fragment: "..?x" reaches the server as the
 * path "..". So ';', '?' and '#' each end a ".." segment. */
static bool
ice_is_seg_sep(char c)
{
	return c == '/' || c == '\\';
}

static bool
ice_ends_dotdot(char c)
{
	return c == '\0' || ice_is_seg_sep(c) || c == ';' || c == '?' || c == '#';
}

static bool
ice_has_dotdot(const char *s)
{
	const char *p = s;

	while (*p != '\0')
	{
		if (p[0] == '.' && p[1] == '.' &&
			ice_ends_dotdot(p[2]) &&
			(p == s || ice_is_seg_sep(p[-1])))
			return true;
		while (*p != '\0' && !ice_is_seg_sep(*p))
			p++;
		if (*p != '\0')
			p++;
	}
	return false;
}

/* one hex digit -> value, or false if not a hex digit */
static bool
ice_hexval(char c, int *out)
{
	if (c >= '0' && c <= '9')
	{
		*out = c - '0';
		return true;
	}
	if (c >= 'a' && c <= 'f')
	{
		*out = c - 'a' + 10;
		return true;
	}
	if (c >= 'A' && c <= 'F')
	{
		*out = c - 'A' + 10;
		return true;
	}
	return false;
}

/* Percent-decode one pass of `s` into a fresh buffer. A "%HH" with two hex
 * digits becomes the decoded byte; anything else is copied verbatim. Sets
 * *changed if any escape was decoded. */
static char *
ice_percent_decode_once(const char *s, bool *changed, bool *sawnul)
{
	size_t		len = strlen(s);
	char	   *out = palloc(len + 1);
	char	   *w = out;
	const char *p = s;
	int			hi,
				lo;

	*changed = false;
	while (*p != '\0')
	{
		if (p[0] == '%' && p[1] != '\0' && p[2] != '\0' &&
			ice_hexval(p[1], &hi) && ice_hexval(p[2], &lo))
		{
			if (((hi << 4) | lo) == 0)
				*sawnul = true;
			*w++ = (char) ((hi << 4) | lo);
			p += 3;
			*changed = true;
		}
		else
			*w++ = *p++;
	}
	*w = '\0';
	return out;
}

/* Would percent-decoding reveal a ".." segment that ice_has_dotdot cannot see
 * in the literal bytes? A remote key is sent to the object store verbatim, and
 * an origin or reverse proxy on the http(s):// transport may percent-decode it
 * before serving a file -- so ".." can be smuggled past ice_has_dotdot as
 * "%2e%2e", and a separator as "%2f", reconstituting a traversal only after the
 * bytes leave us. Model what such a server would see: decode to a fixed point (a
 * decoder may run more than once, so "%252e" -> "%2e" -> ".") and check each
 * decoded form for a ".." segment. We still send the original bytes; this only
 * decides whether to refuse. A literal '%' that does not decode toward a dot
 * segment (a legitimate, if rare, key) is left alone. Each decoding pass that
 * changes anything strictly shortens the string, so this terminates. */
static bool
ice_has_encoded_dotdot(const char *s)
{
	char	   *cur = pstrdup(s);
	bool		changed;
	bool		sawnul = false;

	for (;;)
	{
		cur = ice_percent_decode_once(cur, &changed, &sawnul);

		/*
		 * An encoded NUL truncates every check below this point. The next pass
		 * measures with strlen and ice_has_dotdot walks only to the first NUL, so both
		 * stop at that byte and never reach the "../" behind it: a key of
		 * "%00%2e%2e/%2e%2e/etc/hostname" decoded to a NUL followed by the
		 * traversal, and this function returned false. The literal-".." guard
		 * beside it sees no ".." either, because the segments are encoded, so
		 * the path passed BOTH containment checks and was fetched.
		 *
		 * A NUL has no place in an object key or a path, and nothing downstream
		 * can carry one safely, so refuse on the encoded NUL itself rather than
		 * try to scan past it. Refusing is the same answer this function gives
		 * any other smuggled traversal.
		 */
		if (sawnul)
			return true;
		if (!changed)
			return false;		/* nothing left to decode; no hidden ".." */
		if (ice_has_dotdot(cur))
			return true;
	}
}

/*
 * Rebase a path recorded in the table onto the table's actual location, and
 * refuse anything that would escape that location. This is the arbitrary-file
 * -read boundary: `recorded_path` comes from an untrusted metadata.json, so a
 * byte-prefix match is not enough -- `<location>/../../etc/passwd` shares the
 * prefix, and `<location>EVIL/x` shares the bytes but is a sibling. So:
 *
 *   1. require the recorded path to sit under `recorded_root` on a PATH
 *      boundary (the next byte is '/' or end), which rejects the sibling;
 *   2. re-root onto `actual_root`, then canonicalize the result and re-check
 *      containment, which collapses any ".." and rejects a traversal escape.
 *
 * `actual_root` is passed already canonicalized so the containment test compares
 * like with like.
 */
static char *
ice_rebase(const char *recorded_root, const char *actual_root,
		   const char *recorded_path, const char *what, const char *mdpath)
{
	const char *p;
	size_t		rlen = strlen(recorded_root);
	size_t		alen;
	char	   *cand;

	/*
	 * A recorded path (a manifest, data, or delete path taken from the untrusted
	 * manifest/manifest-list) must not be null. The manifest schema is embedded
	 * and author-controlled, so a hostile writer can declare a path field as
	 * union[null,string] and encode null; without this guard ice_strip_scheme
	 * would strncmp(NULL) and crash the backend (#644 "refuse malformed, do not
	 * crash"; #691). This also covers a null path exposed by any other means.
	 */
	if (recorded_path == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: a %s path in \"%s\" is null", what, mdpath)));
	p = ice_strip_scheme(recorded_path);

	/* tolerate a trailing slash on the recorded location */
	while (rlen > 1 && recorded_root[rlen - 1] == '/')
		rlen--;

	if (strncmp(p, recorded_root, rlen) != 0 ||
		(p[rlen] != '\0' && p[rlen] != '/'))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("iceberg: %s path \"%s\" from \"%s\" is not under the table location \"%s\"",
						what, recorded_path, mdpath, recorded_root)));

	cand = psprintf("%s%s", actual_root, p + rlen);

	/* Object storage: the actual root is a URL (s3://...). canonicalize_path
	 * would collapse the "://" double slash and corrupt the scheme, and there
	 * is no realpath/symlink notion, so the containment is purely lexical: the
	 * key stays under the table prefix (enforced by the recorded-root boundary
	 * above) and carries no ".." segment that could walk out of it -- neither a
	 * literal ".." nor one a downstream http(s) origin/proxy would reconstitute
	 * by percent-decoding the key ("%2e%2e", "..%2f"). */
	if (PgColumnarPathIsRemote(actual_root))
	{
		if (ice_has_dotdot(p + rlen) || ice_has_encoded_dotdot(p + rlen))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("iceberg: %s path \"%s\" from \"%s\" escapes the table location \"%s\"",
							what, recorded_path, mdpath, actual_root)));
		return cand;
	}

	canonicalize_path(cand);	/* collapse any ".." / "." / "//" segments */

	alen = strlen(actual_root);
	if (strncmp(cand, actual_root, alen) != 0 ||
		(cand[alen] != '\0' && cand[alen] != '/'))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("iceberg: %s path \"%s\" from \"%s\" escapes the table location \"%s\"",
						what, recorded_path, mdpath, actual_root)));
	return cand;
}

/*
 * The rebase to use for a path we are about to OPEN. ice_rebase's lexical
 * canonicalization collapses ".." but is symlink-blind: a symlink placed under
 * the location by whoever wrote the (untrusted) table would pass the lexical
 * containment check and then be followed out of the location on open. So resolve
 * the rebased path with realpath() -- which collapses symlinks as well as ".."
 * -- and re-check containment against the (also realpath'd) actual root before
 * handing it to the file reader. A legitimately relocated table never symlinks
 * out of its own directory, so honest tables resolve under the actual root and
 * are unaffected. `actual_root_real` must already be realpath'd by the caller.
 */
static char *
ice_open_path(const char *recorded_root, const char *actual_root_real,
			  const char *recorded_path, const char *what, const char *mdpath)
{
	char	   *cand = ice_rebase(recorded_root, actual_root_real,
								  recorded_path, what, mdpath);
	char	   *real;
	size_t		alen;
	char	   *out;

	/* object storage has no symlinks/realpath; ice_rebase already did the full
	 * (lexical) containment for a remote path, so the rebased URL is safe to
	 * open as is */
	if (PgColumnarPathIsRemote(actual_root_real))
		return cand;

	real = realpath(cand, NULL);
	if (real == NULL)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("iceberg: could not resolve %s \"%s\" from \"%s\": %m",
						what, recorded_path, mdpath)));

	alen = strlen(actual_root_real);
	if (strncmp(real, actual_root_real, alen) != 0 ||
		(real[alen] != '\0' && real[alen] != '/'))
	{
		char	   *escaped = pstrdup(real);

		free(real);
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("iceberg: %s path \"%s\" from \"%s\" resolves outside the table location \"%s\"",
						what, recorded_path, mdpath, actual_root_real),
				 errdetail("Resolved to \"%s\".", escaped)));
	}
	out = pstrdup(real);
	free(real);
	return out;
}

/* the seven iceberg_current_snapshot columns of snapshot `sc` (id `sid`) */
static void
ice_snapshot_row(JsonbContainer *sc, int64 sid, const char *path,
				 Datum *values, bool *nulls)
{
	JsonbValue *v;
	int64		num;
	int64		cur = sid;

	memset(nulls, false, sizeof(bool) * ICE_SNAP_NCOLS);

	values[0] = Int64GetDatum(cur);							/* snapshot_id */

	v = ice_field(sc, "parent-snapshot-id");				/* optional */
	if (v != NULL && v->type != jbvNull && ice_num_int64(v, &num))
		values[1] = Int64GetDatum(num);
	else
		nulls[1] = true;

	v = ice_field(sc, "sequence-number");					/* 0 for v1 */
	values[2] = Int64GetDatum(ice_num_int64(v, &num) ? num : 0);

	v = ice_field(sc, "timestamp-ms");
	if (ice_num_int64(v, &num))
		values[3] = Int64GetDatum(num);
	else
		nulls[3] = true;

	/* operation lives under the summary object */
	v = ice_field(sc, "summary");
	if (v != NULL && v->type == jbvBinary)
		values[4] = ice_str_field(v->val.binary.data, "operation", &nulls[4]);
	else
		nulls[4] = true;

	values[5] = ice_str_field(sc, "manifest-list", &nulls[5]);

	v = ice_field(sc, "schema-id");							/* optional */
	if (ice_num_int64(v, &num))
	{
		/* a schema id is an int; a cast used to truncate a larger one (#1853) */
		if (num < PG_INT32_MIN || num > PG_INT32_MAX)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: snapshot " INT64_FORMAT " in \"%s\" has a schema-id out of range: " INT64_FORMAT,
							cur, path, num)));
		values[6] = Int32GetDatum((int32) num);
	}
	else
		nulls[6] = true;

}

PG_FUNCTION_INFO_V1(pgcolumnar_iceberg_current_snapshot);

/*
 * pgcolumnar.iceberg_current_snapshot(metadata_path text)
 *
 * Parse an Iceberg table metadata.json and return the current snapshot it
 * declares: the snapshot whose "snapshot-id" equals "current-snapshot-id".
 * Zero rows when the table has no current snapshot (the field is absent, JSON
 * null, or -1). Raises when the file is not Iceberg table metadata, or when
 * the declared current snapshot is not present in the snapshots array.
 */
Datum
pgcolumnar_iceberg_current_snapshot(PG_FUNCTION_ARGS)
{
	char	   *path = text_to_cstring(PG_GETARG_TEXT_PP(0));
	TupleDesc	tupdesc;
	Tuplestorestate *tupstore;
	Jsonb	   *jb;
	JsonbContainer *sc;
	int64		cur;
	Datum		values[ICE_SNAP_NCOLS];
	bool		nulls[ICE_SNAP_NCOLS];

	tupstore = ice_srf_begin(fcinfo, &tupdesc);

	/* introspection: ambient creds; jsonb_in raises a clean 22P02 on
	 * malformed JSON */
	jb = ice_parse_metadata(path, NULL);

	sc = ice_current_snapshot(&jb->root, path, &cur);
	if (sc == NULL)
		return (Datum) 0;		/* no current snapshot -> zero rows */

	ice_snapshot_row(sc, cur, path, values, nulls);
	tuplestore_putvalues(tupstore, tupdesc, values, nulls);
	return (Datum) 0;
}

/* hash entry for the snapshot ids snapshot-log names */
typedef struct IceIdEntry
{
	int64		id;
}			IceIdEntry;

PG_FUNCTION_INFO_V1(pgcolumnar_iceberg_snapshots);

/*
 * pgcolumnar.iceberg_snapshots(metadata_path text) (#2113)
 *
 * Every snapshot in the metadata's snapshots array, one row each in array order:
 * the iceberg_current_snapshot columns, plus is_current and in_snapshot_log. A
 * branch commit is in snapshots but not in snapshot-log, which is why an as_of
 * read never lands on one.
 */
Datum
pgcolumnar_iceberg_snapshots(PG_FUNCTION_ARGS)
{
	char	   *path = text_to_cstring(PG_GETARG_TEXT_PP(0));
	TupleDesc	tupdesc;
	Tuplestorestate *tupstore;
	Jsonb	   *jb;
	JsonbContainer *root;
	JsonbContainer *arr;
	JsonbValue *log;
	HTAB	   *logids;
	HASHCTL		hctl;
	int64		cur = -1;
	uint32		i,
				n;

	tupstore = ice_srf_begin(fcinfo, &tupdesc);
	jb = ice_parse_metadata(path, NULL);
	root = &jb->root;
	if (ice_current_snapshot(root, path, &cur) == NULL)
		cur = -1;

	/* the ids snapshot-log names: one hash entry per log element */
	memset(&hctl, 0, sizeof(hctl));
	hctl.keysize = sizeof(int64);
	hctl.entrysize = sizeof(IceIdEntry);
	hctl.hcxt = CurrentMemoryContext;
	logids = hash_create("pgcolumnar iceberg_snapshots log", 64, &hctl,
						 HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	log = ice_field(root, "snapshot-log");
	if (log != NULL && log->type == jbvBinary &&
		JsonContainerIsArray(log->val.binary.data))
	{
		n = JsonContainerSize(log->val.binary.data);
		for (i = 0; i < n; i++)
		{
			JsonbValue *e = getIthJsonbValueFromContainer(log->val.binary.data, i);
			int64		sid;

			CHECK_FOR_INTERRUPTS();
			if (e != NULL && e->type == jbvBinary &&
				ice_num_int64(ice_field(e->val.binary.data, "snapshot-id"), &sid))
				(void) hash_search(logids, &sid, HASH_ENTER, NULL);
		}
	}

	arr = ice_snapshots_array(root, path);
	n = arr ? JsonContainerSize(arr) : 0;
	for (i = 0; i < n; i++)
	{
		JsonbValue *s = getIthJsonbValueFromContainer(arr, i);
		Datum		values[ICE_SNAP_NCOLS + 2];
		bool		nulls[ICE_SNAP_NCOLS + 2];
		int64		sid;

		CHECK_FOR_INTERRUPTS();
		if (s == NULL || s->type != jbvBinary ||
			!ice_num_int64(ice_field(s->val.binary.data, "snapshot-id"), &sid))
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: snapshot %u of \"%s\" has no integer snapshot-id",
							i, path)));
		ice_snapshot_row(s->val.binary.data, sid, path, values, nulls);
		values[ICE_SNAP_NCOLS] = BoolGetDatum(sid == cur);
		nulls[ICE_SNAP_NCOLS] = false;
		values[ICE_SNAP_NCOLS + 1] =
			BoolGetDatum(hash_search(logids, &sid, HASH_FIND, NULL) != NULL);
		nulls[ICE_SNAP_NCOLS + 1] = false;
		tuplestore_putvalues(tupstore, tupdesc, values, nulls);
	}
	return (Datum) 0;
}

#define ICE_REF_NCOLS 6

/* one iceberg_refs row; validates the ref as resolution does */
static void
ice_ref_row(Tuplestorestate *tupstore, TupleDesc tupdesc, const char *path,
			const char *name, int namelen, JsonbValue *rv)
{
	Datum		values[ICE_REF_NCOLS];
	bool		nulls[ICE_REF_NCOLS];
	JsonbValue *tv;
	int64		num;
	static const char *const opt[] = {"max-ref-age-ms", "min-snapshots-to-keep",
	"max-snapshot-age-ms"};
	int			k;

	if (rv->type != jbvBinary || !JsonContainerIsObject(rv->val.binary.data) ||
		!ice_num_int64(ice_field(rv->val.binary.data, "snapshot-id"), &num))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: ref \"%.*s\" in \"%s\" has no integer snapshot-id",
						namelen, name, path)));
	tv = ice_field(rv->val.binary.data, "type");
	if (tv == NULL || tv->type != jbvString ||
		!((tv->val.string.len == 6 && strncmp(tv->val.string.val, "branch", 6) == 0) ||
		  (tv->val.string.len == 3 && strncmp(tv->val.string.val, "tag", 3) == 0)))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: ref \"%.*s\" in \"%s\" has a type other than branch or tag",
						namelen, name, path)));
	memset(nulls, false, sizeof(nulls));
	values[0] = PointerGetDatum(cstring_to_text_with_len(name, namelen));
	values[1] = PointerGetDatum(cstring_to_text_with_len(tv->val.string.val,
														 tv->val.string.len));
	values[2] = Int64GetDatum(num);
	for (k = 0; k < 3; k++)
	{
		JsonbValue *ov = ice_field(rv->val.binary.data, opt[k]);

		if (ov == NULL || ov->type == jbvNull)
		{
			nulls[3 + k] = true;
			continue;
		}
		if (!ice_num_int64(ov, &num) ||
			(k == 1 && (num < PG_INT32_MIN || num > PG_INT32_MAX)))
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: ref \"%.*s\" in \"%s\" has a %s that is not an integer in range",
							namelen, name, path, opt[k])));
		values[3 + k] = (k == 1) ? Int32GetDatum((int32) num) : Int64GetDatum(num);
	}
	tuplestore_putvalues(tupstore, tupdesc, values, nulls);
}

PG_FUNCTION_INFO_V1(pgcolumnar_iceberg_refs);

/*
 * pgcolumnar.iceberg_refs(metadata_path text) (#2113)
 *
 * The table's branches and tags, one row each: name, type, snapshot_id and the
 * three retention properties. main is synthesized from current-snapshot-id when
 * refs has no main entry (a format v1 table has no refs at all), as resolution
 * does.
 */
Datum
pgcolumnar_iceberg_refs(PG_FUNCTION_ARGS)
{
	char	   *path = text_to_cstring(PG_GETARG_TEXT_PP(0));
	TupleDesc	tupdesc;
	Tuplestorestate *tupstore;
	Jsonb	   *jb;
	JsonbContainer *root;
	JsonbValue *refs;
	bool		saw_main = false;
	int64		cur = -1;
	bool		has_cur;

	tupstore = ice_srf_begin(fcinfo, &tupdesc);
	jb = ice_parse_metadata(path, NULL);
	root = &jb->root;
	has_cur = (ice_current_snapshot(root, path, &cur) != NULL);
	refs = ice_field(root, "refs");
	if (refs != NULL && refs->type != jbvNull &&
		(refs->type != jbvBinary || !JsonContainerIsObject(refs->val.binary.data)))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: \"%s\" has a refs field that is not an object",
						path)));
	if (refs != NULL && refs->type == jbvBinary)
	{
		JsonbIterator *it = JsonbIteratorInit(refs->val.binary.data);
		JsonbValue	v;
		JsonbIteratorToken tok;
		char	   *key = NULL;
		int			keylen = 0;

		while ((tok = JsonbIteratorNext(&it, &v, true)) != WJB_DONE)
		{
			CHECK_FOR_INTERRUPTS();
			if (tok == WJB_KEY)
			{
				key = pnstrdup(v.val.string.val, v.val.string.len);
				keylen = v.val.string.len;
			}
			else if (tok == WJB_VALUE && key != NULL)
			{
				if (keylen == 4 && strncmp(key, "main", 4) == 0)
					saw_main = true;
				ice_ref_row(tupstore, tupdesc, path, key, keylen, &v);
				key = NULL;
			}
		}
	}
	if (!saw_main && has_cur)
	{
		Datum		values[ICE_REF_NCOLS];
		bool		nulls[ICE_REF_NCOLS];

		memset(nulls, true, sizeof(nulls));
		values[0] = PointerGetDatum(cstring_to_text("main"));
		values[1] = PointerGetDatum(cstring_to_text("branch"));
		values[2] = Int64GetDatum(cur);
		nulls[0] = nulls[1] = nulls[2] = false;
		tuplestore_putvalues(tupstore, tupdesc, values, nulls);
	}
	return (Datum) 0;
}

/*
 * Callback invoked once per live entry of the current snapshot, with the entry
 * and the roots needed to rebase its recorded path. The entry's `content`
 * distinguishes data (0) from position-delete (1) files, and its
 * `sequence_number` has been resolved (inheriting the manifest's when the entry
 * left it null). Shared by iceberg_data_files (lists data files) and iceberg_scan
 * (reads them and applies deletes).
 */
typedef void (*IceDataFileCb) (void *ctx, PgColumnarAvroManifestEntry *e,
							   const PgColumnarAvroManifestFile *mf,
							   const char *recorded_root, const char *actual_root,
							   const char *mdpath, int64 snapshot_id);

/*
 * Walk the live entries of the snapshot `bound` resolved (#2113; the current
 * one without a selector) and hand each to `cb`. Takes the already-parsed
 * metadata.json `root` (so the file is read and parsed once per call), reads the
 * snapshot's manifest list and each manifest (opening both
 * through ice_open_path's path boundary).
 *
 * Removed entries (status 2) are skipped in both modes. When `collect_deletes`
 * is false (the lister), any delete manifest or delete file is refused loudly
 * (0A000). When true (the scan), position-delete (content 1) and
 * equality-delete (content 2) entries are passed to `cb` alongside data entries
 * (content 0). Either way a manifest content, entry content or entry status
 * outside the spec is refused as corrupt metadata (XX001). Does nothing when
 * the bound has no snapshot.
 */
static void
ice_walk_data_files(const char *path, JsonbContainer *root, const IceBound *bound,
					bool collect_deletes, IceDataFileCb cb, void *ctx,
					const PgColumnarObjStoreConfig *cfg)
{
	JsonbContainer *sc;
	int64		cur;
	ErrorContextCallback errcb;
	const char *recorded_root;
	char	   *actual_root;
	char	   *ml_path;
	uint8	   *mlbuf;
	int64		mllen;
	PgColumnarAvroManifestFile *mfs;
	int			nmf;
	int			mi;
	MemoryContext callerctx = CurrentMemoryContext;
	MemoryContext mctx;

	Assert(bound->resolved);
	sc = bound->snap;
	cur = bound->snapshot_id;
	if (sc == NULL)
		return;					/* no snapshot -> no data files */

	/* name the snapshot in any error below: under time travel it need not be
	 * the current one, and a garbage-collected manifest list is its usual end */
	errcb.callback = ice_snapshot_errcontext;
	errcb.arg = &cur;
	errcb.previous = error_context_stack;
	error_context_stack = &errcb;

	/* the recorded table root, and where the table actually sits now. For a
	 * local table the actual root is resolved with realpath once here so the
	 * files we open can be re-checked for containment against a symlink-resolved
	 * form. For a table in object storage there is no realpath/symlink notion:
	 * the actual root is the location derived lexically from the metadata URL,
	 * and containment is the lexical key-prefix check in ice_rebase. */
	recorded_root = ice_strip_scheme(ice_str_required(root, "location", path));
	if (PgColumnarPathIsRemote(ice_s3_alias(path)))
		actual_root = ice_actual_location(path);
	else
	{
		char	   *raw = ice_actual_location(path);
		char	   *real = realpath(raw, NULL);

		if (real == NULL)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("iceberg: could not resolve the table location of \"%s\": %m",
							path)));
		actual_root = pstrdup(real);
		free(real);
	}

	ml_path = ice_open_path(recorded_root, actual_root,
							ice_str_required(sc, "manifest-list", path),
							"manifest-list", path);
	mlbuf = ice_slurp_bin(ml_path, &mllen, cfg);
	mfs = PgColumnarAvroReadManifestList(mlbuf, mllen, ml_path, &nmf);

	/*
	 * Each manifest is read and decoded in a context of its own, reset when
	 * its entries have been handed on (#2434). The callbacks run in the
	 * caller's context and copy what they keep. Freeing only the raw buffer
	 * kept every decoded entry, 168 bytes and its strings, for the whole walk:
	 * a list naming one 5.5 MB manifest K times held K times 0.88 GB.
	 */
	mctx = AllocSetContextCreate(callerctx, "pgcolumnar iceberg manifest",
								 ALLOCSET_DEFAULT_SIZES);

	for (mi = 0; mi < nmf; mi++)
	{
		char	   *m_path;
		uint8	   *mbuf;
		int64		mlen;
		PgColumnarAvroManifestEntry *entries;
		int			ne;
		int			ei;

		CHECK_FOR_INTERRUPTS();

		/* the spec allows only 0 (data) and 1 (deletes); anything else is
		 * corrupt metadata, not a delete manifest */
		if (mfs[mi].content != 0 && mfs[mi].content != 1)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: manifest \"%s\" has invalid content %d",
							mfs[mi].manifest_path, mfs[mi].content)));

		/*
		 * The lister refuses a delete manifest that the manifest list says
		 * holds a live delete file (added or existing), without opening it.
		 * A rewrite or compaction that removed every old delete file leaves a
		 * delete manifest whose entries are all removed (status 2), with both
		 * counts 0; and a v1 list may carry no counts at all (read as 0).
		 * Either way the lister opens the manifest and refuses only a live
		 * entry, below (#1829).
		 */
		if (mfs[mi].content != 0 && !collect_deletes &&
			(int64) mfs[mi].added_files_count + mfs[mi].existing_files_count > 0)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("iceberg: snapshot " INT64_FORMAT " has delete files; reading tables with deletes is not supported",
							cur),
					 errdetail("Manifest \"%s\" has content %d (a delete manifest).",
							   mfs[mi].manifest_path, mfs[mi].content)));

		MemoryContextSwitchTo(mctx);
		m_path = ice_open_path(recorded_root, actual_root, mfs[mi].manifest_path,
							   "manifest", path);
		mbuf = ice_slurp_bin(m_path, &mlen, cfg);
		entries = PgColumnarAvroReadManifest(mbuf, mlen, m_path, &ne);
		MemoryContextSwitchTo(callerctx);

		for (ei = 0; ei < ne; ei++)
		{
			PgColumnarAvroManifestEntry *e = &entries[ei];

			CHECK_FOR_INTERRUPTS();

			/* the spec allows content 0 (data), 1 (position deletes) and 2
			 * (equality deletes), and status 0 (existing), 1 (added) and 2
			 * (deleted). Any other value is corrupt metadata: an unknown
			 * content was once taken for an equality delete, which dropped the
			 * file's rows with no error (#1823). */
			if (e->content < 0 || e->content > 2)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("iceberg: manifest entry \"%s\" has invalid content %d",
								e->file_path ? e->file_path : "(null)", e->content)));
			if (e->status < 0 || e->status > 2)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("iceberg: manifest entry \"%s\" has invalid status %d",
								e->file_path ? e->file_path : "(null)", e->status)));

			if (!collect_deletes)
			{
				/* the lister refuses any live delete file. A removed entry
				 * (status 2, DELETED) is a file this snapshot took out, such
				 * as the old file of a copy-on-write delete (#1791) or a
				 * delete file a rewrite removed (#1829): it is not live, so
				 * the lister skips it, as the scan does */
				if (e->content != 0 && e->status != 2)
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("iceberg: snapshot " INT64_FORMAT " has delete files; reading tables with deletes is not supported",
									cur),
							 errdetail("Entry \"%s\" has content %d, status %d.",
									   e->file_path, e->content, e->status)));
				if (e->status == 2)
					continue;
				/* a delete manifest holds delete files only; a live data
				 * entry in one is corrupt metadata, and listing it would
				 * trust a manifest the list calls a delete manifest */
				if (mfs[mi].content != 0)
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("iceberg: delete manifest \"%s\" holds a data file entry \"%s\"",
									mfs[mi].manifest_path,
									e->file_path ? e->file_path : "(null)")));
			}
			else
			{
				/* the scan skips removed entries; both delete kinds are
				 * collected and applied by the caller */
				if (e->status == 2)
					continue;
			}

			/* a manifest entry with no data-file path is corrupt metadata; refuse
			 * it here so neither consumer dereferences a NULL file_path (the scan
			 * pstrdup's it, the lister rebases it, the error path below prints it) */
			if (e->file_path == NULL)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("iceberg: a manifest entry in snapshot " INT64_FORMAT " has no data file path",
								cur)));

			/* resolve the data sequence number. A manifest whose entry schema
			 * has no sequence-number column at all is v1-shaped: the spec
			 * defaults every file's sequence number to 0, for every status.
			 * In a v2 manifest (the column exists) a null is inherited from
			 * the manifest ONLY for ADDED (status 1) entries; an EXISTING (0)
			 * or DELETED (2) entry must carry it explicitly, so a null there
			 * is corrupt metadata, not an inheritance -- inheriting the
			 * current (too-new) manifest number could wrongly keep a row a
			 * delete should have removed. */
			if (!e->has_sequence_number)
			{
				if (!e->has_sequence_field)
				{
					e->sequence_number = 0;
					e->has_sequence_number = true;
				}
				else if (e->status != 1)
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("iceberg: a status-%d manifest entry for \"%s\" has no sequence number",
									e->status, e->file_path)));
				else if (!mfs[mi].has_sequence_number)
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("iceberg: manifest \"%s\" has a null sequence number that an added entry for \"%s\" must inherit",
									mfs[mi].manifest_path, e->file_path)));
				else
				{
					e->sequence_number = mfs[mi].sequence_number;
					e->has_sequence_number = true;
				}
			}

			cb(ctx, e, &mfs[mi], recorded_root, actual_root, path, cur);
		}

		/* the raw buffer, the decoded entries and their strings */
		MemoryContextReset(mctx);
	}

	MemoryContextDelete(mctx);
	pfree(mlbuf);
	error_context_stack = errcb.previous;
}

/* iceberg_data_files callback: emit one row (path, format, record count,
 * partition) per data-file entry. The path is lexically rebased (the row is
 * reported, not opened here). */
typedef struct IceListCtx
{
	Tuplestorestate *tupstore;
	TupleDesc	tupdesc;
}			IceListCtx;

static void
ice_list_cb(void *ctx, PgColumnarAvroManifestEntry *e,
			const PgColumnarAvroManifestFile *mf,
			const char *recorded_root, const char *actual_root,
			const char *mdpath, int64 snapshot_id)
{
	IceListCtx *c = (IceListCtx *) ctx;
	Datum		values[ICE_FILE_NCOLS];
	bool		nulls[ICE_FILE_NCOLS];

	(void) mf;
	(void) snapshot_id;
	memset(nulls, false, sizeof(nulls));
	values[0] = PointerGetDatum(cstring_to_text(
								ice_rebase(recorded_root, actual_root,
										   e->file_path, "data-file", mdpath)));
	if (e->file_format != NULL)
		values[1] = PointerGetDatum(cstring_to_text(e->file_format));
	else
		nulls[1] = true;
	values[2] = Int64GetDatum(e->record_count);
	if (e->partition != NULL)
		values[3] = PointerGetDatum(cstring_to_text(e->partition));
	else
		nulls[3] = true;

	tuplestore_putvalues(c->tupstore, c->tupdesc, values, nulls);
}

PG_FUNCTION_INFO_V1(pgcolumnar_iceberg_data_files);

/*
 * pgcolumnar.iceberg_data_files(metadata_path text)
 *
 * List the live data files of the current snapshot: resolve the snapshot, read
 * its manifest list, then each manifest, and emit one row per data-file entry
 * (path, format, record count, partition). The recorded absolute paths are
 * rebased onto the table's actual location, so a relocated table reads. Zero
 * rows for a table with no current snapshot.
 *
 * Deletes are refused, not ignored: a snapshot that carries any delete manifest
 * (manifest_file.content != 0) or any delete-file entry (data_file.content != 0)
 * raises feature_not_supported (0A000). A reader that silently dropped deletes
 * would return rows the table says are gone. A removed entry (status 2, DELETED)
 * is a data file this snapshot took out, such as the file a copy-on-write delete
 * rewrote. It is not live, so it is skipped: neither listed nor refused (#1791).
 */
static Datum
ice_data_files(FunctionCallInfo fcinfo, const PgColumnarIceSnapshotSel *sel)
{
	char	   *path = text_to_cstring(PG_GETARG_TEXT_PP(0));
	IceListCtx	ctx;
	IceBound	b;
	JsonbContainer *root;

	ctx.tupstore = ice_srf_begin(fcinfo, &ctx.tupdesc);
	root = ice_load(path, NULL, sel, true, &b);
	ice_walk_data_files(path, root, &b, false, ice_list_cb, &ctx, NULL);
	return (Datum) 0;
}

Datum
pgcolumnar_iceberg_data_files(PG_FUNCTION_ARGS)
{
	return ice_data_files(fcinfo, NULL);
}

/*
 * The time-travel overloads (#2113): iceberg_data_files(metadata_path, snapshot_id
 * bigint | as_of timestamptz | ref text). Not STRICT, so that a NULL selector is
 * refused (22004) rather than quietly returning zero rows; a NULL path still
 * returns zero rows, as the STRICT one-argument form does.
 */
static Datum
ice_data_files_sel(FunctionCallInfo fcinfo, PgColumnarIceSelKind kind)
{
	PgColumnarIceSnapshotSel sel;

	if (PG_ARGISNULL(0))
		return ice_srf_none(fcinfo);
	PgColumnarIcebergSelFromArg(fcinfo, 1, kind, &sel);
	return ice_data_files(fcinfo, &sel);
}

PG_FUNCTION_INFO_V1(pgcolumnar_iceberg_data_files_snapshot_id);
PG_FUNCTION_INFO_V1(pgcolumnar_iceberg_data_files_as_of);
PG_FUNCTION_INFO_V1(pgcolumnar_iceberg_data_files_ref);

Datum
pgcolumnar_iceberg_data_files_snapshot_id(PG_FUNCTION_ARGS)
{
	return ice_data_files_sel(fcinfo, PGC_ICE_SEL_SNAPSHOT_ID);
}

Datum
pgcolumnar_iceberg_data_files_as_of(PG_FUNCTION_ARGS)
{
	return ice_data_files_sel(fcinfo, PGC_ICE_SEL_AS_OF);
}

Datum
pgcolumnar_iceberg_data_files_ref(PG_FUNCTION_ARGS)
{
	return ice_data_files_sel(fcinfo, PGC_ICE_SEL_REF);
}

/* Sum the live data files' record counts for a row estimate. Delete files are
 * ignored, so the count is a slight overestimate on a table with deletes, which
 * is the safe direction for a planner cardinality. collect_deletes is true so a
 * table that carries deletes is estimated rather than refused. */
static void
ice_estimate_cb(void *ctx, PgColumnarAvroManifestEntry *e,
				const PgColumnarAvroManifestFile *mf,
				const char *recorded_root, const char *actual_root,
				const char *mdpath, int64 snapshot_id)
{
	(void) mf;
	(void) recorded_root;
	(void) actual_root;
	(void) mdpath;
	(void) snapshot_id;
	if (e->content == 0)		/* a data file; deletes do not add rows */
		*(int64 *) ctx += e->record_count;
}

/*
 * A planner row estimate for the selected (by default the current) snapshot: the sum of the live data
 * files' record counts, read from the manifests. Zero for a table with no
 * current snapshot. Used by the foreign-data wrapper's GetForeignRelSize in
 * place of a constant guess.
 */
int64
PgColumnarIcebergEstimateRows(const char *path, const PgColumnarIceSnapshotSel *sel)
{
	IceBound	b;
	JsonbContainer *root = ice_load(path, NULL, sel, true, &b);
	int64		total = 0;

	ice_walk_data_files(path, root, &b, true, ice_estimate_cb, &total, NULL);
	return total;
}

/*
 * Locate the "fields" array of the bound schema in a parsed metadata.json: the
 * schema a time-travel selector resolved (see ice_resolve), or else the table's
 * current schema, the entry of "schemas" whose "schema-id" equals
 * "current-schema-id", or the v1 single top-level "schema" object.
 */
static JsonbContainer *
ice_bound_schema_fields(JsonbContainer *root, const char *path, const IceBound *b)
{
	JsonbValue *schemas = ice_field(root, "schemas");
	JsonbValue *curid = ice_field(root, "current-schema-id");
	JsonbValue *fields = NULL;
	int64		want;

	/*
	 * A time-travel read binds the schema its selector resolved (#2113). Only
	 * that schema: never a union of schemas, never a fallback by name to the
	 * current one, so a dropped column binds and a column added later is 42703.
	 */
	if (b != NULL && !b->schema_current)
	{
		JsonbContainer *sch = ice_schema_by_id(root, b->schema_id);

		if (sch == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: schema-id " INT64_FORMAT " is not in the schemas array of \"%s\"",
							b->schema_id, path)));
		fields = ice_field(sch, "fields");
		if (fields == NULL || fields->type != jbvBinary ||
			!JsonContainerIsArray(fields->val.binary.data))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("iceberg: schema " INT64_FORMAT " of \"%s\" has no fields",
							b->schema_id, path)));
		return fields->val.binary.data;
	}

	if (schemas != NULL && schemas->type == jbvBinary &&
		JsonContainerIsArray(schemas->val.binary.data) &&
		ice_num_int64(curid, &want))
	{
		JsonbContainer *arr = schemas->val.binary.data;
		uint32		ns = JsonContainerSize(arr);
		uint32		k;
		bool		matched = false;

		for (k = 0; k < ns; k++)
		{
			JsonbValue *s = getIthJsonbValueFromContainer(arr, k);
			int64		sid;

			if (s == NULL || s->type != jbvBinary)
				continue;
			if (ice_num_int64(ice_field(s->val.binary.data, "schema-id"), &sid) &&
				sid == want)
			{
				matched = true;
				fields = ice_field(s->val.binary.data, "fields");
				break;
			}
		}

		/*
		 * The table named a current schema its own "schemas" array omits.
		 * Refuse it as corruption rather than silently resolving to the
		 * deprecated top-level "schema", which would bind every column through a
		 * stale schema and misproject each row. Mirrors ice_current_snapshot's
		 * treatment of a dangling current-snapshot-id (#644).
		 */
		if (!matched)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: current-schema-id " INT64_FORMAT " in \"%s\" is not present in the schemas array",
							want, path)));
	}
	else						/* v1: a single top-level "schema" object */
	{
		JsonbValue *sch = ice_field(root, "schema");

		if (sch != NULL && sch->type == jbvBinary)
			fields = ice_field(sch->val.binary.data, "fields");
	}
	if (fields == NULL || fields->type != jbvBinary ||
		!JsonContainerIsArray(fields->val.binary.data))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("iceberg: \"%s\" has no current schema fields", path)));
	return fields->val.binary.data;
}

/*
 * Refuse a schema field that carries a non-null "initial-default" (#2087).
 * Format-version 3 lets a field added to an existing table name the value a
 * reader must return for it in data files written before it existed. This
 * reader does not apply that value: it would read those rows as null, and an
 * equality delete would compare them as null. So refuse the field instead of
 * returning wrong values. A null initial-default is the same as none.
 */
static void
ice_refuse_initial_default(JsonbContainer *field, const char *name)
{
	JsonbValue *def = ice_field(field, "initial-default");

	if (def != NULL && def->type != jbvNull)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("iceberg: field \"%s\" has an initial-default, which pgColumnar cannot apply",
						name),
				 errdetail("Rows in data files written before the field was added would read as null, not as the default.")));
}

/*
 * Nested columns (#2118): bind a struct, list or map field's declared
 * PostgreSQL type against the current schema, before any data file is opened.
 *
 * A struct reads into a composite whose attributes bind the struct's fields by
 * name (exact, case-sensitive), any subset in any order; a list into a
 * one-dimensional array of its element's mapping; a map into an array of a
 * composite whose two attributes are named exactly key and value. A leaf takes
 * the same types a top-level column does. The result says, per node, which
 * field id to bind in each data file.
 *
 * Refused here, from the schema alone, so no filter or pruning can turn a
 * refusal into rows: a declaration of the wrong kind or any domain (42804), an
 * attribute that names no field (42703), a field with an initial-default
 * (0A000, #2087), and two repeated levels on one path (0A000): PostgreSQL
 * arrays cannot hold ragged lists. The last is an unsupported shape, not a
 * declaration error, so a column the scan does not read (`needed` false, the
 * foreign table) is marked UNREAD instead (D5, Q6).
 */
static bool ice_nest_leaf_type_refused(const char *ictype, int ilen, Oid typid,
									   const char **itype, const char **declare);

#define ICE_NEST_TYPE_TEXT_DEPTH 6

/* the Iceberg type as text, "list<struct<v: list<int>>>", for messages */
static void
ice_type_text(JsonbValue *t, StringInfo buf, int depth)
{
	JsonbValue *k;

	check_stack_depth();
	if (t == NULL)
	{
		appendStringInfoString(buf, "?");
		return;
	}
	if (t->type == jbvString)
	{
		appendBinaryStringInfo(buf, t->val.string.val, t->val.string.len);
		return;
	}
	if (t->type != jbvBinary || depth > ICE_NEST_TYPE_TEXT_DEPTH)
	{
		appendStringInfoString(buf, "...");
		return;
	}
	k = ice_field(t->val.binary.data, "type");
	if (k == NULL || k->type != jbvString)
		appendStringInfoString(buf, "?");
	else if (k->val.string.len == 4 && strncmp(k->val.string.val, "list", 4) == 0)
	{
		appendStringInfoString(buf, "list<");
		ice_type_text(ice_field(t->val.binary.data, "element"), buf, depth + 1);
		appendStringInfoChar(buf, '>');
	}
	else if (k->val.string.len == 3 && strncmp(k->val.string.val, "map", 3) == 0)
	{
		appendStringInfoString(buf, "map<");
		ice_type_text(ice_field(t->val.binary.data, "key"), buf, depth + 1);
		appendStringInfoString(buf, ", ");
		ice_type_text(ice_field(t->val.binary.data, "value"), buf, depth + 1);
		appendStringInfoChar(buf, '>');
	}
	else
	{
		JsonbValue *fs = ice_field(t->val.binary.data, "fields");
		uint32		n = (fs != NULL && fs->type == jbvBinary &&
						 JsonContainerIsArray(fs->val.binary.data))
			? JsonContainerSize(fs->val.binary.data) : 0;
		uint32		j;

		appendStringInfoString(buf, "struct<");
		for (j = 0; j < n; j++)
		{
			JsonbValue *f = getIthJsonbValueFromContainer(fs->val.binary.data, j);
			JsonbValue *fn;

			if (f == NULL || f->type != jbvBinary)
				continue;
			if (j > 0)
				appendStringInfoString(buf, ", ");
			if (j >= 4)
			{
				appendStringInfoString(buf, "...");
				break;
			}
			fn = ice_field(f->val.binary.data, "name");
			if (fn != NULL && fn->type == jbvString)
				appendBinaryStringInfo(buf, fn->val.string.val, fn->val.string.len);
			appendStringInfoString(buf, ": ");
			ice_type_text(ice_field(f->val.binary.data, "type"), buf, depth + 1);
		}
		appendStringInfoChar(buf, '>');
	}
}

/* a required non-negative int id under key, or XX001 naming the node */
static int
ice_nest_id(JsonbContainer *c, const char *key, const char *npath)
{
	int64		v;

	if (!ice_num_int64(ice_field(c, key), &v) || v < 0 || v > PG_INT32_MAX)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: nested field \"%s\" has no valid \"%s\" in the table's schema",
						npath, key)));
	return (int) v;
}

static PgColumnarNestSpec *
ice_nest_new(PgColumnarNestKind kind, int fid, Oid typid, int32 typmod,
			 const char *npath, int nchild)
{
	PgColumnarNestSpec *sp = palloc0(sizeof(PgColumnarNestSpec));

	sp->kind = kind;
	sp->field_id = fid;
	sp->typid = typid;
	sp->typmod = typmod;
	sp->path = pstrdup(npath);
	sp->nchild = nchild;
	sp->child = palloc0(sizeof(PgColumnarNestSpec *) * Max(nchild, 1));
	return sp;
}

/*
 * The schema a refusal names (#2405): the table's current schema when the read
 * binds it, else the schema of the snapshot being read. The foreign table's pin
 * names even the current schema by id, so the id is compared as well. Metadata
 * with no readable current-schema-id (allowed in v1) says nothing about which
 * schema is current, so it counts as "the snapshot being read": deliberate.
 */
static bool
ice_bound_is_current_schema(JsonbContainer *root, const IceBound *b)
{
	int64		csid;

	if (b == NULL || b->schema_current)
		return true;
	return ice_num_int64(ice_field(root, "current-schema-id"), &csid) &&
		csid == b->schema_id;
}

#define ICE_SCHEMA_READ(current) \
	((current) ? "table's current schema" : "schema of the snapshot being read")

#define ICE_NEST_DECL_FAIL(npath, typid, ...) \
	ereport(ERROR, (errcode(ERRCODE_DATATYPE_MISMATCH), \
					errmsg("iceberg: nested field \"%s\" is declared %s, but %s", \
						   (npath), format_type_be(typid), __VA_ARGS__)))

/*
 * Build the bind tree for one node: `t` is its Iceberg type (a primitive's
 * type string or a nested type object), (typid, typmod) its declared type,
 * `fid` its field id. nrep counts the repeated levels above it. schema_current
 * says whether `t` comes from the table's current schema, for the refusal's
 * wording. Returns NULL (and sets *unread) only when a shape is refused and the
 * column is not read.
 */
static PgColumnarNestSpec *
ice_nest_build(JsonbValue *t, int fid, Oid typid, int32 typmod,
			   const char *col, const char *npath, int nrep, bool needed,
			   bool schema_current, bool *unread)
{
	JsonbValue *k;
	char	   *kind;

	check_stack_depth();

	/*
	 * No domain is applied by the reader at a nested node: heap_form_tuple and
	 * construct_md_array run no CHECK, so a violating value would come back.
	 * Refuse it, as a top-level domain column is refused (point 5).
	 */
	if (get_typtype(typid) == TYPTYPE_DOMAIN)
		ICE_NEST_DECL_FAIL(npath, typid,
						   "a domain cannot be read inside a nested column");

	if (t == NULL || (t->type != jbvString && t->type != jbvBinary))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: nested field \"%s\" has no valid type in the table's schema",
						npath)));

	if (t->type == jbvString)
	{
		const char *itype = NULL;
		const char *declare = NULL;

		if (OidIsValid(get_element_type(typid)) || type_is_rowtype(typid))
			ICE_NEST_DECL_FAIL(npath, typid,
							   psprintf("the Iceberg field is the primitive %.*s",
										t->val.string.len, t->val.string.val));
		if (ice_nest_leaf_type_refused(t->val.string.val, t->val.string.len, typid,
									   &itype, &declare))
			ereport(ERROR,
					(errcode(ERRCODE_DATATYPE_MISMATCH),
					 errmsg("iceberg: nested field \"%s\" has type %s, which cannot read the Iceberg type %s",
							npath, format_type_be(typid), itype),
					 errhint("Declare it as %s.", declare)));
		return ice_nest_new(PGC_NEST_PRIM, fid, typid, typmod, npath, 0);
	}

	k = ice_field(t->val.binary.data, "type");
	if (k == NULL || k->type != jbvString)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: nested field \"%s\" has a type object with no \"type\"",
						npath)));
	kind = pnstrdup(k->val.string.val, k->val.string.len);

	if (strcmp(kind, "struct") == 0)
	{
		JsonbValue *fs = ice_field(t->val.binary.data, "fields");
		JsonbContainer *fc;
		uint32		nf;
		TupleDesc	td;
		PgColumnarNestSpec *sp;
		int			a;

		if (get_typtype(typid) != TYPTYPE_COMPOSITE)
			ICE_NEST_DECL_FAIL(npath, typid,
							   "the Iceberg field is a struct, which reads into a composite type");
		if (fs == NULL || fs->type != jbvBinary || !JsonContainerIsArray(fs->val.binary.data))
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: struct \"%s\" has no fields array in the table's schema",
							npath)));
		fc = fs->val.binary.data;
		nf = JsonContainerSize(fc);
		td = lookup_rowtype_tupdesc(typid, typmod);
		sp = ice_nest_new(PGC_NEST_STRUCT, fid, typid, typmod, npath, td->natts);
		for (a = 0; a < td->natts; a++)
		{
			Form_pg_attribute fa = TupleDescAttr(td, a);
			const char *an = NameStr(fa->attname);
			JsonbContainer *found = NULL;
			char	   *cpath;
			uint32		j;

			if (fa->attisdropped)
				continue;
			for (j = 0; j < nf; j++)
			{
				JsonbValue *f = getIthJsonbValueFromContainer(fc, j);
				JsonbValue *fn;

				if (f == NULL || f->type != jbvBinary)
					continue;
				fn = ice_field(f->val.binary.data, "name");
				if (fn != NULL && fn->type == jbvString &&
					(int) strlen(an) == fn->val.string.len &&
					strncmp(an, fn->val.string.val, fn->val.string.len) == 0)
				{
					found = f->val.binary.data;
					break;
				}
			}
			cpath = psprintf("%s.%s", npath, an);
			if (found == NULL)
			{
				ReleaseTupleDesc(td);
				ereport(ERROR,
						(errcode(ERRCODE_UNDEFINED_COLUMN),
						 errmsg("iceberg: attribute \"%s\" of nested column \"%s\" is not a field of struct \"%s\" in the %s",
								an, col, npath, ICE_SCHEMA_READ(schema_current))));
			}
			ice_refuse_initial_default(found, cpath);
			sp->child[a] = ice_nest_build(ice_field(found, "type"),
										  ice_nest_id(found, "id", cpath),
										  fa->atttypid, fa->atttypmod, col, cpath,
										  nrep, needed, schema_current, unread);
			if (sp->child[a] == NULL)
			{
				ReleaseTupleDesc(td);
				return NULL;
			}
		}
		ReleaseTupleDesc(td);
		return sp;
	}

	if (strcmp(kind, "list") == 0 || strcmp(kind, "map") == 0)
	{
		bool		ismap = (kind[0] == 'm');
		Oid			elemtype = get_element_type(typid);
		PgColumnarNestSpec *sp;

		/*
		 * A second repeated level on this path (D2, D5): a list or map inside a
		 * list or map. Decided before this node's declaration is looked at, so
		 * a column the scan does not read is never refused for it.
		 */
		if (nrep >= 1)
		{
			StringInfoData buf;

			if (!needed)
			{
				*unread = true;
				return NULL;
			}
			initStringInfo(&buf);
			ice_type_text(t, &buf, 0);
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("iceberg: column \"%s\" nests two repeated levels: \"%s\" is %s inside a list or map; PostgreSQL arrays cannot hold ragged lists",
							col, npath, buf.data),
					 errhint("Leave the column out of the column definition list, or project only the other columns.")));
		}
		if (!OidIsValid(elemtype))
			ICE_NEST_DECL_FAIL(npath, typid, ismap
							   ? "the Iceberg field is a map, which reads into an array of a composite type with attributes key and value"
							   : "the Iceberg field is a list, which reads into an array");
		if (!ismap)
		{
			int			eid = ice_nest_id(t->val.binary.data, "element-id", npath);
			char	   *epath = psprintf("%s.element", npath);

			sp = ice_nest_new(PGC_NEST_LIST, fid, typid, typmod, npath, 1);
			sp->child[0] = ice_nest_build(ice_field(t->val.binary.data, "element"), eid,
										  elemtype, typmod, col, epath, nrep + 1,
										  needed, schema_current, unread);
			return sp->child[0] == NULL ? NULL : sp;
		}
		else
		{
			TupleDesc	td;
			int			ka = -1;
			int			va = -1;
			int			nlive = 0;
			int			a;
			int			kid = ice_nest_id(t->val.binary.data, "key-id", npath);
			int			vid = ice_nest_id(t->val.binary.data, "value-id", npath);
			Oid			kt = InvalidOid,
						vt = InvalidOid;
			int32		km = -1,
						vm = -1;

			if (get_typtype(elemtype) != TYPTYPE_COMPOSITE)
				ICE_NEST_DECL_FAIL(npath, typid,
								   "the Iceberg field is a map, which reads into an array of a composite type with attributes key and value");
			td = lookup_rowtype_tupdesc(elemtype, -1);
			for (a = 0; a < td->natts; a++)
			{
				Form_pg_attribute fa = TupleDescAttr(td, a);

				if (fa->attisdropped)
					continue;
				nlive++;
				if (strcmp(NameStr(fa->attname), "key") == 0)
				{
					ka = a;
					kt = fa->atttypid;
					km = fa->atttypmod;
				}
				else if (strcmp(NameStr(fa->attname), "value") == 0)
				{
					va = a;
					vt = fa->atttypid;
					vm = fa->atttypmod;
				}
			}
			ReleaseTupleDesc(td);
			if (ka < 0 || va < 0 || nlive != 2)
				ICE_NEST_DECL_FAIL(npath, typid,
								   "a map reads into an array of a composite type with exactly two attributes, named key and value");
			sp = ice_nest_new(PGC_NEST_MAP, fid, typid, typmod, npath, 2);
			sp->key_attno = ka;
			sp->value_attno = va;
			sp->child[0] = ice_nest_build(ice_field(t->val.binary.data, "key"), kid,
										  kt, km, col, psprintf("%s.key", npath),
										  nrep + 1, needed, schema_current, unread);
			if (sp->child[0] == NULL)
				return NULL;
			sp->child[1] = ice_nest_build(ice_field(t->val.binary.data, "value"), vid,
										  vt, vm, col, psprintf("%s.value", npath),
										  nrep + 1, needed, schema_current, unread);
			return sp->child[1] == NULL ? NULL : sp;
		}
	}

	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("iceberg: nested field \"%s\" has type %s, which pgColumnar cannot read",
					npath, kind)));
	return NULL;
}

/*
 * The bind tree for top-level column `col`, whose field in the bound schema is
 * f (schema_current: that schema is the table's current one). A column the scan
 * does not read whose shape is refused gets an UNREAD node.
 */
static PgColumnarNestSpec *
ice_nest_column(JsonbContainer *f, int fid, Form_pg_attribute att, bool needed,
				bool schema_current)
{
	bool		unread = false;
	const char *col = NameStr(att->attname);
	PgColumnarNestSpec *sp;

	sp = ice_nest_build(ice_field(f, "type"), fid, att->atttypid, att->atttypmod,
						col, col, 0, needed, schema_current, &unread);
	if (sp == NULL)
	{
		Assert(unread);
		sp = ice_nest_new(PGC_NEST_UNREAD, fid, att->atttypid, att->atttypmod, col, 0);
	}
	return sp;
}

/*
 * Build the field id to bind each output column to, by matching the output
 * column name to a field in the table's current schema. Returns a palloc'd array
 * of one id per non-dropped attribute, in attribute order; *nout is its length.
 * A column name absent from the schema is an error. Name matching is exact and
 * case-sensitive against the schema (quote a mixed-case name in the column
 * definition list to preserve its case).
 *
 * A field whose type is nested -- a struct, list or map, written as a JSON
 * object rather than a primitive's type string -- binds through its declared
 * type (#2118, ice_nest_column): *nested_out gets, parallel to the ids, the
 * column's bind tree, or NULL for a primitive column. needTop (indexed by
 * attribute, or NULL for all) says which columns the scan reads: only a read
 * column is refused for an unsupported shape.
 */
static int *
ice_field_ids_for_columns(JsonbContainer *root, TupleDesc tupdesc,
						  const char *path, const IceBound *bound, int *nout,
						  const bool *needTop, PgColumnarNestSpec ***nested_out)
{
	PgColumnarNestSpec **nested;
	JsonbContainer *fieldsc = ice_bound_schema_fields(root, path, bound);
	uint32		nf = JsonContainerSize(fieldsc);
	bool		schema_current = ice_bound_is_current_schema(root, bound);
	int			natts = tupdesc->natts;
	int		   *ids;
	int			outn = 0;
	int			i;

	for (i = 0; i < natts; i++)
		if (!TupleDescAttr(tupdesc, i)->attisdropped)
			outn++;
	ids = (int *) palloc(sizeof(int) * Max(outn, 1));
	nested = (PgColumnarNestSpec **) palloc0(sizeof(PgColumnarNestSpec *) * Max(outn, 1));
	*nout = 0;

	for (i = 0; i < natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);
		const char *nm;
		int			found = -1;
		uint32		j;

		if (att->attisdropped)
			continue;
		nm = NameStr(att->attname);
		for (j = 0; j < nf; j++)
		{
			JsonbValue *f = getIthJsonbValueFromContainer(fieldsc, j);
			JsonbValue *fn;
			int64		fid;

			if (f == NULL || f->type != jbvBinary)
				continue;
			fn = ice_field(f->val.binary.data, "name");
			if (fn == NULL || fn->type != jbvString)
				continue;
			if ((int) strlen(nm) == fn->val.string.len &&
				strncmp(nm, fn->val.string.val, fn->val.string.len) == 0)
			{
				JsonbValue *ft = ice_field(f->val.binary.data, "type");

				ice_refuse_initial_default(f->val.binary.data, nm);
				fid = ice_schema_field_id(f->val.binary.data,
										  fn->val.string.val, fn->val.string.len);
				if (fid >= 0)
					found = (int) fid;
				if (fid >= 0 && ft != NULL && ft->type == jbvBinary)
					nested[*nout] = ice_nest_column(f->val.binary.data, found, att,
													needTop == NULL || needTop[i],
													schema_current);
				break;
			}
		}
		if (found < 0)
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_COLUMN),
					 errmsg("iceberg: output column \"%s\" is not a field in the %s",
							nm, ICE_SCHEMA_READ(schema_current))));
		ids[(*nout)++] = found;
	}
	*nested_out = nested;
	return ids;
}

/* find the schema field id of a column by name, or -1 */
static int64
ice_field_id_by_name(JsonbContainer *fieldsc, uint32 nf, const char *nm)
{
	uint32		j;

	for (j = 0; j < nf; j++)
	{
		JsonbValue *sf = getIthJsonbValueFromContainer(fieldsc, j);
		JsonbValue *sfn;

		if (sf == NULL || sf->type != jbvBinary)
			continue;
		sfn = ice_field(sf->val.binary.data, "name");
		if (sfn == NULL || sfn->type != jbvString)
			continue;
		if ((int) strlen(nm) == sfn->val.string.len &&
			strncmp(nm, sfn->val.string.val, sfn->val.string.len) == 0)
			return ice_schema_field_id(sf->val.binary.data,
									   sfn->val.string.val, sfn->val.string.len);
	}
	return -1;
}

/*
 * Whether the current-schema field named `nm` is a timestamp of the OTHER kind
 * than the PostgreSQL column `typid` (timestamp vs timestamptz, any unit). The
 * reader converts such a column's rows as PostgreSQL's casts do, in the session
 * zone (#1706), but the writer computed its temporal partition cells in the
 * source's own kind, so those cells do not bound the converted rows.
 */
static bool
ice_field_timestamp_kind_differs(JsonbContainer *fieldsc, uint32 nf,
								 const char *nm, Oid typid)
{
	uint32		j;

	if (typid != TIMESTAMPOID && typid != TIMESTAMPTZOID)
		return false;
	for (j = 0; j < nf; j++)
	{
		JsonbValue *sf = getIthJsonbValueFromContainer(fieldsc, j);
		JsonbValue *v;
		bool		src_tz;

		if (sf == NULL || sf->type != jbvBinary)
			continue;
		v = ice_field(sf->val.binary.data, "name");
		if (v == NULL || v->type != jbvString ||
			(int) strlen(nm) != v->val.string.len ||
			strncmp(nm, v->val.string.val, v->val.string.len) != 0)
			continue;
		v = ice_field(sf->val.binary.data, "type");
		if (v == NULL || v->type != jbvString)
			return false;
		if (v->val.string.len >= 11 &&
			strncmp(v->val.string.val, "timestamptz", 11) == 0)
			src_tz = true;
		else if (v->val.string.len >= 9 &&
				 strncmp(v->val.string.val, "timestamp", 9) == 0)
			src_tz = false;
		else
			return false;
		return src_tz != (typid == TIMESTAMPTZOID);
	}
	return false;
}

/*
 * Whether the current-schema field named `nm` has the primitive type `want`
 * exactly ("int", "long", "boolean", "string"). A nested field's type is an
 * object, never a string, so it matches nothing.
 */
static bool
ice_field_type_is(JsonbContainer *fieldsc, uint32 nf, const char *nm,
				  const char *want)
{
	uint32		j;

	for (j = 0; j < nf; j++)
	{
		JsonbValue *sf = getIthJsonbValueFromContainer(fieldsc, j);
		JsonbValue *v;

		if (sf == NULL || sf->type != jbvBinary)
			continue;
		v = ice_field(sf->val.binary.data, "name");
		if (v == NULL || v->type != jbvString ||
			(int) strlen(nm) != v->val.string.len ||
			strncmp(nm, v->val.string.val, v->val.string.len) != 0)
			continue;
		v = ice_field(sf->val.binary.data, "type");
		return v != NULL && v->type == jbvString &&
			(int) strlen(want) == v->val.string.len &&
			strncmp(want, v->val.string.val, v->val.string.len) == 0;
	}
	return false;
}

/*
 * Whether the FDW may read the field's bounds or bucket the way it reads an
 * integer, boolean or string column's (#2086). Iceberg writes an int, long or
 * boolean bound as little-endian bytes, and hashes an int or long for bucket[N]
 * as an 8-byte long. It writes a decimal's bound as the unscaled value in
 * big-endian two's complement, and hashes those bytes. The reader lets an int or
 * bigint column read a decimal stored as Parquet INT32 or INT64, so the
 * PostgreSQL type alone cannot tell the two apart. `forBucket` asks about the
 * bucket hash, which also covers a text column over an Iceberg string; without
 * it, about the bounds of an int2, int4, int8 or bool column.
 */
static bool
ice_field_prunes_as_column_type(JsonbContainer *fieldsc, uint32 nf,
								const char *nm, Oid typid, bool forBucket)
{
	switch (typid)
	{
		case INT2OID:
		case INT4OID:
		case INT8OID:
			return ice_field_type_is(fieldsc, nf, nm, "int") ||
				ice_field_type_is(fieldsc, nf, nm, "long");
		case BOOLOID:
			return !forBucket && ice_field_type_is(fieldsc, nf, nm, "boolean");
		case TEXTOID:
		case VARCHAROID:
			return forBucket && ice_field_type_is(fieldsc, nf, nm, "string");
		default:
			return false;
	}
}

/*
 * Map the current partition spec's IDENTITY fields to foreign-table columns, for
 * FDW pruning. On return *out_attno[k] is the 1-based attno of the table column
 * an identity partition field at partition-tuple position k maps to (0 when the
 * field is a non-identity transform, or its source column is not in the table);
 * *out_npos is the number of partition fields in the current spec; *out_specid
 * is the current (default) spec id. A file whose own spec_id differs from
 * *out_specid must not be pruned with this map (partition evolution). The caller
 * frees nothing (palloc'd in the current context). Reads the metadata once.
 */
void
PgColumnarIcebergIdentityPartMap(const char *path,
								 const PgColumnarIceSnapshotSel *sel,
								 const PgColumnarObjStoreConfig *cfg,
								 TupleDesc tupdesc,
								 int **out_attno, int *out_npos, int32 *out_specid)
{
	IceBound	bound;
	JsonbContainer *root = ice_load(path, cfg, sel, false, &bound);
	JsonbContainer *fieldsc = ice_bound_schema_fields(root, path, &bound);
	uint32		nf = JsonContainerSize(fieldsc);
	JsonbValue *specs;
	JsonbContainer *specfields = NULL;
	uint32		nspec = 0;
	uint32		k;
	int64		defspec = 0;
	int		   *attno;

	*out_attno = NULL;
	*out_npos = 0;
	*out_specid = 0;

	defspec = ice_default_spec_id(root, path);
	*out_specid = (int32) defspec;

	specs = ice_field(root, "partition-specs");
	if (specs != NULL && specs->type == jbvBinary &&
		JsonContainerIsArray(specs->val.binary.data))
	{
		uint32		ns = JsonContainerSize(specs->val.binary.data);
		uint32		i;

		for (i = 0; i < ns; i++)
		{
			JsonbValue *sp = getIthJsonbValueFromContainer(specs->val.binary.data, i);
			JsonbValue *sid;
			JsonbValue *flds;
			int64		sv;

			if (sp == NULL || sp->type != jbvBinary)
				continue;
			sid = ice_field(sp->val.binary.data, "spec-id");
			if (sid == NULL || !ice_num_int64(sid, &sv) || sv != defspec)
				continue;
			flds = ice_field(sp->val.binary.data, "fields");
			if (flds != NULL && flds->type == jbvBinary &&
				JsonContainerIsArray(flds->val.binary.data))
			{
				specfields = flds->val.binary.data;
				nspec = JsonContainerSize(specfields);
			}
			break;
		}
	}
	if (specfields == NULL || nspec == 0)
		return;					/* unpartitioned: nothing to prune */

	attno = (int *) palloc0(sizeof(int) * nspec);
	for (k = 0; k < nspec; k++)
	{
		JsonbValue *f = getIthJsonbValueFromContainer(specfields, k);
		JsonbValue *tr;
		JsonbValue *src;
		int64		srcid;
		int			a;

		if (f == NULL || f->type != jbvBinary)
			continue;
		tr = ice_field(f->val.binary.data, "transform");
		if (tr == NULL || tr->type != jbvString ||
			tr->val.string.len != 8 ||
			strncmp(tr->val.string.val, "identity", 8) != 0)
			continue;			/* only identity is prunable in this increment */
		src = ice_field(f->val.binary.data, "source-id");
		if (src == NULL || !ice_num_int64(src, &srcid))
			continue;
		for (a = 0; a < tupdesc->natts; a++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, a);

			if (att->attisdropped)
				continue;
			if (ice_field_id_by_name(fieldsc, nf, NameStr(att->attname)) == srcid)
			{
				attno[k] = a + 1;
				break;
			}
		}
	}
	*out_attno = attno;
	*out_npos = (int) nspec;
}

/*
 * Map the current partition spec's BUCKET[N] fields to foreign-table columns, for
 * FDW bucket pruning. For each bucket field: *out_pos[i] its partition-tuple
 * position, *out_attno[i] the source column's attno (0 if absent), *out_n[i] the
 * bucket count N. *out_count is the number of bucket fields. A file with a
 * different spec_id must not be pruned with this map (the caller checks spec id).
 */
void
PgColumnarIcebergBucketMap(const char *path, const PgColumnarIceSnapshotSel *sel, const PgColumnarObjStoreConfig *cfg,
						   TupleDesc tupdesc, int **out_pos, int **out_attno,
						   int **out_n, int *out_count, int32 *out_specid)
{
	IceBound	bound;
	JsonbContainer *root = ice_load(path, cfg, sel, false, &bound);
	JsonbContainer *fieldsc = ice_bound_schema_fields(root, path, &bound);
	uint32		nf = JsonContainerSize(fieldsc);
	JsonbValue *specs;
	JsonbContainer *specfields = NULL;
	uint32		nspec = 0;
	uint32		k;
	int64		defspec = 0;
	int		   *pos;
	int		   *attno;
	int		   *nn;
	int			cnt = 0;

	*out_pos = NULL;
	*out_attno = NULL;
	*out_n = NULL;
	*out_count = 0;
	*out_specid = 0;

	defspec = ice_default_spec_id(root, path);
	*out_specid = (int32) defspec;

	specs = ice_field(root, "partition-specs");
	if (specs != NULL && specs->type == jbvBinary &&
		JsonContainerIsArray(specs->val.binary.data))
	{
		uint32		ns = JsonContainerSize(specs->val.binary.data);
		uint32		i;

		for (i = 0; i < ns; i++)
		{
			JsonbValue *sp = getIthJsonbValueFromContainer(specs->val.binary.data, i);
			JsonbValue *sid;
			JsonbValue *flds;
			int64		sv;

			if (sp == NULL || sp->type != jbvBinary)
				continue;
			sid = ice_field(sp->val.binary.data, "spec-id");
			if (sid == NULL || !ice_num_int64(sid, &sv) || sv != defspec)
				continue;
			flds = ice_field(sp->val.binary.data, "fields");
			if (flds != NULL && flds->type == jbvBinary &&
				JsonContainerIsArray(flds->val.binary.data))
			{
				specfields = flds->val.binary.data;
				nspec = JsonContainerSize(specfields);
			}
			break;
		}
	}
	if (specfields == NULL || nspec == 0)
		return;

	pos = (int *) palloc(sizeof(int) * nspec);
	attno = (int *) palloc(sizeof(int) * nspec);
	nn = (int *) palloc(sizeof(int) * nspec);
	for (k = 0; k < nspec; k++)
	{
		JsonbValue *f = getIthJsonbValueFromContainer(specfields, k);
		JsonbValue *tr;
		JsonbValue *src;
		int64		srcid;
		int			N;
		char	   *ts;
		int			a;

		if (f == NULL || f->type != jbvBinary)
			continue;
		tr = ice_field(f->val.binary.data, "transform");
		if (tr == NULL || tr->type != jbvString)
			continue;
		/* the transform name for a bucket is "bucket[N]" */
		if (tr->val.string.len < 8 ||
			strncmp(tr->val.string.val, "bucket[", 7) != 0)
			continue;
		ts = pnstrdup(tr->val.string.val, tr->val.string.len);
		N = atoi(ts + 7);		/* the digits after "bucket[" */
		if (N <= 0)
			continue;
		src = ice_field(f->val.binary.data, "source-id");
		if (src == NULL || !ice_num_int64(src, &srcid))
			continue;
		for (a = 0; a < tupdesc->natts; a++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, a);

			if (att->attisdropped)
				continue;
			if (ice_field_id_by_name(fieldsc, nf, NameStr(att->attname)) == srcid)
			{
				/* a decimal hashes its bytes, not the int the column reads */
				if (!ice_field_prunes_as_column_type(fieldsc, nf,
													 NameStr(att->attname),
													 att->atttypid, true))
					break;
				pos[cnt] = (int) k;
				attno[cnt] = a + 1;
				nn[cnt] = N;
				cnt++;
				break;
			}
		}
	}
	*out_pos = pos;
	*out_attno = attno;
	*out_n = nn;
	*out_count = cnt;
}

/*
 * Map the current spec's TRUNCATE[W] fields to columns, for FDW truncate
 * pruning. Same shape as the bucket map: per truncate field its partition-tuple
 * position (*out_pos), source column attno (*out_attno), width W (*out_w);
 * *out_count fields; *out_specid the current spec id.
 */
void
PgColumnarIcebergTruncateMap(const char *path, const PgColumnarIceSnapshotSel *sel, const PgColumnarObjStoreConfig *cfg,
							 TupleDesc tupdesc, int **out_pos, int **out_attno,
							 int **out_w, int *out_count, int32 *out_specid)
{
	IceBound	bound;
	JsonbContainer *root = ice_load(path, cfg, sel, false, &bound);
	JsonbContainer *fieldsc = ice_bound_schema_fields(root, path, &bound);
	uint32		nf = JsonContainerSize(fieldsc);
	JsonbValue *specs;
	JsonbContainer *specfields = NULL;
	uint32		nspec = 0;
	uint32		k;
	int64		defspec = 0;
	int		   *pos;
	int		   *attno;
	int		   *ww;
	int			cnt = 0;

	*out_pos = NULL;
	*out_attno = NULL;
	*out_w = NULL;
	*out_count = 0;
	*out_specid = 0;

	defspec = ice_default_spec_id(root, path);
	*out_specid = (int32) defspec;

	specs = ice_field(root, "partition-specs");
	if (specs != NULL && specs->type == jbvBinary &&
		JsonContainerIsArray(specs->val.binary.data))
	{
		uint32		ns = JsonContainerSize(specs->val.binary.data);
		uint32		i;

		for (i = 0; i < ns; i++)
		{
			JsonbValue *sp = getIthJsonbValueFromContainer(specs->val.binary.data, i);
			JsonbValue *sid;
			JsonbValue *flds;
			int64		sv;

			if (sp == NULL || sp->type != jbvBinary)
				continue;
			sid = ice_field(sp->val.binary.data, "spec-id");
			if (sid == NULL || !ice_num_int64(sid, &sv) || sv != defspec)
				continue;
			flds = ice_field(sp->val.binary.data, "fields");
			if (flds != NULL && flds->type == jbvBinary &&
				JsonContainerIsArray(flds->val.binary.data))
			{
				specfields = flds->val.binary.data;
				nspec = JsonContainerSize(specfields);
			}
			break;
		}
	}
	if (specfields == NULL || nspec == 0)
		return;

	pos = (int *) palloc(sizeof(int) * nspec);
	attno = (int *) palloc(sizeof(int) * nspec);
	ww = (int *) palloc(sizeof(int) * nspec);
	for (k = 0; k < nspec; k++)
	{
		JsonbValue *f = getIthJsonbValueFromContainer(specfields, k);
		JsonbValue *tr;
		JsonbValue *src;
		int64		srcid;
		int			W;
		char	   *ts;
		int			a;

		if (f == NULL || f->type != jbvBinary)
			continue;
		tr = ice_field(f->val.binary.data, "transform");
		if (tr == NULL || tr->type != jbvString ||
			tr->val.string.len < 10 ||
			strncmp(tr->val.string.val, "truncate[", 9) != 0)
			continue;
		ts = pnstrdup(tr->val.string.val, tr->val.string.len);
		W = atoi(ts + 9);		/* the digits after "truncate[" */
		if (W <= 0)
			continue;
		src = ice_field(f->val.binary.data, "source-id");
		if (src == NULL || !ice_num_int64(src, &srcid))
			continue;
		for (a = 0; a < tupdesc->natts; a++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, a);

			if (att->attisdropped)
				continue;
			if (ice_field_id_by_name(fieldsc, nf, NameStr(att->attname)) == srcid)
			{
				pos[cnt] = (int) k;
				attno[cnt] = a + 1;
				ww[cnt] = W;
				cnt++;
				break;
			}
		}
	}
	*out_pos = pos;
	*out_attno = attno;
	*out_w = ww;
	*out_count = cnt;
}

/*
 * Map the current spec's day() fields to columns for FDW temporal pruning: per
 * day() field its partition-tuple position (*out_pos) and source column attno
 * (*out_attno); *out_count fields; *out_specid the current spec id. The stored
 * cell is the day as an int (days since the 1970 epoch), one date per file.
 */
void
PgColumnarIcebergDayMap(const char *path, const PgColumnarIceSnapshotSel *sel, const PgColumnarObjStoreConfig *cfg,
						TupleDesc tupdesc, int **out_pos, int **out_attno,
						int *out_count, int32 *out_specid)
{
	IceBound	bound;
	JsonbContainer *root = ice_load(path, cfg, sel, false, &bound);
	JsonbContainer *fieldsc = ice_bound_schema_fields(root, path, &bound);
	uint32		nf = JsonContainerSize(fieldsc);
	JsonbValue *specs;
	JsonbContainer *specfields = NULL;
	uint32		nspec = 0;
	uint32		k;
	int64		defspec = 0;
	int		   *pos;
	int		   *attno;
	int			cnt = 0;

	*out_pos = NULL;
	*out_attno = NULL;
	*out_count = 0;
	*out_specid = 0;

	defspec = ice_default_spec_id(root, path);
	*out_specid = (int32) defspec;

	specs = ice_field(root, "partition-specs");
	if (specs != NULL && specs->type == jbvBinary &&
		JsonContainerIsArray(specs->val.binary.data))
	{
		uint32		ns = JsonContainerSize(specs->val.binary.data);
		uint32		i;

		for (i = 0; i < ns; i++)
		{
			JsonbValue *sp = getIthJsonbValueFromContainer(specs->val.binary.data, i);
			JsonbValue *sid;
			JsonbValue *flds;
			int64		sv;

			if (sp == NULL || sp->type != jbvBinary)
				continue;
			sid = ice_field(sp->val.binary.data, "spec-id");
			if (sid == NULL || !ice_num_int64(sid, &sv) || sv != defspec)
				continue;
			flds = ice_field(sp->val.binary.data, "fields");
			if (flds != NULL && flds->type == jbvBinary &&
				JsonContainerIsArray(flds->val.binary.data))
			{
				specfields = flds->val.binary.data;
				nspec = JsonContainerSize(specfields);
			}
			break;
		}
	}
	if (specfields == NULL || nspec == 0)
		return;

	pos = (int *) palloc(sizeof(int) * nspec);
	attno = (int *) palloc(sizeof(int) * nspec);
	for (k = 0; k < nspec; k++)
	{
		JsonbValue *f = getIthJsonbValueFromContainer(specfields, k);
		JsonbValue *tr;
		JsonbValue *src;
		int64		srcid;
		int			a;

		if (f == NULL || f->type != jbvBinary)
			continue;
		tr = ice_field(f->val.binary.data, "transform");
		if (tr == NULL || tr->type != jbvString ||
			tr->val.string.len != 3 ||
			strncmp(tr->val.string.val, "day", 3) != 0)
			continue;
		src = ice_field(f->val.binary.data, "source-id");
		if (src == NULL || !ice_num_int64(src, &srcid))
			continue;
		for (a = 0; a < tupdesc->natts; a++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, a);

			if (att->attisdropped)
				continue;
			if (ice_field_id_by_name(fieldsc, nf, NameStr(att->attname)) == srcid)
			{
				pos[cnt] = (int) k;
				attno[cnt] = a + 1;
				cnt++;
				break;
			}
		}
	}
	*out_pos = pos;
	*out_attno = attno;
	*out_count = cnt;
}

/*
 * Like PgColumnarIcebergDayMap, but for an arbitrary order-preserving temporal
 * transform named `transform` ("year", "month", "day", or "hour"). Returns the
 * default spec's partition-cell positions and 1-based source attnos for the
 * fields carrying that transform. The FDW routes each mapped field by its source
 * column type: the coarse temporal compiler handles the timestamp cases, the
 * exact day() compiler handles a day() on a date. A field whose source is a
 * timestamp of the other kind than its column (timestamp vs timestamptz) is left
 * out, so nothing prunes on it: its cells are in the source's kind, its rows are
 * converted in the session zone (#1706).
 */
void
PgColumnarIcebergTemporalMap(const char *path, const PgColumnarIceSnapshotSel *sel, const PgColumnarObjStoreConfig *cfg,
							 TupleDesc tupdesc, const char *transform,
							 int **out_pos, int **out_attno, int *out_count,
							 int32 *out_specid)
{
	IceBound	bound;
	JsonbContainer *root = ice_load(path, cfg, sel, false, &bound);
	JsonbContainer *fieldsc = ice_bound_schema_fields(root, path, &bound);
	uint32		nf = JsonContainerSize(fieldsc);
	int			trlen = (int) strlen(transform);
	JsonbValue *specs;
	JsonbContainer *specfields = NULL;
	uint32		nspec = 0;
	uint32		k;
	int64		defspec = 0;
	int		   *pos;
	int		   *attno;
	int			cnt = 0;

	*out_pos = NULL;
	*out_attno = NULL;
	*out_count = 0;
	*out_specid = 0;

	defspec = ice_default_spec_id(root, path);
	*out_specid = (int32) defspec;

	specs = ice_field(root, "partition-specs");
	if (specs != NULL && specs->type == jbvBinary &&
		JsonContainerIsArray(specs->val.binary.data))
	{
		uint32		ns = JsonContainerSize(specs->val.binary.data);
		uint32		i;

		for (i = 0; i < ns; i++)
		{
			JsonbValue *sp = getIthJsonbValueFromContainer(specs->val.binary.data, i);
			JsonbValue *sid;
			JsonbValue *flds;
			int64		sv;

			if (sp == NULL || sp->type != jbvBinary)
				continue;
			sid = ice_field(sp->val.binary.data, "spec-id");
			if (sid == NULL || !ice_num_int64(sid, &sv) || sv != defspec)
				continue;
			flds = ice_field(sp->val.binary.data, "fields");
			if (flds != NULL && flds->type == jbvBinary &&
				JsonContainerIsArray(flds->val.binary.data))
			{
				specfields = flds->val.binary.data;
				nspec = JsonContainerSize(specfields);
			}
			break;
		}
	}
	if (specfields == NULL || nspec == 0)
		return;

	pos = (int *) palloc(sizeof(int) * nspec);
	attno = (int *) palloc(sizeof(int) * nspec);
	for (k = 0; k < nspec; k++)
	{
		JsonbValue *f = getIthJsonbValueFromContainer(specfields, k);
		JsonbValue *tr;
		JsonbValue *src;
		int64		srcid;
		int			a;

		if (f == NULL || f->type != jbvBinary)
			continue;
		tr = ice_field(f->val.binary.data, "transform");
		if (tr == NULL || tr->type != jbvString ||
			tr->val.string.len != trlen ||
			strncmp(tr->val.string.val, transform, trlen) != 0)
			continue;
		src = ice_field(f->val.binary.data, "source-id");
		if (src == NULL || !ice_num_int64(src, &srcid))
			continue;
		for (a = 0; a < tupdesc->natts; a++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, a);

			if (att->attisdropped)
				continue;
			if (ice_field_id_by_name(fieldsc, nf, NameStr(att->attname)) == srcid)
			{
				/* the cells are in the source's kind, the rows in the column's */
				if (ice_field_timestamp_kind_differs(fieldsc, nf,
													 NameStr(att->attname),
													 att->atttypid))
					break;
				pos[cnt] = (int) k;
				attno[cnt] = a + 1;
				cnt++;
				break;
			}
		}
	}
	*out_pos = pos;
	*out_attno = attno;
	*out_count = cnt;
}

/*
 * Return, for each column of `tupdesc`, the current-schema field id of the
 * column with that name, for FDW metrics pruning that keys a data file's bounds
 * by field id. palloc'd, length natts. It is 0 when the table has no such
 * column, and 0 when the field's bounds cannot be read as the column's type: an
 * int column over a decimal stored as Parquet INT32 has big-endian bounds that
 * would decode as wrong integers and prune a file that matches (#2086).
 */
int *
PgColumnarIcebergColumnFieldIds(const char *path,
								const PgColumnarIceSnapshotSel *sel,
								const PgColumnarObjStoreConfig *cfg,
								TupleDesc tupdesc)
{
	IceBound	bound;
	JsonbContainer *root = ice_load(path, cfg, sel, false, &bound);
	JsonbContainer *fieldsc = ice_bound_schema_fields(root, path, &bound);
	uint32		nf = JsonContainerSize(fieldsc);
	int		   *out = (int *) palloc0(sizeof(int) * Max(tupdesc->natts, 1));
	int			a;

	for (a = 0; a < tupdesc->natts; a++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, a);
		int64		fid;

		if (att->attisdropped)
			continue;
		fid = ice_field_id_by_name(fieldsc, nf, NameStr(att->attname));
		if (fid > 0 && fid <= PG_INT32_MAX &&
			ice_field_prunes_as_column_type(fieldsc, nf, NameStr(att->attname),
											att->atttypid, false))
			out[a] = (int) fid;
	}
	return out;
}

/*
 * The Parquet physical type a data file written under an Iceberg primitive type
 * stores it as, per the Iceberg spec, and the declaration a foreign table should
 * use for it. These are the types a filter can prune on with a column the reader
 * refuses: their bounds or partition cells are integers, booleans or strings.
 * Any other type is left to the reader's per-file check: a float, double, uuid or
 * fixed partition cell is never compared, a decimal is gated by
 * ice_field_prunes_as_column_type, and binary reads as text.
 */
typedef enum IcePhys
{
	ICE_PHYS_UNKNOWN = 0,
	ICE_PHYS_BOOLEAN,
	ICE_PHYS_INT32,
	ICE_PHYS_INT64,
	ICE_PHYS_BYTES
} IcePhys;

static const struct
{
	const char *name;
	IcePhys		phys;
	const char *declare;
}			ice_prim_phys[] = {
	{"boolean", ICE_PHYS_BOOLEAN, "boolean"},
	{"int", ICE_PHYS_INT32, "integer"},
	{"long", ICE_PHYS_INT64, "bigint"},
	{"date", ICE_PHYS_INT32, "date"},
	{"time", ICE_PHYS_INT64, "time"},
	{"timestamp", ICE_PHYS_INT64, "timestamp"},
	{"timestamptz", ICE_PHYS_INT64, "timestamp with time zone"},
	{"string", ICE_PHYS_BYTES, "text"},
};

/*
 * The physical type the reader requires for a column of type `typid`, for the
 * column types a filter can prune on: int2, int4, int8 and bool (bounds,
 * identity, bucket, truncate), text and varchar (identity, bucket), date (day,
 * year, month) and timestamp/timestamptz (year, month, day, hour). This mirrors
 * the reader's pq_want_phys(). Any other column type has no pruning that could
 * hide the reader's per-file refusal, so it is not checked up front.
 */
static IcePhys
ice_column_phys(Oid typid)
{
	switch (typid)
	{
		case INT2OID:
		case INT4OID:
		case DATEOID:
			return ICE_PHYS_INT32;
		case INT8OID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			return ICE_PHYS_INT64;
		case BOOLOID:
			return ICE_PHYS_BOOLEAN;
		case TEXTOID:
		case VARCHAROID:
			return ICE_PHYS_BYTES;
		default:
			return ICE_PHYS_UNKNOWN;
	}
}

/*
 * The test PgColumnarIcebergCheckColumnTypes makes for a top-level column, for
 * one nested leaf (#2118): whether declared type typid is refused for every
 * data file written under the Iceberg primitive `ictype`. Sets the Iceberg type
 * name and the declaration to suggest. Made at schema binding, before any file
 * is pruned, on every entry point.
 */
static bool
ice_nest_leaf_type_refused(const char *ictype, int ilen, Oid typid,
						   const char **itype, const char **declare)
{
	IcePhys		want = ice_column_phys(typid);
	int			k;

	if (want == ICE_PHYS_UNKNOWN)
		return false;
	for (k = 0; k < (int) lengthof(ice_prim_phys); k++)
	{
		if ((int) strlen(ice_prim_phys[k].name) != ilen ||
			strncmp(ice_prim_phys[k].name, ictype, ilen) != 0)
			continue;
		if (ice_prim_phys[k].phys == want)
			return false;
		/* the reader widens a plain Iceberg int into a bigint */
		if (typid == INT8OID && strcmp(ice_prim_phys[k].name, "int") == 0)
			return false;
		*itype = ice_prim_phys[k].name;
		*declare = ice_prim_phys[k].declare;
		return true;
	}
	return false;
}

/*
 * Refuse, before any data file is pruned, a column whose declared type the
 * reader refuses for every data file written under the field's current Iceberg
 * type (#2190). The reader checks each file it opens, and the FDW prunes files
 * on their partition values and bounds before it opens them, so without this a
 * filter that pruned every refused file turned the refusal into rows, or into an
 * empty answer. The answer must not depend on the filter.
 *
 * The test is the current schema's type, not the files: an int column over an
 * Iceberg long promoted from int is refused even while every file still holds
 * the pre-promotion INT32, because the next file written holds INT64 and the
 * column cannot hold a long's values. A bigint over an Iceberg int is the one
 * widening the reader performs for a plain integer (pq_field_id_widens).
 */
void
PgColumnarIcebergCheckColumnTypes(const char *path,
								  const PgColumnarIceSnapshotSel *sel,
								  const PgColumnarObjStoreConfig *cfg,
								  TupleDesc tupdesc, const char *relname)
{
	IceBound	bound;
	JsonbContainer *root = ice_load(path, cfg, sel, false, &bound);
	JsonbContainer *fieldsc = ice_bound_schema_fields(root, path, &bound);
	uint32		nf = JsonContainerSize(fieldsc);
	int			a;

	for (a = 0; a < tupdesc->natts; a++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, a);
		IcePhys		want = ice_column_phys(att->atttypid);
		int			k;

		if (att->attisdropped || want == ICE_PHYS_UNKNOWN)
			continue;
		for (k = 0; k < (int) lengthof(ice_prim_phys); k++)
		{
			if (!ice_field_type_is(fieldsc, nf, NameStr(att->attname),
								   ice_prim_phys[k].name))
				continue;
			if (ice_prim_phys[k].phys == want)
				break;
			/* the reader widens a plain Iceberg int into a bigint */
			if (att->atttypid == INT8OID &&
				strcmp(ice_prim_phys[k].name, "int") == 0)
				break;
			ereport(ERROR,
					(errcode(ERRCODE_DATATYPE_MISMATCH),
					 errmsg("column \"%s\" of foreign table \"%s\" has type %s, which cannot read the Iceberg type %s",
							NameStr(att->attname), relname,
							format_type_be(att->atttypid), ice_prim_phys[k].name),
					 errdetail("The reader refuses this column type for every data file written under the table's current schema, so the scan is refused before any file is pruned."),
					 errhint("Declare the column as %s.", ice_prim_phys[k].declare)));
		}
	}
}

/* A name mapping has one entry per top-level column plus a few aliases; a real
 * schema is well under this. The metadata.json is capped at 64 MB, so without a
 * bound a crafted mapping could carry millions of names -- refuse rather than
 * spend the memory and time on it. */
#define ICE_MAX_NAME_MAPPING 100000

/* qsort comparator over char* by string value, for the uniqueness check */
static int
ice_cmp_namep(const void *a, const void *b)
{
	return strcmp(*(const char *const *) a, *(const char *const *) b);
}

/*
 * Parse the table's schema.name-mapping.default property into a flat (name ->
 * field id) table, for reading data files that carry no field ids. The property
 * lives at metadata root `properties` and its value is a JSON *string* holding
 * an array of {names: string[], field-id: int, fields: [...]} objects. Only the
 * top-level entries are flattened (the reader binds flat scalars; nested
 * `fields` are ignored), emitting one (name, id) pair per name. A name that
 * appears twice is corrupt metadata (the spec requires names to be unique).
 * Returns palloc'd parallel arrays; *nout is 0 when the property is absent, so
 * the caller preserves the no-mapping refusal for an id-less file.
 */
static void
ice_name_mapping(JsonbContainer *root, const char *path,
				 char ***names_out, int **ids_out, int *nout)
{
	JsonbValue *props = ice_field(root, "properties");
	JsonbValue *nm;
	Jsonb	   *arrjb;
	JsonbContainer *arr;
	uint32		ne;
	uint32		k;
	char	  **names;
	int		   *ids;
	int			n = 0;
	int			cap;
	MemoryContext callerCxt = CurrentMemoryContext;
	MemoryContext entryCxt;

	*names_out = NULL;
	*ids_out = NULL;
	*nout = 0;

	if (props == NULL || props->type != jbvBinary)
		return;
	nm = ice_field(props->val.binary.data, "schema.name-mapping.default");
	if (nm == NULL || nm->type != jbvString)
		return;

	/* the property value is itself a JSON document (a string), re-parsed here */
	arrjb = PgColumnarIcebergParseJson(pnstrdup(nm->val.string.val,
												nm->val.string.len),
									   "name mapping of", path);
	if (!JsonContainerIsArray(&arrjb->root))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("iceberg: \"%s\" schema.name-mapping.default is not a JSON array",
						path)));
	arr = &arrjb->root;
	ne = JsonContainerSize(arr);

	/*
	 * Size the FIRST allocation by the cap, not by the element count the file
	 * declares (#711).
	 *
	 * ne is attacker-controlled and is not an upper bound on the name count
	 * anyway -- one entry carries a list of names, so n can exceed ne -- which
	 * is why the array grows by doubling below. It is only an opening guess,
	 * and taking it from the file meant a document of N tiny entries asked for
	 * 12N bytes up front: about four bytes of allocation per byte of input,
	 * from a path whose only other bound is the 64 MB metadata slurp several
	 * layers away, which protects a different thing and could change without
	 * this being reconsidered.
	 *
	 * ICE_MAX_NAME_MAPPING is the real ceiling: the loop below refuses the
	 * document once n reaches it, so n can never exceed it and any capacity
	 * beyond it could never be used. The doubling may still overshoot the cap
	 * by up to one step, which is bounded and not worth a second clamp.
	 */
	cap = Max(Min(ne, (uint32) ICE_MAX_NAME_MAPPING), 1);
	names = (char **) palloc(sizeof(char *) * cap);
	ids = (int *) palloc(sizeof(int) * cap);

	/*
	 * Per-entry scratch, reclaimed each iteration (#731).
	 *
	 * Walking one entry allocates a JsonbValue per getIthJsonbValueFromContainer
	 * and per ice_field, and none of it is needed once the entry's names have
	 * been copied out. Left in the caller's context it accumulated for the whole
	 * document: measured at ~100 bytes an entry, about 78 MB over an 800000-entry
	 * mapping, held until the call returned.
	 *
	 * This is the smaller half of what #731 was filed for and worth saying so:
	 * the other 87% of that document's cost is core's jsonb_in parsing the
	 * property string, which this code does not control. An unprivileged session
	 * can reach a larger version of it with a plain `::jsonb` cast.
	 *
	 * The parsed document itself (arrjb) stays in the caller's context, so the
	 * containers these JsonbValues point INTO are untouched by the reset; only
	 * the per-entry wrappers are reclaimed. Retained names are copied in the
	 * caller's context explicitly, below.
	 */
	entryCxt = AllocSetContextCreate(callerCxt,
									 "iceberg name-mapping entry",
									 ALLOCSET_SMALL_SIZES);

	for (k = 0; k < ne; k++)
	{
		JsonbValue *ent;
		int64		fid;
		JsonbValue *namesv;
		JsonbContainer *narr;
		uint32		nn;
		uint32		m;

		/*
		 * Reset at the TOP, not after the body. Every `continue` below would
		 * otherwise skip the reclaim, and those are the common paths: an entry
		 * with no field-id is exactly the shape that made this measurable.
		 */
		MemoryContextReset(entryCxt);
		MemoryContextSwitchTo(entryCxt);

		ent = getIthJsonbValueFromContainer(arr, k);

		CHECK_FOR_INTERRUPTS();
		if (ent == NULL || ent->type != jbvBinary)
			continue;
		/* an entry without a field-id is an unmapped column; skip it */
		if (!ice_num_int64(ice_field(ent->val.binary.data, "field-id"), &fid))
			continue;
		/* a field id beyond int32 would truncate and could alias a real id */
		if (fid < 0 || fid > PG_INT32_MAX)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: \"%s\" schema.name-mapping.default has a field-id out of range: " INT64_FORMAT,
							path, fid)));
		namesv = ice_field(ent->val.binary.data, "names");
		if (namesv == NULL || namesv->type != jbvBinary ||
			!JsonContainerIsArray(namesv->val.binary.data))
			continue;
		narr = namesv->val.binary.data;
		nn = JsonContainerSize(narr);
		for (m = 0; m < nn; m++)
		{
			JsonbValue *nv = getIthJsonbValueFromContainer(narr, m);
			char	   *nstr;

			if (nv == NULL || nv->type != jbvString)
				continue;
			/* the retained name must outlive the per-entry reset */
			MemoryContextSwitchTo(callerCxt);
			nstr = pnstrdup(nv->val.string.val, nv->val.string.len);
			if (n >= ICE_MAX_NAME_MAPPING)
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("iceberg: \"%s\" schema.name-mapping.default has more than %d names",
								path, ICE_MAX_NAME_MAPPING)));
			if (n == cap)
			{
				cap *= 2;
				names = (char **) repalloc(names, sizeof(char *) * cap);
				ids = (int *) repalloc(ids, sizeof(int) * cap);
			}
			names[n] = nstr;
			ids[n] = (int) fid;
			n++;
			MemoryContextSwitchTo(entryCxt);
		}
	}

	/*
	 * Leave the scratch context before anything below allocates in it, and
	 * before deleting it. A `continue` can exit the loop body while it is still
	 * current, so this restore is unconditional rather than paired with a switch
	 * inside the loop.
	 */
	MemoryContextSwitchTo(callerCxt);
	MemoryContextDelete(entryCxt);

	/* the spec requires names to be unique. Detect a duplicate by sorting a
	 * copy of the name pointers and scanning adjacent pairs -- O(n log n), not
	 * the O(n^2) of an each-against-all scan over an attacker-sized mapping. */
	if (n > 1)
	{
		char	  **sorted = (char **) palloc(sizeof(char *) * n);
		int			i;

		memcpy(sorted, names, sizeof(char *) * n);
		qsort(sorted, n, sizeof(char *), ice_cmp_namep);
		for (i = 1; i < n; i++)
		{
			CHECK_FOR_INTERRUPTS();
			if (strcmp(sorted[i - 1], sorted[i]) == 0)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("iceberg: name \"%s\" appears more than once in \"%s\" schema.name-mapping.default",
								sorted[i], path)));
		}
		pfree(sorted);
	}

	*names_out = names;
	*ids_out = ids;
	*nout = n;
}

/* the reserved Iceberg field ids of a position-delete file's two columns */
#define ICE_POSDEL_PATH_ID 2147483546
#define ICE_POSDEL_POS_ID  2147483545

/* one collected manifest entry: a data file or a delete file of either kind */
typedef struct IceEntry
{
	char	   *file_path;		/* the path as recorded (rebased at read time) */
	char	   *file_format;	/* for the "only PARQUET" check on data files */
	int64		seq;			/* resolved data sequence number */
	int32	   *eq_ids;			/* content 2: the field ids defining equality */
	int			neq_ids;
	int32		spec_id;		/* the enclosing manifest's partition spec id */
	bool		has_spec_id;	/* false when the manifest list omitted it */
	char	   *ref_data_file;	/* v3 DV: the one data file it targets */
	int64		content_offset; /* v3 DV: blob offset in the Puffin file */
	bool		has_content_offset;
	int64		content_size;	/* v3 DV: blob length */
	bool		has_content_size;
	int64		record_count;	/* for a DV, its cardinality per the spec */
	PgColumnarAvroPartCell *part_cells; /* typed partition tuple, or NULL */
	int			npart_cells;
	PgColumnarAvroBound *lower_bounds;	/* per-field-id column bounds, or NULL */
	int			nlower;
	PgColumnarAvroBound *upper_bounds;
	int			nupper;
	bool		pruned;			/* a data file the caller's filter skips */
}			IceEntry;

/* deep-copy a bound map into the current memory context */
static void
ice_copy_bounds(const PgColumnarAvroBound *src, int nsrc,
				PgColumnarAvroBound **out, int *nout)
{
	int			i;

	*out = NULL;
	*nout = 0;
	if (nsrc <= 0)
		return;
	*out = (PgColumnarAvroBound *) palloc0(sizeof(PgColumnarAvroBound) * nsrc);
	*nout = nsrc;
	for (i = 0; i < nsrc; i++)
	{
		(*out)[i] = src[i];
		if (src[i].bytes != NULL)
		{
			(*out)[i].bytes = (char *) palloc(Max(src[i].blen, 1));
			if (src[i].blen > 0)
				memcpy((*out)[i].bytes, src[i].bytes, src[i].blen);
		}
	}
}

/* deep-copy a partition tuple into the current memory context */
static void
ice_copy_part_cells(const PgColumnarAvroPartCell *src, int nsrc,
					PgColumnarAvroPartCell **out, int *nout)
{
	int			i;

	*out = NULL;
	*nout = 0;
	if (nsrc <= 0)
		return;
	*out = (PgColumnarAvroPartCell *)
		palloc0(sizeof(PgColumnarAvroPartCell) * nsrc);
	*nout = nsrc;
	for (i = 0; i < nsrc; i++)
	{
		(*out)[i] = src[i];
		if (src[i].is_bytes && src[i].bytes != NULL)
		{
			(*out)[i].bytes = (char *) palloc(src[i].blen);
			memcpy((*out)[i].bytes, src[i].bytes, src[i].blen);
		}
	}
}

/* are two partition tuples exactly equal? Caller must ensure both are fully
 * comparable (no float/double/unhandled cell); an incomparable cell here is a
 * programming error, treated as not-equal defensively. */
static bool
ice_part_cells_equal(const PgColumnarAvroPartCell *a, int na,
					 const PgColumnarAvroPartCell *b, int nb)
{
	int			i;

	if (na != nb)
		return false;
	for (i = 0; i < na; i++)
	{
		if (!a[i].comparable || !b[i].comparable)
			return false;
		if (a[i].isnull != b[i].isnull)
			return false;
		if (a[i].isnull)
			continue;
		if (a[i].is_bytes != b[i].is_bytes)
			return false;
		if (a[i].is_bytes)
		{
			if (a[i].blen != b[i].blen ||
				memcmp(a[i].bytes, b[i].bytes, a[i].blen) != 0)
				return false;
		}
		else if (a[i].ival != b[i].ival)
			return false;
	}
	return true;
}

/* does a partition tuple contain a cell the reader cannot compare exactly? */
static bool
ice_part_incomparable(const PgColumnarAvroPartCell *cells, int n)
{
	int			i;

	for (i = 0; i < n; i++)
		if (!cells[i].comparable)
			return true;
	return false;
}

/*
 * The position deletes, grouped by the data file they name (#1868, #2126). The
 * scan builds this once, before it reads any data file, so each data file
 * looks up its own deletes instead of walking every row: the walk cost data
 * files x position-delete rows.
 *
 * A group is made for each distinct data file in the snapshot, before any
 * delete file is read, and it points at that data entry's own file_path: no
 * path is copied, however many delete rows repeat it. A delete row keeps only
 * its position, 8 bytes, in the run of its delete file: every row of one delete
 * file shares that file's sequence number, so the number is kept once per run
 * rather than once per row, as a deletion vector keeps its ordinals. A row whose
 * path names no data file, or only data files pruned before the read, is
 * validated and then dropped, so it costs nothing (#2126).
 *
 * Two paths share a group exactly when ice_path_eq() calls them the same file,
 * the test the walk applied to each row: file:///a and /a share one, s3a://b/k
 * and s3://b/k share one, s3:///a and /a do not, and file://s3://b/k is not
 * s3://b/k. The table is keyed by a 64-bit hash of ice_path_tail() with its s3
 * flag as the seed, which is equal for any two paths ice_path_eq() calls equal.
 * A bucket keeps one group per distinct file, and a lookup confirms a group with
 * ice_path_eq(), so a hash collision never merges two data files' deletes.
 */
typedef struct IcePosRun
{
	int64		seq;			/* the delete file's data sequence number */
	int64		n;
	int64		cap;
	uint64	   *pos;			/* ordinals, in read order */
}			IcePosRun;

/* one decoded v3 deletion vector: the sorted ordinals to drop from its data
 * file, when this DV's data sequence number is at or above that data file's */
typedef struct IceDvDel
{
	int64		seq;
	uint64	   *pos;			/* ordinals below the file's row count */
	int64		npos;
}			IceDvDel;

typedef struct IcePosGroup
{
	const char *path;			/* the first data entry's file_path, not a copy */
	bool		live;			/* some listing of the file survived pruning */
	int			nruns;
	int			capruns;
	IcePosRun  *runs;
	int64		nrows;
	int64		max_rows;		/* the largest record_count of its listings */
	bool		has_dv;			/* a deletion vector names it (#2434) */
	IceDvDel   *dv;				/* that vector, when it was read */
}			IcePosGroup;

typedef struct IcePosBucket
{
	uint64		hash;			/* the key; must be first */
	List	   *groups;			/* IcePosGroup *, one per distinct file */
}			IcePosBucket;

static uint64
ice_posdel_hash(const char *path)
{
	bool		s3;
	const char *tail = ice_path_tail(path, &s3);

	return hash_bytes_extended((const unsigned char *) tail, (int) strlen(tail),
							   s3 ? 1 : 0);
}

/* the group in bucket b naming the same file as path, or NULL; *compared
 * counts the groups compared, for the DEBUG1 line */
static IcePosGroup *
ice_posdel_group(IcePosBucket *b, const char *path, int *compared)
{
	ListCell   *lc;

	foreach(lc, b->groups)
	{
		IcePosGroup *g = (IcePosGroup *) lfirst(lc);

		(*compared)++;
		if (ice_path_eq(g->path, path))
			return g;
	}
	return NULL;
}

/* the group naming the same file as path, or NULL; *compared as above */
static IcePosGroup *
ice_posdel_find(HTAB *idx, const char *path, int *compared)
{
	uint64		h;
	IcePosBucket *b;

	if (idx == NULL)
		return NULL;
	h = ice_posdel_hash(path);
	b = (IcePosBucket *) hash_search(idx, &h, HASH_FIND, NULL);
	return b != NULL ? ice_posdel_group(b, path, compared) : NULL;
}

/* append pos to g's run for sequence number seq, in the current context. A
 * delete file's rows arrive together, so its run is g's last one; a run is
 * opened when the last one belongs to another delete file's number */
static void
ice_posdel_add(IcePosGroup *g, int64 seq, uint64 pos)
{
	IcePosRun  *r;

	if (g->nruns == 0 || g->runs[g->nruns - 1].seq != seq)
	{
		if (g->nruns == g->capruns)
		{
			g->capruns = g->capruns ? g->capruns * 2 : 2;
			g->runs = (g->runs == NULL)
				? (IcePosRun *) palloc(g->capruns * sizeof(IcePosRun))
				: (IcePosRun *) repalloc(g->runs, g->capruns * sizeof(IcePosRun));
		}
		r = &g->runs[g->nruns++];
		r->seq = seq;
		r->n = 0;
		r->cap = 0;
		r->pos = NULL;
	}
	r = &g->runs[g->nruns - 1];
	if (r->n == r->cap)
	{
		r->cap = r->cap ? r->cap * 2 : 16;
		r->pos = (r->pos == NULL)
			? (uint64 *) MemoryContextAllocHuge(CurrentMemoryContext,
												r->cap * sizeof(uint64))
			: (uint64 *) repalloc_huge(r->pos, r->cap * sizeof(uint64));
	}
	r->pos[r->n++] = pos;
	g->nrows++;
}

/* iceberg_scan collects the current snapshot's entries first (data and
 * position-delete files), then reads the data files applying the deletes. */
typedef struct IceScanCtx
{
	Tuplestorestate *tupstore;
	TupleDesc	tupdesc;
	TupleTableSlot *slot;
	const int  *field_ids;
	PgColumnarNestSpec **nested;	/* per field id: the bind tree (#2118) */
	int			nfield;
	char	  **nm_names;		/* name mapping: id-less file columns by name */
	int		   *nm_ids;
	int			nm_count;
	MemoryContext filectx;
	char	   *recorded_root;
	char	   *actual_root;
	char	   *mdpath;
	const PgColumnarObjStoreConfig *cfg;	/* vended storage creds, or NULL */
	const bool *needTop;		/* projection: which output columns to decode, or NULL for all */
	const char *caller;			/* the entry point the user called, for a type
								 * refusal (#1871) */
	List	   *data;			/* IceEntry* content 0 */
	List	   *posdel;			/* IceEntry* content 1 */
	List	   *eqdel;			/* IceEntry* content 2 */
	const IceBound *bound;		/* the snapshot and schema being read (#2113) */
	HTAB	   *dataidx;		/* the data files by path, when there are deletes */
}			IceScanCtx;

static void
ice_scan_cb(void *ctx, PgColumnarAvroManifestEntry *e,
			const PgColumnarAvroManifestFile *mf,
			const char *recorded_root, const char *actual_root,
			const char *mdpath, int64 snapshot_id)
{
	IceScanCtx *c = (IceScanCtx *) ctx;
	IceEntry   *ie = (IceEntry *) palloc0(sizeof(IceEntry));

	(void) snapshot_id;
	if (c->recorded_root == NULL)
	{
		c->recorded_root = pstrdup(recorded_root);
		c->actual_root = pstrdup(actual_root);
		c->mdpath = pstrdup(mdpath);
	}
	ie->file_path = pstrdup(e->file_path);
	ie->file_format = e->file_format ? pstrdup(e->file_format) : NULL;
	ie->seq = e->sequence_number;
	ie->spec_id = mf->partition_spec_id;
	ie->has_spec_id = mf->has_partition_spec_id;
	ie->ref_data_file = e->referenced_data_file
		? pstrdup(e->referenced_data_file) : NULL;
	ie->content_offset = e->content_offset;
	ie->has_content_offset = e->has_content_offset;
	ie->content_size = e->content_size_in_bytes;
	ie->has_content_size = e->has_content_size;
	ie->record_count = e->record_count;
	ice_copy_part_cells(e->part_cells, e->npart_cells,
						&ie->part_cells, &ie->npart_cells);
	ice_copy_bounds(e->lower_bounds, e->nlower, &ie->lower_bounds, &ie->nlower);
	ice_copy_bounds(e->upper_bounds, e->nupper, &ie->upper_bounds, &ie->nupper);
	if (e->nequality_ids > 0)
	{
		ie->eq_ids = (int32 *) palloc(e->nequality_ids * sizeof(int32));
		memcpy(ie->eq_ids, e->equality_ids, e->nequality_ids * sizeof(int32));
		ie->neq_ids = e->nequality_ids;
	}
	if (e->content == 0)
		c->data = lappend(c->data, ie);
	else if (e->content == 1)
		c->posdel = lappend(c->posdel, ie);
	else if (e->content == 2)
		c->eqdel = lappend(c->eqdel, ie);
	else						/* ice_walk_data_files refuses any other */
		elog(ERROR, "iceberg: unexpected content %d for \"%s\"",
			 e->content, e->file_path);
}

/*
 * Do two collected delete entries delete the same rows from the same files,
 * whatever their sequence numbers? The same file, as ice_path_eq() decides,
 * in the same format, and for an equality delete the same equality ids and
 * the same scope: spec id and partition tuple.
 */
static bool
ice_same_delete_file(const IceEntry *a, const IceEntry *b, bool equality)
{
	if (!ice_path_eq(a->file_path, b->file_path))
		return false;
	if ((a->file_format == NULL) != (b->file_format == NULL) ||
		(a->file_format != NULL &&
		 pg_strcasecmp(a->file_format, b->file_format) != 0))
		return false;
	if (!equality)
		return true;
	if (a->neq_ids != b->neq_ids ||
		(a->neq_ids > 0 &&
		 memcmp(a->eq_ids, b->eq_ids, a->neq_ids * sizeof(int32)) != 0))
		return false;
	if (a->has_spec_id != b->has_spec_id ||
		(a->has_spec_id && a->spec_id != b->spec_id))
		return false;
	if (a->npart_cells != b->npart_cells)
		return false;
	if (a->npart_cells == 0)
		return true;
	if (ice_part_incomparable(a->part_cells, a->npart_cells) ||
		ice_part_incomparable(b->part_cells, b->npart_cells))
		return false;
	return ice_part_cells_equal(a->part_cells, a->npart_cells,
								b->part_cells, b->npart_cells);
}

/*
 * Drop from `list` every delete entry that repeats an earlier one, keeping the
 * earlier entry at the larger of the two sequence numbers.
 */
static List *
ice_dedup_delete_list(List *list, bool equality)
{
	HASHCTL		ctl;
	HTAB	   *seen;
	List	   *out = NIL;
	ListCell   *lc;

	if (list_length(list) < 2)
		return list;
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(uint64);
	ctl.entrysize = sizeof(IcePosBucket);
	ctl.hcxt = CurrentMemoryContext;
	seen = hash_create("pgcolumnar iceberg_scan delete files",
					   list_length(list), &ctl,
					   HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	foreach(lc, list)
	{
		IceEntry   *e = (IceEntry *) lfirst(lc);
		uint64		h;
		IcePosBucket *b;
		bool		found;
		ListCell   *lc2;
		IceEntry   *same = NULL;

		/* a deletion vector stays: two naming one data file are refused */
		if (e->file_format != NULL && pg_strcasecmp(e->file_format, "PUFFIN") == 0)
		{
			out = lappend(out, e);
			continue;
		}
		h = ice_posdel_hash(e->file_path);
		b = (IcePosBucket *) hash_search(seen, &h, HASH_ENTER, &found);
		if (!found)
			b->groups = NIL;
		foreach(lc2, b->groups)
		{
			IceEntry   *k = (IceEntry *) lfirst(lc2);

			if (ice_same_delete_file(k, e, equality))
			{
				same = k;
				break;
			}
		}
		if (same != NULL)
		{
			same->seq = Max(same->seq, e->seq);
			continue;
		}
		b->groups = lappend(b->groups, e);
		out = lappend(out, e);
	}
	hash_destroy(seen);
	return out;
}

/*
 * A DELETE FILE IS READ ONCE, HOWEVER OFTEN THE SNAPSHOT LISTS IT (#2434).
 * #2126 bounded what a position delete costs per row, not per listing: a
 * 312 KB position-delete file listed four times was read four times and kept
 * four times, 1.4 GB and 47 s where one listing cost 326 MB and 8.7 s. A
 * delete file applies to a data file at or below its sequence number
 * (strictly below, for an equality delete), so its listings together apply
 * exactly where its listing at the largest sequence number does: one entry at
 * that number replaces them all, and the result is unchanged. Data files are
 * not de-duplicated: a data file listed twice returns its rows twice, as it
 * always did.
 */
static void
ice_dedup_deletes(IceScanCtx *c)
{
	c->posdel = ice_dedup_delete_list(c->posdel, false);
	c->eqdel = ice_dedup_delete_list(c->eqdel, true);
}

/*
 * The snapshot's data files by path, one group per distinct file (see
 * IcePosGroup), in the current memory context. Built once, after pruning, for
 * both kinds of position delete: a group is live when some listing of its file
 * survived pruning, and knows the largest row count any listing records.
 */
static HTAB *
ice_data_index(IceScanCtx *c)
{
	HASHCTL		ctl;
	HTAB	   *idx;
	ListCell   *lc;

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(uint64);
	ctl.entrysize = sizeof(IcePosBucket);
	ctl.hcxt = CurrentMemoryContext;
	idx = hash_create("pgcolumnar iceberg_scan position deletes",
					  Max(list_length(c->data), 1), &ctl,
					  HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	foreach(lc, c->data)
	{
		IceEntry   *d = (IceEntry *) lfirst(lc);
		uint64		h = ice_posdel_hash(d->file_path);
		IcePosBucket *b;
		IcePosGroup *g = NULL;
		bool		found;
		int			unused = 0;

		b = (IcePosBucket *) hash_search(idx, &h, HASH_ENTER, &found);
		if (!found)
			b->groups = NIL;
		else
			g = ice_posdel_group(b, d->file_path, &unused);
		if (g == NULL)
		{
			g = (IcePosGroup *) palloc0(sizeof(IcePosGroup));
			g->path = d->file_path;
			g->max_rows = d->record_count;
			b->groups = lappend(b->groups, g);
		}
		/* a file listed twice is live when EITHER listing survived */
		g->live = g->live || !d->pruned;
		g->max_rows = Max(g->max_rows, d->record_count);
	}
	return idx;
}

/*
 * Index the snapshot's position deletes by data file, in the current memory
 * context; NULL when no Parquet position-delete file is listed. A group is made
 * per distinct data file first (the table is sized by the data files, not by
 * the delete rows), live when some listing of it survived pruning. Then every
 * collected position-delete file is read, opened through the path boundary and
 * read by the reserved field ids, so column names and order in the file do not
 * matter. Each row is validated, and its position is kept only when its path
 * names a live group.
 */
static HTAB *
ice_index_pos_deletes(IceScanCtx *c)
{
	HTAB	   *idx;
	ListCell   *lc;
	TupleDesc	dtd;
	TupleTableSlot *wslot;
	TupleTableSlot *rslot;
	MemoryContext filectx;
	int			fids[2];
	bool		any = false;
	int64		nrows = 0;
	int64		nkept = 0;
	long		npaths = 0;
	char	   *last = NULL;	/* the previous row's path, NUL-terminated */
	int			lastlen = -1;
	int			lastcap = 0;
	IcePosGroup *lastg = NULL;	/* its live group, or NULL */

	foreach(lc, c->posdel)
	{
		IceEntry   *pd = (IceEntry *) lfirst(lc);

		if (pd->file_format == NULL ||
			pg_strcasecmp(pd->file_format, "PUFFIN") != 0)
			any = true;
	}
	if (!any)
		return NULL;
	idx = c->dataidx;

	dtd = CreateTemplateTupleDesc(2);
	TupleDescInitEntry(dtd, 1, "file_path", TEXTOID, -1, 0);
	TupleDescInitEntry(dtd, 2, "pos", INT8OID, -1, 0);
#if PG_VERSION_NUM >= 190000
	/* PG19 asserts firstNonCachedOffsetAttr >= 0 on a manually built tupdesc;
	 * BlessTupleDesc does not compute it, TupleDescFinalize does */
	TupleDescFinalize(dtd);
#endif
	dtd = BlessTupleDesc(dtd);
	wslot = MakeSingleTupleTableSlot(dtd, &TTSOpsVirtual);
	rslot = MakeSingleTupleTableSlot(dtd, &TTSOpsMinimalTuple);
	fids[0] = ICE_POSDEL_PATH_ID;
	fids[1] = ICE_POSDEL_POS_ID;

	/* each delete file's Parquet footer + metadata (which pq_read_file_into
	 * leaves for its caller to reclaim) and its rows' detoasted values live in
	 * this scratch context, reset per file so an upsert-heavy table's many
	 * delete files do not accumulate O(files) footers. The positions we keep
	 * are allocated in the outer context so they survive the reset. */
	filectx = AllocSetContextCreate(CurrentMemoryContext,
									"pgcolumnar iceberg_scan posdel",
									ALLOCSET_DEFAULT_SIZES);

	foreach(lc, c->posdel)
	{
		IceEntry   *pd = (IceEntry *) lfirst(lc);
		char	   *safe;
		Tuplestorestate *ts;
		MemoryContext old;

		/* puffin entries are v3 deletion vectors, read by ice_read_dvs */
		if (pd->file_format != NULL &&
			pg_strcasecmp(pd->file_format, "PUFFIN") == 0)
			continue;
		/* v2 position deletes are Parquet; any other delete-file format is
		 * refused here with a clear cause rather than a parse error */
		if (pd->file_format != NULL && pg_strcasecmp(pd->file_format, "PARQUET") != 0)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("iceberg: position-delete file \"%s\" has format %s; only PARQUET position deletes are supported",
							pd->file_path, pd->file_format)));

		old = MemoryContextSwitchTo(filectx);
		safe = ice_open_path(c->recorded_root, c->actual_root,
							 pd->file_path, "position-delete", c->mdpath);
		ts = tuplestore_begin_heap(false, false, work_mem);
		(void) PgColumnarReadParquetByFieldId(safe, dtd, fids, 2, ts, wslot, NULL, 0,
											  c->cfg, c->caller);
		while (tuplestore_gettupleslot(ts, true, false, rslot))
		{
			bool		n1,
						n2;
			Datum		d1 = slot_getattr(rslot, 1, &n1);
			Datum		d2 = slot_getattr(rslot, 2, &n2);
			int64		pos;
			text	   *t;
			int			len;

			CHECK_FOR_INTERRUPTS();

			/*
			 * Per the Iceberg spec a position-delete row's file_path (field id
			 * 2147483546) and pos (2147483545) are both REQUIRED. A null in
			 * either is corruption: silently dropping the row (the old
			 * "if (!n1 && !n2)" with no else) leaves a row the delete was meant
			 * to remove -- a phantom row -- with no diagnostic (#644).
			 */
			if (n1 || n2)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("iceberg: position-delete file \"%s\" has a null %s",
								pd->file_path, n1 ? "file_path" : "pos")));

			/*
			 * pos is a non-negative row ordinal; 0 (the first row) is valid. A
			 * negative pos names no row and, cast to uint64 at apply time, would
			 * become a huge ordinal that silently matches nothing -- refuse it
			 * as corruption rather than swallow the delete (#644).
			 */
			pos = DatumGetInt64(d2);
			if (pos < 0)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("iceberg: position-delete file \"%s\" has a negative pos " INT64_FORMAT,
								pd->file_path, pos)));
			nrows++;

			/*
			 * Writers store the same path on consecutive rows, so the group is
			 * looked up again only when the path's bytes differ from the
			 * previous row's. The comparison is of the bytes, never of the
			 * pointers: the slot reuses its buffer from row to row.
			 */
			t = DatumGetTextPP(d1);
			len = VARSIZE_ANY_EXHDR(t);
			if (len != lastlen || memcmp(VARDATA_ANY(t), last, len) != 0)
			{
				int			unused = 0;

				MemoryContextSwitchTo(old);
				if (len + 1 > lastcap)
				{
					lastcap = Max(len + 1, lastcap * 2);
					last = (last == NULL) ? (char *) palloc(lastcap)
						: (char *) repalloc(last, lastcap);
				}
				MemoryContextSwitchTo(filectx);
				memcpy(last, VARDATA_ANY(t), len);
				last[len] = '\0';
				lastlen = len;
				lastg = ice_posdel_find(idx, last, &unused);
				if (lastg != NULL && !lastg->live)
					lastg = NULL;
			}
			if (lastg == NULL)
				continue;		/* names no data file the scan reads */

			/* keep the position in the outer context, not the per-file scratch */
			MemoryContextSwitchTo(old);
			if (lastg->nrows == 0)
				npaths++;
			ice_posdel_add(lastg, pd->seq, (uint64) pos);
			nkept++;
			MemoryContextSwitchTo(filectx);
		}
		tuplestore_end(ts);
		MemoryContextSwitchTo(old);
		MemoryContextReset(filectx);
		/* the reset freed the detoasted values; the cached path is our copy */
	}
	MemoryContextDelete(filectx);
	ExecDropSingleTupleTableSlot(wslot);
	ExecDropSingleTupleTableSlot(rslot);
	if (last != NULL)
		pfree(last);
	/* the index's size, for tests and diagnosis (#1868, #2126): the rows read,
	 * the rows kept, and the data files they name */
	elog(DEBUG1, "pgcolumnar iceberg_scan position-delete index: rows=" INT64_FORMAT
		 " kept=" INT64_FORMAT " paths=%ld",
		 nrows, nkept, npaths);
	return idx;
}

/* one deletion vector to read: its entry, where its Puffin file is opened, and
 * its data file's group */
typedef struct IceDvToRead
{
	IceEntry   *pd;
	char	   *safe;
	IcePosGroup *g;
	int			ord;			/* its place in the snapshot, for a stable sort */
}			IceDvToRead;

static int
ice_dv_cmp(const void *a, const void *b)
{
	const IceDvToRead *x = (const IceDvToRead *) a;
	const IceDvToRead *y = (const IceDvToRead *) b;
	int			r = strcmp(x->safe, y->safe);

	if (r != 0)
		return r;
	return x->ord < y->ord ? -1 : (x->ord > y->ord ? 1 : 0);
}

/*
 * Read the collected puffin-format delete entries (v3 deletion vectors) and
 * attach each to its data file's group in c->dataidx. Validates each entry:
 * deletion vectors exist only from format-version 3 (0A000 below that),
 * referenced_data_file and the blob offset/length are required (XX001), at most
 * one DV may reference a data file in a snapshot (the spec leaves violations
 * undefined and allows readers to raise -- we raise, XX001), and the entry's
 * record_count must equal the decoded cardinality (the spec defines it as
 * exactly that). columnar_puffin.c validates the container, the
 * manifest/footer offset cross-check, the blob framing, and the CRC.
 *
 * WHAT A HOSTILE TABLE CAN MAKE THIS HOLD IS BOUNDED BY THE FILES IT READS
 * (#2434). Every entry was decoded, to the 16M-position cap, and kept for the
 * whole scan, so 125 KB of vectors naming no data file held 4.2 GB, and each
 * entry re-read and re-parsed its whole Puffin file, so 4000 vectors in one
 * 1.26 MB file took 60 s. Now:
 *  - a vector whose data file the scan does not read, because the snapshot
 *    has no such file or pruning skipped every listing of it, is validated as
 *    an entry and never decoded: it could drop no row;
 *  - a vector keeps only positions below its data file's row count, which
 *    are the only ones that can drop a row;
 *  - each Puffin file is read and its footer parsed once: the vectors are
 *    sorted by the file they live in, and each file's buffer is freed when
 *    its last vector is decoded.
 * The decoded positions are allocated in the calling context; returns the
 * number of vectors read.
 */
static int
ice_read_dvs(IceScanCtx *c, int64 format_version)
{
	ListCell   *lc;
	MemoryContext filectx;
	IceDvToRead *todo = NULL;
	int			ntodo = 0;
	int			ord = 0;
	int			nskipped = 0;
	int			nreads = 0;
	int			i;
	const PgColumnarPuffinFooter *footer = NULL;

	foreach(lc, c->posdel)
	{
		IceEntry   *pd = (IceEntry *) lfirst(lc);
		IcePosGroup *g;
		int			unused = 0;

		if (pd->file_format == NULL ||
			pg_strcasecmp(pd->file_format, "PUFFIN") != 0)
			continue;
		ord++;

		if (format_version < 3)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("iceberg: \"%s\" is a deletion vector, which format-version " INT64_FORMAT " does not support",
							pd->file_path, format_version),
					 errdetail("Deletion vectors exist from format-version 3.")));
		if (pd->ref_data_file == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: the deletion vector in \"%s\" has no referenced_data_file",
							pd->file_path)));
		if (!pd->has_content_offset || !pd->has_content_size ||
			pd->content_offset < 0 || pd->content_size <= 0)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: the deletion vector in \"%s\" has no content offset or size",
							pd->file_path)));

		/*
		 * The one-DV-per-data-file check matches through the data file's
		 * group, which ice_path_eq() decides, as the per-file merge does, so
		 * an aliased pair (one with a file:// scheme, one without) cannot slip
		 * past and be unioned. A vector naming no data file of the snapshot
		 * has no group: it can drop no row, so it is not read, and neither is
		 * a second one naming the same missing file.
		 */
		g = ice_posdel_find(c->dataidx, pd->ref_data_file, &unused);
		if (g == NULL)
		{
			nskipped++;
			continue;
		}
		if (g->has_dv)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: two deletion vectors reference data file \"%s\"",
							pd->ref_data_file),
					 errdetail("A snapshot may carry at most one deletion vector per data file.")));
		g->has_dv = true;
		if (!g->live)
		{
			nskipped++;			/* every listing of its file was pruned */
			continue;
		}

		if (todo == NULL)
			todo = (IceDvToRead *) palloc(sizeof(IceDvToRead) *
										  list_length(c->posdel));
		todo[ntodo].pd = pd;
		todo[ntodo].safe = ice_open_path(c->recorded_root, c->actual_root,
										 pd->file_path, "deletion-vector",
										 c->mdpath);
		todo[ntodo].g = g;
		todo[ntodo].ord = ord;
		ntodo++;
	}

	if (ntodo > 1)
		qsort(todo, ntodo, sizeof(IceDvToRead), ice_dv_cmp);

	/* the Puffin buffer, its parsed footer and each vector's scratch live in
	 * this context, reset when the next vector lives in another file */
	filectx = AllocSetContextCreate(CurrentMemoryContext,
									"pgcolumnar iceberg_scan dv",
									ALLOCSET_DEFAULT_SIZES);
	for (i = 0; i < ntodo; i++)
	{
		IceEntry   *pd = todo[i].pd;
		IceDvDel   *dv;
		MemoryContext old;
		uint64	   *scratch_pos;
		int64		scratch_n;
		int64		card;

		CHECK_FOR_INTERRUPTS();
		old = MemoryContextSwitchTo(filectx);
		if (i == 0 || strcmp(todo[i].safe, todo[i - 1].safe) != 0)
		{
			uint8	   *buf;
			int64		len;

			MemoryContextSwitchTo(old);
			MemoryContextReset(filectx);
			MemoryContextSwitchTo(filectx);
			buf = ice_slurp_bin(todo[i].safe, &len, c->cfg);
			footer = PgColumnarPuffinReadFooter(buf, len, pd->file_path);
			nreads++;
		}
		PgColumnarPuffinReadDeletionVector(footer,
										   pd->content_offset,
										   pd->content_size,
										   pd->ref_data_file,
										   todo[i].g->max_rows,
										   &scratch_pos, &scratch_n, &card);
		/* record_count is defined as the DV's cardinality */
		if (card != pd->record_count)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: the deletion vector in \"%s\" names " INT64_FORMAT " positions but its manifest entry records " INT64_FORMAT,
							pd->file_path, card, pd->record_count)));
		MemoryContextSwitchTo(old);
		dv = (IceDvDel *) palloc(sizeof(IceDvDel));
		dv->seq = pd->seq;
		dv->npos = scratch_n;
		dv->pos = scratch_n > 0
			? (uint64 *) palloc(scratch_n * sizeof(uint64)) : NULL;
		if (scratch_n > 0)
			memcpy(dv->pos, scratch_pos, scratch_n * sizeof(uint64));
		if (scratch_pos != NULL)
			pfree(scratch_pos);
		todo[i].g->dv = dv;
	}
	MemoryContextDelete(filectx);
	if (todo != NULL)
		pfree(todo);
	/* the vectors' cost, for tests and diagnosis (#2434): the vectors read,
	 * the ones skipped as naming no file the scan reads, and the Puffin
	 * files read to decode them */
	if (ord > 0)
		elog(DEBUG1, "pgcolumnar iceberg_scan deletion vectors: read=%d skipped=%d puffin_reads=%d",
			 ntodo, nskipped, nreads);
	return ntodo;
}

/*
 * Is partition spec `spec_id` a partitioned spec? Resolved against the
 * metadata's "partition-specs"; a spec id the metadata does not define leaves
 * an equality delete's scope undecidable, which is corrupt metadata (XX001).
 */
static bool
ice_spec_is_partitioned(JsonbContainer *root, int32 spec_id, const char *path)
{
	JsonbValue *specs = ice_field(root, "partition-specs");

	if (specs != NULL && specs->type == jbvBinary &&
		JsonContainerIsArray(specs->val.binary.data))
	{
		JsonbContainer *arr = specs->val.binary.data;
		uint32		ns = JsonContainerSize(arr);
		uint32		k;

		for (k = 0; k < ns; k++)
		{
			JsonbValue *sp = getIthJsonbValueFromContainer(arr, k);
			int64		sid;
			JsonbValue *fields;

			if (sp == NULL || sp->type != jbvBinary)
				continue;
			if (!ice_num_int64(ice_field(sp->val.binary.data, "spec-id"), &sid) ||
				sid != spec_id)
				continue;
			/* a matched spec whose required "fields" is missing or mistyped
			 * cannot prove the spec unpartitioned; defaulting to unpartitioned
			 * would silently globalize a possibly partition-scoped delete */
			fields = ice_field(sp->val.binary.data, "fields");
			if (fields == NULL || fields->type != jbvBinary ||
				!JsonContainerIsArray(fields->val.binary.data))
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("iceberg: partition spec %d in \"%s\" has no fields array",
								spec_id, path)));
			return JsonContainerSize(fields->val.binary.data) > 0;
		}
	}
	ereport(ERROR,
			(errcode(ERRCODE_DATA_CORRUPTED),
			 errmsg("iceberg: \"%s\" does not define partition spec %d, which an equality delete's scope depends on",
					path, spec_id)));
	return false;				/* unreachable */
}

/*
 * Resolve an equality-delete column: find field id `fid` in the table's current
 * schema and map its Iceberg type to the Postgres type it is read and compared
 * as. The supported primitives cover the types the Parquet reader can project;
 * anything else is refused loudly (0A000) BEFORE any file is opened -- never
 * silently unapplied. *fname gets the schema field name (for the tupdesc and
 * error messages).
 */
static Oid
ice_eq_col_type(JsonbContainer *root, int32 fid, const char *path,
				const IceBound *bound, const char **fname)
{
	JsonbContainer *fieldsc = ice_bound_schema_fields(root, path, bound);
	uint32		nf = JsonContainerSize(fieldsc);
	uint32		j;

	for (j = 0; j < nf; j++)
	{
		JsonbValue *f = getIthJsonbValueFromContainer(fieldsc, j);
		int64		id;
		JsonbValue *fn;
		JsonbValue *ft;
		char	   *tname;

		if (f == NULL || f->type != jbvBinary)
			continue;
		if (!ice_num_int64(ice_field(f->val.binary.data, "id"), &id) ||
			id != fid)
			continue;

		fn = ice_field(f->val.binary.data, "name");
		*fname = (fn != NULL && fn->type == jbvString)
			? pnstrdup(fn->val.string.val, fn->val.string.len)
			: psprintf("field_%d", fid);
		ice_refuse_initial_default(f->val.binary.data, *fname);
		ft = ice_field(f->val.binary.data, "type");
		if (ft == NULL || ft->type != jbvString)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("iceberg: equality delete on field \"%s\" of a non-primitive type is not supported",
							*fname)));
		tname = pnstrdup(ft->val.string.val, ft->val.string.len);
		if (strcmp(tname, "int") == 0)
			return INT4OID;
		if (strcmp(tname, "long") == 0)
			return INT8OID;
		if (strcmp(tname, "string") == 0)
			return TEXTOID;
		if (strcmp(tname, "boolean") == 0)
			return BOOLOID;
		if (strcmp(tname, "date") == 0)
			return DATEOID;
		/* float/double are forbidden as equality-delete columns by the spec;
		 * everything else simply has no mapping yet */
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("iceberg: equality delete on field \"%s\" of type \"%s\" is not supported",
						*fname, tname)));
	}
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("iceberg: equality delete field id %d is not a top-level field of the table's current schema; equality deletes on dropped or nested columns are not supported",
					fid)));
	return InvalidOid;			/* unreachable */
}

/* one equality-delete row: the delete-column values, in the file's id order,
 * chained into its file's hash table by the hash of those values */
typedef struct IceEqRow
{
	Datum	   *vals;
	bool	   *nulls;
	uint32		hash;
	struct IceEqRow *next;		/* the next row in the same bucket */
}			IceEqRow;

/* one equality-delete file, read into memory: its sequence number, the columns
 * that define the match, and every delete row, in a hash table keyed on the
 * equality columns (#1817: a data row is tested only against the delete rows
 * in its bucket, not against every delete row) */
typedef struct IceEqDel
{
	int64		seq;
	int			nids;
	int32	   *ids;
	Oid		   *types;
	int16	   *typlen;
	bool	   *typbyval;
	TypeCacheEntry **tc;		/* per column: its equality and hash functions */
	int64		nrows;
	uint32		nbuckets;		/* a power of two; 0 when the file has no rows */
	IceEqRow  **buckets;
	bool		partitioned;	/* delete written under a partitioned spec */
	int32		spec_id;		/* its partition spec id (partitioned only) */
	PgColumnarAvroPartCell *part_cells; /* its partition tuple (partitioned) */
	int			npart_cells;
}			IceEqDel;

/*
 * The hash of one row's equality-column values. A NULL hashes to a fixed value
 * of its own, so a NULL can share a bucket only with rows that may equal it;
 * the equality test still decides (NULL matches only NULL). map, when given,
 * maps E's column index to the position of that column in vals/nulls.
 */
#define ICE_EQ_NULL_HASH 0x9e3779b9U

static uint32
ice_eq_hash(IceEqDel *E, const Datum *vals, const bool *nulls, const int *map)
{
	uint32		h = 0;
	int			i;

	for (i = 0; i < E->nids; i++)
	{
		int			k = map ? map[i] : i;
		uint32		hv;

		if (nulls[k])
			hv = ICE_EQ_NULL_HASH;
		else
			hv = DatumGetUInt32(FunctionCall1Coll(&E->tc[i]->hash_proc_finfo,
												  DEFAULT_COLLATION_OID,
												  vals[k]));
		h = hash_combine(h, hv);
	}
	return h;
}

/*
 * Read every applicable equality-delete file into memory. A delete whose
 * sequence number exceeds no data file's (seq <= min_data_seq) can never apply
 * -- the strict-< rule -- and is skipped entirely, unread and unvalidated, per
 * the spec (it has no effect on the scan). Each applicable entry is validated
 * (equality_ids present, PARQUET, a present partition_spec_id resolving to an
 * unpartitioned spec -- a partition-scoped equality delete applied globally
 * would over-delete, so it is refused), each equality column is mapped to a
 * Postgres type via the current schema, and the file is read projected to
 * exactly those columns by field id. Rows are kept as Datum arrays in the
 * calling context; the per-file Parquet footer/metadata live in a scratch
 * context reset per file (the 4a memory rule).
 */
static List *
ice_read_eq_deletes(IceScanCtx *c, JsonbContainer *root, const char *path,
					int64 min_data_seq)
{
	List	   *out = NIL;
	ListCell   *lc;
	MemoryContext filectx;

	if (c->eqdel == NIL)
		return NIL;

	filectx = AllocSetContextCreate(CurrentMemoryContext,
									"pgcolumnar iceberg_scan eqdel",
									ALLOCSET_DEFAULT_SIZES);

	foreach(lc, c->eqdel)
	{
		IceEntry   *ed = (IceEntry *) lfirst(lc);
		IceEqDel   *E;
		TupleDesc	dtd;
		TupleTableSlot *wslot;
		TupleTableSlot *rslot;
		Tuplestorestate *ts;
		char	   *safe;
		MemoryContext old;
		List	   *rows;
		int			i;

		/* never applicable: no data file is strictly older than this delete */
		if (ed->seq <= min_data_seq)
			continue;

		/* the spec requires equality_ids when content = 2 */
		if (ed->neq_ids == 0)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: equality delete file \"%s\" has no equality_ids",
							ed->file_path)));
		if (ed->file_format != NULL && pg_strcasecmp(ed->file_format, "PARQUET") != 0)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("iceberg: equality-delete file \"%s\" has format %s; only PARQUET equality deletes are supported",
							ed->file_path, ed->file_format)));
		/* the manifest list must say which partition spec the delete was
		 * written under; without it the scope is undecidable, and defaulting
		 * to "unpartitioned" would silently globalize a scoped delete */
		if (!ed->has_spec_id)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: the manifest list carries no partition_spec_id for equality delete file \"%s\"",
							ed->file_path)));

		E = (IceEqDel *) palloc0(sizeof(IceEqDel));
		E->seq = ed->seq;
		E->spec_id = ed->spec_id;
		E->partitioned = ice_spec_is_partitioned(root, ed->spec_id, path);
		if (E->partitioned)
		{
			/* a partition-scoped delete applies where its (spec id, partition
			 * tuple) equals a data file's; we need a comparable tuple. A delete
			 * whose spec id or values match no data file simply applies to
			 * nothing -- the pass-2 filter yields that no-op, exactly as the
			 * spec requires (a partitioned delete never crosses spec ids), so
			 * no cross-spec refusal is needed or correct. */
			if (ed->npart_cells == 0 ||
				ice_part_incomparable(ed->part_cells, ed->npart_cells))
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("iceberg: partition-scoped equality delete file \"%s\" has a partition tuple this reader cannot compare",
								ed->file_path),
						 errdetail("A float, double, or otherwise uncomparable partition value is not supported.")));
			ice_copy_part_cells(ed->part_cells, ed->npart_cells,
								&E->part_cells, &E->npart_cells);
		}
		E->nids = ed->neq_ids;
		E->ids = (int32 *) palloc(E->nids * sizeof(int32));
		memcpy(E->ids, ed->eq_ids, E->nids * sizeof(int32));
		E->types = (Oid *) palloc(E->nids * sizeof(Oid));
		E->typlen = (int16 *) palloc(E->nids * sizeof(int16));
		E->typbyval = (bool *) palloc(E->nids * sizeof(bool));
		E->tc = (TypeCacheEntry **) palloc(E->nids * sizeof(TypeCacheEntry *));
		rows = NIL;

		old = MemoryContextSwitchTo(filectx);
		dtd = CreateTemplateTupleDesc(E->nids);
		for (i = 0; i < E->nids; i++)
		{
			const char *fname = NULL;

			E->types[i] = ice_eq_col_type(root, E->ids[i], path, c->bound, &fname);
			get_typlenbyval(E->types[i], &E->typlen[i], &E->typbyval[i]);
			E->tc[i] = lookup_type_cache(E->types[i],
										 TYPECACHE_EQ_OPR_FINFO |
										 TYPECACHE_HASH_PROC_FINFO);
			if (!OidIsValid(E->tc[i]->eq_opr_finfo.fn_oid) ||
				!OidIsValid(E->tc[i]->hash_proc_finfo.fn_oid))
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("iceberg: equality delete column \"%s\" has a type with no equality operator or hash function",
								fname)));
			TupleDescInitEntry(dtd, i + 1, fname, E->types[i], -1, 0);
		}
#if PG_VERSION_NUM >= 190000
		/* PG19 asserts firstNonCachedOffsetAttr >= 0 on a manually built
		 * tupdesc; BlessTupleDesc does not compute it, TupleDescFinalize does */
		TupleDescFinalize(dtd);
#endif
		dtd = BlessTupleDesc(dtd);
		wslot = MakeSingleTupleTableSlot(dtd, &TTSOpsVirtual);
		rslot = MakeSingleTupleTableSlot(dtd, &TTSOpsMinimalTuple);

		safe = ice_open_path(c->recorded_root, c->actual_root,
							 ed->file_path, "equality-delete", c->mdpath);
		ts = tuplestore_begin_heap(false, false, work_mem);
		(void) PgColumnarReadParquetByFieldId(safe, dtd, (const int *) E->ids,
											  E->nids, ts, wslot, NULL, 0, c->cfg,
											  c->caller);
		while (tuplestore_gettupleslot(ts, true, false, rslot))
		{
			IceEqRow   *row;

			/* keep the row in the outer context, not the per-file scratch */
			MemoryContextSwitchTo(old);
			row = (IceEqRow *) palloc(sizeof(IceEqRow));
			row->vals = (Datum *) palloc0(E->nids * sizeof(Datum));
			row->nulls = (bool *) palloc(E->nids * sizeof(bool));
			for (i = 0; i < E->nids; i++)
			{
				Datum		d = slot_getattr(rslot, i + 1, &row->nulls[i]);

				if (!row->nulls[i])
					row->vals[i] = datumCopy(d, E->typbyval[i], E->typlen[i]);
			}
			row->hash = ice_eq_hash(E, row->vals, row->nulls, NULL);
			rows = lappend(rows, row);
			MemoryContextSwitchTo(filectx);
		}
		tuplestore_end(ts);
		ExecDropSingleTupleTableSlot(wslot);
		ExecDropSingleTupleTableSlot(rslot);
		MemoryContextSwitchTo(old);

		/* build the hash table: at least one bucket per row, a power of two */
		E->nrows = list_length(rows);
		if (E->nrows > 0)
		{
			ListCell   *rc;

			E->nbuckets = 16;
			while (E->nbuckets < E->nrows && E->nbuckets < (1U << 30))
				E->nbuckets <<= 1;
			E->buckets = (IceEqRow **)
				MemoryContextAllocExtended(CurrentMemoryContext,
										   (Size) E->nbuckets * sizeof(IceEqRow *),
										   MCXT_ALLOC_HUGE | MCXT_ALLOC_ZERO);
			foreach(rc, rows)
			{
				IceEqRow   *row = (IceEqRow *) lfirst(rc);
				uint32		b = row->hash & (E->nbuckets - 1);

				row->next = E->buckets[b];
				E->buckets[b] = row;
			}
		}
		list_free(rows);
		MemoryContextReset(filectx);
		out = lappend(out, E);
	}
	MemoryContextDelete(filectx);
	return out;
}

/* ascending qsort comparator over uint64 file ordinals */
static int
ice_cmp_u64(const void *a, const void *b)
{
	uint64		x = *(const uint64 *) a;
	uint64		y = *(const uint64 *) b;

	return (x < y) ? -1 : (x > y) ? 1 : 0;
}

/*
 * Does a data row (dv/dn, indexed by union column position) match ANY row of
 * equality-delete file E? A delete row matches when ALL of E's equality columns
 * are equal; a null delete value matches a null data value (IS NULL semantics,
 * per the spec), and only a null. mape maps E's column index to the union
 * position the probe read that column into. The data row is hashed once and
 * walks only its bucket's chain. Each chain row it visits adds one to
 * st->visited; each chain row with the same hash is tested for equality and
 * adds one to st->compared. st->longest keeps the most chain rows one walk
 * visited, so a test can see a chain that holds every delete row (#1817).
 */
typedef struct IceEqProbeStats
{
	uint64		visited;		/* chain rows walked, before the hash filter */
	uint64		compared;		/* chain rows tested for equality */
	uint64		longest;		/* most chain rows visited by one walk */
}			IceEqProbeStats;

static bool
ice_eq_file_matches(IceEqDel *E, const int *mape, const Datum *dv,
					const bool *dn, IceEqProbeStats *st)
{
	uint32		h;
	IceEqRow   *row;
	uint64		walked = 0;
	bool		found = false;

	/* a zero-row delete file has no bucket array; it matches nothing */
	if (E->nbuckets == 0)
		return false;
	h = ice_eq_hash(E, dv, dn, mape);
	for (row = E->buckets[h & (E->nbuckets - 1)]; row != NULL; row = row->next)
	{
		bool		all = true;
		int			i;

		walked++;
		if (row->hash != h)
			continue;
		st->compared++;
		for (i = 0; i < E->nids; i++)
		{
			int			k = mape[i];

			if (dn[k] != row->nulls[i])
			{
				all = false;
				break;
			}
			if (!dn[k] &&
				!DatumGetBool(FunctionCall2Coll(&E->tc[i]->eq_opr_finfo,
												DEFAULT_COLLATION_OID,
												dv[k], row->vals[i])))
			{
				all = false;
				break;
			}
		}
		if (all)
		{
			found = true;
			break;
		}
	}
	st->visited += walked;
	if (walked > st->longest)
		st->longest = walked;
	return found;
}

/*
 * The equality-delete PROBE pass over one data file: read only the union of the
 * eligible delete files' equality columns (projected by field id, so this is a
 * whole-file subset read whose tuplestore row index IS the file ordinal), test
 * each row against each eligible delete file, and append matching ordinals to
 * the caller's skip set (skip/nskip/cap, grown in the caller's memory
 * context). Returns the file's total row count, which the caller cross-checks
 * against the second (full) read. Scratch allocations live in c->filectx,
 * reset before returning.
 */
static int64
ice_eq_probe(IceScanCtx *c, IceEntry *d, List *elig,
			 uint64 **skip, int *nskip, int *cap)
{
	int			ne = list_length(elig);
	int			tot = 0;
	int			nuni = 0;
	int		   *uids;
	Oid		   *utypes;
	int		  **map;
	TupleDesc	ptd;
	TupleTableSlot *wslot;
	TupleTableSlot *rslot;
	Tuplestorestate *ts;
	Datum	   *dv;
	bool	   *dn;
	char	   *safe;
	MemoryContext old;
	ListCell   *lc;
	int			e;
	int			k;
	uint64		ord = 0;
	IceEqProbeStats st = {0, 0, 0};
	int64		ndel = 0;
	int			nmatched = 0;

	/* everything below except the skip-set growth is per-data-file scratch,
	 * reclaimed by the reset at the end */
	old = MemoryContextSwitchTo(c->filectx);

	/* the union of the eligible files' equality columns, deduplicated, with a
	 * per-file map from its column index to the union position */
	foreach(lc, elig)
		tot += ((IceEqDel *) lfirst(lc))->nids;
	uids = (int *) palloc(tot * sizeof(int));
	utypes = (Oid *) palloc(tot * sizeof(Oid));
	map = (int **) palloc(ne * sizeof(int *));
	e = 0;
	foreach(lc, elig)
	{
		IceEqDel   *E = (IceEqDel *) lfirst(lc);
		int			i;

		map[e] = (int *) palloc(E->nids * sizeof(int));
		for (i = 0; i < E->nids; i++)
		{
			for (k = 0; k < nuni; k++)
				if (uids[k] == E->ids[i])
					break;
			if (k == nuni)
			{
				uids[nuni] = E->ids[i];
				utypes[nuni] = E->types[i];
				nuni++;
			}
			/* both resolved via the same current-schema lookup */
			Assert(utypes[k] == E->types[i]);
			map[e][i] = k;
		}
		e++;
	}
	ptd = CreateTemplateTupleDesc(nuni);
	for (k = 0; k < nuni; k++)
		TupleDescInitEntry(ptd, k + 1, psprintf("eq%d", uids[k]),
						   utypes[k], -1, 0);
#if PG_VERSION_NUM >= 190000
	TupleDescFinalize(ptd);
#endif
	ptd = BlessTupleDesc(ptd);
	wslot = MakeSingleTupleTableSlot(ptd, &TTSOpsVirtual);
	rslot = MakeSingleTupleTableSlot(ptd, &TTSOpsMinimalTuple);
	safe = ice_open_path(c->recorded_root, c->actual_root, d->file_path,
						 "data-file", c->mdpath);
	ts = tuplestore_begin_heap(false, false, work_mem);
	/* bind through the table's name mapping, as the full read does, so an
	 * id-less (imported) data file's delete columns resolve by name (#2088);
	 * an id the file still lacks stays an error, never a null */
	(void) PgColumnarReadParquetByFieldIdNMStrict(safe, ptd, uids, nuni,
												  (const char *const *) c->nm_names,
												  c->nm_ids, c->nm_count,
												  ts, wslot, c->cfg, c->caller);
	dv = (Datum *) palloc(nuni * sizeof(Datum));
	dn = (bool *) palloc(nuni * sizeof(bool));
	while (tuplestore_gettupleslot(ts, true, false, rslot))
	{
		bool		matched = false;

		CHECK_FOR_INTERRUPTS();
		for (k = 0; k < nuni; k++)
			dv[k] = slot_getattr(rslot, k + 1, &dn[k]);
		e = 0;
		foreach(lc, elig)
		{
			if (ice_eq_file_matches((IceEqDel *) lfirst(lc), map[e], dv, dn,
									&st))
			{
				matched = true;
				break;
			}
			e++;
		}
		if (matched)
		{
			nmatched++;
			/* grow the skip set in the caller's context, not the scratch */
			MemoryContextSwitchTo(old);
			if (*nskip == *cap)
			{
				*cap = *cap ? *cap * 2 : 16;
				*skip = (*skip == NULL)
					? (uint64 *) palloc(*cap * sizeof(uint64))
					: (uint64 *) repalloc(*skip, *cap * sizeof(uint64));
			}
			(*skip)[(*nskip)++] = ord;
			MemoryContextSwitchTo(c->filectx);
		}
		ord++;
	}
	tuplestore_end(ts);
	ExecDropSingleTupleTableSlot(wslot);
	ExecDropSingleTupleTableSlot(rslot);
	MemoryContextSwitchTo(old);
	MemoryContextReset(c->filectx);

	/* the probe's cost, for tests and diagnosis (#1817): how many chain rows
	 * it walked, how many of them it tested for equality, and the longest
	 * single walk */
	foreach(lc, elig)
		ndel += ((IceEqDel *) lfirst(lc))->nrows;
	elog(DEBUG1, "pgcolumnar iceberg_scan equality-delete probe: data_rows=" UINT64_FORMAT
		 " delete_files=%d delete_rows=" INT64_FORMAT " visited=" UINT64_FORMAT
		 " longest_walk=" UINT64_FORMAT " comparisons=" UINT64_FORMAT " matched=%d",
		 ord, list_length(elig), ndel, st.visited, st.longest, st.compared,
		 nmatched);
	return (int64) ord;
}

/*
 * The body of iceberg_scan, factored (#388 phase 7) so the REST catalog client
 * reads a table it resolved by name through the very same path. `path` is a
 * metadata.json location (local or remote), `tupdesc` the caller's column
 * definition list; the rows land in a materialize-mode tuplestore on `rsinfo`.
 */
int64
PgColumnarIcebergScanCore(const char *path, const PgColumnarIceSnapshotSel *sel,
						  TupleDesc tupdesc,
						  const PgColumnarObjStoreConfig *cfg,
						  Tuplestorestate *tupstore,
						  PgColumnarIceFileFilter filter, void *filterarg,
						  const bool *needTop, const char *caller)
{
	IceScanCtx	ctx;
	IceBound	bound;
	JsonbContainer *root;
	int		   *field_ids;
	int			nfield;
	PgColumnarNestSpec **nested;
	HTAB	   *posidx;
	int			ndvs;
	List	   *eqdels;
	ListCell   *lc;
	int64		pruned = 0;

	ctx.cfg = cfg;				/* vended storage creds for every file, or NULL */
	ctx.needTop = needTop;
	ctx.caller = caller;

	/* resolve the snapshot once, then map output column names -> field ids via
	 * the schema it binds (the current schema without a selector) */
	root = ice_load(path, cfg, sel, true, &bound);
	ctx.bound = &bound;
	field_ids = ice_field_ids_for_columns(root, tupdesc, path, &bound, &nfield,
										  needTop, &nested);
	ice_name_mapping(root, path, &ctx.nm_names, &ctx.nm_ids, &ctx.nm_count);

	ctx.tupstore = tupstore;
	ctx.tupdesc = tupdesc;
	ctx.slot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsVirtual);
	ctx.field_ids = field_ids;
	ctx.nfield = nfield;
	ctx.nested = nested;
	ctx.filectx = AllocSetContextCreate(CurrentMemoryContext,
										"pgcolumnar iceberg_scan file",
										ALLOCSET_DEFAULT_SIZES);
	ctx.recorded_root = NULL;
	ctx.actual_root = NULL;
	ctx.mdpath = NULL;
	ctx.data = NIL;
	ctx.posdel = NIL;
	ctx.eqdel = NIL;
	ctx.dataidx = NULL;

	/* pass 1: collect the snapshot's data and delete entries (reuse the
	 * metadata already parsed for the schema, so the file is read once) */
	ice_walk_data_files(path, root, &bound, true, ice_scan_cb, &ctx, cfg);
	ice_dedup_deletes(&ctx);

	/* pruning: a caller-supplied filter may skip a whole data file whose
	 * partition value or column bounds cannot match the scan's predicate
	 * (the FDW). Skipping a file never changes correctness -- a false-negative
	 * just reads a file that would have returned no rows -- so the filter is
	 * only ever an optimization, never a source of wrong results. It is
	 * decided here, before any delete file is read, so the position deletes
	 * of a pruned data file are never kept (#2126). */
	if (filter != NULL)
	{
		foreach(lc, ctx.data)
		{
			IceEntry   *d = (IceEntry *) lfirst(lc);
			PgColumnarIceFileMeta meta;

			meta.cells = d->part_cells;
			meta.ncells = d->npart_cells;
			meta.spec_id = d->spec_id;
			meta.lower = d->lower_bounds;
			meta.nlower = d->nlower;
			meta.upper = d->upper_bounds;
			meta.nupper = d->nupper;
			d->pruned = filter(filterarg, &meta);
			if (d->pruned)
				pruned++;
		}
	}

	/* index the position-delete files once by the data file each row names,
	 * and read the applicable equality-delete files once into per-file
	 * delete-row sets (both kinds are snapshot-global; equality deletes are
	 * validated against the metadata -- equality_ids present, a present
	 * partition_spec_id naming an unpartitioned spec, mappable column types --
	 * while a delete no data file is strictly older than is skipped as having
	 * no effect) */
	if (ctx.posdel != NIL)
		ctx.dataidx = ice_data_index(&ctx);
	posidx = ice_index_pos_deletes(&ctx);
	{
		int64		fmtver = 0;
		int64		min_data_seq = PG_INT64_MAX;

		/* the format-version VALUE gates v3 deletion vectors; its presence
		 * was already required when the snapshot was resolved */
		if (!ice_num_int64(ice_field(root, "format-version"), &fmtver))
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("iceberg: \"%s\" has a non-numeric format-version",
							path)));
		ndvs = ice_read_dvs(&ctx, fmtver);
		foreach(lc, ctx.data)
			min_data_seq = Min(min_data_seq, ((IceEntry *) lfirst(lc))->seq);
		eqdels = ice_read_eq_deletes(&ctx, root, path, min_data_seq);
	}

	/* pass 2: read each data file, skipping the positions its deletes drop */
	foreach(lc, ctx.data)
	{
		IceEntry   *d = (IceEntry *) lfirst(lc);
		const char *dp = d->file_path;
		uint64	   *skip = NULL;
		int			nskip = 0;
		int			cap = 0;
		List	   *elig = NIL;
		int64		probe_rows = -1;
		int64		returned;
		char	   *safe;
		MemoryContext old;
		ListCell   *lc2;

		/* pruned above, before the deletes were indexed */
		if (d->pruned)
			continue;

		if (d->file_format != NULL && pg_strcasecmp(d->file_format, "PARQUET") != 0)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("iceberg: data file \"%s\" has format %s; only PARQUET is supported",
							d->file_path, d->file_format)));

		/* deletion vectors first: a DV applies under the same <= sequence rule
		 * as position-delete files (data_seq <= dv_seq, so the comparison is
		 * >=), and an applicable DV SUPERSEDES position-delete files for its
		 * data file -- the spec's scope rule applies a position-delete file
		 * only when no DV must be applied, because a writer adding a DV must
		 * fold all existing position deletes into it. */
		{
			bool		dv_applies = false;
			int			pd_visited = 0;
			int			pd_applied = 0;
			int			pd_compared = 0;

			/* the data file's vector, through its group: at most one */
			if (ndvs > 0)
			{
				int			unused = 0;
				IcePosGroup *dg = ice_posdel_find(ctx.dataidx, dp, &unused);
				IceDvDel   *dv = dg != NULL ? dg->dv : NULL;

				if (dv != NULL && dv->seq >= d->seq)
				{
					dv_applies = true;
					if (dv->npos > 0)
					{
						while (nskip + dv->npos > cap)
							cap = cap ? cap * 2 : 16;
						skip = (skip == NULL)
							? (uint64 *) palloc(cap * sizeof(uint64))
							: (uint64 *) repalloc(skip, cap * sizeof(uint64));
						memcpy(skip + nskip, dv->pos,
							   dv->npos * sizeof(uint64));
						nskip += (int) dv->npos;
					}
				}
			}

			/* gather the ordinals to drop: position deletes that target this
			 * file and whose data sequence number is >= the data file's. The
			 * spec rule is data_seq <= delete_seq (a position delete applies
			 * to data written in the same commit or earlier), so the
			 * comparison is >=, not > -- an equal sequence number (a
			 * single-commit upsert) still applies. Equality deletes use
			 * strict < instead. Skipped entirely when a DV applies. Only the
			 * rows naming this file are visited, through the index (#1868). */
			if (!dv_applies)
			{
				IcePosGroup *g = ice_posdel_find(posidx, dp, &pd_compared);
				int			k;

				for (k = 0; g != NULL && k < g->nruns; k++)
				{
					IcePosRun  *r = &g->runs[k];

					pd_visited += (int) r->n;
					if (r->seq < d->seq || r->n == 0)
						continue;
					pd_applied += (int) r->n;
					while (nskip + r->n > cap)
						cap = cap ? cap * 2 : 16;
					skip = (skip == NULL)
						? (uint64 *) MemoryContextAllocHuge(CurrentMemoryContext,
															cap * sizeof(uint64))
						: (uint64 *) repalloc_huge(skip, cap * sizeof(uint64));
					memcpy(skip + nskip, r->pos, r->n * sizeof(uint64));
					nskip += (int) r->n;
				}
			}
			/* the lookup's cost, for tests and diagnosis (#1868) */
			elog(DEBUG1, "pgcolumnar iceberg_scan position deletes: compared=%d visited=%d applied=%d",
				 pd_compared, pd_visited, pd_applied);
		}

		/* equality deletes: STRICTLY newer than the data file only (spec rule
		 * data_seq < delete_seq -- the opposite boundary from position deletes;
		 * an equality delete never touches data from its own commit). Eligible
		 * files drive a probe pass over this data file's equality columns that
		 * appends the matching ordinals to the same skip set. */
		foreach(lc2, eqdels)
		{
			IceEqDel   *E = (IceEqDel *) lfirst(lc2);

			if (E->seq <= d->seq)
				continue;
			/* an unpartitioned-spec equality delete is global (4b); a
			 * partition-scoped one applies only to a data file of the same
			 * spec id whose partition tuple equals the delete's */
			if (E->partitioned)
			{
				/* the data file's spec id decides whether a partition-scoped
				 * delete applies to it; a missing one (corrupt metadata --
				 * partition_spec_id is required) would default to 0 and could
				 * silently exclude a delete that should apply (under-delete),
				 * the mirror of the delete-side check that already refuses. */
				if (!d->has_spec_id)
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("iceberg: data file \"%s\" carries no partition_spec_id, which a partition-scoped equality delete's scope depends on",
									d->file_path)));
				if (E->spec_id != d->spec_id)
					continue;	/* a different partition spec */
				if (ice_part_incomparable(d->part_cells, d->npart_cells))
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("iceberg: data file \"%s\" has a partition tuple this reader cannot compare against a partition-scoped equality delete",
									d->file_path)));
				if (!ice_part_cells_equal(E->part_cells, E->npart_cells,
										  d->part_cells, d->npart_cells))
					continue;	/* a different partition value */
			}
			elig = lappend(elig, E);
		}
		if (elig != NIL)
			probe_rows = ice_eq_probe(&ctx, d, elig, &skip, &nskip, &cap);

		if (nskip > 1)			/* the reader wants the set sorted and unique */
		{
			int			w = 1;
			int			k;

			qsort(skip, nskip, sizeof(uint64), ice_cmp_u64);
			for (k = 1; k < nskip; k++)
				if (skip[k] != skip[w - 1])
					skip[w++] = skip[k];
			nskip = w;
		}

		/* resolve and read inside the per-file context so the opened path string
		 * and the reader's footer/metadata are reclaimed by the reset, not left
		 * to accumulate one-per-data-file across the scan */
		old = MemoryContextSwitchTo(ctx.filectx);
		safe = ice_open_path(ctx.recorded_root, ctx.actual_root, d->file_path,
							 "data-file", ctx.mdpath);
		returned = PgColumnarReadParquetByFieldIdNM(safe, ctx.tupdesc, ctx.field_ids,
													ctx.nfield,
													(const char *const *) ctx.nm_names,
													ctx.nm_ids, ctx.nm_count,
													ctx.tupstore, ctx.slot,
													skip, nskip, ctx.needTop,
													(const PgColumnarNestSpec *const *) ctx.nested,
													ctx.cfg, ctx.caller);
		MemoryContextSwitchTo(old);
		MemoryContextReset(ctx.filectx);

		/* the probe and the full read walked the same file: the full read must
		 * return exactly the probe's row count minus the in-range skips, or the
		 * two passes disagreed on ordinals */
		if (probe_rows >= 0)
		{
			int64		expect = probe_rows;
			int			k;

			for (k = 0; k < nskip; k++)
				if (skip[k] < (uint64) probe_rows)
					expect--;
			if (returned != expect)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("iceberg: data file \"%s\" returned " INT64_FORMAT " rows where " INT64_FORMAT " were expected after deletes",
								d->file_path, returned, expect)));
		}
		if (skip != NULL)
			pfree(skip);
		list_free(elig);
	}

	if (posidx != NULL)
		hash_destroy(posidx);
	MemoryContextDelete(ctx.filectx);
	ExecDropSingleTupleTableSlot(ctx.slot);
	return pruned;
}

/*
 * The body of iceberg_scan: read the whole table (no pruning) into a
 * materialize-mode tuplestore on rsinfo. Thin wrapper over the filtered core.
 */
void
PgColumnarIcebergScanInto(const char *path, const PgColumnarIceSnapshotSel *sel,
						  TupleDesc tupdesc,
						  ReturnSetInfo *rsinfo,
						  const PgColumnarObjStoreConfig *cfg,
						  const char *caller)
{
	MemoryContext oldcxt;
	TupleDesc	outdesc;
	Tuplestorestate *tupstore;

	oldcxt = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	outdesc = CreateTupleDescCopy(tupdesc);
	tupstore = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = outdesc;
	MemoryContextSwitchTo(oldcxt);

	(void) PgColumnarIcebergScanCore(path, sel, outdesc, cfg, tupstore, NULL, NULL,
									 NULL, caller);
}

PG_FUNCTION_INFO_V1(pgcolumnar_iceberg_scan);

/*
 * pgcolumnar.iceberg_scan(metadata_path text) returns setof record
 *
 * Read an Apache Iceberg table at its current snapshot. The caller supplies a
 * column definition list; each output column name is resolved to a field id via
 * the table's current schema, and every live data file is read projected by
 * those ids -- so a data file written before a column rename still reads, since
 * Iceberg selects columns by id, not name or position.
 *
 * Row-level deletes are applied, each kind under its own spec rule:
 *
 * - Position deletes drop the listed row ordinals of the data file they name,
 *   when the data file's data sequence number is less than OR EQUAL TO the
 *   delete's (a position delete applies to data written in the same commit or
 *   earlier, so the same-sequence upsert case counts).
 * - v3 deletion vectors (Puffin files) are position deletes in bitmap form:
 *   the same <= sequence rule, scoped to their referenced_data_file. An
 *   applicable DV SUPERSEDES position-delete files for its data file (the
 *   spec's scope rule; the writer folded their deletes into it). At most one
 *   DV may reference a data file; deletion vectors are refused below
 *   format-version 3.
 * - Equality deletes drop every data row whose equality_ids column values match
 *   a delete row (all columns equal; null matches null), when the data file's
 *   sequence number is STRICTLY LESS THAN the delete's (an equality delete
 *   never touches same-commit data). An unpartitioned-spec equality delete is
 *   global; a partition-scoped one applies only to a data file whose partition
 *   (spec id and tuple) equals the delete's, comparing the stored transformed
 *   partition tuples (phase 5). A partition-scoped delete matching no data
 *   file's spec, or carrying an uncomparable partition value, is refused.
 *
 * Only PARQUET files are read. Superuser / pg_read_server_files;
 * materialize-mode SRF.
 */
static Datum
ice_scan(FunctionCallInfo fcinfo, const PgColumnarIceSnapshotSel *sel)
{
	char	   *path = text_to_cstring(PG_GETARG_TEXT_PP(0));
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	TupleDesc	tupdesc;

	if (!has_privs_of_role(GetUserId(), ROLE_PG_READ_SERVER_FILES))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be superuser or a member of the pg_read_server_files role to read a server file")));
	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) ||
		(rsinfo->allowedModes & SFRM_Materialize) == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("set-valued function called in a context that cannot accept a set")));
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("pgcolumnar.iceberg_scan requires a column definition list"),
				 errhint("Call it as SELECT * FROM pgcolumnar.iceberg_scan(path) AS t(col1 type1, ...).")));

	PgColumnarIcebergScanInto(path, sel, tupdesc, rsinfo, NULL, "pgcolumnar.iceberg_scan");
	return (Datum) 0;
}

Datum
pgcolumnar_iceberg_scan(PG_FUNCTION_ARGS)
{
	return ice_scan(fcinfo, NULL);
}

/*
 * The time-travel overloads (#2113): iceberg_scan(metadata_path, snapshot_id
 * bigint | as_of timestamptz | ref text). Not STRICT: a NULL path returns zero
 * rows, as the STRICT one-argument form does, and a NULL selector is refused
 * (22004) rather than read as "current" or as an empty table.
 */
static Datum
ice_scan_sel(FunctionCallInfo fcinfo, PgColumnarIceSelKind kind)
{
	PgColumnarIceSnapshotSel sel;

	if (PG_ARGISNULL(0))
		return ice_srf_none(fcinfo);
	PgColumnarIcebergSelFromArg(fcinfo, 1, kind, &sel);
	return ice_scan(fcinfo, &sel);
}

PG_FUNCTION_INFO_V1(pgcolumnar_iceberg_scan_snapshot_id);
PG_FUNCTION_INFO_V1(pgcolumnar_iceberg_scan_as_of);
PG_FUNCTION_INFO_V1(pgcolumnar_iceberg_scan_ref);

Datum
pgcolumnar_iceberg_scan_snapshot_id(PG_FUNCTION_ARGS)
{
	return ice_scan_sel(fcinfo, PGC_ICE_SEL_SNAPSHOT_ID);
}

Datum
pgcolumnar_iceberg_scan_as_of(PG_FUNCTION_ARGS)
{
	return ice_scan_sel(fcinfo, PGC_ICE_SEL_AS_OF);
}

Datum
pgcolumnar_iceberg_scan_ref(PG_FUNCTION_ARGS)
{
	return ice_scan_sel(fcinfo, PGC_ICE_SEL_REF);
}
