/*-------------------------------------------------------------------------
 * columnar_iceberg.h
 *		Internal interface to the Iceberg reader (#388).
 *-------------------------------------------------------------------------
 */
#ifndef COLUMNAR_ICEBERG_H
#define COLUMNAR_ICEBERG_H

#include "funcapi.h"
#include "access/tupdesc.h"
#include "datatype/timestamp.h"
#include "utils/jsonb.h"
#include "utils/tuplestore.h"

#include "columnar_objstore.h"	/* PgColumnarObjStoreConfig */

struct PgColumnarAvroPartCell;
struct PgColumnarAvroBound;

/*
 * Parse JSON text a table or a REST catalog supplied into jsonb, refusing with
 * 54000 a document holding more values, or more objects and arrays, than
 * pgcolumnar.iceberg_json_max_values and pgcolumnar.iceberg_json_max_containers
 * allow, before it is built (#2434). `what` and `path` (NULL for none) name
 * the document in a refusal.
 */
#define PGC_ICE_JSON_MAX_VALUES_DEFAULT		8000000
#define PGC_ICE_JSON_MAX_CONTAINERS_DEFAULT	1000000
extern int	pgcolumnar_iceberg_json_max_values;
extern int	pgcolumnar_iceberg_json_max_containers;
extern Jsonb *PgColumnarIcebergParseJson(char *json, const char *what,
										 const char *path);

/*
 * What a per-data-file filter (the FDW's pruning) sees about one data file: its
 * typed partition tuple (already transformed) and spec id, and its column
 * lower/upper bounds (Iceberg single-value binary, keyed by field id).
 */
typedef struct PgColumnarIceFileMeta
{
	const struct PgColumnarAvroPartCell *cells;
	int			ncells;
	int32		spec_id;
	const struct PgColumnarAvroBound *lower;
	int			nlower;
	const struct PgColumnarAvroBound *upper;
	int			nupper;
} PgColumnarIceFileMeta;

/*
 * A per-data-file filter for a filtered Iceberg scan: return true to SKIP
 * (prune) the file, false to read it.
 */
typedef bool (*PgColumnarIceFileFilter) (void *arg,
										 const PgColumnarIceFileMeta *meta);

/*
 * Which snapshot of an Iceberg table to read (#2113): the current one, one named
 * by id, the one current at a point in time (from snapshot-log), or the one a
 * branch or tag points at. A NULL selector means current. PINNED is internal to
 * the foreign table: BeginForeignScan resolves the user's selector once and pins
 * the result as a concrete (snapshot id, schema id), so the later metadata reads
 * of one scan select by id and cannot re-apply the selector to a file that
 * changed behind the path.
 */
typedef enum PgColumnarIceSelKind
{
	PGC_ICE_SEL_CURRENT = 0,
	PGC_ICE_SEL_SNAPSHOT_ID,
	PGC_ICE_SEL_AS_OF,
	PGC_ICE_SEL_REF,
	PGC_ICE_SEL_PINNED
} PgColumnarIceSelKind;

typedef struct PgColumnarIceSnapshotSel
{
	PgColumnarIceSelKind kind;
	int64		snapshot_id;	/* SNAPSHOT_ID; PINNED when has_snapshot */
	TimestampTz as_of;			/* AS_OF; DT_NOEND for infinity */
	const char *ref;			/* REF: a refs key, exact and case-sensitive */
	bool		has_snapshot;	/* PINNED: false when the table had none */
	bool		schema_current; /* PINNED: bind the table's current schema */
	int64		schema_id;		/* PINNED, unless schema_current */
} PgColumnarIceSnapshotSel;

/*
 * Resolve `sel` against the metadata at `path` and return it pinned (kind
 * PINNED) in *out. Raises every refusal the selector can raise.
 */
extern void PgColumnarIcebergPinSnapshot(const char *path,
										 const PgColumnarObjStoreConfig *cfg,
										 const PgColumnarIceSnapshotSel *sel,
										 PgColumnarIceSnapshotSel *out);

/*
 * Parse a foreign-table as_of option: "infinity", or the strict ISO 8601 form
 * YYYY-MM-DD[T ]hh:mm[:ss[.f{1,6}]] then Z or +-HH[[:]MM]. Reads no session
 * setting. False when `s` is not in that grammar or a field is out of range.
 */
extern bool PgColumnarIcebergParseAsOf(const char *s, TimestampTz *out);

/* zero rows from a set-returning function (a NULL path to a non-STRICT form) */
extern Datum PgColumnarIcebergSrfNone(FunctionCallInfo fcinfo);

/*
 * Read the selector argument `argno` of a SQL-callable overload into *sel, of
 * the given kind (SNAPSHOT_ID bigint, AS_OF timestamptz, REF text). Raises
 * 22004 when it is NULL.
 */
extern void PgColumnarIcebergSelFromArg(FunctionCallInfo fcinfo, int argno,
										PgColumnarIceSelKind kind,
										PgColumnarIceSnapshotSel *sel);

/*
 * Read the Iceberg table whose current metadata.json is at `path` (a local or
 * remote URI) into a materialize-mode tuplestore on `rsinfo`, projecting the
 * columns named by `tupdesc`. This is the body of iceberg_scan, shared with the
 * REST catalog client, which resolves a table by name into a metadata location
 * and reads it through the same path. `cfg` is the object-store config for every
 * remote file of the table (catalog-vended storage credentials), or NULL to use
 * the ambient environment. Raises on any failure.
 */
extern void PgColumnarIcebergScanInto(const char *path,
									  const PgColumnarIceSnapshotSel *sel,
									  TupleDesc tupdesc,
									  ReturnSetInfo *rsinfo,
									  const PgColumnarObjStoreConfig *cfg,
									  const char *caller);

/*
 * As PgColumnarIcebergScanInto, but reads into the caller-owned `tupstore` and
 * applies `filter` per data file (NULL reads all). Returns the number of data
 * files pruned. `tupdesc` is the output/projection descriptor, caller-owned. The
 * vehicle for the Iceberg FDW: it obtains the file list, prunes by the filter,
 * and reads the survivors (with their deletes applied) into the tuplestore.
 */
extern int64 PgColumnarIcebergEstimateRows(const char *path,
											const PgColumnarIceSnapshotSel *sel);
extern int64 PgColumnarIcebergScanCore(const char *path,
									   const PgColumnarIceSnapshotSel *sel,
									   TupleDesc tupdesc,
									   const PgColumnarObjStoreConfig *cfg,
									   Tuplestorestate *tupstore,
									   PgColumnarIceFileFilter filter,
									   void *filterarg,
									   const bool *needTop,
									   const char *caller);

/*
 * Map the current partition spec's IDENTITY fields to `tupdesc` columns for FDW
 * pruning: *out_attno[k] is the 1-based attno the identity partition field at
 * partition-tuple position k maps to (0 for a non-identity transform or an
 * absent source column); *out_npos the partition field count; *out_specid the
 * current spec id (a data file with a different spec_id must not be pruned with
 * this map). palloc'd in the current context.
 */
extern void PgColumnarIcebergIdentityPartMap(const char *path,
											 const PgColumnarIceSnapshotSel *sel,
											 const PgColumnarObjStoreConfig *cfg,
											 TupleDesc tupdesc,
											 int **out_attno, int *out_npos,
											 int32 *out_specid);

/*
 * Per-column current-schema field ids, length tupdesc->natts, for FDW metrics
 * pruning keyed by field id. 0 when absent, or when the field's bounds cannot be
 * read as the column's type (a decimal under an int column, #2086). palloc'd in
 * the current context.
 */
extern int *PgColumnarIcebergColumnFieldIds(const char *path,
											const PgColumnarIceSnapshotSel *sel,
											const PgColumnarObjStoreConfig *cfg,
											TupleDesc tupdesc);

/*
 * Refuse (42804) a column whose declared type the reader refuses for every data
 * file written under its Iceberg field's current type, before any file is pruned
 * (#2190), so a filter cannot turn the refusal into rows or an empty answer.
 */
extern void PgColumnarIcebergCheckColumnTypes(const char *path,
											  const PgColumnarIceSnapshotSel *sel,
											  const PgColumnarObjStoreConfig *cfg,
											  TupleDesc tupdesc,
											  const char *relname);

/*
 * Map the current spec's bucket[N] fields to columns for FDW bucket pruning: per
 * bucket field, its partition-tuple position (*out_pos), source column attno
 * (*out_attno), and bucket count (*out_n); *out_count fields; *out_specid the
 * current spec id. palloc'd in the current context.
 */
extern void PgColumnarIcebergBucketMap(const char *path,
									   const PgColumnarIceSnapshotSel *sel,
									   const PgColumnarObjStoreConfig *cfg,
									   TupleDesc tupdesc, int **out_pos,
									   int **out_attno, int **out_n,
									   int *out_count, int32 *out_specid);

/*
 * Map the current spec's truncate[W] fields to columns for FDW truncate pruning:
 * per field its partition-tuple position, source attno, and width W. palloc'd.
 */
extern void PgColumnarIcebergTruncateMap(const char *path,
										 const PgColumnarIceSnapshotSel *sel,
										 const PgColumnarObjStoreConfig *cfg,
										 TupleDesc tupdesc, int **out_pos,
										 int **out_attno, int **out_w,
										 int *out_count, int32 *out_specid);

/*
 * Map the current spec's day() fields to columns for FDW temporal pruning: per
 * field its partition-tuple position and source attno. palloc'd.
 */
extern void PgColumnarIcebergDayMap(const char *path,
									const PgColumnarIceSnapshotSel *sel,
									const PgColumnarObjStoreConfig *cfg,
									TupleDesc tupdesc, int **out_pos,
									int **out_attno, int *out_count,
									int32 *out_specid);

extern void PgColumnarIcebergTemporalMap(const char *path,
										 const PgColumnarIceSnapshotSel *sel,
										 const PgColumnarObjStoreConfig *cfg,
										 TupleDesc tupdesc,
										 const char *transform,
										 int **out_pos, int **out_attno,
										 int *out_count, int32 *out_specid);

#endif							/* COLUMNAR_ICEBERG_H */
