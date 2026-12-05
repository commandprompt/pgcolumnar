/*-------------------------------------------------------------------------
 *
 * columnar_parquet_reader.h
 *		The narrow public surface of the hand-written Parquet reader: reading a
 *		file's rows into a tuplestore, projected by Parquet field id. The Iceberg
 *		scan (columnar_iceberg.c) uses this to read each data file by the table's
 *		field ids; everything else in the reader stays file-local.
 *
 *-------------------------------------------------------------------------
 */
#ifndef COLUMNAR_PARQUET_READER_H
#define COLUMNAR_PARQUET_READER_H

#include "postgres.h"

#include "access/tupdesc.h"
#include "executor/tuptable.h"
#include "utils/tuplestore.h"

#include "columnar_objstore.h"	/* PgColumnarObjStoreConfig */

/*
 * Read one Parquet file's rows into `tupstore`, binding output column i (of
 * `tupdesc`) to the file column whose Parquet field id equals field_ids[i], and
 * dropping any row whose 0-based file ordinal is in the sorted-ascending
 * `skipPos` set (Iceberg position deletes; pass NULL/0 to keep every row). This
 * is the field-id projection of pgcolumnar.read_parquet, exposed for the Iceberg
 * scan. `slot` must match `tupdesc`. `path` should already be an opened-safe
 * resolved path (the caller applies its own path boundary). Returns rows read.
 */
extern int64 PgColumnarReadParquetByFieldId(const char *path, TupleDesc tupdesc,
											 const int *field_ids, int nfield,
											 Tuplestorestate *tupstore,
											 TupleTableSlot *slot,
											 const uint64 *skipPos, int nSkipPos,
											 const PgColumnarObjStoreConfig *cfg,
											 const char *caller);

/*
 * A nested Iceberg column (#2118): the declared PostgreSQL type of one node of
 * a struct, list or map, already checked against the table's current schema,
 * with the Iceberg field id the node binds by in each data file. A struct binds
 * a composite (child[] is per composite attribute, NULL for a dropped one), a
 * list a one-dimensional array (child[0] is the element), a map an array of a
 * composite (child[0] the key, child[1] the value, key_attno and value_attno
 * their attributes in the composite), and a primitive a scalar. UNREAD marks a
 * column the scan does not read whose shape is refused (two repeated levels):
 * it binds nothing and reads NULL.
 */
typedef enum PgColumnarNestKind
{
	PGC_NEST_PRIM,
	PGC_NEST_STRUCT,
	PGC_NEST_LIST,
	PGC_NEST_MAP,
	PGC_NEST_UNREAD
} PgColumnarNestKind;

typedef struct PgColumnarNestSpec
{
	PgColumnarNestKind kind;
	int			field_id;
	Oid			typid;			/* the declared type of this node */
	int32		typmod;
	int			nchild;
	struct PgColumnarNestSpec **child;
	int			key_attno;		/* MAP: attribute of the entry composite */
	int			value_attno;
	char	   *path;			/* "st.inner.x", for messages */
} PgColumnarNestSpec;

/*
 * As above, plus an Iceberg name mapping (schema.name-mapping.default): for a
 * data file whose columns carry no field ids, an id-less column's field id is
 * taken from the (nm_names[k] -> nm_ids[k]) table by the column's name. A file
 * that carries ids ignores the mapping; nm_count 0 behaves like the plain call.
 * needTop, when not NULL, is indexed by tupdesc attribute (0-based), not by the
 * file's bound columns, which skip dropped and absent attributes (#2353).
 * nested, when not NULL, is parallel to field_ids: a struct, list or map
 * column's bind tree (#2118), or NULL for a primitive column.
 */
extern int64 PgColumnarReadParquetByFieldIdNM(const char *path, TupleDesc tupdesc,
											   const int *field_ids, int nfield,
											   const char *const *nm_names,
											   const int *nm_ids, int nm_count,
											   Tuplestorestate *tupstore,
											   TupleTableSlot *slot,
											   const uint64 *skipPos,
											   int nSkipPos,
											   const bool *needTop,
											   const PgColumnarNestSpec *const *nested,
											   const PgColumnarObjStoreConfig *cfg,
											   const char *caller);

/*
 * As PgColumnarReadParquetByFieldIdNM, but a projected field id that no file
 * column carries (natively or through the mapping) is an error, not a null.
 * Used by the Iceberg equality-delete probe: an unbound delete column must be
 * refused, because reading it as null would keep rows the delete removes.
 */
extern int64 PgColumnarReadParquetByFieldIdNMStrict(const char *path,
													 TupleDesc tupdesc,
													 const int *field_ids,
													 int nfield,
													 const char *const *nm_names,
													 const int *nm_ids,
													 int nm_count,
													 Tuplestorestate *tupstore,
													 TupleTableSlot *slot,
													 const PgColumnarObjStoreConfig *cfg,
													 const char *caller);

#endif							/* COLUMNAR_PARQUET_READER_H */
