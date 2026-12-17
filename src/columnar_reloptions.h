/*-------------------------------------------------------------------------
 * columnar_reloptions.h
 *		Storage options in CREATE TABLE ... WITH and ALTER TABLE ... SET/RESET,
 *		and a partitioned parent's defaults for its new partitions (#2115).
 *		See columnar_reloptions.c.
 *-------------------------------------------------------------------------
 */
#ifndef COLUMNAR_RELOPTIONS_H
#define COLUMNAR_RELOPTIONS_H

#include "postgres.h"
#include "nodes/nodes.h"

typedef struct PgColumnarOptionsWork PgColumnarOptionsWork;

extern PgColumnarOptionsWork *PgColumnarOptionsBefore(Node **parsetree, bool *skip);
extern void PgColumnarOptionsAfter(PgColumnarOptionsWork *work);
extern void PgColumnarOptionsAbort(PgColumnarOptionsWork *work);
extern void PgColumnarOptionsReset(void);
extern void PgColumnarNoteCreatedRelation(Oid relid);
extern int	pgcolumnar_pin_search_path(void);

#endif							/* COLUMNAR_RELOPTIONS_H */
