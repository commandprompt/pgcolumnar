/*-------------------------------------------------------------------------
 *
 * columnar_reader.h
 *		The read side of pgColumnar: what columnar_reader.c offers the scan and fold paths.
 *
 * Split out of columnar.h (#496). Every declaration here had exactly ONE
 * consumer outside its defining file, so it was a private arrangement between
 * two files that the other twenty were forced to recompile for.
 *
 * The shared vocabulary these signatures take stays in columnar.h, which this
 * includes.
 *
 * Written fresh for pgColumnar.
 *
 *-------------------------------------------------------------------------
 */
#ifndef PGCOLUMNAR_READER_H
#define PGCOLUMNAR_READER_H

#include "columnar.h"

extern void PgColumnarReleaseFetchCache(void);
extern void PgColumnarKeepFetchCache(void);
extern void PgColumnarFetchCacheInvalidate(void);
extern void PgColumnarGroupMemoReset(bool contextsLive);
extern void PgColumnarSelfMemoInvalidate(void);
extern void PgColumnarSelfMemoReset(bool contextsLive);

extern bool PgColumnarReadNextRowFiltered(PgColumnarReadState *readState,
										Datum *values, bool *nulls,
										uint64 *rowNumber,
										const bool *qualCols,
										PgColumnarRowFilter filter,
										PgColumnarRowFilter filterNoCount,
										void *filterArg);

extern uint64 PgColumnarRowsFilteredEarly(PgColumnarReadState *readState);

extern bool PgColumnarReadFoldNextGroup(PgColumnarReadState *readState);

extern void PgColumnarReadFoldGroupInfo(PgColumnarReadState *readState, uint64 *nrows,
									  const char **deleteMask, uint32 *deleteMaskLen,
									  const bool **skipVec, bool *decodeSkipped,
									  const uint32 **vecStart,
									  int *vectorCount);

extern bool PgColumnarReadFoldColumn(PgColumnarReadState *readState, int attidx,
								   const char **validity, const char **packed,
								   int16 *attlen, const uint32 **vecRawLen);

extern void PgColumnarReadSetEmitDeleted(PgColumnarReadState *readState, bool emit);
extern void PgColumnarReadSetDeadHorizon(PgColumnarReadState *readState, Snapshot horizon);
extern bool PgColumnarReadLastRowDeleted(PgColumnarReadState *readState);
extern void PgColumnarReadSetProjection(PgColumnarReadState *readState,
										Bitmapset *projectedColumns);

extern int	PgColumnarReadProjectedCount(PgColumnarReadState *readState);

extern PgColumnarLivenessCache *PgColumnarBuildLivenessCache(Relation rel,
														 Snapshot snapshot);

extern bool PgColumnarLivenessCacheIsLive(PgColumnarLivenessCache *cache,
										uint64 rowNumber);

extern void PgColumnarFreeLivenessCache(PgColumnarLivenessCache *cache);

extern double PgColumnarEstimatePruneSurvival(uint64 storageId, TupleDesc tupdesc,
											List *qual, Index scanrelid,
											uint64 ngroups, int sampleTarget);

/*
 * How many entries of snapshot->subxip count: 0 when the list overflowed.
 *
 * A session with more than 64 subtransactions makes a snapshot suboverflowed.
 * subxcnt then keeps the number collected before that, but PostgreSQL does not
 * read the list, and CopySnapshot leaves subxip NULL. Only a snapshot taken
 * during recovery uses an overflowed list. Never use subxcnt itself (#2696).
 */
static inline int32
PgColumnarSnapshotSubxids(Snapshot snapshot)
{
	if (snapshot->suboverflowed && !snapshot->takenDuringRecovery)
		return 0;
	return snapshot->subxcnt;
}

#endif							/* PGCOLUMNAR_READER_H */
