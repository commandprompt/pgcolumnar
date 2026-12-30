/*-------------------------------------------------------------------------
 *
 * columnar_metadata.h
 *		The catalog side of pgColumnar: what columnar_metadata.c offers the
 *		modules that read and write our own catalog tables.
 *
 * Split out of columnar.h (#496). Every declaration here had exactly ONE
 * consumer outside its defining file, so it was a private arrangement between
 * two files that the other twenty were forced to recompile for, and that anyone
 * reading columnar.h had to scan past to reach the interface that is genuinely
 * shared.
 *
 * The shared vocabulary -- the Native*Metadata structs these signatures take,
 * the GUCs, the format constants -- stays in columnar.h, which this includes.
 *
 * Written fresh for pgColumnar.
 *
 *-------------------------------------------------------------------------
 */
#ifndef PGCOLUMNAR_METADATA_H
#define PGCOLUMNAR_METADATA_H

#include "columnar.h"

extern void PgColumnarRetireGroup(uint64 storageId, uint64 groupNumber, List **freed);
extern void PgColumnarRecordFreedRanges(uint64 storageId, List *freed);

extern void PgColumnarLockChunkGroup(uint64 storageId, uint64 groupNumber);
extern bool PgColumnarConditionalLockChunkGroup(uint64 storageId, uint64 groupNumber);
extern bool PgColumnarChunkGroupBusy(uint64 storageId, uint64 groupNumber);
extern void PgColumnarUnlockChunkGroup(uint64 storageId, uint64 groupNumber);
extern void PgColumnarLockStorageRow(uint64 storageId);
extern void PgColumnarUnlockStorageRow(uint64 storageId);
extern bool PgColumnarConditionalLockStorageRow(uint64 storageId);
extern bool PgColumnarStorageRowShareHeldByMe(uint64 storageId);
extern void PgColumnarLockRewriteTurnstile(uint64 storageId);
extern void PgColumnarRewriteTurnstileBeforeWrite(uint64 storageId, TimestampTz deadline);
extern void PgColumnarRewriteTurnstileAtXactEnd(void);

extern bool PgColumnarAllocateFreeSpace(Relation dataRel, uint64 storageId,
									  uint64 dataLength, uint64 *fileOffset,
									  FullTransactionId *freedXid);

extern bool PgColumnarTrailingFreeSpaceSafe(Relation dataRel, uint64 storageId,
										  uint64 liveEnd,
										  FullTransactionId *newestFreedXid);

extern void PgColumnarDeleteFreeSpaceAtOrAbove(uint64 storageId, uint64 liveEnd);

extern void PgColumnarReconcileFreeList(Relation dataRel);

extern List *PgColumnarComputeAllVisibleGroups(uint64 storageId,
											 TransactionId oldestXmin);
extern List *PgColumnarComputeAllVisibleGroupsEx(uint64 storageId,
											   TransactionId oldestXmin,
											   uint64 *totalRows);
extern bool PgColumnarGroupHasDeleteDirty(uint64 storageId, uint64 groupNumber);
extern bool PgColumnarRowLockRecordPresent(void);
extern bool PgColumnarRowForwardPresent(void);
extern int64 PgColumnarPruneRowLockCatalog(uint64 storageId, TransactionId oldestXmin);
extern void PgColumnarRowForwardInsert(uint64 storageId, uint64 groupNumber,
									   uint64 firstRow, int64 *pairs, int n);
extern void PgColumnarRowForwardWriteMap(uint64 storageId, uint64 groupNumber,
										 uint64 firstRow, uint64 rowCount,
										 int64 *pairs, int n, Snapshot snapshot);

/* what row_forward says of one row (#2425 M2) */
typedef struct PgColumnarRowForwardFate
{
	uint64		updateNext;		/* a user's UPDATE pointer, or 0 */
	bool		mapped;			/* an online rewrite's map covers the row */
	uint64		rewriteNext;	/* ... and moved it there, or 0 */
	uint8		mapKind;		/* ... or the kind of the mark it did not move */
} PgColumnarRowForwardFate;
extern bool PgColumnarRowForwardFind(uint64 storageId, uint64 row, Snapshot snapshot,
									 PgColumnarRowForwardFate *fate);
extern void PgColumnarRowLockRecordWrite(uint64 storageId, uint64 rowNumber,
										 const TransactionId *xids, int n);
extern int	PgColumnarRowLockRecordRead(uint64 storageId, uint64 rowNumber,
										Snapshot snapshot, TransactionId **xids);
extern bool PgColumnarRowLockRecordAny(uint64 storageId, Snapshot snapshot);
extern int	PgColumnarRowLockRecordLiveRows(uint64 storageId, Snapshot snapshot,
											uint64 **rows);
extern void PgColumnarLockIndexFetchCatalogs(void);

extern void PgColumnarInsertNativeStorageRow(const NativeStorageMetadata *s);

extern void PgColumnarSetSortedExtent(uint64 storageId, int64 firstGroup,
									  int64 lastGroup, List *sortByNames,
									  const char *sortedKind);
/* #415: the current run's clustering key (a list of column-name strings, NIL
 * if unknown) and kind ('zorder'/'lexicographic'/NULL), for recluster's
 * self-gate and sort_status. */
extern void PgColumnarRenameDeclaredSortByColumn(Oid relid, const char *oldName,
												 const char *newName);
extern void PgColumnarRenameSortKeyColumn(uint64 storageId, const char *oldName,
										  const char *newName);
extern void PgColumnarForgetSortKeyColumn(uint64 storageId, const char *dropped);
extern void PgColumnarForgetRetentionColumn(Oid relid, const char *dropped);
extern void PgColumnarGetSortedInfo(uint64 storageId, int64 *firstGroup,
									int64 *lastGroup, List **sortByNames,
									char **sortedKind);

extern void PgColumnarInsertRowGroupRow(const NativeRowGroupMetadata *rg,
										TransactionId writerXid);

extern void PgColumnarInsertColumnChunkRow(const NativeColumnChunkMetadata *cc);

extern void PgColumnarInsertZoneMapRow(const NativeZoneMapMetadata *z);

extern void PgColumnarInsertBloomRow(const NativeBloomMetadata *b);

/* #445: bracket a stripe flush's metadata inserts to share one open per table. */
extern void PgColumnarBeginMetadataFlush(void);
extern void PgColumnarEndMetadataFlush(void);
extern void PgColumnarResetMetadataFlush(void);

extern List *PgColumnarReadColumnChunkList(uint64 storageId, uint64 groupNumber,
										 Snapshot snapshot);

extern List *PgColumnarReadZoneMapVectors(uint64 storageId, uint64 groupNumber,
										Snapshot snapshot);
extern List *PgColumnarReadZoneMapVectorsForColumn(uint64 storageId,
										uint64 groupNumber, int columnIndex,
										Snapshot snapshot);

extern NativeBloomMetadata *PgColumnarReadBloomForColumn(uint64 storageId,
													   uint64 groupNumber,
													   int columnIndex,
													   Snapshot snapshot);

extern void PgColumnarDeleteOptions(Oid relid);
extern void PgColumnarForgetRollup(Oid viewOid);

extern List *PgColumnarReadSortBy(Oid relid);
extern List *PgColumnarReadSketchColumns(Oid relid);
extern bool PgColumnarSketchCatalogPresent(void);
extern bool PgColumnarReadSketch(uint64 storageId, uint64 groupNumber, int columnIndex,
								 Snapshot snapshot, uint8 *out);
extern void PgColumnarInsertSketchRow(uint64 storageId, uint64 groupNumber, int columnIndex,
									  const uint8 *registers, int nregisters);

extern void PgColumnarRecordProjectionDeclaration(Oid relid, const char *name,
												ArrayType *columns,
												ArrayType *sortKey);

extern List *PgColumnarListProjectionDeclarations(Oid relid);

extern void PgColumnarRenameProjectionDeclarationColumn(Oid relid,
														 const char *oldName,
														 const char *newName);

extern void PgColumnarDeleteProjectionDeclaration(Oid relid, const char *name);

extern void PgColumnarDeleteProjectionDeclarationsForRel(Oid relid);

extern bool PgColumnarStorageHasDeleteVector(uint64 storageId, Snapshot snapshot);
extern uint64 PgColumnarStorageDeletedCount(uint64 storageId, Snapshot snapshot);

#endif							/* PGCOLUMNAR_METADATA_H */
