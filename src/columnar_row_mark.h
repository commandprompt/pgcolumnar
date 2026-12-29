/*-------------------------------------------------------------------------
 *
 * columnar_row_mark.h
 *	  The shared table of unflushed row marks (#2095, section 5).
 *
 *-------------------------------------------------------------------------
 */
#ifndef COLUMNAR_ROW_MARK_H
#define COLUMNAR_ROW_MARK_H

/* the kind of deletion a mark records */
#define PGCOLUMNAR_ROW_MARK_UNKNOWN	0	/* a flushed mark: the catalog has no kind until step 3 */
#define PGCOLUMNAR_ROW_MARK_DELETE	1
#define PGCOLUMNAR_ROW_MARK_UPDATE	2
#define PGCOLUMNAR_ROW_MARK_MOVE	3	/* moved to another partition */
#define PGCOLUMNAR_ROW_MARK_NOKEY	4	/* an UPDATE that changed no key column (K2) */
/* never a mark: an online rewrite moved the row (#2425 M4), from pgcolumnar_row_fate */
#define PGCOLUMNAR_ROW_MARK_REWRITTEN	5

extern int	pgcolumnar_row_lock_marks;

extern void PgColumnarRowMarkInit(void);
extern bool PgColumnarRowMarkAvailable(void);
extern int	pgcolumnar_row_lock_count_entries;
extern bool PgColumnarRowMarkPublish(uint64 storageId, uint64 rowNumber, uint8 kind,
									 TransactionId *owner, Oid relid, bool *holders,
									 TransactionId takeover);
extern bool PgColumnarRowMarkStillMine(uint64 storageId, uint64 rowNumber);
extern void PgColumnarRowCountRaise(Oid relid);
extern void PgColumnarRowCountBeforeWrite(void);
extern void PgColumnarRowCountFastWrite(void);
extern uint64 PgColumnarWriteLiveSnapshots(void);
extern void PgColumnarRowMarkCountOverflow(void);
extern void PgColumnarRowMarkNoteFlush(void);
extern void PgColumnarRowMarkFlushed(uint64 storageId, SubTransactionId subid);
extern uint64 PgColumnarRowMarkFlushCount(void);
extern void PgColumnarRowMarkNoteRewritePin(void);
extern uint64 PgColumnarRowMarkRewritePinCount(void);
extern void PgColumnarRowMarkWithdraw(uint64 storageId, uint64 rowNumber);
extern bool PgColumnarRowCountRaisedByMe(Oid relid);
extern bool PgColumnarRowMarkLookup(uint64 storageId, uint64 rowNumber,
									TransactionId *xid, uint8 *kind,
									uint64 *forward);
extern bool PgColumnarRowMarkSetForward(uint64 storageId, uint64 rowNumber,
										uint64 forward, Oid relid, bool *holders);

#endif							/* COLUMNAR_ROW_MARK_H */
