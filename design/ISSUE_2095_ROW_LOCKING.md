# Row locks for pgColumnar tables (#2095)

Written 2026-12-07. This note gathers the design agreed on #2095 between
2026-12-03 and 2026-12-07, so the code can be reviewed against one text. The
thread is the record. Where this note and the thread differ, the thread wins, and
this note is fixed.

It covers `tuple_lock` and the changes to `tuple_update` and `tuple_delete` that
row locks need. Those also unblock #2094 (upsert), #2096 (foreign keys to a
columnar table), #2098 (BEFORE ROW triggers) and logical replication apply.
#2425 (READ COMMITTED following the update chain) is a later change on top.

The tests came first. Batches 1 to 3 are on `feat/2095-row-locking` and were
approved at `f4ca5434`: `row_locking`, `row_locking_conc` and
`row_locking_apply`, each with a pytest twin. Every arm below is one of theirs.

## 1. The rule for results

`tuple_lock` gives heap's results for `FOR KEY SHARE`, `FOR SHARE`,
`FOR NO KEY UPDATE` and `FOR UPDATE`, with `NOWAIT` and `SKIP LOCKED`. There is
one exception, settled by #683 and merged in #684. Under READ COMMITTED, a row
that another transaction updated gives 40001 instead of the new version.

- `TM_Updated` with `TUPLE_LOCK_FLAG_FIND_LAST_VERSION` raises our 40001.
- Without that flag, `tuple_lock` returns `TM_Updated` and the caller decides
  (B3). `ExecOnConflictUpdate` retries, and the apply worker refetches.
- A row inserted by the current command returns `TM_Invisible` (B4). The
  writer's command comes from the buffer's command runs (`write_state_row_cid`)
  or from the cid registry (`PgColumnarCidRowHidden`). It never comes from the
  row group's cmin (M1).
- A row moved to another partition returns `TM_Updated`, with
  `tmfd->ctid` marked by `ItemPointerSetMovedPartitions` (B2). With
  `FIND_LAST_VERSION` that is heap's own 40001 text.
- A row whose group an online rewrite retired, while the row lives on under a
  new number, is moved within the table. It returns `TM_Updated`, never
  `TM_Deleted` (B1).

## 2. Lock tags

Four new advisory classes, beside 101 to 113 in `src/columnar.h`:

| class | name | key | held |
|---|---|---|---|
| 114 | `ROW_TAG` | (storage id, row number), each as `uint32` | to transaction end |
| 115 | `ROW_GATE` | (storage id, 0): the escalators' gate; (storage id, 1 + m): mode m's gate | see section 3 |
| 116 | `GROUP_PIN` | (storage id, group number) | to transaction end |
| 117 | `STORAGE_PIN` | (storage id, 0) | to transaction end |

- **No hashing inside a storage (Q8).** Two rows of one storage share a tag only
  if their numbers differ by a multiple of 2^32. A storage-id collision across
  storages only adds false conflicts (N3).
- **Modes are heap's own mapping** (`tupleLockExtraInfo`): KeyShare is
  AccessShare, Share is RowShare, NoKeyExclusive is Exclusive, and Exclusive is
  AccessExclusive. The lock manager's conflict table for those four is heap's
  4×4 row-lock matrix. There are no intention locks.
- **Savepoints and 2PC.** A savepoint rollback releases what it took.
  `PREPARE` carries transaction-level advisory locks into the 2PC state.
- **No WAL.** Advisory locks are not WAL-logged. A standby refuses row locks.
- **`pg_advisory_unlock_all()`** releases session locks only, so row locks
  survive it (N1). `docs/limitations.md` lists the classes beside 107.
- **No wait under an LWLock (N2).** Every waiting acquisition is preceded by
  `Assert(!LWLockAnyHeldByMe())` on PG 17 and later.

## 3. Taking a row lock: the gate and the budget

Each transaction has one budget, shared by row tags and group pins (R3), the
same budget as the #2371 row-identity buckets (`row_lock_buckets`, default
1024).

**The gates (gate review, 2026-12-10).** A storage has five gate locks:

- **The escalators' gate.** Only a transaction past the budget takes it, in
  its row-lock mode's heap mapping, to commit. Those four modes are heap's
  matrix, so two escalators meet exactly as heap's row locks do (review B1).
- **One mode gate per row-lock mode m.** An escalator in mode m holds mode
  gate m in ShareLock to commit. A **passer** is a locker below the budget, or
  a writer testing its row (section 4). It takes RowExclusiveLock on mode gate
  m' for each m' that conflicts with its mode, in mode order, and releases it. RowExclusiveLock conflicts with ShareLock and not with itself.
  So passers never meet each other, and a passer meets each escalator heap's
  matrix says it conflicts with. All 48 pairs were checked against the lock
  manager's conflict table.

Until 2026-12-10 there was one gate, taken by passers and escalators alike in
the row's mode. A passer for `FOR UPDATE` or a DELETE took it in
AccessExclusive, which conflicts with itself. So a `NOWAIT` or `SKIP LOCKED`
locker read another passer's pass as a row lock. It raised 55P03, or skipped a
free row. CI showed it as a queue drain whose worker found
no job while 392 were free. One gate cannot be fixed by choosing modes: a
`FOR UPDATE` passer must meet an escalated `FOR KEY SHARE`, which holds
AccessShare, and only AccessExclusive conflicts with that.

Two rules keep every wait where the deadlock detector sees it:

- **A passer never waits holding a mode gate.** Refused at one, it releases the
  ones it took and waits at that one holding none.
- **An escalator retries only behind passers.** An escalator holds only
  ShareLock on a mode gate. So a granted RowExclusiveLock there is always a
  passer between two of its own steps, which ends without waiting. Refused
  by such holders (`GetLockConflicts`), an escalator sleeps 1 ms and tries
  again, out of the queue. In the queue, its ShareLock would make the lock
  manager refuse every later `NOWAIT` or `SKIP LOCKED` passer. `LockAcquire`
  tests the queue's mask too (review B2). Refused by the queue
  alone, it waits in the queue, and the detector reorders it if a cycle needs
  that.

**Below the budget,** for each row (G, fix (a), and F):

1. Pass the mode gates that conflict with the row's mode, **conditionally**.
   Refused: under `NOWAIT` or `SKIP LOCKED`, the row is busy. Otherwise wait at
   the refusing gate holding nothing, and start again.
2. Take the row's tag **conditionally**.
   - Granted: release the mode gates. Done.
   - Busy: release the mode gates, take the row's tag **waiting**, then keep
     it, and pass the mode gates **conditionally**.
     - Passed: release them. Done. The waiter kept its FIFO place (F).
     - Refused, so an escalator holds one: release the row's tag, wait at that
       gate holding nothing, and start again at step 1.
3. Take the row's group pin in AccessShare (B1). It counts once per distinct
   group per transaction, through the lock manager's local count, not once per
   row (N4).
4. Check whether the row's group is retired, then read the marks (section 5).
   Pin first, then check (D2). A rewrite that committed before the pin is seen
   as retired. One that has not yet committed holds the pin, so the locker
   waits for it.

A mode gate is held only across a grant that does not wait. So one busy row
never stalls the storage (G1), and never closes a cycle (G2). The race the gates
exist for stays closed: a newcomer confirms no conflicting escalator is there
while it holds the tag.

**Past the budget,** the transaction takes the escalators' gate in its mode and
its mode's gate in ShareLock, and holds both to commit. For each further row, it takes the row's tag and releases it at once.
That waits for the row's current holders, and newcomers stop at the gate. It
takes the storage pin instead of more group pins.

- An escalated KeyShare holds the KeyShare mode gate, which a non-key UPDATE
  does not pass: NoKeyExclusive does not conflict with KeyShare (R1).
- An escalation is never an upgrade, because below the budget nothing on the
  storage is held. Two escalators over disjoint rows serialize, with no
  deadlock (R2).
- What remains, documented with an arm: escalator X waits on M's row, and M
  then asks the gate for another row. That is 40P01.
- The same cycle with a writer had an arm too (#2095 review, finding 7).
  Escalator E holds the gate. Writer W published its mark for row 1 and waited
  at the gate. E then asked for row 1 and waited on W's mark. That was 40P01.
  Since #2471 (review, B3) W tests the gate without waiting first. Refused, it
  takes its mark back and only then waits (section 5). So E locks row 1, and
  both commit, as on heap. On heap W does not wait, and E waits for W.
  The cycle is gone while the shared table of marks has room. When it is
  full, W writes its mark to the catalog, and a mark there cannot be taken
  back. So W waits at the gate with its mark, E waits on that mark, and the
  40P01 remains (#2471 review).
- Below the budget, the same cycle could form on a row's tag (#2461). A
  locker that held its fresh tag across a wait (the group pin, or
  `XactLockTableWait` on a writer, in the first row or in the follow) made a
  writer between its publish and its tag test wait on that tag, and then
  waited on the writer: 40P01, where heap has none. **The rule:** under
  `LockWaitBlock`, a locker gives back the tag it took fresh in this call on
  the row it is about to wait about, waits, takes the tag again and reads the
  row's marks again before it decides. Pins are never given back. Every grant
  of the tag, the first or a retake, is followed by a read of the marks, so
  section 4's "tag first, then the marks" still holds: a writer that marked
  the row while the locker held nothing is read; one that marks it later
  tests the tag; one that marked, tested and committed in between leaves the
  row not live at the latest snapshot. In the follow, a writer that aborted
  sends it back to read that version's marks, since another may have marked
  it meanwhile. A writer could also mark the version, pass its tag test and
  commit while the locker held nothing; its mark then reads as no open
  writer. D2's liveness check (`pgcolumnar_follow_live`) runs on every
  exit of the follow that finds no open writer, a retake included, so such
  a version is decided by the delete that removed it, with the writer's
  status read in D1's order. The earlier versions' tags stay held across the follow's
  wait. One that carries an open non-key mark makes its writer wait for the
  updater in the publish, or fail, before it tests the tag. Since DEF-2 one
  can carry a committed non-key mark instead. A writer whose snapshot still
  sees that version then passes the publish and waits on the kept tag until
  the follow's wait ends, and only then fails with 40001. Heap fails it at
  once. This was measured (review N2) and is kept as a documented arm. The
  result is heap's, but the wait is not. SKIP LOCKED and
  NOWAIT never wait, so they release nothing.
  - *Cost: the queue place.* The release gives up the locker's FIFO place
    (F). A second locker can take the tag meanwhile; it then meets the same
    pin or writer. Heap keeps its place because its writer sets xmax only
    after the tuple lock, where ours publishes first.
  - *The budget.* The release lowers the granted count and the retake
    raises it. The pin is counted only after the retake, so the retake meets
    the count the first grant met and decides the same way.
- A savepoint rollback releases its row tags, but not their places in the
  budget (#2095 review, finding 8). The count resets only at a new
  transaction. A loop that locks rows and rolls back to a savepoint escalates
  early.
  The worst result is a false wait, never a missed one.
- A NoKeyExclusive escalator blocks every Share, NoKeyExclusive and Exclusive
  locker of that storage until it commits. KeyShare still passes, so FK checks
  pass.

**Wait policies.** Block waits as above. `SKIP LOCKED` takes the tag
conditionally and returns `TM_WouldBlock` when it is busy. `NOWAIT` raises
55P03 with heap's text, "could not obtain lock on row in relation …". Neither
waits at a gate behind a busy row, and neither is refused by another passer.

## 4. Writers test the gate and the row tag, and hold neither

`tuple_update` and `tuple_delete` do this for each row (D1):

1. Mark the row, and publish the mark (section 5).
2. Pass each mode gate that conflicts with the write's mode, one at a time:
   take it in RowExclusiveLock, waiting, and release it at once. So a writer
   holds no gate while it waits for one.
3. Take the row's tag in the write's mode, and release it at once.

So writes never count against the budget, and one large UPDATE never
escalates. The gates come first because a row locked past the budget is guarded
only by its escalator's gates. Its escalator took the row's tag and released it at once. A
writer that tested only the tag would pass an escalated `FOR UPDATE`. Three
arms pin it. Batch 2's escalated KeyShare against a DELETE and B7 go through
foreign keys, which work only from step 6. So step 1 added a third: an UPDATE
of a row an escalated `FOR UPDATE` holds waits for it. The writer-gate mutant
survived every other arm on step 1.

- DELETE, a key-changing UPDATE and a partition-moving delete test in
  AccessExclusive. A non-key UPDATE tests in Exclusive.
- A locker takes the tag first, then reads the marks (section 5). Either the
  locker's tag came first, so the writer's test waits for it, or the writer's
  mark came first, so the locker sees it.
- **Class 101 at the first real write (R4).** `tuple_lock` takes no group lock.
  B5's cycle comes back, documented with an arm. A writes the group, and B holds
  a row lock that A then wants. B then writes the same group.
- **The lock-upgrade deadlock**, documented with an arm. W has written the
  row's group, L holds `FOR SHARE`, W waits for L, then L updates the same row.
  L then waits on W's group lock (R4). That is 40P01, where heap lets L update
  first. Without the group lock there is no cycle (#2471 review, B3). W took
  its mark back before it waited, so L's write reads no open writer and goes on.

**Key or non-key (Q7, M2).** `tuple_update` compares the old and new values of
the `INDEX_ATTR_BITMAP_KEY` columns with `datum_image_eq`, as heap does. The old
values come from a one-entry key cache that `tuple_fetch_row_version` fills. It
is keyed by the full `RelFileLocator` and the row number. A miss decodes the key
columns. With no key columns there is nothing to compare, and the UPDATE is
non-key. The per-relation key bitmap is cached and reset on relcache
invalidation. Measured cost: about 1.5% of a 1M-row non-key UPDATE.

One case keeps the locator (N3): `TRUNCATE` of a table created in the same
transaction truncates in place, and its row numbers restart. That is harmless.
No other backend can see the table, so a wrong `key_updated` there affects only
marks nobody else reads.

## 5. Marks other backends can read

A delete-vector mark is buffered in the writer's memory until statement end
(`DeleteVectorBuffer`), and after the flush it is MVCC-invisible until commit
(P). So a locker cannot read marks the way a writer's own scan does.

**A shared table of unflushed marks.**

- Keyed by (database, storage id, row number). Each entry holds the writing
  subtransaction's xid (`GetCurrentTransactionId()`), the kind of deletion
  (DELETE, UPDATE or move), `key_updated`, and the forward pointer.
- Its size is the server-start setting `pgcolumnar.row_lock_marks`. It sits in
  shared memory requested beside the cid registry, under its own LWLock
  tranche. The key's hash picks one of 128 locks, so writers of different rows
  seldom wait for each other (#2597). `pgcolumnar.row_lock_mark_usage()` reports `entries_in_use` and
  `overflow_flushes`.
- A writer fills its entry **before** it tests the row tag.
- **The writer waits holding nothing (#2471 review, B3).** Its first test of
  the gates and the tag does not wait. When that test passes and its entry is
  still its own, it writes. Otherwise it takes its mark back, gives back an
  identity bucket it took fresh, and waits for the tag. Then it starts the
  row again: it reads the row, marks, publishes and tests once more. Heap's
  updater holds nothing on the row while it waits for a row lock either.
- **A writer whose mark is taken back meets no wait (#2471 review, B5).**
  A holder's publish can be refused by a writer's entry that is gone by the
  time the holder looks it up. That writer took its mark back and may wait
  for the holder's tag, so waiting for its transaction would close a cycle
  (40P01). The holder publishes again instead. If the writer had flushed
  its mark, the publish succeeds and the holder waits for it after the
  publish. If the writer committed, the liveness read below meets it.
- **A writer that committed before the publish (#2471 review, B6).** At READ
  COMMITTED a writer passes its precheck, and another writer then changes the
  row and commits. The publish then finds no entry and no open flushed mark,
  so nothing waits. Before, the first writer went on and its flush raised
  40001, where heap follows the row. Now every publish reads the row's
  liveness once more. A row that is gone is taken back and reported, as at
  the precheck.
- Before, a writer kept its mark and its bucket while it waited. A holder of
  the tag that then wrote the row waited on that writer. The writer waited
  on the holder's tag, so the two deadlocked. Measured with 4 sessions that
  each ran 30 `UPDATE`s of one row: 40P01 in most runs, with or without a
  primary key. Heap had none.
- **A holder writes past a waiting writer.** A backend that holds the row's
  tag may then write the row and find another writer's mark. When its tag
  conflicts with that mark's kind, that writer waits for it, or soon will. So
  the holder does not wait on it in the precheck, and in the publish it takes
  the entry over. The waiting writer then fails its later test of the entry
  and starts again, so it sees the holder's write.
- **The flush** inserts or updates the catalog row first, then removes the
  entries. A dirty read sees the catalog row at once, so there is no gap.
- **Full table.** The writer flushes its own delete buffer for that storage and
  removes its entries. If other backends' entries fill the table, the writer
  writes the current row's mark straight to the catalog, then tests the tag
  (item 3). Before overflowing, a sweep reclaims entries whose xid is no longer
  in progress (item 4).
- **Aborts.** Subtransaction and transaction abort remove that backend's
  entries. A reader treats an entry whose xid is not in progress and not
  committed as absent, which covers a backend that died first (item 1).
- **Without preload, refuse (item 2).** With no table, `tuple_lock` keeps
  today's 0A000 rather than skipping the table.

**Reading the marks.** Lockers and writers read the shared table and the
delete-vector catalog with `SnapshotDirty`, after the tag is taken. The answer
decides the result as on heap:

- an updater still in progress: `XactLockTableWait` on its xid, or no wait for
  KeyShare when `key_updated` is clear (K2). `XactLockTableWait` also follows a
  released savepoint to its parent (item 1b), and waits on a prepared
  transaction through its xid;
- a committed updater: `TM_Updated` or `TM_Deleted`, by the kind;
- an aborted one: the row is live.

Since #2712 a locker first tests the row group's lock (class 101), without
waiting. A flush holds that lock from before its first mark to the end of its
transaction, and an online rewrite holds it before it retires the group. So when
no transaction holds it, no open transaction has a flushed mark there. The locker
then skips the catalog read. `pgcolumnar.expire` retires live rows without that lock.
It holds the group's pin to its commit, so a locker must take its pin first.

## 6. Locks that follow the row to its new version (K1, K1′)

A columnar UPDATE writes the new version under a new row number, and tags are
keyed by row number. Heap carries KeyShare lockers forward in the new version's
xmax.

- **The forward pointer.** W's mark for the old row #1 records the new row #2.
  A KeyShare locker that skips the wait under K2 takes #1's tag and reads #1's
  mark. It then takes #2's tag too, and on along the pointers.
- **The writer's order (step 4c).** W writes #2, then sets the pointer, then
  captures #1's holders. The pointer goes into W's shared mark entry, under the
  lock a locker reads it with. It also goes into the buffer that the flush
  writes to `row_forward`. If the shared table was full, the mark is already in the
  catalog without the pointer, so W flushes again before the capture.
- **The carried record.** After W publishes #1's mark, it reads #1's tag holders
  with `GetLockConflicts(&tag, AccessExclusiveLock, &n)`. It adds the xids of
  #1's own record that are still in progress, and stores them all as #2's record.
  Either L's tag came before W's capture, so L is in the record, or L's read
  came after W's mark, so L follows the pointer.
- **Reading the holders (D3).** `GetLockConflicts` returns virtual
  transaction ids, and allocates an array sized by `MaxBackends` on every call.
  So each vxid maps to its top xid with `ProcNumberGetTransactionIds` on PG 17
  and later, and `BackendIdGetTransactionIds` on PG 15 and 16. For a prepared
  transaction recovered after a restart, `VirtualTransactionIdIsRecoveredPreparedXact`
  holds, and `localTransactionId` is the xid. A holder that ends between the
  two calls drops out.
- **Prepared in this server run (step 4 review, finding 1).**
  A transaction prepared since the server started has a dummy PGPROC. It holds the tag with a clone of the preparing backend's vxid.
  That backend's own PGPROC has no xid by then, or another transaction's. So
  the capture asks `TwoPhaseGetXidByVirtualXID` first, on PG 15 to 19, and reads
  the PGPROC only when that finds none.
- **The fast path (D3).** After the Exclusive test, the writer tries the tag
  conditionally in AccessExclusive. Granted means nobody holds it, KeyShare
  included, so there is no capture. Only a row with a KeyShare holder pays for
  `GetLockConflicts`, and its array is freed per row. Measured cost to be
  reported for a 1M-row non-key UPDATE.
- **Only KeyShare holders are ever recorded.** A non-key update tests in
  Exclusive first, so Share and stronger holders have ended. A stronger locker
  can still take the tag after that test, on its way to read W's mark and wait
  for W (#2545). Carried, it made a DELETE of #2 wait for it while it waited for
  the DELETE's tag: 40P01. So the capture waits for any such holder to give the
  tag back: a short poll, then a wait on the tag in the lock manager. The holder
  can block, holding the tag, on a catalog lock queued behind a VACUUM FULL that
  waits for W, and only the deadlock detector sees that cycle (#2552 review).
  The capture records a transaction only if it holds the tag at a read before
  and at a read after a check that finds none. A key update or a
  DELETE tests in AccessExclusive, so its record is always empty.
- **An open delete in the chain (step 4 review, finding 2).** The follow can
  reach a version that another open transaction deleted, key-updated or moved.
  It waits for that writer, as `heap_lock_updated_tuple` does. Unlike heap's,
  it honours the locker's wait policy. NOWAIT raises 55P03 at once. SKIP
  LOCKED skips the row and releases the tags the follow took (step 4 recheck,
  nit 4 and finding 2). Heap's follow takes no wait policy and waits. If the
  writer aborted, the version is live and the lock stands. If it committed, the
  result is `TM_Deleted` for a DELETE and `TM_Updated` otherwise, which under
  READ COMMITTED is 40001, as for the first row. A chain longer than 100,000
  versions raises an error rather than granting.
- **The upgrade window (step 4 review, finding 3).** Without `row_lock_record`
  and `row_forward`, a non-key UPDATE cannot carry its KeyShare holders. So
  while the SQL is at the previous release, every UPDATE is a key UPDATE and
  waits for them.
- **The tester.** A DELETE or a key update of #2 tests #2's tag. Then it waits
  with `XactLockTableWait` on each xid of #2's record that is still in progress.
  There is no walk, so a hot row costs the same as a cold one.
- **The tester takes its mark back before that wait (#2557).** Section 5 has the
  same rule for a tag (#2471 review, B3). Until #2557 the mark stayed up during
  this wait. L's transaction could then lock the row
  again, or still be on its way to #2. It met the tester's mark and waited for
  it, while the tester waited for L: 40P01, where heap has none. Heap waits
  before it sets `xmax`. So now the tester reads the record after its first
  test of the tag. If a holder there still runs, it takes the mark back, waits
  for that holder and starts the row again. A mark that went to the catalog,
  because the shared table was full, stays up during the wait, as for a tag.
- **Row-tag lockers take an xid,** as heap's `FOR KEY SHARE` does, so the record
  holds xids and a prepared locker is covered.

## 6a. What xmax shows

Agreed on #2095 on 2026-12-07, by heap's own rule. `heap_update` gives the new
version the old version's raw `xmax` when a locker remains, and 0 otherwise.
Upsert reads `xmax <> 0` only because `ExecOnConflictUpdate` locks the row
first.

- **The new version, in the slot and for RETURNING:** the current xid when this
  transaction holds a lock on the old row. That is `LockHeldByMe` on the old
  row's tag, or the gate held past the budget. Otherwise 0. That covers upsert
  and `FOR UPDATE` then `UPDATE` with one test.
- **Scans of a locked row show 0**, documented in `docs/limitations.md` beside
  #2101. So do scans of an upserted row once its statement ends, and the
  KeyShare lockers carried to a new version.
- **The #2095 tripwire** in `system_columns` becomes a documented divergence,
  with an arm pinning 0.
- **The arm** in `system_columns` compares heap and pgcolumnar in four cases:
  an upsert insert, an upsert update, `FOR UPDATE` then `UPDATE`, and a plain
  `UPDATE`. In the last, both give 0.

Measured with step 1 on PG 18, before this rule: an upsert that updated row 1
returned `inserted` true on pgcolumnar and false on heap.

## 7. Storage changes

The delete-vector catalog row grows, and the alpha6 install script and the
alpha4 to alpha6 upgrade script both change. alpha6 is not tagged, so both are
still open. Older rows read the new columns as empty.

**Proposed layout, for review:**

- `pgcolumnar.delete_vector` gains `updated bytea`, `moved bytea` and
  `key_updated bytea`, aligned with `bitmap`. A deleted row with neither
  `updated` nor `moved` set is a DELETE.
- **Changed in step 4c, for review.** The forward pointers do not go in
  `delete_vector`. They go in a new catalog table, `pgcolumnar.row_forward
  (storage_id bigint, group_number bigint, offsets integer[], rows bigint[])`,
  with an index on the first two columns. Each flush appends one row per group
  for the pointers it carries, sorted by offset, and rewrites nothing. So a
  single-row UPDATE statement costs the same however many came before it (P1).
  Only a non-key UPDATE writes a pointer. A row goes with its group when the
  group is retired, and with its storage.
- A new catalog table `pgcolumnar.row_lock_record(storage_id bigint,
  row_number bigint, holders xid8[])`, with a primary key on the first two
  columns. A row appears only when the capture found a holder, so usually
  never.
- **Pruning (step 4 review, finding 5).** Lazy VACUUM deletes a storage's
  records whose holders all precede OldestXmin, and its `row_forward` rows
  whose writer does. A record is read only for holders still in progress, and
  a pointer only while its writer is, so neither is needed after that.
  Before this, nothing removed them. With one stale record, a 500k-row DELETE
  took 1.98 s, against 1.02 s with none. And 2,000 single-row UPDATEs left
  2,001 pointer rows.
- The shared table's entries carry the same fields until the flush writes them.
- `moved` means moved to another partition only. An online rewrite retires
  groups and marks no row.

**P1, measured on step 4c (PG 18, two runs each).** The table had 100,000
rows. With `row_forward`, 10,000 single-row non-key UPDATE statements took
287.4 s and 287.0 s. On step 4b, before the pointer, they took 293.1 s and
293.6 s.
One 1M-row non-key UPDATE took 45.9 s and 43.3 s, against 45.4 s and 41.2 s.
So the pointer costs nothing measurable. Afterwards `row_forward` held 10,037
rows in 8.5 MB. Those rows stay until their group is retired or the table is
dropped. About 29 ms per single-row statement is the existing cost, with or
without the pointer.

**P1, corrected on 2026-12-08 (#2095 review, finding 5).** The conclusion
above does not hold. Both builds it compared had the carried-record cache
that never hit, and its own setup hid the difference. On a plain 1M-row
table with no index, on PG 18 release with `shared_buffers` at 1 GB, one
non-key UPDATE of every row was measured. It took 7.53 s on step 4b and
9.22 s on step 4c. After the
cache fix (`5cb83a55`), removing the forward pointer entirely takes that
UPDATE from 5.66 s to 3.11 s. Of the 2.55 s, the `row_forward` rows are
0.90 s. The rest is per-row work: a second exclusive hold of the mark
table's lock to set the pointer, and the presence lookups. The base,
`39af2191`, takes 1.53 s to 1.64 s, and steps 1 to 3 take 2.92 s to 3.04 s.
The proposed remedy is a per-storage count of tag holders (step 4d). A
writer that reads 0 after publishing skips the gate and tag tests, the
capture and the pointer.

**P1, as first proposed.** A flush rewrites the forward arrays with the
whole catalog row. That is 12 bytes per updated row, or about 1.8 MB TOASTed
for a fully updated group of 150,000 rows. So N single-row UPDATE statements on one group
could cost O(N × updated rows). Two cases, against today's bitmap-only flush:
10,000 single-row UPDATE statements on one group, and one 1M-row non-key
UPDATE. If the first grows quadratically, the forward pointers move to a side
table keyed by (storage id, row number), like `row_lock_record`.

### Step 4d: the holder count (implemented, for review)

A writer that finds no row-tag holder on its table skips the gate and tag
tests and the capture. It still sets its pointer and writes its `row_forward`
rows. A KeyShare locker may arrive later, during the writer's statement or
after it. It follows the pointer and neither waits nor fails, as on heap
(OffgridwithJD's point 2 and E1). The count must never read 0 while a holder
exists. These rules follow OffgridwithJD's five conditions and its two points
from the step 4 review.

**Why the pointer and its rows stay (point 2, E1).** The table below times
non-key writes to a table no one has locked. The table is `(id int, v int)`,
with no index. Each value is the median of 3 alternating rounds on PG 18 release
builds.

| build | 1M-row UPDATE | 500k DELETE |
|---|---|---|
| main, no row locks | 1.62 s | 0.34 s |
| step 4 | 6.16 s | 1.10 s |
| 4d: no tag test or capture; pointer and `row_forward` rows kept | 4.23 s | 1.12 s |
| no tag test, capture or `row_forward` rows: the pointer lasts only to the end of the statement | 2.87 s | 1.09 s |
| no tag test, capture or pointer | 2.48 s | 1.12 s |

As built, the same benchmark gives 1.62 s on main, 6.12 s on step 4 and
4.30 s on 4d, the median of 5 rounds. With a primary key, `(id int primary
key, v int)`, a 1M-row UPDATE takes 22.1 s on main and 34.0 s on 4d, the
median of 3 rounds. OffgridwithJD measured 12 s and 23 s there. That cost of
about 11 to 12 s per million rows is mostly step 4's pointer and `row_forward`
work, not the count.

4d keeps heap's behaviour for KeyShare lockers and saves 1.93 s per million
rows against step 4. In the two cheaper builds, a locker that arrives after
the statement waits for the writer. It then fails with 40001 at READ
COMMITTED, where heap does neither. A foreign key's check on a parent row is that locker,
so those builds would fail child INSERTs that heap allows. The prototypes
changed only UPDATE, so the DELETE column shows no saving yet. None of them
reads a count.

A later step may measure writing `row_forward` rows only for tables that a
foreign key references, since most KeyShare lockers come from those. An
explicit `FOR KEY SHARE` on another table would then wait, and the docs would
say so.

- **What is counted, and where.** The count is of transactions that hold any
  row tag or gate lock on a relation, in any mode. It is keyed by (database
  oid, relation oid), not by storage. A rewrite, `TRUNCATE` or `VACUUM FULL`
  gives the table a new storage id but keeps its oid, so the count survives
  them (condition 4). The entries are a fixed hash in the mark table's shared
  memory, under an LWLock of their own.
- **The order (condition 1).** A locker raises the count before the hold in
  which it reads the marks. A writer reads the count inside the exclusive hold
  in which it publishes its mark. So either
  the locker raised first and the writer sees it, or the writer published
  first and the locker sees the mark. No barrier reasoning is needed.
- **Once per transaction.** Each backend keeps a local list of the relations
  it has counted in its top transaction, so a relation is counted once.
  An escalating locker counts before it takes the gate.
- **When it falls (condition 2).** Only at top transaction end, in the xact
  callback, for commit and abort. A subtransaction abort releases its tags but
  never lowers the count. That over-counts until the top transaction ends,
  which costs a false skip of the fast path, never a missed conflict.
- **A refused entry (condition 3).** If the hash is full, the locker raises a
  global overflow count instead and remembers that it did. Every writer reads
  a non-zero overflow as "holders exist". The locker lowers it at its end.
- **A backend that dies (condition 5).** A backend killed by a signal makes the
  postmaster reinitialise shared memory, so its counts go with it. A FATAL
  exit still aborts its transaction in ShutdownPostgres, so the ABORT
  callback runs. The COMMIT and ABORT callbacks run after the transaction has
  ended in the procarray and before its locks are released. The count drops
  while the tags are still held, then, but only once they no longer matter.
  There is no `before_shmem_exit` hook: one registered by the extension would
  run while the transaction is still in progress, and lower the count too
  early.
- **The pointer and the capture (point 1).** The writer publishes its mark in
  one hold and sets the pointer in a second. In that second hold it reads the
  count again, and captures the old row's holders only if it is non-zero now.
  A locker raises the count before the hold in which it reads the marks, and
  takes its tag before that. Suppose its raise came before the writer's
  second hold: then the capture finds its tag. If not, it reads the mark with
  the pointer set, and follows it. No shared mark is ever left without a pointer
  for a locker to find.
- **The locks (N2, changed by #2597).** The count and the marks once shared
  one LWLock. Bulk writers of different tables then waited for each other on it.
  Now the marks have 128 locks, and the count has its own, `RowMarks->lock`. The
  writer's publish and pointer holds take the lock of the row's mark, and read
  the count inside that hold. The locker raises the count first, and later takes
  the same mark lock to read. One of those two holds comes first. If it is the
  locker's, its release and the writer's acquire make the raise visible to the
  writer. If it is the writer's, the locker reads the mark. Before the count's
  lock a writer reads one flag, `mayHold`. The flag is 0 only while no relation
  has a holder. It is written under the count's lock, so the same order covers it.
- **What writers share per row (#2597).** Places in the mark table are taken in
  batches of up to 64. `fast_writes` is reported in batches too. A writer
  gives back the places it does not use when its statement flushes, and when it
  takes a mark back to wait. A full table is swept for dead entries at most once
  a second, because the sweep holds all 128 locks.
- **The flushed form (point 1).** Every non-key UPDATE writes its
  `row_forward` rows, whatever the count. So an open flushed non-key mark
  always has a pointer row, and a locker follows it, as in step 4. A locker
  waits only for a delete, a key update or a move. When that writer commits,
  it gets `TM_Updated` or `TM_Deleted`, as in step 4.
- **Prepared transactions (point 2), folded into the count.** At PREPARE the
  backend lowers nothing: its counts stay raised. In the same hold it records
  (xid, relation oids) in a shared array of `max_prepared_transactions`
  entries, with up to 8 relations each. Past 8, the entry raises the overflow
  count instead. A writer reads one hash entry, as for live holders, and never
  tests an xid under the mark table's lock. The sweep, or a writer that finds
  the array non-empty, runs `TransactionIdIsInProgress` on each entry outside
  that lock. It then lowers the counts of the ended ones in one short hold.
  Polling is forced: PG 18's two-phase resource managers are a fixed list, so
  an extension gets no callback when `COMMIT PREPARED` runs.
- **Recovered prepared transactions (point 2).** After a restart, shared memory
  is new, but `lock_twophase_recover` takes the tags again. A flag in shared
  memory starts unset, and until it is set every writer takes the slow path.
  The first writer reads `GetLockStatusData` once, before it takes the mark
  table's lock. Each recovered prepared transaction that holds a row
  tag or gate lock raises the overflow count, and its xid goes in the array.
  The tag names the storage, not the relation, so no single count fits. Then it sets the flag. Two first writers can race, so
  the scan adds an xid only if the array does not hold it yet. No recovered
  transaction can appear later.
- **Entries at zero.** An entry is removed when its count reaches 0. The hash
  is sized by `pgcolumnar.row_lock_count_entries`, which defaults to 1024.
- **Only lockers count.** Lockers and escalators raise the count. Writers never
  do, although they take row tags. No writer's tag test depends on another
  writer's tag: writers conflict through marks. So two concurrent writers
  keep the fast path.
- **The local list.** The once-per-transaction list lives in
  `TopTransactionContext`, so a subtransaction abort does not free it.
- **A rewrite.** The count survives a rewrite, but the tags it protects are
  keyed by the old storage's row numbers. A writer of the new storage reads a
  non-zero count and tests new row numbers. So the count is enough only with
  step 5's carrying of tags across a rewrite. Step 5's arms include a locker
  from before the rewrite against a writer after it.
- **The tester's carried record.** A writer may skip `pgcolumnar_wait_carried`
  when the count is 0. Every holder in a record took a tag on this relation.
  So it is counted until it ends, prepared or not.

**Arms.**
- The fast path: a writer on a table no transaction has locked takes no row
  tag or gate lock. A lock counter in the usage function shows it.
- The pointer path: a writer reads count 0, and its statement is still open.
  A KeyShare locker that arrives then follows the pointer without waiting, as
  on heap.
- Parity after the statement: a writer runs a non-key UPDATE and then another
  statement in the same transaction. A KeyShare locker in another session
  neither waits nor fails, while the writer is open or as it commits. Heap
  shows the same.
- A prepared locker, idle and then gone, still makes a later writer of the
  table take the slow path. So does a recovered one, after a restart.
- A count raised before a rewrite still holds after it.
- More distinct tables locked than the hash holds: the extra lockers overflow,
  and once they end, the fast path returns.
- A locker counts, rolls back to a savepoint and commits. Then the fast path
  returns.
- A writer's second UPDATE of a table in the same transaction takes the fast
  path. Two writers of one table cannot both be open, because the delete
  vector's lock serializes them, so the arm uses one transaction.

**Mutants.**

| mutant | what it breaks |
|---|---|
| COUNTAFTERREAD | the locker raises the count after reading the marks |
| EARLYDEC | the count falls at a subtransaction abort |
| COUNTFULLZERO | a refused entry reads as 0 |
| NOROWS | a writer that read count 0 writes no `row_forward` rows |
| NOREREAD | the writer does not read the count again when it sets the pointer |
| PREPDEC | the count falls at PREPARE |
| NORECOVERSCAN | the recovered-prepared scan is skipped |
| PREPINPROGRESS | a writer tests prepared xids under the mark table's lock |
| NOREMOVEZERO | an entry stays when its count reaches 0 |
| LISTSUBCTX | the local list is allocated in the subtransaction's context |
| WRITERCOUNTS | a writer raises the count |
| COUNTBEFOREPUB | the writer reads the count in its own hold, before the publish hold |

**As built.** The count is keyed by the relation's OID, which a rewrite keeps.
There is nothing to carry, so NOCARRYCOUNT is not a mutant. PREPINPROGRESS
changes only how long the LWLock is held, not any result, and no arm can see
it. The sweep tests each xid outside the lock. The windows of COUNTAFTERREAD,
COUNTBEFOREPUB and NOREREAD are reached with `pgcolumnar.row_lock_count_hold`,
which pauses for `pgcolumnar.row_lock_hold_ms` at one named point: `locker`,
`publish` or `pointer`. The local transaction id is already reset when the
COMMIT callback runs. So the local list is cleared at every transaction end,
instead of being tested against that id.

## 8. Online rewrites skip pinned groups (B1, R3)

`compact_rewrite`, `recluster`, `merge_small_groups`, `expire`, `compact` and
lazy VACUUM's retirement take each group's pin with a **conditional**
AccessExclusive before retiring it, and hold it to commit. They test the
storage pin the same way first. A busy group or storage is skipped this cycle.
A locker that arrives while a rewrite holds the pin waits for the rewrite to
commit, then gets `TM_Updated` as in section 1.

### Step 5: pins and the carried record (implemented, for review)

This turns section 8 into code, and answers the step 4 review's finding 10.

**What a rewrite can break.** Six paths move or drop a group's rows:

| path | where | group locks today |
|---|---|---|
| `compact_rewrite` | `pgcolumnar_rewrite_partial_groups` | `lock_rewrite_groups` |
| `recluster` | `pgcolumnar_recluster_online` | `lock_rewrite_groups` |
| `merge_small_groups` | `pgcolumnar_merge_small_groups_rel` | `lock_rewrite_groups` |
| `expire` | `pgcolumnar_expire` | none |
| `compact` | `PgColumnarRetireFullyDeletedGroups` | none |
| lazy VACUUM | `PgColumnarRetireFullyDeletedGroups` | none |

Two things go wrong. A rewrite moves a locked row to a new row number, so its
tag no longer covers it (B1). A rewrite also moves a row that has a carried
record, and the record stays keyed by the old number (finding 10). A DELETE of
the moved row then waits for no one, where heap waits for the KeyShare holder.

**The locker's pin (section 3, step 3).** After its tag, a locker takes the
row's group pin in AccessShare. Then it checks the group is not retired. It counts
once per distinct group per transaction. Past the budget it takes the storage
pin once instead. A follow along the pointers pins each version's group too.
That version belongs to an open non-key UPDATE, so the latest snapshot does
not show its group (step 5 review, B1). A dirty snapshot shows it once the
writer has flushed, and that group is pinned. A row the writer still buffers
has no group yet, so the follow takes the storage pin for it.

- Pin first, then check (D2). A rewrite that committed before the pin is seen
  as retired. One still open holds the pin in AccessExclusive, so the locker
  waits for it, then sees the group retired.
- A retired group gives `TM_Updated`, as a moved row does today, so READ
  COMMITTED gets 40001 (section 1).

**The rewrite's pins.** `lock_rewrite_groups` covers three paths at once. The
pins come **after** it returns holding the storage-row lock and every group
lock (step 5 design review, P1). Its loop waits for a busy group holding
neither class (#2074). A pin held across that wait would close a cycle. The
rewrite waits for writer T's group lock. T then waits for the pin, with a FOR
UPDATE of another row of the group. Taken after, a pin is only ever tried:

1. Take the storage pin **conditionally** in AccessExclusive. If it is busy,
   an escalated locker holds the storage: give back every lock this call took
   and rewrite nothing this cycle.
2. Take each group's pin **conditionally** in AccessExclusive. A busy group is
   dropped from the set, and its group lock given back.
3. Drop each group that holds a row with a **live record**: a
   `row_lock_record` row in the group's row range with a holder still in
   progress. This is the finding 10 case. The record's holders hold the old
   version's pin, not the new one's, so the pin alone does not cover it.

The pins are held to commit and never waited for, so no wait holds a pin.
The storage pin is held in AccessExclusive even when the rewrite touches one
group (step 5 review, S2). So while a rewrite is open, an escalated locker
waits for it, NOWAIT raises 55P03, and SKIP LOCKED skips rows nobody holds.
Heap does neither. `docs/limitations.md` says so (step 7).
`expire` tries the storage pin and each group's pin at the point where it
retires the group, and skips a busy one. Its groups can hold live rows, so it
needs them. A caller whose set shrinks re-plans with what is left.
`merge_small_groups` keeps a run only if it still has two groups and enough
rows. `recluster` sorts the remaining groups.

**Why compact and lazy VACUUM take no pin.** They retire only groups fully
deleted as of the oldest xmin. Each delete in such a group committed before
every running transaction began. A locker of a row waits for an open delete of
it, and gets `TM_Deleted` once the delete commits. So no running locker holds a
granted lock on a row there. A failed locker can still hold the tag of a
deleted row, which no rewrite can move. A follow reaches such a row only
through an open writer's pointer, which is not this case. The pin would be
code no arm could tell from its absence, so it is left out. An arm checks the
claim: a FOR KEY SHARE stays granted while VACUUM retires the other groups.

The claim fails in one case, which is harmless (review, choice 2). At READ
COMMITTED a locker keeps its tag after its statement, and its xmin moves on.
L takes FOR KEY SHARE on row R. A non-key UPDATE of R captures L onto the new
version and commits. L's next statement moves its xmin past the UPDATE, and
VACUUM retires R's old group while L still holds R's old tag. L's lock lives
on in the carried record of the new version, in another group. A second arm
checks that a DELETE of the new version still waits for L after VACUUM.

**Carry or pin, for finding 10.** The design said "carry the record across the
rewrite, or pin". I propose to skip the group (item 3). Carrying would mean
rewriting `row_lock_record` and `row_forward` rows inside every rewrite path.
A record is rare: a row gets one only when a non-key UPDATE found a KeyShare
holder. Its holders are short FK checks, so the group is skipped for one cycle.
A record whose holders have all ended no longer pins anything. A hot parent
row under steady FK checks and non-key UPDATEs always has a live record. So
its group can be skipped on every cycle while that load lasts. That is safe,
and `docs/limitations.md` says so (step 7).

**A row a rewrite moved (review, P2).** Take a locker that read a row just
before a rewrite committed. It finds the group retired and gets `TM_Updated`,
so 40001 at READ COMMITTED. Today only a user's own UPDATE causes that. After step 5 the
maintenance daemon can too. After step 6 the locker can be a child INSERT's FK
check, where heap never fails because of VACUUM. A rewrite move is
a non-key UPDATE by the system. A `row_forward` row per moved row would let
the locker follow it, as 4d does. Step 5 measures how often a FOR KEY SHARE
loop at READ COMMITTED gets 40001 while the daemon compacts. The pointer then
lands as step 5b, before step 6 makes FK checks reach it. The measurements led to a
different proposal: see "Step 5b" below.

**Arms, red first, in both harnesses:**

| arm | expected | mutant |
|---|---|---|
| `compact_rewrite` skips a FOR UPDATE row's group (exists) | `1\|waits\|ok\|1:7` | NOGROUPPIN |
| `recluster` skips it (exists) | `skipped,2901 moved\|waits\|ok\|1:7` | NOGROUPPIN |
| an escalated locker: `compact_rewrite` skips the storage (exists) | `0\|ok:1490` | NOSTORAGEPIN |
| `merge_small_groups` skips a FOR SHARE row's group | its group kept | NOGROUPPIN |
| `expire` keeps a locked row's group past retention | its group kept | NOEXPIREPIN |
| a moved row with a live record: `compact_rewrite` skips its group, and a DELETE of the row waits for the KeyShare holder | `waits\|23503` | NORECORDSKIP |
| a record whose holder ended does not stop the rewrite | group rewritten | RECORDPINSFOREVER |
| a locker paused between its tag and its pin while a rewrite commits gets `TM_Updated` | 40001 | CHECKBEFOREPIN |
| a rewrite waits for no pin: with a pin held, it returns at once | under 1 s | WAITINGPIN |
| T writes group G and stays open, the rewrite waits for G, T locks another row of G: no 40P01 | T's lock goes through | PINBEFORELOCKS |
| L keeps FOR KEY SHARE across a committed non-key UPDATE at READ COMMITTED, VACUUM retires the old group, and a DELETE of the new version waits for L | `55P03` | (claim arm) |
| VACUUM retires the other groups while a FOR KEY SHARE is held | granted, groups retired | (claim arm) |

CHECKBEFOREPIN needs a hold point between the tag and the pin, like 4d's.

### Step 5b: the moved-row pointer (agreed: no code before step 6)

Step 5 planned a `row_forward` row for each row a rewrite moves (P2). A locker
that read the row before the move could then follow it. The measurements below
suggest a different plan: document the window now, and build the pointer
later for writers and lockers together. This section asks for review of that
change before any code.

**What a locker gets today, measured on `db30f4c5`, PG 18.** An older
transaction read the table, then `compact_rewrite` moved row 1 and committed.
The older transaction then ran one statement on row 1:

| statement | READ COMMITTED | REPEATABLE READ |
|---|---|---|
| `SELECT` | the row | the row |
| `FOR KEY SHARE`, `FOR UPDATE` | the row, locked | 40001 |
| `UPDATE`, `DELETE` | done | 40001 `row group was compacted concurrently` |

At READ COMMITTED each statement takes a new snapshot, which sees the moved
row. So a locker gets 40001 only in a short race: its statement's snapshot was
taken before the rewrite committed, and it pins after. Four lockers on random
rows, with a writer deleting and reinserting 200 rows every 50 ms, measured:

| rewrites | locks | 40001 | per 1000 |
|---|---|---|---|
| forced `compact_rewrite` every 0.5 s | 87,053 | 344 | 3.95 |
| none | 110,500 | 0 | 0 |
| the daemon at its defaults, 5 minutes | 474,658 | 12 | 0.03 |

The daemon is off by default. OffgridwithJD's daemon run, with a 1 s naptime
and 0.01 thresholds, gave 0.14 %.

**What a pointer can fix.** At READ COMMITTED, `ExecLockRows` passes
`TUPLE_LOCK_FLAG_FIND_LAST_VERSION`, and a `TM_Ok` with `traversed` set
re-checks the quals on the new version (`nodeLockRows.c`). So a pointer the
locker follows would remove the race, in every mode.

At REPEATABLE READ the flag is not passed. An earlier draft concluded that no
pointer helps there. OffgridwithJD showed that is wrong for KEY SHARE. On stock
PG 18, an older REPEATABLE READ transaction ran one statement on a row that a
committed non-key UPDATE had changed:

| statement | heap at REPEATABLE READ |
|---|---|
| `FOR KEY SHARE` | ok |
| a child `INSERT` (FK check) | ok |
| `FOR UPDATE` | 40001 |
| `UPDATE` | 40001 |

`heap_lock_tuple` locks the old version in KEY SHARE when the update did not
change the key, and follows nothing. A rewrite's move changes no key. So
tuple_lock can follow the move itself for KEY SHARE: tag and pin the new row
number, and return `TM_Ok` for the old tid. Nothing above the AM needs to know.

At REPEATABLE READ the failure is not a short race. Take a transaction that
took its snapshot before a rewrite. Every later FK check on a moved parent
row fails, for the rest of the transaction.

**Why not build it now.**

- **Writers fail in the same window, on main.** `docs/limitations.md` already
  says so. A DELETE or UPDATE can get 40001 when a rewrite retires the group it
  read. Take FOR UPDATE and FOR NO KEY UPDATE. A follow for lockers alone
  would let the lock succeed and the UPDATE after it fail. So those modes
  follow with the writers. KEY SHARE is different. An FK check is not followed
  by an UPDATE of the parent row, so a KEY SHARE follow alone makes no such
  pair.
- **That is #2425's work.** #2425 is READ COMMITTED following the update
  chain. A rewrite's move is a non-key UPDATE by the system, so the same
  follow serves it. KEY SHARE needs it at REPEATABLE READ too, inside
  tuple_lock.
- **The cost is in every rewrite path.** `recluster` sorts the rows. So its
  map from old to new row numbers needs one entry per moved row. Today a
  rewrite retires the group's `row_forward` rows. They would have to stay
  until the rewrite's xid precedes OldestXmin.

**Agreed with OffgridwithJD.**

1. No 5b code before step 6. Rewrites run only when called, or when the
   daemon is turned on.
2. Step 6 adds two arms. In the first, a READ COMMITTED child INSERT's check
   pauses at the `pin` hold point while a rewrite moves the parent row: 40001
   today. In the second, a REPEATABLE READ transaction reads, a rewrite moves
   the parent row and commits, and the transaction inserts a child: 40001
   today. Its heap control puts a committed non-key UPDATE in the rewrite's
   place and gives `ok`. So the gap shows in the suite, not only in prose.
3. Step 7's `docs/limitations.md` text gives the two cases apart. At READ
   COMMITTED it is a short race. At REPEATABLE READ it holds for the rest of
   the transaction. It says plainly that heap's FK checks do not fail here.
4. A comment on #2425 records that its follow must cover a rewrite's move.
   KEY SHARE needs the follow at REPEATABLE READ too, inside tuple_lock. The
   REPEATABLE READ arm is its red test. The follow needs the old-to-new map
   from every rewrite path, `recluster`'s included, kept until the rewrite's
   xid precedes OldestXmin.

### Step 6: the unlocked callers (implemented, for review)

Each item below names the path, the measured result today, and the change.
Results were measured on `5689adc1`, PG 18. Line numbers are in
`src/columnar_tableam.c` at that commit.

**1. Upsert after a wait.** An `INSERT ... ON CONFLICT DO UPDATE` that waited
for an open UPDATE of the conflicting row gets 0A000 once the UPDATE commits:
`row locking of a row this snapshot cannot see` (`:4428`). Core's
`ExecOnConflictUpdate` locks with flags 0. After the wait, the conflicting
row is the UPDATE's new version, and the statement's snapshot predates it.
The row is live at the latest snapshot, so the lock is valid. Only the slot
fill uses the caller's snapshot. Heap returns `TM_Ok` with the committed
version. The change fills the slot at the latest snapshot when the caller's
snapshot cannot see the row. The slot keeps a pointer to the snapshot that
filled it (`PgColumnarSlotNoteScan`). So the fill must use a registered copy
that lives as long as the slot needs it. The pushed copy that
`PopActiveSnapshot` frees would leave the pointer dangling.

**2. Foreign keys.** Two refusals go: `pgcolumnar_reject_fk_to_columnar`, at
constraint creation, and `pgcolumnar_reject_set_am_to_columnar`, at
`ALTER TABLE ... SET ACCESS METHOD`, with the helper `pgcolumnar_fk_referencing`.
Nothing else in `src/` assumes that no foreign key refers to a columnar
table. `fk_referencing` and `fk_self_liveness` change from checking the
refusal to checking the constraint. The 21 foreign-key arms in `row_locking`
and `row_locking_conc` are red today only because the refusal stops their
setup.

**3. BEFORE ROW triggers.** A plain BEFORE ROW UPDATE or DELETE trigger works
already: its lock is on a live row. A trigger that updates its own row gives
heap's result. One case differs. A self-join `UPDATE ... FROM` that reaches a
row twice, on a table with a BEFORE ROW UPDATE trigger, gets 0A000: `row
locking of a row this transaction deleted` (`:4228`). Heap updates the row
once. `GetTupleForTrigger` expects `TM_SelfModified` there, with `cmax` the
command that changed the row. It skips the row when that is the current
command and raises 27000 otherwise. tuple_update already returns
`TM_SelfModified` for this row, with `cmax` the current command. tuple_lock
returns the same at `:4228` and at `:4299`, and takes `cmax` from the mark's
own command id (`delete_vector_mark_cid`), so the 27000 case is exact.

**4. Logical apply.** The `IsLogicalWorker()` refusal goes. The apply worker
locks with `LockTupleExclusive` and flags 0, and retries on `TM_Updated` and
`TM_Deleted` (`execReplication.c`, `should_refetch_tuple`). Those are the
results tuple_lock gives. `TM_Invisible` is an ERROR there, so item 1's fill
matters here too: the worker locks at a pushed latest snapshot, which it
pops afterwards. `row_locking_apply` turns green.

**5. The new version's xmax (section 6a).** Take a transaction that holds a
lock on the old row: its tag, or the gate past the budget. The slot and
`RETURNING` of its new version show its xid. Otherwise they show 0. No code for
this exists yet: `pgcolumnar_slot_getsysattr` always answers 0. The
`system_columns` tripwire for #2095 becomes the documented difference.

**6. The moved row and a foreign-key check.** Step 5b's two arms land here.
One is the READ COMMITTED race. The other is the REPEATABLE READ case, with
its heap control.

**Arms, red first, in both harnesses:**

| arm | today | expected | mutant |
|---|---|---|---|
| upsert waits for an open UPDATE and applies its values (exists) | `0A000` | `waits\|ok\|1:10` | FILLCALLER: fill at the caller's snapshot |
| the 21 foreign-key arms (exist) | setup refused | as written | KEEPREFUSAL |
| self-join `UPDATE ... FROM` with a BEFORE ROW trigger updates the row once | `0A000` | heap's rows | SELFLOCK0A000 |
| a trigger's own statement changed the row: 27000, as heap | to measure | heap's result | CMAXCURRENT: `cmax` the current command |
| `row_locking_apply` (exists) | apply refused | as written | KEEPAPPLYREFUSAL |
| xmax: upsert insert, upsert update, FOR UPDATE then UPDATE, plain UPDATE | 0 | heap's values | XMAXZERO |
| the foreign-key moved-row race at READ COMMITTED | to measure | 40001 | none, a documented result |
| a REPEATABLE READ child INSERT after a rewrite moved its parent row | to measure | 40001, heap control `ok` | none, a documented result |

**Order of commits:** items 2 and 4 first, since they only remove refusals and
turn existing arms green. Then 1 and 3, then 5, each with its arms and
mutants.

**What was built, measured on PG 18 in both harnesses.**

- **Item 1.** The fill uses a pushed latest snapshot, and then notes the
  caller's snapshot on the slot, which the executor keeps registered. The
  delete buffer's row-group lookup also tries the latest snapshot, because the
  conflicting row's group is newer than the statement's snapshot. Without that
  third lookup the upsert failed with XX000 `no row group covers it`.
- **Item 3.** A row this transaction marked, buffered or flushed, returns
  `TM_SelfModified`, with `cmax` the command that made the mark. The flushed
  mark's command comes from the cid registry (`PgColumnarCidMarkCid`).
  Before, a buffered mark gave 0A000 and a flushed one gave 40001.
- **Item 5.** The slot of the new version carries `xmax`. tuple_update sets it to
  the current xid in one case. This transaction must hold a row tag or the gate on
  the old row (`PgColumnarRowLockHeldByMe`), and have counted itself on the table.
- **A writer waits for a flushed mark (found in step 6).** A writer publishes
  its own mark, then reads the row under a dirty snapshot. An open deleter whose
  mark is already in the catalog is waited for, then 40001 if it committed.
  Without this a DELETE deadlocked on the delete-vector lock in `index_only`. A
  conditional try of that lock skips the read when no other writer holds the
  row's group, cached per flush count. With that filter, `UPDATE` of 1M rows
  took 4.24 s. It took 4.22 s on `15a49f89`, before this wait, and 19.5 s with
  the wait but no filter.
- **The arms beyond the table above:** G2's REPEATABLE READ upserts, and one
  after a concurrent INSERT of the key. A self-join whose trigger advances the
  command. G4's conflict detection, PG 18 and later. G5's four partitioned-parent
  arms. NO ACTION and RESTRICT from a heap parent into a columnar child, found by
  OffgridwithJD. A cursor declared `FOR UPDATE`. Step 5b's two documented arms.
- **Mutants.** The arm each one targets kills it, in both harnesses. They are
  FILLCALLER, LATESTLOOKUP, XMAXZERO, XMAXALWAYS, SELFLOCK0A000,
  CMAXCURRENT, NOFLUSHEDMARK, NOFLUSHWAIT, NOBUSY and NOCOUNT. FILLVISIBLE is
  equivalent: `tuple_satisfies_snapshot` sets the slot's xmin before it answers
  "not visible", so the fill's xmin is never read.

## 9. What it unlocks

- **#2094 upsert:** `ExecOnConflictUpdate` locks the conflicting row, then
  updates it through the existing path.
- **#2096 foreign keys:** the RI triggers' `FOR KEY SHARE` works, and
  `pgcolumnar_reject_fk_to_columnar` and
  `pgcolumnar_reject_set_am_to_columnar` are removed.
- **#2098 BEFORE ROW triggers:** `GetTupleForTrigger` locks the row.
- **Logical replication:** the `IsLogicalWorker` refusal in `tuple_lock` is
  removed.

## 10. The order of the code

Each step turns a named set of red arms green, in both harnesses, and is a
commit of its own with its mutants run. The branch merges only whole, after
step 7 (P2): between steps, row locks and upserts give results that today's
0A000 does not.

1. **Tags and the gate.** Classes 114 to 117, the mode mapping, the gate
   protocol with fix (a) and F, the wait policies and the budget. Writers test
   the gate and the tag (D1), every UPDATE as a key UPDATE until step 4. Live
   rows only: a row with any mark still raises 0A000. Upsert of a live row
   starts working here. Green: the 4×4 matrix, NOWAIT, SKIP
   LOCKED, R1, R2, R3, G1, G2, F, N1, savepoints and 2PC.
2. **The shared mark table and dirty reads.** The table, its setting and usage
   function, and the flush order. Then the overflow, aborts, the sweep and the
   preload refusal. Writers publish before they test. Results for marked rows,
   and `TM_Invisible` for a row the command itself changed. Green: P's arms,
   items 1 to 4 and 1b, B5 and R4's pinned cycles, and the two 21000 arms.
3. **The kind of each delete.** The `updated` and `moved` columns. A flushed
   mark tells a DELETE from an UPDATE from a move, and a later flush of the
   group keeps the kinds already stored. Green, measured on `df8dea45`:
   the open-DELETE arm in both suites and Q8's queue. Before this step, 7 of 8
   queue workers stopped with 40001. A worker that reached a row another
   worker deleted and flushed found no kind. A new arm pins the merge:
   an UPDATE, then a DELETE of another row of the group, keeps the UPDATE's
   40001. A FOR UPDATE that waited for a committed UPDATE gets 40001 at READ
   COMMITTED, by design (section 1, #683), until #2425. Step 4 does not change
   that: its forward pointer serves only KeyShare lockers (K1′), and the
   `documented: READ COMMITTED … 40001 here` arms stay as they are.
4. **Key detection, the forward pointer and the carried record.** The key
   cache, K2's `key_updated`, `forward_offset` and `forward_row`, and the
   `row_lock_record` table. They moved here from step 3, so each lands with
   the arms it turns green. P1's measurement of the forward arrays comes with
   them. Green: K1, K1′'s READ COMMITTED, prepared and two-update arms, K2, and
   the C4 key-cache arm.
5. **Rewrites and pins.** Group and storage pins in every rewrite path. Green:
   B1's two arms. A rewrite retires the group's `row_forward` rows. Records are
   keyed by the old row number. So the follow cannot reach a version that a
   rewrite moved (step 4 review, finding 10). This step either carries the
   record and the pointer across the rewrite, or pins groups that have a live
   record. Its arms include that case.
6. **The unlocked callers.** Upsert, foreign keys, triggers and logical apply.
   The new version's `xmax` (section 6a). Green: `row_locking_apply`, the
   #2094, #2096 and #2098 arms, and the `xmax` arm.
7. **Docs.** `docs/limitations.md`: the READ COMMITTED rule, the classes, the
   escalation's false waits, the remaining deadlocks, and the cross-storage
   collisions. The deadlocks include the writer behind an escalator's gate
   (section 3), and the false waits include the savepoint rollback that keeps
   its budget. Two more false waits and one difference from heap (step 4
   review, findings 7 and 9):
   - A KeyShare taken in a savepoint that rolls back after a capture is still
     waited for: the capture records the top xid. Heap does not wait.
   - A row-tag locker takes an xid, as heap's does. A READ ONLY transaction
     refuses FOR KEY SHARE on both.
   - An UPDATE that sets a TOASTed key to an equal value it computed again
     does not wait for FOR KEY SHARE here. Heap's does, an over-lock its own
     `heap_update` comment accepts. `SET f = f` waits on neither.
   - A FOR KEY SHARE that follows a row to a version an open writer deleted
     honours NOWAIT and SKIP LOCKED here. Heap's follow ignores them and waits
     (step 4 recheck, nit 4).
   - The follow holds a row tag per version. With `max_locks_per_transaction`
     at its default of 64, the shared lock table runs out at about 7,000
     versions, with 53200. Heap takes no lock per version (step 4 recheck,
     nit 5).
