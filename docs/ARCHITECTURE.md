# pgColumnar architecture

This document is a module-by-module map of the pgColumnar source so a new
developer can navigate the code. It is derived from the source in `src/` and
from `design/NATIVE_FORMAT_AND_INTERFACE_SPEC.md`. Read the specification first
for the on-disk layout and catalog schema; this document describes how the code
is organized against it.

Data is stored in one format, the native format PGCN v1. (An earlier 1.0-dev
format line has been removed; the `v1.0-dev` git tag preserves it.)

## On-disk model in one paragraph

A columnar relation stores its data in its own main fork using standard
PostgreSQL pages, so the buffer manager, WAL, and page checksums apply. Block 0
is a metapage, block 1 is reserved, and block 2 onward is a logical byte area.
Rows are grouped into row groups (a run of up to `stripe_row_limit` rows, the
write unit). Within a row group one column's data is a chunk. A chunk holds a
value stream encoded in fixed-size vectors. A validity bitmap precedes that
stream when the chunk holds a null. A chunk with no nulls stores no bitmap, and
records that in its encoding descriptor. The metadata catalog is a separate set of ordinary heap tables in the
`pgcolumnar` schema:

- `storage`, `row_group` and `column_chunk` record the layout.
- `zone_map` records the minimum and maximum of each chunk and each vector, which
  drive skipping.
- `bloom` records the per-chunk equality filters.
- `delete_vector` records the delete marks and the update marks.
- `projection` records secondary column projections.
- `free_space` tracks the reclaimable byte ranges that deletes and compaction
  free. Each range keeps `freed_xid`, the full 64-bit transaction ID (epoch and
  xid) of the transaction that freed it. A range is reused, or dropped by end
  truncation, once no snapshot can still see that transaction. The test is
  core's `GlobalVisCheckRemovableFullXid`, as for a deleted btree page. A full
  ID never wraps, so a range stays reusable however many transactions pass,
  and nothing has to vacuum the table to freeze it (#2445). 0, 1 and 2 read as
  frozen.
- `options` holds the per-table settings. A storage id links a relation's physical
file to its catalog rows.

## Crash safety

The data of a columnar relation lives in its main fork, through the buffer
manager and WAL. Its metadata lives in WAL-logged heap catalogs. A columnar table
is therefore as crash-safe as any other PostgreSQL relation, and the guarantee
rests on core PostgreSQL rather than on this extension.

No write path goes around the buffer manager, and none writes the file directly.
`log_newpage_buffer` dirties and WAL-logs the data pages. The metapage and the
reserved page are WAL-logged before anything extends them. A truncation is an
`XLOG_SMGR_TRUNCATE` record.

One record is borrowed from another access method (#2440). A rewrite can reuse a
freed byte range, and end truncation can drop one. Before either,
`PgColumnarLogReuseConflict` writes core's `XLOG_BTREE_REUSE_PAGE` record
(`RM_BTREE_ID`). Its snapshot-conflict horizon is the range's `freed_xid`, the
newest one when truncation drops several. It is already a full transaction ID,
so it goes into the record unchanged.

Reuse waits only for the primary's own horizon. A standby snapshot older than the
freeing transaction still sees the retired group, so it would read the new bytes.
The record's redo does one thing in every supported major. On a hot standby, it
cancels the snapshots whose xmin is at or before that horizon, in the table's
database. It registers no block and touches no page. Logical decoding skips it. A
standby replays it with core's redo, with or without this module loaded.
`test/wal_envelope.sh` pins its shape, and `test/replication.sh` scenario 5 pins
the behaviour on a standby.

Two crash shapes follow from this.

- The whole cluster crashes. On restart, WAL replay restores each committed write
  and discards each uncommitted one. A committed columnar table then matches a
  heap table that a load wrote the same way. A transaction that was in progress
  leaves nothing visible. `test/recovery.sh` asserts both against a heap
  mirror.
- One backend dies while the postmaster lives, which is the shape a fault in a
  single session produces. The postmaster reinitializes shared memory, drops
  every other session, and runs the same crash recovery. Committed columnar data
  survives without damage. An uncommitted write in the dead backend leaves no
  visible rows and no partial row group. The reason is the same as for the
  cluster case: the state that survives is what WAL records as committed. The
  postmaster drops the other connected sessions as well, not only the session
  that died. `test/native_backend_crash.sh` asserts this against a heap mirror.
  It kills one backend with `SIGSEGV` at more than one point in the write path,
  and one time under a concurrent reader.

What does not survive is process-local: an open transaction's uncommitted work,
and the connections of every session live at the moment of the crash. Every
committed row survives. No columnar-specific shared state is left broken for the
next backend, because the data and its catalog are both ordinary WAL-logged
storage.

## Module map

### columnar_tableam.c
The table access method handler and extension glue. It fills a `TableAmRoutine`
with the callbacks PostgreSQL calls for a `USING pgcolumnar` table: create
storage, bulk and single insert, sequential scan open/next/close, delete and
update (through the row mask), fetch a row by item pointer, size estimation, and
truncate. It also holds `_PG_init`, which registers every `pgcolumnar.*` GUC (the
compression codec and level, the row-group and vector row limits, and the qual
pushdown, custom scan and vectorized aggregate toggles), the
pre-commit hook that flushes pending writes, and the object-access hook that
removes a table's metadata rows when the table is dropped.

### columnar_compat.h
Major-version compatibility shims. pgColumnar keeps one source tree that builds
on PostgreSQL 15 through 19. PostgreSQL changed several of its own API and
callback contracts across those majors (for example the RelFileNode to
RelFileLocator rename in 16, the table-AM signature changes in 19, and the
planner hook that edits the index list, which is get_relation_info_hook through
18 and build_simple_rel_hook in 19, used to enable index-only scans). Each shim here
only selects the correct core API for the running major; none of them change
pgColumnar's behavior.

### columnar_storage.c
The physical storage layer: the metapage, the logical-to-physical byte mapping,
and the append-only reservation model. A logical offset maps to a block number
and in-page offset by `BYTES_PER_PAGE = BLCKSZ - SizeOfPageHeaderData`. The
metapage holds three high-water marks (next stripe id, next row number, next
logical byte offset). The stripe id and row number are advanced under an
exclusive lock on the metapage buffer, taken when a writer begins buffering a
stripe, so every row gets its stable row number and item pointer at insert time;
no extension lock is needed there because no data pages are extended. The byte
offset is advanced separately at flush, once the stripe's size is known, under
the relation extension lock the caller already holds to extend the data pages.
Either way concurrent writers serialize their reservations and then write their
data independently. This module reads and writes the raw logical buffers through the
buffer manager.

### columnar_metadata.c
Access to the `pgcolumnar` catalog tables and the storage-id sequence: the
`storage`, `row_group`, `column_chunk`, `zone_map`, `bloom`, `sketch`,
`column_extent`, `delete_vector`, `row_lock_record`, `row_forward`, `retired_group`, `projection`,
`projection_declaration`, `free_space`, `options`, `load_fingerprint`, `rollup`,
`rollup_group` and `rollup_leaf` tables. Metadata are ordinary heap tables keyed by storage id, read and
written with direct catalog access (heap opens, index scans, and inserts) rather
than SPI, so metadata access does not depend on SPI reentrancy from inside a scan
or write. Catalog reads use a snapshot whose command id is advanced so a
transaction sees its own just-written metadata (read-your-writes) while staying
isolated from other transactions. The storage-row insert is serialized by a
storage-id advisory lock so concurrent first-writers do not race.

A catalog read releases its lock when it closes the table, as core's catalog
code does. That matters in one place: the index fetch of a unique index insert,
which runs under the btree leaf's LWLock. A lock wait there can be neither
cancelled nor seen by the deadlock detector. So `PgColumnarLockIndexFetchCatalogs`
locks `row_group`, `delete_vector` and their primary keys in `AccessShareLock`
until the transaction ends. It runs when a write state is made, and before the
validation scan of `CREATE INDEX CONCURRENTLY`. The fetch's own requests are
then granted from the local lock table (#2447).

### columnar_write_state.c
The writer. It batches incoming rows into per-column buffers, closes a vector
when it reaches `chunk_group_row_limit`, and flushes a row group (its data pages
plus its catalog rows) when the group fills or at transaction pre-commit. The row
group number and the row-number range are reserved up front when a row group
starts buffering, so every row has its stable row number and synthetic item
pointer at insert time (needed for indexes and unique checks). Pending writes are
held per relation and per subtransaction for the life of the transaction,
promoted to the parent on subtransaction commit and discarded on rollback. At
flush it encodes each column chunk with the per-vector encoding cascade, computes
the zone maps and per-chunk bloom filters, and writes the `storage`, `row_group`,
`column_chunk`, `zone_map`, and `bloom` rows. The projection fan-out shares this
writer.

### columnar_extent.c
The per-column extent, kept in the `column_extent` catalog. It bounds every value
of a column, and it is read in one index lookup instead of every zone map. Each
committing transaction inserts one row, not complete, for what it flushed. A
recompute folds every visible zone map and replaces the rows it saw with one
complete row. Every path that retires a group recomputes its storage before
commit, so a shrink is computed and never guessed. A reader trusts the rows only
when a complete one is visible. The grouped aggregate in `columnar_vector.c` uses
the extent for its bucket estimate, and reads the zone maps when no complete row
is visible.

### columnar_compression.c
The value-stream codecs: `none`, `pglz` (built into PostgreSQL), `lz4`, and
`zstd` with a compression level. Each chunk's value stream is compressed
independently. If a codec does not shrink the data, or was not compiled into
this binary (lz4 and zstd are linked only when pkg-config finds the system
libraries and `PGC_WITHOUT_LZ4`/`PGC_WITHOUT_ZSTD` is not set, which defines the
extension's own `PGC_HAVE_LZ4`/`PGC_HAVE_ZSTD`, never PostgreSQL's `HAVE_LIBLZ4`/
`HAVE_LIBZSTD`), the raw bytes are stored as `none` instead. A chunk recorded with
a codec this binary lacks is refused with 0A000. The exists (null bitmap) stream is never
compressed.

### columnar_encoding.c
Lightweight, type-aware value-stream encodings, applied per chunk before the
block codec and reversed after decompression, as reversible transforms of the
raw value-stream bytes (so all downstream decode is unchanged). Encodings: RLE,
frame-of-reference with bit-packing, delta and delta-of-delta (integer family),
Gorilla XOR (float4/float8), a dictionary (any fixed-width or varlena type, for
low cardinality), and FSST substring coding for text and other varlena values.
`ColumnarEncodeChunk` measures each applicable encoding and keeps the smallest;
`ColumnarDecodeChunk` reverses it. The `pgcolumnar.fsst_verdict_reuse` setting
caps how often the FSST keep-or-drop decision is recomputed across row groups. This file also holds the
compression-block run iterator (`ColumnarBlockReader`) that exposes a chunk as
(value, run-length) pairs so an aggregate can fold a run at a time.

### columnar_bloom.c
Per-chunk bloom filters for equality chunk-group skipping. The writer hashes each
non-null value (hashable columns whose collation is non-collatable or
deterministic; nondeterministic collations are left unbloomed) and builds a filter per
chunk; the reader probes it for an equality predicate the min/max range could not
rule out, skipping the group when the value is provably absent. Never a false
negative, so results are unaffected.

### columnar_reader.c
The reader and the shared value-stream decode path. It walks a relation's row
groups, decodes each projected column's per-vector encoded chunk into a per-group
context, applies the row group's row mask so deleted rows are skipped, and
reconstructs rows. It has two entry shapes: the scalar sequential scan
(`ColumnarReadNextRow`, one tuple at a time) and a fetch-by-row-number path
(`ColumnarReadRowByNumber`, used by index scans and by UPDATE to
refill unchanged columns and by unique enforcement). A bitmap heap scan (#2108)
settles the visibility of a whole bitmap block at once with `ColumnarRowsLive`,
which reads each row group's delete marks once, and decodes its live rows through
the same fetch path with `ColumnarDecodeLiveRowCols`. Both honor column
projection, zone-map row-group and per-vector skipping, the per-chunk bloom
filter for equality predicates, and the row mask, and both yield a column's
missing value (from `getmissingattr`) for a row group written before an
`ADD COLUMN`. Under a parallel scan each worker claims distinct row groups from
the shared counter. The liveness cache (`ColumnarBuildLivenessCache`) reads the
row-group list and row masks once so a projection scan can test each row's base
row number cheaply.

### columnar_delete_vector.c
Delete and update marking. A delete, and the old side of an update, sets a bit
in the `pgcolumnar.delete_vector` entry for the row's row group rather than
rewriting the group; an update inserts the new row with a fresh row number. Marks
accumulate in a per-subtransaction in-memory buffer and are applied to the
catalog in one upsert per row group at flush time. The reader loads a row group's
delete vector and skips marked rows. The flush takes the lock of each row group and
holds it to commit. So a top-level `UPDATE` or `DELETE` in a transaction block leaves
a small number of marks in the buffer for the next one, or for the commit, which
writes the tables and groups in one order (#2760). Any other statement, and every
utility command, flushes them before it starts. So do the functions of pgColumnar that
work on a table. An export writes what is pending for its table, as a scan does. This also holds inside another statement: what acts on a table writes
the marks, so no list of the places that can run code is needed.

### columnar_cid_registry.c
Which command of this transaction wrote each row and delete mark that this
backend flushed (#2247). A columnar row has no cmin of its own: its row group is
a catalog row written when the buffer is flushed, under whatever command is
current then. The write buffer and the delete-mark buffer therefore record the
writer's command id as runs, and register them here when they flush. A fetch
under an MVCC snapshot hides a row or a mark that this transaction wrote under a
command id at or above the snapshot's curcid, as heap does. Non-MVCC snapshots
see every write. A mark is stored as the rows it marked, not as its row group's
bitmap. A parallel worker filters as the leader does. At the start of a plan
that may run in parallel, the leader writes the plan's tables' buffers, copies
the registry into one DSM segment, and publishes its handle in a shared-memory
slot of its own. Each worker loads its lock-group leader's copy before it first
consults the registry. A parallel query writes nothing, so the one copy serves
all its Gathers and rescans, and the leader detaches it at the end of the query,
after its workers have finished. The slots exist only under
`shared_preload_libraries`; without them the leader refuses a parallel plan that
would need the copy, with SQLSTATE 0A000.

### columnar_row_mark.c
The shared table of unflushed row marks (#2095). A writer's delete mark stays in
its own memory until its statement ends, or until commit in a transaction block
(#2760), so another backend can't see it. A
locker must see it, or it would lock a row that an open UPDATE or DELETE has
already changed. So a writer publishes each mark here before it tests the row's
lock tag. When the tag is busy, the writer takes its mark back before it waits,
and publishes it again after (#2471). The key is the database, storage id and row number, and the entry
holds the writing subtransaction's xid and the kind of deletion. A locker takes
the tag, then reads this table, then the delete-vector catalog under a dirty
snapshot. The flush writes the catalog row first and removes the entries after.
Subtransaction abort and transaction end remove what is left, and a full table
sweeps out entries whose xid is no longer running. The size is
`pgcolumnar.row_lock_marks`, fixed at server start. A writer that finds the
table full flushes its own marks of every storage instead (#2619). The library loads only through
`shared_preload_libraries`, so the table always exists.

The same file keeps the holder count (#2095 step 4d), under the same LWLock.
For each table it counts the transactions that hold or may take a row tag on
it. A locker raises the count before its first tag on the table and lowers it
only at top-level end. A writer reads it in the hold that publishes its mark.
At 0, no tag exists and every later locker will read the mark. The writer then
skips the tag test, the wait for carried holders, and the capture. It still
writes its forward pointer. A prepared transaction keeps its count in a slot
until its xid ends. After a restart, the first writer counts the recovered ones
from the lock table. Past `pgcolumnar.row_lock_count_entries` tables, one
overflow count sends every writer to the slow path.

### columnar_row_lock.c
Serializes concurrent writers of the same row (issue #5). A columnar update is a
delete plus an insert. A writer that meets another transaction's open change of the
row waits for it. The table AM then returns `TM_Updated` or `TM_Deleted`, and at
`READ COMMITTED` core runs EvalPlanQual on the row's new version (#2425). This module
is the last check, at flush. At delete-vector flush, the flush first takes the
chunk-group lock of every group it marks, held to commit, so any other writer of
those rows has finished. It then rereads the latest committed state. A row that
a concurrent transaction already deleted raises a retryable
`serialization_failure`. The flush takes no lock for a single row (#2760). An
`UPDATE` on a table with a unique index, and a `DELETE` that moves a row to another
partition, take an advisory lock on the row's bucket during the statement (#1421).
They hold it from the check of the row until its mark is published, and then give it
back. A later writer finds the mark and waits for the transaction. When the shared
table of marks is full, the mark goes to the catalog, and the bucket keeps a second
writer out until it is there. A writer that has to wait for the end of another
transaction, or for the pin of a row group, gives its bucket back first. Buckets are
shared by unrelated rows, and holding them to commit made transactions deadlock that
shared no row. `pgcolumnar.enable_row_update_lock` turns the serialization on, and
`pgcolumnar.row_lock_buckets` sets the number of buckets.

### columnar_customscan.c
Planner and executor integration. A `set_rel_pathlist_hook` replaces a columnar
base relation's sequential-scan path with a custom scan path (and replaces
core's parallel paths with its own). The custom scan computes the referenced
column set from the target list and restriction clauses and pushes it into the
reader (projection pushdown), and translates simple `column op const` clauses
into scan keys so the reader's zone maps remove row groups and vectors that
cannot match (qual pushdown). A clause of the form `f(column) op const` is also
translated, when `f` is a function whose preimage is a contiguous interval. The
only such function today is `date_trunc` on `timestamp`. A zone map holds the
column and not the function of it, so without this the scan reads every group.
Equality becomes two keys, one for each end of the bucket. The ordered
comparisons become one key each. The executor always re-applies the full
restriction clauses as a filter, so skipping never changes results. The scan is
the scalar per-row path (`PgColumnarScanNext`). Through a `create_upper_paths_hook`
the module adds the vectorized aggregate path for a supported
`SELECT agg(col) FROM t [WHERE ...]`. EXPLAIN reporting (projected columns, and
under ANALYZE the row groups and vectors read versus skipped) lives here.


### columnar_runtime_filter.c
Serial join runtime filter. A `set_join_pathlist_hook` wraps a serial inner
Hash Join whose outer path is a direct columnar scan. Core Hash Join keeps the
answers. The coordinator drains the build side first. It then attaches a
conservative key range and a Bloom filter to that scan.
Group skip needs the fact table clustered on the join key.

### columnar_vector.c
The vectorized aggregate path and its shared filter. A column-at-a-time filter
(`ColumnarVecSelect`) turns a plan's simple strict `column op const` clauses into
a selection vector over a decoded group; for integer, float, and date/time
columns it uses a typed, branch-free comparison loop (the btree strategy resolved
from the type's opfamily), falling back to the operator function otherwise (a
null value or a failed comparison excludes the row, matching SQL WHERE
semantics). The vectorized aggregate computes `count`, `sum`, `avg`, `min`, and
`max`, reproducing PostgreSQL's result types exactly (integer sum as int8,
integer average as numeric, min/max by the column type's default ordering). It is
answered from the zone-map metadata, falling back to a scan-and-fold when the
group has deletes. It is chosen only when every aggregate, column type, and
clause is supported; anything else falls back to the scalar plan.

### columnar_sketch.c
The aggregate `pgcolumnar.approx_count_distinct`, a HyperLogLog count of distinct
values. The writer stores a sketch per row group in the `sketch` catalog, for each
column the table's `sketch_columns` option names. This aggregate uses the same
2048 registers and the same hash, so it can merge a group's stored sketch instead
of reading the group's rows. Parallel workers combine their registers by a
register-wise maximum, so a parallel plan returns the serial answer exactly.
NULLs are not counted. A type with no extended hash, or a value under a
nondeterministic collation, is refused with `0A000`.

### columnar_vacuum.c
Compaction, statistics, and storage-id lookup. `pgcolumnar.vacuum` materializes a
relation's live rows (the reader skips row-mask-deleted rows), swaps the
relation to a fresh relfilenode, removes the old metadata, writes the live rows
back into full stripes, and rebuilds the indexes so their item pointers address
the renumbered rows. This combines small stripes and physically reclaims
deleted-row space. `pgcolumnar.vacuum_sorted` runs the same rewrite but feeds the
live rows through a tuplesort keyed on the chosen columns first, so the table is
stored physically sorted (a one-time reorder; see gap 26). `pgcolumnar.cluster`
reorders by a Z-order curve on several columns, and holds `AccessExclusiveLock`
like the rewrite verbs above.

This file also holds the online reclaim verbs, which run under
`ShareUpdateExclusiveLock` so reads and writes continue. `pgcolumnar.compact`
retires fully-deleted row groups, and `pgcolumnar.compact_rewrite` rewrites
partially-deleted groups. `pgcolumnar.recluster` re-establishes a Z-order online.
`pgcolumnar.truncate` returns reclaimed end blocks to the operating system. It
takes a brief conditional `AccessExclusiveLock` for the physical shrink, and skips
that step when the table is busy. `pgcolumnar.stats` and `pgcolumnar.sort_status` report the
per-stripe layout and the remaining sort order. `pgcolumnar.maintenance_due`
reports the compact-rewrite and recluster thresholds. A storage-id lookup resolves
a relation to its storage id.

### columnar_curve.c
The space-filling curve keys for clustering, Z-order and Hilbert. Each curve
yields a fixed-width byte string whose byte order is the curve's order. The
rewrites in `columnar_vacuum.c` and `columnar_autovacuum.c` therefore sort on it
with the ordinary `bytea` comparison, without knowing which curve produced it.
`test/hilbert_curve.sh` compiles this file alone. It checks the properties that
define a Hilbert curve, with Z-order and a zigzag order as wrong controls.

### columnar_autovacuum.c
The maintenance daemon (`pgcolumnar.autovacuum`). A background-worker launcher
starts one short-lived worker per database on a schedule. Each worker consults
`pgcolumnar.maintenance_due` for the tables that have crossed the compact-rewrite
or recluster thresholds, then runs `pgcolumnar.compact_rewrite` and
`pgcolumnar.recluster` on them through SPI, each in its own transaction. With
`pgcolumnar.autovacuum_expire` on, it first runs `pgcolumnar.expire` on each table
that declares a retention, in a transaction of its own. It calls only these
`ShareUpdateExclusiveLock` verbs, and it registers as an
autovacuum-kind process so it yields to a stronger lock a session requests.

### columnar_reloptions.c
Storage options in `CREATE TABLE ... WITH (...)` and `ALTER TABLE ... SET/RESET
(...)`, and a partitioned parent's defaults for its new partitions (#2115). Core
checks storage parameters against heap's list for every table access method, so
the utility hook takes pgcolumnar's option names out of a copy of the statement
when the target uses pgcolumnar, lets core run what is left, and stores them
through `pgcolumnar.set_options` (RESET clears the catalog columns). They live in
`pgcolumnar.options` only, never in `pg_class.reloptions`. The object-access hook
reports the relation a CREATE TABLE made. On PostgreSQL 17 and later, `CREATE
TABLE ... PARTITION OF` and `ATTACH PARTITION` copy a pgcolumnar parent's row into
a new pgcolumnar partition, filling only the columns it left NULL.

### columnar_unique.c
Concurrent unique-key insert serialization (issue #5). Before a freshly inserted
row is handed back to the executor's index maintenance, the table-AM insert
paths call `ColumnarLockUniqueKeys`, which takes a transaction-scoped advisory
lock (the same `SET_LOCKTAG_ADVISORY` primitive as the `columnar_delete_vector`
chunk-group lock) keyed by the row's unique key value(s). Because a columnar
row's data is invisible to other backends until its stripe flushes at statement
end, the btree dirty-snapshot uniqueness check can miss a conflict against a row
still buffered in another backend; holding a per-key lock to commit forces a
second inserter of an equal key to wait until the first commits and flushes, so
the ordinary btree check then catches the duplicate. Equal keys map to one lock
by hashing each key column with its type's default hash function (consistent
with the index equality: `numeric` scale, `citext` case, collation-aware text),
combining columns, and mapping into a bounded number of buckets per index
(`pgcolumnar.unique_lock_buckets`). A transaction takes at most the larger of
`unique_lock_buckets` and `row_lock_buckets` buckets in all; past that an insert
into a further index holds that index's lock (class 113) in `ExclusiveLock` and
only probes the key's bucket, while an insert inside the budget holds the bucket
and probes the index lock in `RowShareLock`. Holding one before probing the other
orders two inserters of one key across the two paths (#2377). Past the budget, an
insert never waits on a bucket while holding the index lock: it first holds the
buckets of the keys that lock covered, gives it back, and takes it again for its
next key (#2396). An `UPDATE` that changes no key column skips the lock for a valid
unique index on plain columns (#2760): the old version is in the index with the same
key, and its mark is published, so it guards the key. An index that is ready but not
yet valid is no such case, because the concurrent build may not have inserted the old
version yet. Valid unique
indexes, immediate or deferrable, are handled, including multi-column, partial
(predicate evaluated per row), and expression indexes; an index whose operator
class is not provably the type default, or whose key type has no hash proc, falls
back to one coarse per-index lock. An exclusion constraint always takes the coarse
per-index lock, because its operator need not be equality (#2063). A relcache-invalidated backend-local cache holds the per-relation
unique-index metadata so the per-row cost is a hash plus a lock acquire.

### columnar_index.c
Index maintenance for callers that insert rows without the executor. PostgreSQL
maintains indexes in the executor, so a direct `table_tuple_insert` leaves them
stale. Two callers are in that position, and they take different routes. The
Arrow and Parquet importers insert new rows, so they go through the executor's
own index maintenance and after triggers. Unique, exclusion and deferrable
constraints then behave as they do for `INSERT`. The online rewrite in
`columnar_vacuum.c` moves rows that already met every constraint. It calls
`index_insert` with no unique check, because a check would find each row against
its own old copy.

### columnar_arrow.c
Arrow IPC stream export (`pgcolumnar.export_arrow`, gap 27). A self-contained
FlatBuffers builder emits the Schema and RecordBatch messages (MetadataVersion
V5); rows are read in physical order via the scalar reader and buffered one
RecordBatch at a time (validity bitmap, then values, with utf8/binary offsets).
A batch holds 16384 rows, or fewer: a new batch starts before a row that would
take the buffered bytes past `pgcolumnar.export_group_bytes` (256 MiB by default).
The row is counted as written: a numeric or jsonb by its text.
No libarrow dependency. Supported types are int2/int4/int8, float4/float8, bool,
text/varchar, bytea, date/time/timestamp/timestamptz, uuid, numeric, and
json/jsonb; other types are rejected. Little-endian hosts only.

### columnar_flatbuffers.c
A minimal FlatBuffers builder, written from the public format description. The
Arrow writer in `columnar_arrow.c` uses it for the Arrow IPC schema and record
batch messages.

### columnar_parquet.c
Parquet export (`pgcolumnar.export_parquet`, gap 27). A self-contained Thrift
compact-protocol writer emits the file metadata (row groups, column chunks, page
headers) and data pages with RLE/bit-packed levels. Pages are Snappy-compressed by
default, and dictionary-encoded where that is smaller (#2116). Columns shred into leaf column chunks with repetition and definition
levels (Dremel): scalars (one leaf), 1-D arrays (a 3-level LIST), and composites
(a group with one leaf per field). One row group per 65536 rows, or fewer: a new
group starts before a row that would take the buffered bytes past
`pgcolumnar.export_group_bytes` (256 MiB by default), because each leaf buffers
its values in one allocation and PostgreSQL caps one allocation at 1 GiB. The row
is counted as written, with its level bytes and value lengths. No libparquet
dependency; same scalar type coverage as the Arrow writer.

### columnar_sink.c
The byte sink that the Arrow and Parquet export writers write through. Every
write is checked where it is made, so a full disk fails the export at once. A
local target is written to a temporary file beside it, and the final name appears
only through a durable rename. A remote target is a multipart upload through the
object-store module, and the object appears only when the upload completes.
Either way, a reader never sees a partial file under the name it trusts.

### columnar_thrift.c
The Thrift compact-protocol reader and writer, which Parquet uses for its file
and page metadata. `columnar_parquet_reader.c` reads with it and
`columnar_parquet.c` writes with it. Nothing in this file knows about Parquet.

### columnar_parquet_codec.c
Parquet data-page decompression, behind one entry point that dispatches on the
file's codec. Snappy is decoded here from its format description. Gzip, zstd,
`lz4_raw` and brotli go to the system libraries when the build has them, and are
refused cleanly when it does not.

### columnar_parquet_reader.c
Parquet import and the external-Parquet read surface (gap 27 and Phase G). A
self-contained reader: a Thrift compact-protocol decoder for the footer and page
headers, clean-room Snappy plus GZIP (zlib), ZSTD, LZ4_RAW, and BROTLI page
decompression, the RLE/bit-packed hybrid decoder for repetition/definition levels
and dictionary indices, PLAIN and dictionary value decoding, and both DATA_PAGE
v1 and v2 (what pyarrow writes). The schema tree is walked to derive each leaf
column's Dremel level bounds; nested columns are reconstructed by decoding each
leaf's full entry sequence (defs/reps/dense values) and grouping repeated runs
(LIST to array, group to composite), the inverse of the nested Parquet exporter.
Scalars remain byte-for-byte the flat path. No libparquet dependency.

One shared row-producing core (`pq_read_rows`, decode one row group into slots)
feeds three surfaces over the same file parse and type inference:

- `import_parquet` inserts into a target table via `table_tuple_insert`.
- `read_parquet` returns rows as a set-returning function. `parquet_schema`
  reports the columns to declare and their inferred PostgreSQL types: one per
  list, struct or scalar, and one per leaf for other nesting.
- The `pgcolumnar_parquet` foreign-data wrapper streams the file one row group
  at a time. Each scan step decodes the next row group into a bounded buffer that
  the executor drains. The scan holds one row group rather than the whole file. A
  `LIMIT` that the plan satisfies early leaves the remaining groups and files
  undecoded. `EXPLAIN ANALYZE` reports `Row Groups Decoded`, the number of groups
  the scan actually decoded, which a `LIMIT` reduces. It pushes
  predicates down: it skips a row group when the minimum and maximum statistics
  prove that the group is empty. This covers ordered fixed-width types and text
  under byte order, and it guards against NaN and against an inverted interval. Bloom
  filters and the page index skip more (#2120). It also projects:
  it decodes only the columns that the plan refers to. It computes that set from
  the reltarget and the quals of the base rel. `read_parquet`, a set-returning
  function, still materializes its whole result.

A `path` that is a directory or a glob resolves to a sorted list of files. The
same core reads each file into the one sink. The decode buffers of a file are
freed before the next file.

A file is reached through a `PqSource` handle rather than an image of its bytes.
`pq_source_open` validates the two magics and bounds the footer length that the
file declares. It then reads and parses the footer only. It holds the footer for
the scan, because the chunk statistics that drive row-group skipping point into
it.

The decoder reads each page when it reaches it. First it reads a header window,
which grows if the parse is short. A v2 page header carries column statistics, so
the file controls its size. Then it reads the page body. The size of the body
comes from the `compressed_size` of that page, and not from the
`total_compressed_size` that the writer supplied for the chunk. Values are copied out of the
page, so each page is freed after use and peak raw memory is one page instead of
one file. Three consequences follow. File size is no longer a limit, where the earlier
whole-file `palloc` limited a readable file to `MaxAllocSize`. A row group that
predicate pushdown excludes costs no I/O. `parquet_schema` reads no page bytes at
all.

The decode paths guard against crafted files. They range-check these items:

- the sizes that the file declares
- the DECIMAL scale
- the chunk count of each row group
- the page offsets
- the compressed size of each page
- a page that claims no values

The footer parser also refuses a Thrift field whose type is not a compact type,
because it cannot know that field's size. It refuses a type-0 header that is not
the STOP byte 0x00. It skips a UUID field (type 13) as
16 bytes, though parquet.thrift has none. It requires `row_groups`, the footer's
`num_rows` and each row group's `num_rows`. The footer's total must equal the sum
of the row groups (#1822). A
malformed footer therefore gives an explicit error. It does not give a read
outside the buffer, an incorrect value, or work without a bound.
Each of those guards has a crafted-file test verified to fail when that specific
guard is removed; `test/mutate_guard.py` is the harness that does the removing.

Every read of a Parquet file goes through one positional read, `pq_source_read`.
Its callers have already bounded the offset. That is the seam a non-local byte
source replaces, and it is why object storage touches three functions rather
than the reader.

The seam dispatches through a vtable that is never null. The local file path is
an implementation like any other, not a case the dispatcher tests for. Every
Parquet test in the suite therefore exercises the dispatch, rather than only the
first remote source to arrive.

### columnar_parallel_copy.c
`pgcolumnar.parallel_copy`, the parallel bulk load. Background workers each run
core `COPY` over a line-aligned byte range of the file, so parsing is exactly
core's. For a partitioned target, one pass over the key-sorted file splits it so
that no two workers write the same partition. A coordinator worker then commits
every loader's prepared transaction, or rolls all of them back. A failure in any
range therefore leaves no partial load. For a single columnar table, the loaders
write one shared storage. The coordinator creates and commits its storage row
first, so the loaders skip the creation lock. With `dedup`, a load records its
file's SHA-256 in `load_fingerprint` after the data commits, and a repeat of
the same bytes loads nothing and returns 0.

### columnar_parallel_export.c
`pgcolumnar.parallel_export_parquet`. Read-only background workers each write a
disjoint slice of the source to its own Parquet file under one output directory.
The SQL function is itself the dispatcher, with no coordinator and no two-phase
commit. The dispatcher exports its snapshot and each worker imports it, the
mechanism `pg_dump` uses for a parallel dump. Every worker therefore sees the
same committed image. A partitioned table is split by leaf partition, and a single
table by ranges of row groups.

### columnar_objstore.c
The loader for the object-store module, and the only file in the main library
that knows the module exists. Object storage lives in a **separate, non-preloaded
shared library**, `pgcolumnar_objstore`, built from `objstore/`.

The reason is measured rather than stylistic. pgColumnar loads through
`shared_preload_libraries`. Everything it links is therefore mapped into the
postmaster and inherited by every backend through `fork`, whether or not any
query reads a remote file. libcurl alone resolves to 30 shared objects against
this extension's 4, including two TLS implementations. An OpenSSL-linked client
would bring a TLS stack into a postmaster that may have none.

PostgreSQL made the same call for its own libcurl dependency. That shape is
configure default off, a separate library, runtime `dlopen` behind a frozen ABI,
and a separate package.

The module is loaded with `load_external_function` on the first read of a remote
path and never before. A build or an install without it is fully functional for
local files. A remote path then reports that the module is not installed. That
is a different report from a scheme the installed module does not handle, because
the two ask the operator for different things.

The ABI is frozen in `columnar_objstore.h` and version-checked on load. A
mismatch is refused rather than called through. A stale module and a new main
library agree on the symbol name and disagree on the struct.

Two ordering constraints in the loader are load-bearing, and each has a test.

A missing library is raised by `internal_load_library` before the symbol lookup.
So `signalNotFound = false` never gets a say, and the miss needs a `PG_TRY`.

"Already tried" is recorded only after the attempt completes, with nothing that
can raise between the assignment and its return. Setting it first lets an
`ereport` unwind past the assignment while the static keeps its new value. The
first remote read of a session then reports one error, and every later one
reports a different and more plausible error.

Missing and corrupt cannot be told apart by SQLSTATE. `internal_load_library`
uses `errcode_for_file_access()` for both the `stat` failure and the `dlopen`
failure, so both arrive as 58P01. The discriminator is file presence.

Object storage reads an exact key with one GET and no LIST. An `s3://` prefix or
pattern is expanded by a paged ListObjectsV2 call (#619), whose XML response is
input an outside party controls. Only the key after the bucket is tested for
`*`, `?` and `[` (#1785). An `http(s)` query string and a bracketed host are
never pattern syntax. A pattern that names an existing object exactly reads
that object alone, because those characters are legal in an S3 key. A
bracketed IPv6 literal host is refused by `pq_resolve_paths` before any request.

### objstore/columnar_objstore_module.c
The object-store module itself, built as `pgcolumnar_objstore`. It implements the
ABI in `columnar_objstore.h`: ranged reads over HTTP and HTTPS, `s3://` with
SigV4 signing, `gs://`, and the multipart writes the exporters use. No blocking
call ever waits on its socket. Every wait goes through the latch and checks for
interrupts, so `statement_timeout` and a cancel can stop a transfer. One read sees
one version of an object. The ranged reads send the first reply's ETag as
`If-Match`, and an overwritten object fails the read instead of mixing two
versions.

### columnar_iceberg.c, columnar_avro.c and columnar_puffin.c
The Apache Iceberg read path (#388). `columnar_avro.c` reads the Avro manifest and
manifest-list files. `columnar_iceberg.c` walks a table's snapshot (the current one,
or one chosen by id, time, branch or tag), reads
each Parquet data file through the same reader as the Parquet FDW, and applies the
three delete kinds: position deletes, equality deletes (including partition-scoped),
and format-version 3 deletion vectors, whose Puffin roaring bitmap is decoded in
`columnar_puffin.c` and `columnar_delete_vector.c`. It resolves each requested
column to a schema field id, or to a name mapping for a file with no field ids.
`pgcolumnar.iceberg_scan`, `iceberg_current_snapshot`, and `iceberg_data_files`
are its SQL surface.

### columnar_iceberg_rest.c
The Iceberg REST catalog client. It calls `/v1/config` and `loadTable` over the
object-store transport, resolves a table to its metadata location, and lists
namespaces and tables. It obtains the bearer token from the environment, or from a
foreign server and user mapping, and can mint one by an OAuth2 client-credentials
exchange. It reads vended storage credentials from a `loadTable` reply and hands
all of them to the reader. `PgColumnarObjStoreConfigFor` in `columnar_objstore.c`
then picks the credential for each object just before it is opened.

### columnar_iceberg_fdw.c
The `pgcolumnar_iceberg` foreign-data wrapper. It gives the Iceberg read path the
query predicate, which the bare `iceberg_scan` function does not receive, and
prunes whole data files before they open. Partition pruning covers identity,
`bucket[N]` (a murmur3 hash), `truncate[W]`, and the temporal transforms. It
prunes year, month, day, and hour on a timestamp or timestamptz column, and year,
month, and day on a date column. Metrics pruning reads a data file's stored minimum
and maximum. `EXPLAIN (ANALYZE)` reports `Files Pruned`.

### columnar_visibilitymap.c
Index-only-scan support (gap 28). A columnar visibility-map fork records which
synthetic blocks (chunk groups) are all-visible. Lazy `VACUUM`
(`columnar_relation_vacuum`, ShareUpdateExclusiveLock) sets a block's bit only
when its stripe's inserting xid precedes the oldest removable-xid horizon and the
group has no deletes; every insert/delete/update clears the bit. Both set and
clear are WAL-logged (`log_newpage_buffer`). The core index-only-scan executor
reads these bits through `visibilitymap_get_status`, so an all-visible group is
answered from the index tuple and any other block falls back to the
snapshot-checked fetch. Gated by `pgcolumnar.enable_index_only_scan` (default on).
The fork is bounded by the table's rows (#2313): VACUUM sets no bit at or above
max(1, ceil(64 * (ceil(rows / 291) + 1) / 32672)) VM pages, and truncates a longer
fork with a WAL-logged `XLOG_SMGR_TRUNCATE` (`SMGR_TRUNCATE_VM` only) under a
conditional AccessExclusiveLock, skipped by `VACUUM (TRUNCATE false)`.

### columnar_projection.c
Multiple projections DDL and reader (gap 26). `add_projection` /
`drop_projection` manage the `pgcolumnar.projection` catalog; `add_projection`
back-fills the projection from existing rows under ShareLock. The catalog CRUD
lives in `columnar_metadata.c`; write fan-out and the sorted per-stripe encoder
live in `columnar_write_state.c` (each projection stores the base row number as a
leading column); the planner selection and executor projection scan live in
`columnar_customscan.c` (a covering projection with a restricted sort key is
scanned instead of the base, pruning chunk groups by the projection's min/max,
with deletes/visibility taken from the base). "Restricted" means the query carries a
clause that can prune on the sort key. A clause prunes when it becomes a scan
key. A clause that only names the column does not prune. For example, an `OR` of
a sort-key range with a condition on another column names the sort key and prunes
nothing, so it earns no discount (#1126). `pgcolumnar.vacuum` rebuilds
projections aligned to the compacted base.

### Rollups
Rollups have no C file. `create_rollup`, `refresh_rollup` and `rebase_rollup` are
PL/pgSQL functions in the install script. A rollup is a view over a partials
table, which holds the parts each aggregate combines from, per bucket and group.
The `rollup` catalog records each rollup's definition, and `rollup_group` records
each row group a refresh has folded, keyed by storage id and group number. Over a
partitioned source, `rollup_leaf` records each partition the rollup has tracked,
and whether it left the tree (#2112). A refresh folds the groups that are new, and
recomputes the buckets of groups that were deleted from or rewritten. It does
both in one statement, from one snapshot. `pgcolumnar.expire` records each group
it retires in `retired_group`. The refresh keeps those buckets as history rather
than recomputing them from rows that are gone.

## Data flow summaries

Insert:

1. The executor calls the table-AM insert callback or multi-insert callback.
2. `columnar_unique` takes the per-key advisory lock for each unique index that
   applies (issue #5).
3. `columnar_write_state` puts the row into the per-column buffers. It gives the
   row its reserved row number and its item pointer.
4. When a vector is full, the writer closes it. When a row group is full,
   `columnar_encoding` and `columnar_compression` encode each column,
   `columnar_storage` writes the pages, and `columnar_metadata` records the
   result.
5. The remaining buffers of new rows flush at the end of the statement and before the
   commit.

Scan:

1. The planner installs the custom scan (`columnar_customscan`) with a column
   projection and with scan keys.
2. The reader (`columnar_reader`) goes through the row groups. It uses the zone
   maps in `columnar_metadata` to skip groups and vectors.
3. The reader decodes the projected chunks through `columnar_encoding` and
   `columnar_compression`.
4. The reader applies the delete vector (`columnar_delete_vector`) and returns
   the rows one at a time.
5. The executor applies the full qual again, as a filter.

`columnar_vector` answers an ungrouped aggregate from the zone-map metadata.

Delete or update:

1. The custom scan supplies the item pointer of each row.
2. `columnar_delete_vector` marks the old row.
3. An update also inserts the new row through the writer.
4. The marks flush at the end of the statement. In a transaction block a few of them
   wait for the commit, or for the next statement that is not an `UPDATE` or `DELETE`.
