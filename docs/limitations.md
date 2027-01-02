# Limitations and compatibility

## Release status

pgColumnar is pre-release. The version marker is `1.0-alpha6`, recorded in `VERSION`.
The latest published pre-release is `v1.0-alpha6`.

On PGXN the same release is `1.0.0-alpha.6`. The two differ because PGXN requires a
semantic version. A semantic version has three integer components, and `1.0-alpha3`
has two. The pre-release identifier is dot-separated so that a tenth alpha sorts
after a third. `CREATE EXTENSION` reports the control file's version.

An alpha is still an alpha: treat a columnar table as reloadable and keep the source
the data was loaded from. The extension is appropriate today for evaluation, for analytical
tables that can be rebuilt from an external source, and for development, testing,
and measurement. It is not yet recommended for a production system of record or
for data that cannot be reloaded.

The hardening that was tracked before a first alpha is complete. The
Parquet and Arrow parsers, which this project wrote, are fuzzed, both by byte mutation and by structural
mutation of the container format
([issue #214](https://github.com/commandprompt/pgcolumnar/issues/214)). The boundary for
untrusted input files is stated and tested
([issue #216](https://github.com/commandprompt/pgcolumnar/issues/216)). The blast radius
of a single backend crash is asserted and documented
([issue #217](https://github.com/commandprompt/pgcolumnar/issues/217)). The build checks the on-disk format version
on read. It does not only stamp the version on write
([issue #240](https://github.com/commandprompt/pgcolumnar/issues/240)). A gate covers
cross-major `pg_upgrade`. Before, only a suite that nobody ran covered it
([issue #257](https://github.com/commandprompt/pgcolumnar/issues/257)).

What that testing does not cover is worth stating alongside it. The suites run
and pass on aarch64. An independent validation on 2026-08-05 ran the full gate on
a Graviton3 host. Every suite passed, and the per-suite result was the same as the
x86_64 run. The suites have still not been run on a big-endian platform
([issue #242](https://github.com/commandprompt/pgcolumnar/issues/242)).

Unaligned reads are one class that a reader could expect to differ by
architecture. The tests cover that class on each architecture. The sanitizer gate
builds with the clang address checks and undefined-behaviour checks. These report
a misaligned load on any host. That gate exists because the project found and
fixed such a read one time.

What stays hard to cover is what a sanitizer on x86_64 cannot see. Memory
ordering is the main item. x86_64 puts stores in a more strict order than aarch64.
Thus a missing barrier in concurrent code can be invisible on one architecture and
a defect on the other. The aarch64 gate runs the concurrency and isolation suites
on real hardware. That is evidence. It is not a proof.

PostgreSQL 19 coverage is against 19.0. The nightly runs every suite on it. A pull
request compiles against it and runs no suite on it.

The sections below are the standing functional limitations, separate from that
work.

## On-disk format stability

The on-disk format is versioned. Each columnar relation records two versions. The first is a native data format
version, which is 2 from 1.0-alpha6. The second is a physical metapage
version. The build checks both on read.

The metapage version guards the physical block layout. The native format version
guards the data encoding. Thus the build also catches a future version that
changes the encoding but keeps the metapage layout.

The native format version is 2 from 1.0-alpha6. Version 2 does not store a
validity bitmap for a column chunk that holds no null
([issue #1130](https://github.com/commandprompt/pgcolumnar/issues/1130)). A build
reads every version from 1 to the version that it writes. So 1.0-alpha6 reads the
tables that 1.0-alpha4 wrote. When 1.0-alpha6 first writes to such a table, it
raises the table's version to 2. The table then holds chunks that an older build
cannot read
([issue #1137](https://github.com/commandprompt/pgcolumnar/issues/1137)). A query
that only reads the table does not change its version.

Do not go back to an older build after a newer build has written to a table. The
older build refuses the table, and it reports an error rather than a wrong answer.
1.0-alpha4 refuses any version except 1. Before this change, 1.0-alpha4 could
return NULL for a row that holds a value when it read a table that 1.0-alpha6 had
written.

The build refuses a version that it does not know. It reports `unsupported
columnar format version` for the metapage, or `unsupported columnar native format
version` for the data format. The read then fails. It does not read bytes that a
different layout wrote. The check runs on each decode path. These paths include
the sequential scan, the vectorized aggregate, and the index-scan fetch. Thus the
build refuses a version that it cannot read, whichever path the query uses.

**A third version is not covered by either guard.** Each column chunk carries an
encoding descriptor with its own version. The two stamps above do not move when
it does. A build reads descriptor versions 2 and 3. It refuses a higher one with
`unrecognized native encoding descriptor`.

That refusal is late rather than early. It fires when a chunk is decoded, not
when the relation is opened. The index-scan fetch path consults a chunk for
null-ness before it decodes it. A future descriptor version could therefore
produce a NULL where a value exists, unless the native format version also
changes with it.

**Do not downgrade the extension below the version that wrote a table.** After
1.0-alpha6 writes to a table, 1.0-alpha4 refuses that table on every path. A
write includes a `DELETE` alone (#2184): a delete raises the stamp too. It
reports an error rather than a wrong answer. Upgrading is safe and needs no
conversion. A newer build reads every descriptor version it has ever written.
Both guards are pinned by `test/native_format.sh`.

A projection stores its own copy of the data and carries its own format version.
The build checks it against the storage of the projection and not against the
storage of the base table. Each stored object therefore describes itself. A build
that writes a new version stamps each object that it writes. This includes the
base table and the projections together.

In one version, the format keeps the data exactly. Data that one build writes and
reads back is identical byte for byte. `test/native_format.sh` proves this on
each supported PostgreSQL major. `test/pg_upgrade.sh` asserts the same property
across a PostgreSQL major upgrade. It runs as an opt-in gate
(`PGC_RUN_UPGRADE=1 test/run_all_versions.sh`). It covers each adjacent pair of
majors, in the copy transfer mode and in the link transfer mode.

There is no in-place upgrade across an incompatible format version. The format has
changed once during the pre-release, to version 2 in 1.0-alpha6. That change is
compatible in one direction. A newer build reads the older tables, so no
migration has been needed. The project has not
committed to an upgrade path or to a compatibility guarantee. Until it does, a
change to an incompatible version needs a reload. This is the same position as
the release-status note above. Keep the source that you loaded a columnar table
from. You can then build the table again if a future version changes the layout.
A physical copy keeps the exact bytes, and a build of the same version can read
it. `pg_basebackup`, a file-system snapshot and replication all make such a copy.
A physical copy does not replace the source across a version change.

The same posture covers the extension's own catalog, not only the on-disk data
format. The install script of a build defines the `pgcolumnar` catalog tables for a fresh
`CREATE EXTENSION`. An `ALTER EXTENSION UPDATE` script ships when a build needs one.
One `ALTER EXTENSION pgcolumnar UPDATE` reaches `1.0-alpha6` from every
previously shipped version: `1.0-dev`, `1.0-alpha`, `1.0-alpha2`, `1.0-alpha3`
and `1.0-alpha4`. PostgreSQL applies the shipped scripts in sequence.

**Replacing the shared library is not sufficient on its own.** After installing a new
build, run `ALTER EXTENSION pgcolumnar UPDATE;` in every database that has the extension.
The library and the catalog have to agree, and only that command updates the catalog.

Skipping it can leave the catalog describing the previous build. Each installed function
records the name of a C symbol. 1.0-alpha moved those names, so an un-updated catalog
names symbols the new library does not export. Reading an existing columnar table then
fails with `could not find function "columnar_handler"`. The data is untouched, and the
command above fixes it. See [Upgrade](installation.md#upgrade).

A catalog can also lack a column that a newer build needs, where no upgrade script covers
the gap. For example, `sort_by` was added to `pgcolumnar.options`. A function that
uses that column fails against an `options` table that an older build created.

Across an incompatible build, meaning one where no upgrade script covers the change,
recreate the extension with `DROP EXTENSION` and `CREATE EXTENSION`, and load the data
again. This is not the remedy for the un-updated catalog described above, where
`ALTER EXTENSION pgcolumnar UPDATE` is enough. `DROP EXTENSION` removes your columnar
tables with it. Do not replace the files in place. A
dump that exists still restores into a newer build. `pg_dump` writes an explicit
column list for the configuration tables of the extension, and a new column takes
its default of NULL.

## Row-level security

The functions that read or write a table's storage directly refuse a relation
whose row-level security policies apply to the caller. They raise
`row-level security is in force on "<table>"`.

These functions do not run a query against the table. They open its storage and
read or write it, and row-level security is applied by the query rewriter, so no
policy would be consulted. Returning rows in that state would hand a restricted
caller every row, so the call is refused instead.

The functions affected are `read_projection`, `reconstruct_via_projection`,
`export_arrow`, `export_parquet`, `parallel_export_parquet`, `import_arrow`,
`import_parquet`, `parallel_copy` and `column_extent`. `column_extent` reports a
column's stored smallest and largest value over every row. Under a policy, that
would show values from rows the caller cannot see.

A superuser, a role with `BYPASSRLS`, and a table's owner without `FORCE ROW
LEVEL SECURITY` are not refused. Each already reads every row by other means.
Under `FORCE ROW LEVEL SECURITY` the owner is refused as well.

Use ordinary SQL against the table when policies must apply.

## PostgreSQL versions

pgColumnar builds from one source tree on PostgreSQL 15, 16, 17, 18, and
19. Every test suite runs on all five majors. The project validates each one
against a released version, and 19 against 19.0. PostgreSQL 14 and earlier are not supported, and the extension does not build there.

These behaviors depend on the major:

- The read stream prefetch path (`pgcolumnar.enable_read_stream`) is effective on
  PostgreSQL 17 and later. On earlier majors the setting has no effect.
- To set the access method of a *partitioned* table, you need PostgreSQL 17. On
  15 and 16, core refuses `ALTER TABLE ... SET ACCESS METHOD` on each partitioned
  table. It gives the message `cannot change access method of a partitioned
  table`. You therefore cannot make a partitioned parent columnar on those two
  majors, and its later partitions cannot take the choice from it. Set the access
  method of each partition one at a time instead. This is a restriction of core
  PostgreSQL and not of this extension. It applies with a foreign key and without
  one.

## Host architecture

The suites run and pass on x86_64 and on aarch64. The Arrow and Parquet import
and export functions run on little-endian hosts only.

The code runs on any architecture PostgreSQL supports. A data directory does not
move between architectures of different byte order. The native format stores each
multi-byte value in host byte order. The format specification states this. PostgreSQL's own heap format follows the same rule, so a columnar table
is no more restricted than the rest of the cluster.

A move to a big-endian host is not supported and is not tested. The format does
not record the byte order of the host that wrote it. A read therefore has no
check that could refuse such a move. See
[Backup and restore](administration.md#backup-and-restore).

## Workload and access patterns

- Columnar storage is for data that you mostly append. Updates and deletes
  operate, but they mark the rows and do not rewrite the data. `VACUUM` frees a
  row group once every row in it is deleted. A later online rewrite can use that space,
  but an `INSERT` always appends. `pgcolumnar.vacuum`, `VACUUM FULL` and `CLUSTER` also reclaim the
  space in partly deleted groups and make the file smaller.
- Point lookups are slower than heap, but much less slow than before. A fetch by
  item pointer finds the group of the row, and it keeps the decoded group for the
  rest of the statement. The cost no longer increases with the position of the row
  in its group. Heap is still faster for a single-row fetch. Bloom filters make an
  equality scan faster, because they skip row groups. They do not help a fetch by
  item pointer.
- **The cost of a fetch can still grow with the width of the table.** A fetch
  decodes only the columns its scan reads (#2057). These are
  the output columns, the filter columns, and the columns of the index
  condition, which a lossy index checks again. Before #2057, a fetch decoded
  every column from the first one up to the last one that the query read. One
  test used a table of an int key and 40 text columns. There, 300 fetches of
  the last column took about 3 s. They now take about 4 ms. Two cases still
  decode every column up to the last one read. The first is a whole-row
  reference, such as `SELECT t FROM t` or `row_to_json(t)`. The second is
  `pgcolumnar.enable_column_projection = off`.

  A second cause remains. The statement keeps decoded columns only up to a size
  limit. The columns that do not fit are kept only while fetches stay in one
  row group (#2179). A fetch that comes back to their row group from another
  one decodes them again. So an index scan whose rows alternate between row
  groups still slows down as the columns get wider.

  The planner charges the decode by the width of the columns, not by their
  number. But it still charges for every column up to the last one read, as
  before #2057. So it overprices an index fetch of a late column. A wide table
  can then move to a full scan sooner than it needs to.
- A bulk `UPDATE` or `DELETE` through an index no longer costs the number of rows
  multiplied by the row group size. It still costs several times more than heap.
  The reason is that each changed row is marked and written again, and not
  changed in place.
- An `UPDATE` of every row of a table with wide rows no longer costs the number of
  rows multiplied by the row group size (#2179). An `UPDATE` fetches each old row
  by its row number. A column can decode to more than 32 MB in one row group.
  Such a column was decoded again for every row, so 40,000 rows of 8 KB did not
  finish in ten minutes. It is now decoded once per row group, and the same `UPDATE` takes
  about 2 seconds on PostgreSQL 18. Heap takes under 0.1 seconds for it.

## Bulk load and import throughput

For most data shapes, a load into a columnar table is slower than a load into a
heap. The factor depends on the data. There is no single number. The measurement
used 6,000,000 rows on PostgreSQL 17.10, non-assert, against a heap insert of the
same rows:

| shape | `encode_effort = full` | `encode_effort = fast` |
| --- | --- | --- |
| one `bigint` column | 0.67x | |
| one low-cardinality text column | 3.83x | 3.01x |
| one high-entropy text column | 6.48x | 1.94x |
| five columns, low-cardinality text | 5.59x | 5.55x |
| five columns, high-entropy text | 8.83x | 4.13x |

A single narrow column can be faster than heap; five columns of long high-entropy
text at full effort are several times slower. A single multiplier would be wrong
in one direction or the other depending on the schema.

`encode_effort` is the control. The default is `full`. It spends the most on the
encoding and gives the best storage ratio. `fast` accepts a lower ratio and gives
a higher load speed. On high-entropy text it recovers most of the cost, because
the encoding search is the work that it omits. Set it for one table with
`pgcolumnar.set_options(rel, encode_effort => 'fast')`. For low-cardinality text,
dictionary encoding is the largest cost and not that search. `fast` therefore
helps less.

`import_arrow` and `import_parquet` are not slower than an ordinary `INSERT` of
the same rows. There is no import-specific overhead; the cost is the columnar
write path either way.

Work on load throughput is tracked in
[issue #155](https://github.com/commandprompt/pgcolumnar/issues/155). One realized lever
is [`pgcolumnar.parallel_copy`](#parallel-bulk-ingest). It loads a text or CSV
file across several cores at once.

## Parallel bulk ingest

`pgcolumnar.parallel_copy` loads a text or CSV file with several workers at once.
It has these constraints.

- The file must use COPY text or CSV format. The function refuses binary format,
  which has no line boundaries to split at. It takes `COPY`'s HEADER, DELIMITER,
  QUOTE, ESCAPE, NULL, FORCE_NOT_NULL, FORCE_NULL and ENCODING options (#2110),
  and not FREEZE, DEFAULT, ON_ERROR, LOG_VERBOSITY or a column list.
- A RANGE-partitioned target takes only text format with the default delimiter
  and NULL string and no header line. Other options are refused with `0A000`.
- The target is a single columnar table or a RANGE-partitioned table with
  columnar partitions. The function rejects any other target, such as a heap
  table.
- A single columnar table with a unique or exclusion index, including a primary
  key, loads with one worker only. The function refuses more workers with
  `0A000`. The workers would wait on each other's prepared transactions, so the
  load would hang or fail with a deadlock error. Every kind of unique index
  counts, even a partial index that no loaded row matches. That includes
  deferrable indexes, indexes on expressions or on more than one column, and
  indexes with INCLUDE columns or NULLS NOT DISTINCT. So does an exclusion
  constraint of any index type, such as gist. So does an invalid unique index, such
  as the one a failed `CREATE UNIQUE INDEX CONCURRENTLY` leaves behind. Drop it first. A caller without INSERT on the table gets
  `42501` first, and a URL gets the refusal for remote files first. A heap
  table with a primary key gets `42809` first, because the function loads no
  heap table with any worker count (#2209). The refusal comes before the
  function opens the file, so a missing file gets `0A000`, not `58P01`. A
  partitioned target with such an index is not limited: each worker loads its
  own partitions.
- A single columnar table with a trigger on INSERT loads with one worker only.
  The function refuses more workers with `0A000`. This covers BEFORE and AFTER
  triggers, and row and statement triggers. Each worker runs the trigger in its
  own prepared transaction. When the trigger writes to another table, the
  workers can wait on each other until the load is cancelled, or fail with a
  deadlock error. A disabled trigger does not count, and neither do the internal
  triggers of a foreign key. A trigger on UPDATE or DELETE only does not count
  either, nor does an `ENABLE REPLICA` trigger, which does not fire under the
  default `session_replication_role`. One worker still runs the trigger for every
  row. Like the unique-index refusal, this one comes before the function opens
  the file, so a missing file gets `0A000`, not `58P01` (#2252).
- The function does not look inside CHECK constraints or column defaults. Some
  of them call a VOLATILE function that writes to another table. Then the workers
  can wait on each other the same way, until `statement_timeout` or a deadlock
  error. Load such a table with `workers => 1`.
- A `CREATE INDEX` that starts while the workers open the table waits until the
  load ends. It used to be able to hang the load.
- For a partitioned target, the rows of each partition must stand together in the file,
  with the partitions in ascending order. A file sorted by the partition key always meets
  this. The key type must be numeric or a date/time type. The function reports an
  error for a text key, and for a file that goes back to an earlier partition.
- Into a partitioned target, a row that `COPY` refuses before it reads a value
  gets `COPY`'s SQLSTATE and message, behind `pgcolumnar.parallel_copy worker N
  failed:` (#2222). Such a row has bytes that are not valid in the caller's
  `client_encoding`, or a raw NUL. Or it has a `\.` that `COPY` refuses, or the
  wrong number of fields. Two kinds still get the error of reading the key,
  when the key is not valid. On PostgreSQL 15 to 17, one is a `\.` followed by
  the line end the rest of the file does not use. The other is a character
  with no equivalent in the database encoding (`22P05` from `COPY`).
  On PostgreSQL 15 to 17, a key followed by `\.` and a line end is read as
  `COPY` reads it. The `\.` ends the line, so `1200\.` is the key 1200 (#2260).
  With the line end the rest of the file does not use, such a row gets `COPY`'s
  `22P04`.
  A file that also goes back to an earlier partition is refused for its order
  (`22000`).
  The order is checked before any worker starts.
- The caller needs membership in the `pg_read_server_files` role and INSERT on
  the target. The file is read on the server host.
- Set `max_prepared_transactions` to at least the worker count. The load
  prepares one transaction per worker, and the function errors up front when
  the setting is too low.
- Set `max_worker_processes` to at least the worker count plus one, plus the
  slots the server's own background workers hold. The load takes one
  background worker slot per worker and one for its coordinator. On
  PostgreSQL 15 to 19 with pgcolumnar preloaded, the server's own workers hold two
  slots, so four workers need 7. Any parallel query holds slots too. At the
  default of 8, four workers fit while no parallel query runs. A load that
  cannot get a slot fails with SQLSTATE 53000. With no slot free for the
  coordinator, the message is "could not register pgcolumnar parallel_copy
  coordinator". When a loader finds no slot, it is "could not register
  pgcolumnar parallel_copy loader".
- The speedup is bounded by the physical core count. The columnar encode step is
  CPU bound, so workers past the physical cores add little.
- The load commits on its own. It runs in background workers, so it is not part
  of the calling transaction. A `ROLLBACK` in the caller does not undo the loaded
  rows. The atomicity is across the workers, not with the caller.
- The load is atomic through two-phase commit. A coordinator crash during the
  final commit step can leave some ranges committed and some prepared. This is
  the ordinary two-phase-commit in-doubt case. A DBA resolves it from
  `pg_prepared_xacts`.
- The calling transaction must not hold SHARE, SHARE ROW EXCLUSIVE, EXCLUSIVE
  or ACCESS EXCLUSIVE on the target or on one of its partitions. The function
  refuses such a call with `55000` (#2183). `LOCK TABLE` and `TRUNCATE` take such
  locks. So do `pgcolumnar.add_projection` and `pgcolumnar.drop_projection`, and
  `pgcolumnar.rebuild_projections` when it materializes a projection (#2215). The
  workers take ROW EXCLUSIVE in their own transactions, so they would wait for
  the caller until the statement timed out. They also could not see a projection
  the caller added or dropped.
  `parallel_export_parquet` has the same rule for ACCESS EXCLUSIVE on the table
  or on one of its leaf partitions.
- The check covers the target, its partitions, and its inheritance children. A
  lock on an inheritance child that is not a partition is refused too, although
  the workers never lock that child.
- The check covers no other table. When the calling
  transaction locks another table the loaders need, the load fails with
  `deadlock_detected` (40P01) after `deadlock_timeout` (#2216). One example is a
  table the target references through a foreign key, or a referenced row the
  caller holds `FOR UPDATE`. Others are a table a trigger on the target writes
  to, and a sequence a trigger calls `nextval` on after `ALTER SEQUENCE ...
  RESTART`. With 2 or more workers, a table with an INSERT trigger is refused
  first (#2187). So the trigger cases reach this only with 1 worker.
  The error's DETAIL is PostgreSQL's deadlock report. It names the lock the
  loader waits for and the relation it is on, for example
  `waits for RowShareLock on relation 16661`, whichever side the deadlock
  detector picked. For a columnar table a trigger writes, the lock is the
  table's storage-row lock (`advisory lock [db,hi,lo,102]`).
  The caller keeps its lock until its transaction ends, so a retry after
  `ROLLBACK TO SAVEPOINT` fails the same way. Run `parallel_copy` before taking
  such locks, or after `COMMIT` or `ROLLBACK`.
  This error is the intended answer, not a refusal up front. The relations a
  trigger touches, the sequences it calls and the rows a foreign key check
  locks are not known before the load. PostgreSQL treats an `INSERT` the same
  way when its foreign key check or trigger needs another transaction's lock.
  It waits, and the deadlock detector ends a cycle with 40P01. Core refuses up
  front only for the statement's own table (`55006`, "is being used by active
  queries in this session"). The `55000` refusals above do the same for the
  target.
- The caller takes ROW EXCLUSIVE on the target and on each of its partitions
  before any worker starts (#2229). It holds that lock to the end of its
  transaction, as an `INSERT` would. It waits there for another session's conflicting
  lock, such as one `CREATE INDEX` or `LOCK TABLE ... IN SHARE MODE` holds, and
  `lock_timeout` applies to that wait. If that session then waits for a lock the
  caller holds, one of the two gets `deadlock_detected` (40P01). The caller
  waits for its workers in the lock manager too, on advisory locks of class 107
  that show in `pg_locks`. Those waits are not limited by `lock_timeout` and
  `log_lock_waits` does not report them.
- The caller keeps one lock per partition until its transaction ends. A target
  with very many partitions can need a higher `max_locks_per_transaction`
  (#2229).
- One wait is still outside the lock manager. After the last loader exits, the
  caller waits for the coordinator's commit step on a latch. A lock the caller
  holds that the commit step needs is not reported as a deadlock. One example
  is a lock on `pgcolumnar.load_fingerprint` with `dedup => true`. The call then
  ends at `statement_timeout`.
- The calling transaction must not have written to the target or to one of its
  partitions, for example with an earlier `INSERT`. The function refuses such a
  call with `55000` (#2211). The write holds a lock on the table's storage until
  the transaction ends. The workers take that lock in their own transactions,
  so they would wait for the caller until the statement timed out. Commit the
  write first, or load the file with `COPY`.
  The check does not see a write to a columnar table that a trigger on the
  target writes. If no row was ever committed to that table, the load fails with
  40P01 after `deadlock_timeout` (#2216).

See the [SQL reference](sql-reference.md#pgcolumnarparallel_copytarget-regclass-filename-text-workers-int-default-null-dedup-boolean-default-false-format-text-default-null-header-any-default-null-delimiter-text-default-null-quote-text-default-null-escape-text-default-null-null_string-text-default-null-force_not_null-text-default-null-force_null-text-default-null-encoding-text-default-null-returns-bigint)
and [Benchmarks](benchmarks.md#parallel-bulk-ingest).

## Planner statistics

`ANALYZE` collects column statistics for a columnar table. These are the null
fraction, the distinct counts, the most-common values, the histograms and the
correlation. This is the same set that it collects for a heap table. The planner
then estimates the predicates from the data.

Correlation has a special importance. It is the statistic that shows
`pgcolumnar.vacuum_sorted` and Z-order clustering to the planner. A table that is
stored in sorted order on a key reports a correlation near 1 for that column. The
planner can then give a correct cost to a range scan on it.

The row count the planner uses does not come from `ANALYZE` at all. It comes from the row-group
metadata. It is therefore correct whether or not `ANALYZE` has run.
`pg_class.reltuples` is a few percent low after `ANALYZE`. Some blocks hold no
row-group data, such as the metapage and the space that is reserved but not
written. These blocks count as visited, but they give no rows. The planner does
not use that figure for columnar tables.

`ANALYZE` costs more on a columnar table than on a heap of the same size. The
sampler offers every row of every block that it visits, so the cost follows the
rows offered and not the rows kept. It reads those rows with a reader that is
restricted to one row group, and not through the fetch-by-row-number path.

`TABLESAMPLE` works on a columnar table: `SYSTEM`, `BERNOULLI`, `REPEATABLE`,
and the `tsm_system_rows` and `tsm_system_time` extensions (#2104). Before, it
raised `0A000`. A columnar block holds encoded column bytes, not rows. So a
block's rows are defined by their item pointers: block B holds the rows whose
`ctid` is `(B, n)`, 291 of them at most. `SYSTEM` therefore picks 291-row slices
of the row groups, and a sampled row has the `ctid` a sequential scan gives it.
The rows are read through the sequential reader under the scan's snapshot, so a
sample sees exactly the rows a sequential scan sees.

- The sampler offers only the blocks that hold row numbers in use. A gap in the
  row numbers costs nothing, and `SYSTEM (p)` returns about p% of the rows
  whatever the gaps.
- `SYSTEM` reads only the row groups its blocks fall in, but all of each such
  group. A table in few large row groups therefore saves less than heap does at a
  low percentage. On 100 row groups of 1000 rows, `SYSTEM (1)` read 90 buffers
  against 771 for `SYSTEM (100)`.
- `tsm_system_rows` and `tsm_system_time` visit blocks out of order. Each time
  the next block is in another row group, that group is read and decoded again.
  On 200,000 rows in two row groups, `SYSTEM_ROWS (100)` took about 20 ms against
  1 ms on heap. `SYSTEM_ROWS (100000)` took 0.3 to 2.4 s against 9 ms. Within
  one row group a step back is cheap: the reader rewinds the group it holds.
- The custom scan and the vectorized aggregates still step aside for a sampled
  scan (#866), so its plan is a plain `Sample Scan`.

## Vacuum and compaction

- `autovacuum_parallel_workers`, the per-table storage parameter PostgreSQL 19 adds
  for parallel autovacuum, is accepted on a columnar table and has no effect.
  pgColumnar implements its own vacuum, which marks the visibility map and retires
  fully-deleted row groups, and does no parallel work. The parameter cannot be
  refused: storage-parameter validation belongs to PostgreSQL and is driven by the
  relation kind rather than by the access method. Setting it is harmless and
  pointless.
- A lazy `VACUUM` stops hiding its transaction from other sessions' snapshots
  (PostgreSQL's PROC_IN_VACUUM) before it retires row groups, because the
  retirement deletes catalog rows (#2263). From then until it commits, it holds
  back the horizon of other VACUUMs like any short transaction. It keeps the
  flag while it sets the visibility map.
- Before #2263 was fixed, a reader could keep a retired group's `row_group`
  row while its other catalog rows were deleted. Reading such a table now fails
  with SQLSTATE XX001, `columnar row group N of relation "t" has no column
  chunks`, rather than returning the group's rows with every column NULL. Every
  row of a retired group had been deleted. A superuser can remove the leftover
  by hand: `DELETE FROM pgcolumnar.<catalog> WHERE storage_id =
  pgcolumnar.get_storage_id('t') AND group_number = N` for `zone_map`, `bloom`,
  `delete_vector` and then `row_group`.
- `VACUUM FULL`, `CLUSTER` and, on PostgreSQL 19, `REPACK` rewrite a columnar
  table as `pgcolumnar.vacuum` does (#2103). The live rows go into new storage,
  in the index's order for `CLUSTER` and `REPACK ... USING INDEX`. The deleted
  rows are dropped, and the indexes and projections are rebuilt. Until #2103
  they raised an error, so `vacuumdb --full` and `clusterdb` stopped at the first
  columnar table. Four differences from heap remain:
  - A snapshot older than the rewrite cannot read the table afterwards. It
    fails with SQLSTATE 40001, as after `pgcolumnar.vacuum` (see below). Heap
    keeps every row version such a snapshot may still see. So `VACUUM FULL
    VERBOSE` never reports dead row versions that "cannot be removed yet" on a
    columnar table.
  - A `CLUSTER` run inside a `REPEATABLE READ` or `SERIALIZABLE` transaction
    fails with 40001 when another session changed the table after the
    transaction's snapshot (#2167). Heap's `CLUSTER` keeps each row's xmin and
    xmax instead.
  - The order a `CLUSTER` leaves is not recorded as the table's sort order,
    as `pgcolumnar.vacuum_sorted` records it. The zone maps still prune by it.
  - `REPACK (CONCURRENTLY)` is refused by PostgreSQL itself on every access
    method but heap.
- `pgcolumnar.vacuum` always rewrites the whole relation into full row groups. It
  accepts a `stripe_count` argument for compatibility with the interface, but it
  does the full rewrite. It gives the rows new numbers, so it also builds the
  indexes of the table again.
- `pgcolumnar.vacuum`, `vacuum_sorted`, `cluster`, `cluster_hilbert`,
  `compact_rewrite`, `recluster` and `recluster_hilbert` refuse a table that
  has deferred trigger events waiting in the same transaction, with SQLSTATE
  55006 (#2288). A deferred constraint trigger or a deferred
  foreign key queues such events. Run `SET CONSTRAINTS ALL IMMEDIATE` first,
  or run the rewrite in a transaction of its own. PostgreSQL's `CLUSTER` and
  `VACUUM FULL` refuse the same case.
- The same verbs, and `merge_small_groups` and `expire`, refuse a table that
  an open cursor of the same session still reads, with SQLSTATE 55006
  (#2319). Each one retires row groups, and a cursor opened earlier in the
  transaction could not read past that correctly. Close the cursor first.
  PostgreSQL's `CLUSTER`, `VACUUM FULL` and `TRUNCATE` refuse an open cursor
  the same way. A scan of the table in the same statement is refused too,
  even one that has finished, as core's `TRUNCATE` refuses it. Call the verb
  in a statement of its own.
- The writer reserves row numbers one whole row group at a time. A row group
  may hold fewer than `stripe_row_limit` rows. Its flush then gives back the
  unused row numbers from the next block on, unless another writer has
  reserved since (#2180). A statement that fails after it reserved, or a
  savepoint rolled back over it, gives back nothing, and leaves a gap of a whole
  `stripe_row_limit`. A block holds 291 row numbers at the default 8 kB block
  size. The space is finite. A row number maps to an item pointer, so
  about 1.25 trillion row numbers exist at the default block size. A
  transaction that writes alone uses up at least one block, however few rows it
  writes: room for about 4.3 billion single-row transactions. Writers whose
  row groups overlap in time can each leave a gap of up to `stripe_row_limit`
  row numbers. When the next reservation would
  pass the end, the write fails with SQLSTATE 54000 ("has run out of row
  numbers"). Run `pgcolumnar.vacuum` on the table to renumber its rows and free
  the space again (#2073). A table written by an older version may already hold
  rows past the end. A sequential scan still reads them, but index scans may
  miss them. Writes to such a table fail with 54000 too. Run
  `pgcolumnar.vacuum` on it. Such a table may also hold duplicate values of a
  primary key or another unique index, because its index scans missed rows.
  `pgcolumnar.vacuum` then refuses with SQLSTATE 23505 and names one
  duplicated key (#2181). To find every duplicate first, run
  `SELECT id, count(*) FROM t GROUP BY id HAVING count(*) > 1`. Replace
  `id` with your key columns. Writes to the table fail until it is
  vacuumed, so drop the unique index or constraint first. Then run
  `pgcolumnar.vacuum`, delete the extra rows, and create the index again.
- A declared `sort_by` key (#288) and `pgcolumnar.vacuum_sorted` are **one-shot**.
  Rows that an insert adds after a sort go in at the end, in insertion order. No
  operation sorts them again. Skip quality therefore decreases until the next
  `vacuum_sorted`. `pgcolumnar.sort_status` reports how far that has gone, so the
  decision to re-sort rests on a measurement. The online `pgcolumnar.recluster`
  records only the part of its output it can prove is one contiguous ordered
  run. A table reclustered while another session was inserting therefore reports
  more decay than it has. PostgreSQL `CLUSTER` behaves the same way and is also not
  maintained on insert. `pgcolumnar.recluster` sorts again
  online, text keys included, and the maintenance daemon can run it. A sort key is also a trade. It
  puts the values of one dimension together, and it spreads the other dimensions
  across each chunk group. A query that filters a *different* dimension can
  therefore skip fewer groups than the natural insertion order permits. Sort by
  the key that your selective queries filter on.

## Distinct-count sketches

- `pgcolumnar.approx_count_distinct` has a standard error of about 2.3%, from
  2,048 registers. Between about 5,000 and 10,000 distinct values the raw
  estimator is biased upward, which HyperLogLog++ corrects and pgColumnar does
  not. Answers there can sit a few percent above the true count.
- A sketch costs about 2 KB per row group for each column named in
  `sketch_columns`. Only the base storage gets sketches. A projection's storage
  gets none.
- A row group written before a column was named in `sketch_columns` has no
  sketch for it. A rewrite fills that gap, because every rewrite writes a
  sketch for each row group it writes. The rewrites are `pgcolumnar.vacuum`,
  `compact_rewrite`, `recluster`, `vacuum_sorted`, a rewriting `ALTER TABLE`,
  `REFRESH MATERIALIZED VIEW` and `TRUNCATE`.
- On a materialized view the sketches are written but not read. A query on a
  materialized view takes no vectorized aggregate path, so
  `approx_count_distinct` reads its rows there. The answer is the same.

## Parallel scans

A columnar scan can run in parallel, and the planner builds a parallel path for
it. On a wide projection it can choose that path when
`max_parallel_workers_per_gather` is raised, for example to 4. The decode cost is priced by column
width, and a parallel plan divides it across workers. At the default of 2 the
planner still chooses the serial plan for the wide query below.

A scan of a covering projection can also run in parallel. `EXPLAIN` then shows
a `Gather` over a `Custom Scan (PgColumnarScan)` that reports `Columnar
Projection: <name>`. The workers share the decode work of the projection.

The wide query was measured on one machine, on a build without assertions. The
parallel plan runs in about 275 ms and the serial plan in about 639 ms. Both are
the fastest of 7 interleaved readings at 4 workers. Two earlier readings of the
same query gave 306 and 604, then 300 and 610.

The fastest reading is quoted rather than the middle one. This machine is shared,
so scheduling noise only ever adds time, and the fastest reading is the one least
polluted by it. The middle reading moved 31% between runs where the fastest moved
2.5%.

On a narrow projection the planner still prefers the serial plan where the
parallel one is faster.

This was measured on 4,000,000 rows in a table of 14 columns. Eleven query shapes
were tested, all of them shapes where the planner chose the serial scan. The
parallel plan ran 1.8 to 2.5 times faster on the median. In every shape the
slowest parallel run was still faster than the fastest serial run, by 1.45 times
at the narrowest margin.

Those readings were taken on a build with assertions enabled. The narrow query
below was re-measured on a build without them. Taking the fastest reading of each
arm at 4 workers, it ran 2.5 to 2.7 times faster. On the middle reading it ran
2.4 to 2.5 times faster. The slowest parallel run beat the fastest serial run by 1.60
times. Both arm orders were run and both agree.

Which column the narrow query filters on decides all of this. The section below
on the predicate column gives the measurements and says why.

"Narrow" here means few columns, not few rows. A scan that reads three columns of
fourteen decodes little. The serial plan is therefore cheap, and a fixed per row
charge above it then decides the comparison.

Two things produce this and both apply.

First, the planner charges each row passed from a worker to the leader at
`parallel_tuple_cost`. That is a fixed amount per row. It does not depend on how
wide the row is.

This was measured at a constant volume of data shipped. Tripling the row count
and thirding the width raised the real cost of the transfer by 1.56 times. The
charge rose by 3 times. The charge therefore overstates a narrow row by about 1.9
times. This applies to any narrow projection, on a heap table as much as a
columnar one.

Second, the columnar scan cost is low against the time it takes. The same query
was measured on a heap table holding the same rows, over a ladder of one to eight
integer columns. The columnar scan is priced at two fifths to seven tenths of what
its real time implies. The error is largest on the narrowest projection, which is
where this problem lives. That is recorded separately, because it affects every
plan comparison and not only this one.

`parallel_tuple_cost` is a global setting applied through the core Gather cost.
An access method cannot set its own value without a core change. Lowering the
global setting is not a general fix, because it changes the rate for every table
on the system.

The workaround is to force the parallel plan when it helps, with `SET
max_parallel_workers_per_gather` and a lower `SET parallel_tuple_cost` for the
session.

The value at which a plan turns parallel depends on the table and on the worker
count. Measure it on your own table rather than copying a number. One measured example follows. It is given as
the SQL that builds it. A prose description does not pin a columnar table's
size, and the size is what sets the threshold.

```sql
CREATE TABLE c753 (sel int4, a int4, b int4, c int4, d int4, e int4, f int4,
    g int4, t1 text, t2 text, t3 text, t4 text, n1 numeric, n2 float8)
    USING pgcolumnar;

INSERT INTO c753 SELECT i,
    hashint4(i), hashint4(i+1), hashint4(i+2), hashint4(i+3),
    hashint4(i)%1000, hashint4(i)%100, hashint4(i)%10,
    md5(hashint4(i)::text), md5(hashint4(i+1)::text),
    md5(hashint4(i+2)::text), md5(hashint4(i+3)::text),
    (hashint4(i)%100000)::numeric, (hashint4(i)%100000)::float8
    FROM generate_series(1,4000000) i;

CREATE TABLE h753 (LIKE c753);
INSERT INTO h753 SELECT * FROM c753;
ANALYZE c753;
ANALYZE h753;
```

That gives 383 MB for `c753` against 823 MB for `h753`. Three of the `int4`
columns hold values in a small range, and they compress well. Change them and
the columnar size changes, and so does every number below.

The narrow query is `SELECT sel, a, b FROM c753 WHERE a <= -1073741824`, which
returns 1,000,158 rows. The wide query is
`SELECT * FROM c753 WHERE sel <= 2000000`, which returns 2,000,000 rows.

### The predicate column must be unordered, or the zone map answers first

The column a narrow query filters on decides how much work the serial plan does.
`sel` is the `generate_series` counter, so it is stored in order. The zone
map then excludes 20 of the table's 27 chunk groups before any row is read.

Filtering instead on `a`, which is `hashint4` derived and unordered, reads all 27
groups for the same number of rows returned. The two differ by more than the
clock:

| narrow query filters on | groups read | serial cost | speedup, fastest | speedup, middle | columnar turns parallel at | heap turns parallel at |
| --- | --- | --- | --- | --- | --- | --- |
| `sel`, stored in order | 7 of 27 | 22,428 | 1.54 to 1.67 | 1.24 to 1.31 | 0.015 | 0.035 |
| `a`, unordered | 27 of 27 | 83,305 | 2.54 to 2.67 | 2.43 to 2.51 | 0.060 | 0.035 |

The last two columns are at 4 workers and are the causal evidence.

On the ordered column the effect this section describes nearly disappears. The
slowest parallel run is then slower than the fastest serial run, so the
non-overlap stated above does not hold there. The numbers in this section are
measured on the unordered column, because that is the case where the planner's
choice costs the most.

Read the last two columns together. The columnar threshold moves from 0.015 to
0.060 between the two predicates. The heap threshold does not move at all. A heap
has no zone map, so that is what identifies pruning as the cause, rather than
anything about the two columns themselves.

The values below come from sweeping `parallel_tuple_cost` down from the default
0.100 in steps of 0.001. The threshold is the first value at which `EXPLAIN`
shows a `Gather` node.

| `max_parallel_workers_per_gather` | columnar turns parallel at | heap turns parallel at |
| --- | --- | --- |
| 2, the default | 0.039 | 0.026 |
| 3 | 0.053 | 0.031 |
| 4 | 0.060 | 0.035 |

Each value is one sweep on one build of the table. `ANALYZE` samples, so the row
estimate moves between builds, and the heap threshold moves with it. The columnar
threshold barely moves. An earlier edition reported these as ranges over repeated
builds, and those ranges covered PostgreSQL 17 and PostgreSQL 18.

A different table gives different values, and so does a different worker count.
An earlier edition of this page quoted 0.060 for the columnar plan and named
neither the table nor the worker count. That value is correct. It is this table
at 4 workers, with the narrow query filtering on an unordered column. A later
edition replaced it with 0.010, which is the same table at 2 workers with the
query filtering on `sel`. Both are right for the case they measure, and neither
edition recorded which case that was.

## Index-only scans

An index-only scan uses the columnar visibility-map fork, which lazy `VACUUM`
populates. A row group gets the all-visible mark only when two conditions are true. Its
inserting transaction must come before the oldest snapshot horizon, and the group
must have no deletes. Any later write clears the bit. A fetch that checks the
snapshot serves data that a load wrote recently. This continues until autovacuum
or an explicit `VACUUM` marks the group. Turn the feature off with
`pgcolumnar.enable_index_only_scan = off`.

The visibility map is indexed by row number, and row numbers are not dense.
Some writes use up row numbers that no row takes. Examples are a rolled-back
write, and writers whose row groups overlap in time. Before #2180 every short
transaction did too. So `VACUUM` marks only the blocks below a bound (#2313). The
bound is 64 times the blocks the table's rows fill, and at least one 8 kB page of
the fork. Before #2313, 1300 rows past such gaps gave a 529 MB fork. An
index-only scan fetches each row past the bound from the table. On PG 17, 100,000
such rows took 152 ms, against 9.5 ms with the bits set. `VACUUM` truncates a
longer fork to the bound. `pgcolumnar.vacuum` renumbers the rows, and after it
`VACUUM` marks every block again.

## Projections

A transaction does not use a projection whose storage was written by a
transaction its snapshot cannot be sure to see (#2291). The planner skips a
projection unless the transaction that wrote it precedes the oldest snapshot the
planning transaction holds, its `TransactionXmin`. A `REPEATABLE READ`
transaction, a cursor or a running statement can be older than the projection.
That happens after `add_projection`, `rebuild_projections`, or a rewrite that
rebuilt the projection. Such a transaction scans the base table instead. So
does any transaction that plans while an older transaction with an xid is still
running. The transaction that wrote the projection does use it, because it
reads its own writes.
The answer is the same, and the scan can be slower. A plan made this way is
replanned once the transaction ends. Before #2291 the planner chose the
projection, and the scan returned no rows.

A snapshot older than `pgcolumnar.vacuum`, `vacuum_sorted`, `cluster` or
`cluster_hilbert` cannot read the rewritten table, with or without a projection. The read
fails with SQLSTATE 40001 (#2298); `test/projections.sh` pins this for
`pgcolumnar.vacuum`. After a rewriting `ALTER TABLE`, such a snapshot reads no rows and
gets no error, as on heap.

A declaration can name a column the table no longer has. `ALTER TABLE ... RENAME
COLUMN` used to leave one behind, and no longer does: the rename is carried into
the declaration. A database created before that fix can still hold one.

An unusable declaration does not break the projection itself, because its storage
records attnums rather than names. It breaks the two readers of the declaration.
`pgcolumnar.rebuild_projections()` reads it after a logical restore. The automatic
re-record reads it after a rewrite, and reports one it cannot resolve as a
WARNING.

To recover, call `pgcolumnar.add_projection()` again with the same projection name
and columns the table has. That replaces the declaration and materialises the
projection. `pgcolumnar.rebuild_projections()` cannot recover this state. It
re-runs the same declaration and raises the same missing-column error.
`pgcolumnar.drop_projection()` cannot either. It refuses with `42704`, because the
projection row is exactly what is absent.

A rewrite that does not pass through `ProcessUtility` is not re-recorded, and needs
`pgcolumnar.rebuild_projections()` by hand.

One such rewrite ships with PostgreSQL. A `TRUNCATE` replicated to a subscriber is
applied by the logical replication worker. That worker calls `ExecuteTruncateGuts`
directly rather than going through `ProcessUtility`
(`src/backend/replication/logical/worker.c`, `apply_handle_truncate`, checked
against PostgreSQL 18.4). The subscriber's table is rewritten and nothing observes
it. So a replicated `TRUNCATE` loses a projection on a subscriber table. Run
`pgcolumnar.rebuild_projections()` on the subscriber after one.

A projection is an additional sorted copy. Each projection therefore adds write
cost and storage cost. `pgcolumnar.vacuum` builds the projections again.

The planner uses a projection only when two conditions are true. The projection
must contain each column that the query refers to, with no system columns and no
whole-row references. The query must also restrict the leading sort column of the
projection. Other queries read the base table.

When you add a projection to a table that holds rows, the build fills it under
`ShareLock`. That lock stops concurrent writes until the build completes, in the
same way as a `CREATE INDEX` that is not concurrent. Turn projection scans off with
`pgcolumnar.enable_projection_scan = off`.

## Concurrency

- Concurrent deletes or updates to rows in the same row group go in sequence, on
  the row-mask entry of that group. A second writer waits for the first writer to
  commit. It then reads the committed mask again and merges its own bits. Thus
  both sets of delete marks survive. Writes to different row groups continue at
  the same time.
- The unique check of an `INSERT` or `UPDATE` waits only for an open
  transaction that wrote the same key, as on a heap. Before #2390, it waited for
  any open transaction that had written to the table. An `UPDATE` deletes the
  old row. If another open transaction deleted rows in that row group, the
  `UPDATE` waits for it on the row-mask entry above, at statement end.
- A concurrent `UPDATE` or `DELETE` of the same row serializes on the row
  identity. The second writer waits for the first to commit. At `READ COMMITTED`
  it then acts on the row's new version, as on heap (#2425). It rechecks its
  `WHERE` against that version and updates or deletes it. It leaves the row when
  the first writer deleted it or the new version no longer matches. This holds
  whether or not the first writer's `UPDATE` changed a key column (#2425). At
  `REPEATABLE READ` and `SERIALIZABLE` it gets a retryable
  `serialization_failure`, as on heap. So the row is never duplicated and no
  update is lost. A row an `UPDATE` moved to another partition gives
  `serialization_failure` at every level, as on heap.
  An online rewrite (`compact_rewrite`, `recluster` or `merge_small_groups`) that
  moved the row while the writer waited is a separate case. The rewrite records
  where each row went, so at `READ COMMITTED` the writer acts on the moved row. At
  `REPEATABLE READ` and `SERIALIZABLE` it gets `serialization_failure` (#2425).
  Retry the transaction on this error, as you retry one at `REPEATABLE READ`. Some tables have a
  unique index, immediate or deferrable, or an exclusion constraint. On those,
  an `UPDATE` serializes each row as it reaches it, not at the end of the statement.
  Two multi-row `UPDATE`s that reach shared rows in opposite orders can therefore
  deadlock. One of them then gets `deadlock_detected` (40P01), which is also
  retryable. The GUC
  `pgcolumnar.enable_row_update_lock` (default on) controls this serialization.
  What a second writer of the row waits for is the first writer's transaction, which
  has published its mark of the row. So it never waits because of a row that the
  first writer did not touch. On a table with a unique index, an `UPDATE` also takes
  a short lock on the row's bucket. It holds it from its check of the row until its
  mark. `pgcolumnar.row_lock_buckets` (default 1024) sets the number of buckets. Before #2760, a writer kept
  that lock until its transaction ended. Unrelated rows share a bucket, so
  transactions that each updated several rows of their own often deadlocked (40P01).
- A writer keeps its delete marks in memory until it writes them to the catalog.
  In a transaction block, a top-level `UPDATE` or `DELETE` leaves them in memory for
  the next one, or for the commit (#2760). Every other statement writes them first,
  also a `SAVEPOINT` or a `SELECT`. So does a statement that reads the table and
  changes another one. An `UPDATE` or `DELETE` that calls a function which is not built
  in, or whose table has a trigger, also writes them first. Triggers of foreign keys do
  not count. Other code can still start a query, a command or a `pgcolumnar` function
  while the `UPDATE` runs, for example in a `CHECK` constraint. Then that writes them
  first. But a query in a `STABLE` or `IMMUTABLE` function there does not yet see them in
  `pgcolumnar.stats`. A nested statement that names the table, such as a
  trigger that reads it, writes them too (#2169). Outside a transaction block, and inside a function,
  they are written at the end of each statement. They are also written there when the
  transaction has marked more rows than it may keep. That limit is
  `pgcolumnar.row_lock_marks` divided by twice the number of server processes, about
  240 rows with the default settings. Without it, one open transaction could fill the
  shared table of marks and make the changes of other sessions slow.
  From then on, a second writer of the same rows waits for the first, as on a
  heap. At `READ COMMITTED` it then acts on the new version of the row. At
  `REPEATABLE READ` and `SERIALIZABLE` it gets the `serialization_failure` described
  above.
  Before that fix, a second writer that ran while the nested statement was still
  running did not wait. It committed, and the first writer failed instead.
- `SERIALIZABLE` works on columnar tables: a write skew between two serializable
  transactions fails one of them with `serialization_failure` (40001), as on a
  heap. A columnar scan takes a predicate lock on the whole table, as a heap
  sequential scan does. Every insert, update and delete checks that lock (#2498).
  It holds for a bitmap scan and for an aggregate answered from the
  metadata, such as `count(*)`, since #2733. Since #2724 a read through an index
  or by `ctid` locks only the rows it reads, as on heap. It conflicts only with a
  transaction that writes one of those rows. So transactions that each read and
  delete their own rows by key do not fail. An `UPDATE` adds an index entry for each
  row, as an update that is not HOT does on heap. Two of them at the same moment can
  still fail with 40001 when their entries share an index page. A transaction that
  scans the table and writes to it can fail too, also with a bitmap scan. So can a
  read by key of a row that an online rewrite has just moved.
  Transactions on different tables no longer conflict since #2724. Retry resolves
  it, as with any serialization failure.
  `test/serializable.sh` covers three shapes. In one, each transaction updates a
  row, in the same row group or in different ones. In another, each deletes a row,
  or one updates and the other deletes. In the third, each inserts a row after a
  scan of the whole table or an index scan.
- At `REPEATABLE READ` and `SERIALIZABLE`, a rewrite verb can fail inside the
  transaction with `serialization_failure` (40001). The verbs are `vacuum`,
  `vacuum_sorted`, `cluster`, `cluster_hilbert`, `recluster`,
  `recluster_hilbert` and `compact_rewrite`. This happens when another session
  changed the row groups the verb would rewrite after the snapshot was taken. The verb reads the newest
  committed rows, and the transaction sees the rows it writes as its own. A row
  group carries one xmin for all its rows, so the copies cannot keep each row's
  own xmin and xmax, as heap's `CLUSTER` does. Before #2167 the transaction then
  saw rows inserted after its snapshot and lost rows deleted after it. When
  nothing changed, the verb runs and the transaction sees the rows it saw. Retry
  the transaction, or run the verb at `READ COMMITTED`, where each statement takes
  a new snapshot anyway. The maintenance daemon runs at `READ COMMITTED` whatever
  `default_transaction_isolation` says, as PostgreSQL's autovacuum does.
  `test/rewrite_snapshot.sh` checks this behavior (#2167).
- A transaction whose snapshot is older than `pgcolumnar.vacuum`,
  `vacuum_sorted`, `cluster` or `cluster_hilbert` cannot read the table
  afterwards (`pgcolumnar.vacuum_full` runs `vacuum`). Since #2103 the same
  holds after `VACUUM FULL`, `CLUSTER` and `REPACK`. Its reads fail with
  `serialization_failure` (40001): `could not read table "...": it was rewritten
  after this transaction's snapshot`. These verbs copy the live rows into new
  storage, in row groups the rewriting transaction writes, and the old storage is
  removed at commit. A row group carries one xmin for all its rows. So the copies
  cannot keep each row's own xmin and xmax, as heap's `VACUUM FULL` and `CLUSTER`
  do, and the older snapshot sees none of them. Before #2298 such a read returned
  no rows and no error. This reaches a `REPEATABLE READ` or `SERIALIZABLE`
  transaction that did not touch the table before the rewrite. Touching it would
  have made the rewrite wait. It also reaches any reader of an exported snapshot,
  such as `pg_dump --snapshot`. A snapshot taken while the rewrite was running counts as
  older. The refusal is per table, so it also reaches a snapshot that would have
  found the table empty anyway, where heap returns no rows. An `INSERT` reads
  nothing and is not refused. Retry the transaction: the retry takes a new
  snapshot, which sees the rewritten rows. The maintenance daemon never runs these
  four verbs. Its `compact_rewrite` and `recluster` keep the table's storage, and
  an older snapshot still reads through them. `test/rewrite_snapshot.sh` checks
  this behavior (#2298).
- Concurrent inserts of the same unique key go in sequence. The server therefore
  always finds the conflict. Before a new row reaches the uniqueness check, the
  access method takes an advisory lock with the scope of the transaction. The key
  of that lock is the unique key of the row. Equal keys hash to the same lock,
  which agrees with the equality of the index. Thus `numeric` `1.0` and `1.00`,
  `citext` values that differ only in case, and text values that a collation
  makes equal, all go in sequence correctly. Each index has a limited number of buckets, which
  `pgcolumnar.unique_lock_buckets` sets and which defaults to 128. Keys hash into
  those buckets. Two keys that are not related can share a bucket. Such keys go
  in sequence when they do not need to, but they never fail to go in sequence
  when they must. This applies to valid unique indexes, immediate or
  deferrable, and to exclusion constraints. It includes multi-column indexes,
  partial indexes and expression indexes. Some indexes use a single lock for the
  whole index instead. The first is an index whose operator class does not match
  the default equality of its key type. The second is an index whose key type has
  no hash support. The third is an exclusion constraint, because its operator,
  such as `&&`, need not be equality (#2063). The lock is held until the
  transaction ends. While one insert statement into a table with an exclusion
  constraint runs, a second insert into that table waits for the first
  transaction. It waits even when its row does not overlap. A row whose key holds
  a NULL takes no lock and does not wait at that point. Inserts of different
  keys into one table do not wait for each other (#2184). Before, a second
  insert waited while the first transaction was open. A
  true conflict on the same key can appear as a deadlock abort and not as a
  `unique_violation`. Both results refuse the duplicate. Turn the serialization off with
  `pgcolumnar.enable_unique_insert_lock = off`. The locks use the shared lock
  table. One statement that inserts into many partitions, each with a unique
  index, took up to `unique_lock_buckets` of them in each partition.
  At default settings a statement over 105 partitions with a primary key failed
  with `out of shared memory` (#2377). A transaction now takes at most the larger
  of `unique_lock_buckets` and `row_lock_buckets` of these buckets in all, 1024 at
  default settings. Past that, an insert into a further unique index takes one
  lock on that whole index, and no bucket. An insert into an index whose bucket
  for its key the transaction already holds takes no such lock. While a
  transaction holds a whole-index lock, every other insert into that index waits
  for it, even of a different key. That transaction itself waits only where a
  bucket would have made it wait. Before it waits on a bucket, it takes the
  buckets of the keys it inserted under the whole-index lock, and gives that lock
  back (#2396). Its next insert there takes the whole-index lock again. So a
  transaction never waits inside an index while it holds that index's lock. The
  holder of the bucket it waits on can go on inserting other keys there. Each such
  wait adds at most `unique_lock_buckets` held buckets in that index. Two
  transactions past their budgets in the same indexes in opposite order can
  deadlock (40P01). So can a transaction that holds one index's whole-index lock
  and waits on a bucket of another unique index. That happens when the bucket's
  holder then inserts into the first index. Two inserts into one index can already deadlock
  when their keys share buckets. Retry on 40P01. Both results still refuse a
  duplicate.
  An `UPDATE` that changes no key column takes none of these locks for a valid
  unique index on plain columns (#2760). The row's old version is in the index and
  has the same key, so it guards the key. An `UPDATE` still takes them when it changes
  a key column. It also takes them for a partial index, an expression index and an
  exclusion constraint. The same is true of a deferrable constraint, and of an index that is
  still being built concurrently. So transactions that update several rows each can still deadlock on a
  table with one of these.
- A writer takes the delete lock of a row group when it writes its delete marks to
  the catalog, and holds it until commit. The lock covers the whole row group, and a
  heap locks only rows. So two transactions can deadlock with no row in common, and
  one gets `deadlock_detected` (40P01). Each of them must write its marks more than
  once, for the same row groups and in opposite order.
  A transaction block of only `UPDATE` and `DELETE` statements by key writes them
  once, at commit, in one order of tables and row groups. So it does not close such a
  cycle (#2760). It can still happen when another statement runs between two changes:
  a `SELECT`, an `INSERT`, a `SAVEPOINT`, or a change through SQL `EXECUTE`. It can
  also happen when the transaction changes more rows than it may keep in memory. The same is
  true when an `UPDATE` or `DELETE` scans the whole table or runs in a function. It is
  true too when it calls a function, or when its table has a trigger. A query in a
  `CHECK` constraint or an index expression has the same effect. To avoid it, run the
  changes one after the other at the end of the transaction, or change the rows in the same order everywhere. Retry on 40P01.
- An online rewrite (`compact_rewrite`, `recluster` or `merge_small_groups`) does not
  wait for a transaction that has only deleted rows and still has the marks in
  memory. It skips the row groups of those rows.
- Writers no longer deadlock on the storage-row lock (#2184) or on the
  row-identity locks of rows they do not share (#2251). A writer also holds the
  table's storage-row lock, which every flush of new rows takes. Writers share
  it, so a transaction that inserts and then deletes, and one that deletes and
  then inserts, both commit. A rewrite verb in a transaction that has written to
  the table is the exception below. The first write
  to a table takes it alone. So do the write that raises an earlier build's
  format stamp and the two rewrite verbs below. A
  `DELETE` that finds the stamp of an earlier build raises it first, before it
  takes any delete lock.
- `pgcolumnar.recluster` and `pgcolumnar.compact_rewrite` wait for writers. Before
  it writes, a rewrite needs the storage-row lock and every row group's delete
  lock at once. It waits for each busy lock alone, holding none, and tries again,
  so it never closes a deadlock with a writer. It can still get 40P01 when it waits
  inside a deadlock between two writers. From before it takes its locks until
  its transaction commits, it holds the table's rewrite turnstile (#2185). That
  is until the transaction that ran the verb commits, not until the verb
  returns, and a prepared transaction holds it until COMMIT PREPARED. A DELETE,
  UPDATE or MERGE on the table waits for the turnstile while it is planned, once
  per statement. A transaction that has already written to a columnar table does
  not wait. Nor does one at REPEATABLE READ or SERIALIZABLE. It waits at most
  `deadlock_timeout` (default 1 s). So writers that start after the rewrite let
  the ones already running finish, and steady short deletes no longer keep the
  rewrite from its locks. A writer that waits until the rewrite commits then
  reads the rewritten row groups. A writer whose wait ends at `deadlock_timeout`
  goes on anyway. So writer transactions longer than that can still keep a lock
  busy at every try. A writer to a row group the rewrite does not touch waits
  too. Each of its statements waits up to `deadlock_timeout` while the rewrite's
  transaction stays open. At REPEATABLE READ and SERIALIZABLE, writers do not
  wait. Their snapshot was taken before the wait, so waiting would only make
  them read row groups the rewrite retired. Steady short deletes at those
  levels can still keep a rewrite from its locks, as before #2185. After `pgcolumnar.rewrite_lock_timeout` (default 10 s) the
  verb stops with SQLSTATE `55P03` and changes nothing. The maintenance daemon
  logs a skip and tries at its next sweep. Once the rewrite holds its locks, new
  rows and deletes in its row groups wait for it to commit. The turnstile wait is
  not a lock wait: `lock_timeout` does not end it, and `pg_locks` does not show
  it. An INSERT does not wait at the turnstile.
- A `pgcolumnar.recluster` or `pgcolumnar.compact_rewrite` in a transaction that
  has already written to the table does not wait for the storage-row lock. It
  stops at once with SQLSTATE `55P03` while another writer of the table is open,
  and changes nothing. Waiting there could deadlock with that writer if it ran a
  rewrite too (#2184). Before, the other writer's `INSERT`
  waited instead. Run a rewrite in a transaction of its own.
- A DELETE or UPDATE can still fail with SQLSTATE `40001` (`row group was
  compacted concurrently`) when a rewrite retires the row group it read. Retry
  it, as with any serialization failure. It happens when the writer read the
  group before the rewrite committed and then deleted in it after the rewrite
  took its lock. Two cases lead there.
  Its wait ended at `deadlock_timeout` first. Or it reused a plan without
  planning, a generic plan of a prepared statement or of PL/pgSQL, which skips
  the wait. An `UPDATE` of a table with a unique index gets this `40001` too
  when the rewrite has committed before the `UPDATE` reaches the row (#2441).
  Before, it got `23505`, a duplicate key the user never wrote: the new version's
  unique check met the rewrite's copy of the row first. If the rewrite is still
  open when the `UPDATE` reaches the row, the unique check waits for it. Once it
  commits, the `UPDATE` gets the same `40001` (#2446). That holds under a
  deferrable unique constraint, and for a row the `UPDATE` moves to another
  partition. At READ COMMITTED both cases now update the moved row instead, as
  on heap. The `UPDATE` follows the rewrite's record of where the row went
  (#2425). Only REPEATABLE READ and SERIALIZABLE still get the `40001`. A deferrable constraint's recheck covers the first 65,536 rows one
  statement updates. A row past those still gets `23505`.
- An `UPDATE` that sets a row's key to the key of a committed row can get
  `40001` rather than `23505`. That happens when an open rewrite moved both rows
  (#2446). The unique check waits for the rewrite, and once it commits the
  updated row's group is gone, so the `UPDATE` is told to retry. The retry gets
  the `23505`. At READ COMMITTED the `UPDATE` follows the row and gets the
  `23505` at once, as on heap (#2425).
- Run each of `pgcolumnar.recluster` and `pgcolumnar.compact_rewrite` in its own
  transaction. The first verb keeps the storage-row lock until commit. A second
  verb in the same transaction then waits for a busy row group while it holds that
  lock, and a writer can get 40P01. The maintenance daemon runs each verb in its
  own transaction (#2194).
- With `pgcolumnar.parallel_flush` on, each flush worker reads the type cache in
  a transaction of its own. For a column whose type is or contains a composite,
  that takes ACCESS SHARE on the composite's table. The inserting backend waits
  for its workers in the lock manager, on advisory locks of class 110 that show
  in `pg_locks` (#2256). Each worker takes its lock before it connects, because
  connecting reads `pg_database`. Another session may hold a conflicting lock on that table
  and then wait for a lock the inserting transaction holds. The deadlock detector
  then ends the cycle after `deadlock_timeout`. If it picks a worker, the backend
  logs a WARNING with the worker's SQLSTATE `40P01` and its detail. It then
  encodes that worker's columns itself, and the statement goes on. If it picks
  the backend or the other session, that statement fails with 40P01. The
  backend's waits on its workers are not limited by `lock_timeout`, and
  `log_lock_waits` does not report them. The backend waits for its workers one
  at a time. A cycle that closes only when it moves on to a later worker is
  found after the backend's own `deadlock_timeout`.
- A flush worker waits for a lock no longer than the inserting session's
  `lock_timeout` (#2271). When it gives up, on a composite's table or on
  `pg_database` while it connects, the backend encodes its columns itself and
  the statement goes on. After connecting, the worker's error shows as a WARNING
  with SQLSTATE `55P03`. So with `lock_timeout` set, a parallel flush can take a
  little longer than that timeout. With `lock_timeout` at 0, a worker waits as
  long as the other session holds the lock, and so does the statement. A serial
  flush would not wait at all.
- A transaction that writes a columnar table holds `ACCESS SHARE` on
  `pgcolumnar.row_group`, `pgcolumnar.delete_vector` and their primary keys until
  it ends (#2447). Each `INSERT`, `COPY` and `UPDATE` takes them before its first
  row, and so does the validation scan of `CREATE INDEX CONCURRENTLY`. A unique
  index check reads those catalogs while it holds the btree page's lock, and it
  must find the locks already held there. So `VACUUM FULL`, `CLUSTER`,
  `REINDEX` or `LOCK TABLE` on one of them waits for open writing transactions.
  DDL on a heap table waits for its users the same way. A write that starts
  while such DDL holds its lock, or waits for it, waits at its start. There
  `lock_timeout`, a cancel and the deadlock detector all reach it. Before, it
  could wait inside the unique check, where none of them did, until the DDL
  ended.

## Row locking

`SELECT ... FOR UPDATE`, `FOR NO KEY UPDATE`, `FOR SHARE` and `FOR KEY SHARE`
work on a columnar table, with `NOWAIT` and `SKIP LOCKED` (#2095). They give
heap's conflicts and waits. So do the features that lock rows:

- `INSERT ... ON CONFLICT DO UPDATE` (#2094).
- A foreign key that refers to a columnar table (#2096). `ALTER TABLE ... SET
  ACCESS METHOD pgcolumnar` of a referenced table works too.
- BEFORE ROW triggers on `UPDATE` and `DELETE` (#2098).
- Logical replication of `UPDATE` and `DELETE` into a columnar table.
- A cursor declared `FOR UPDATE`, and `WHERE CURRENT OF` through it.

The extension must be in `shared_preload_libraries`, as for every other feature.

### Where the results differ from heap

- **`FOR KEY SHARE SKIP LOCKED` skips an open update-then-delete chain.**
  Another open transaction runs a non-key `UPDATE` on a row and then deletes it.
  `FOR KEY SHARE SKIP LOCKED` follows to the new version and skips the row.
  Heap waits in the update chain instead (#2425).
- **At REPEATABLE READ, a row an online rewrite moved can give `40001`.** The
  rewrites are `compact_rewrite`, `recluster`, `merge_small_groups` and the
  maintenance daemon. A rewrite that commits after the transaction's snapshot
  moves the row from its old place. Then `FOR SHARE`, `FOR NO KEY UPDATE` and
  `FOR UPDATE` of the row get `40001`, and so do an `UPDATE` and a `DELETE` of
  it. The same holds at SERIALIZABLE. Heap gives `40001` there only after
  another session's `UPDATE` of the row. On columnar the maintenance daemon can
  cause it when no session changed the row. Retry the transaction on `40001`.
  `FOR KEY SHARE` and the foreign-key check of a child `INSERT` succeed, as on
  heap (#2523). At READ COMMITTED these locks and writes follow the row to its
  new place, as on heap (#2425).
- **`xmax` of a locked row reads 0.** Heap shows the locking transaction's id.
  An `UPDATE` by the transaction that locked the row gives the new version that
  transaction's id, as on heap. So `RETURNING (xmax = 0)` after `ON CONFLICT DO
  UPDATE` tells an updated row from an inserted one, as on heap.
- **A full table of row marks can deadlock.** A writer that meets a row lock
  takes its mark back. It waits holding nothing on the row, as heap's writer
  does (#2471). Then the holder can write
  or lock the row without a deadlock. When the shared table of row marks
  (`pgcolumnar.row_lock_marks`) is full, the writer writes its mark to the
  catalog instead. A mark there cannot be taken back, so the writer waits with
  it. A holder that then locks or writes the same row waits for that writer,
  and one of them gets `deadlock_detected` (40P01). The writer also waits for the
  delete lock of the row group at that moment. On a table with a unique index it
  still holds the lock on the row's bucket. Transactions that update unrelated rows
  can then deadlock too (#2760). Retry on 40P01, or raise `pgcolumnar.row_lock_marks`.
- **Lock waits show as advisory locks.** A wait for a row lock shows as an
  `advisory` lock wait in `pg_locks` and `pg_stat_activity`. On heap it shows as
  a `tuple` or `transactionid` wait.

### Locks per transaction

A transaction takes one lock per row it locks, up to `pgcolumnar.row_lock_buckets`
over all the tables it locks, by default 1024. Past that, each further row lock
locks the row's whole table in that mode instead. Other transactions then wait
for it on any row of that table, even rows it did not lock. Their waits are correct but can be longer than on heap. A
transaction that locks a row in a savepoint and rolls the savepoint back keeps
that budget spent.

Each lock takes a slot in PostgreSQL's shared lock table. A transaction that
locks many rows, or many versions of one row, can need a higher
`max_locks_per_transaction`.

A `DELETE` or `UPDATE` also takes one lock for each row group in which it changes a
row. It takes none for a row group that the same transaction wrote.
`pgcolumnar.compact_rewrite` takes two for each row group it rewrites. A table
filled by many small `INSERT` statements can have tens of thousands of row groups. With
the default settings, `compact_rewrite` failed at 12,000 row groups and a `DELETE` at
24,000, with `out of shared memory` (53200). The table is unchanged. To avoid this, use
one of these:

- Pass `max_groups => 4000` to `compact_rewrite`, and call it again until it returns 0.
- Run `pgcolumnar.vacuum`, which writes full row groups. It locks the table meanwhile.
- Raise `max_locks_per_transaction` and restart PostgreSQL.

## Positioned updates (WHERE CURRENT OF)

`UPDATE ... WHERE CURRENT OF` and `DELETE ... WHERE CURRENT OF` work on a columnar
table through a cursor, with or without `FOR UPDATE`. A cursor with `FOR UPDATE`
locks each row it returns, as described in [Row locking](#row-locking).

The statement changes the row the cursor last returned, and only that row. This
holds on the custom scan, including a scan that reads a projection. It also holds
on a plain Seq Scan, an Index Scan, an Index Only Scan, a Bitmap Heap Scan and a
`TABLESAMPLE` Sample Scan.

A cursor whose scan is the columnar custom scan or a Seq Scan cannot run backward.
Under `SCROLL` the custom scan is materialized, and a materialized cursor is not
updatable (`24000`). With `pgcolumnar.enable_custom_scan` off, a backward fetch
raises `0A000`. Neither changes a row. An Index Scan cursor runs backward, and its
positioned update changes the row it returned, as on heap.

A cursor planned as a Tid Range Scan (`WHERE ctid >= ...`) is also materialized, so
its positioned update is refused (`24000`) and changes no row. Heap's Tid Range Scan
is updatable. Left to the planner, such a cursor often reads the range with the
custom scan and a `ctid` filter instead, which is updatable.

A positioned statement follows the row to its newest version, as heap does
(#2513). A non-key `UPDATE` records where the row's new version went. So a second
positioned `UPDATE` or `DELETE` at the same cursor position changes the new
version. This also holds after several updates, and after another session's
committed update at `READ COMMITTED`. `currtid2()` returns the ID of the newest
version too. At `REPEATABLE READ` both raise `40001` for a row another session
changed.

One case differs from heap, because a positioned change does not follow a rewrite:

- Another session, or the maintenance daemon, can rewrite the table while the
  cursor is open. `pgcolumnar.compact_rewrite` and `pgcolumnar.recluster` do not
  wait for an open cursor, and they move every row they rewrite. At `READ COMMITTED` the positioned `UPDATE` then changes
  nothing, and the row keeps its value. At `REPEATABLE READ` it raises `40001`.
  Heap's `VACUUM FULL` waits for the cursor instead. In the cursor's own session
  these verbs are refused while the cursor is open.

At `READ COMMITTED` it raises no error. Check the command's row count
where it matters, especially for a cursor held open for a long time.

## System columns

You can read `xmin`, `xmax`, `cmin` and `cmax` from a columnar table (#2101).
Before, each read failed with `cannot retrieve a system column in this context`
(0A000). `ctid` and `tableoid` work as on heap.

A columnar table keeps no transaction ID for each row. It keeps one for each row
group, and no transaction adds rows to another transaction's row group. So:

- `xmin` is the ID of the transaction that wrote the row. A row written in a
  savepoint reports the subtransaction's ID, as on heap.
- `cmin` and `cmax` are always 0, because columnar keeps no command ID for a row.
  `xmax` of a stored row reads 0. `RETURNING xmax` gives the transaction's own ID when
  an `UPDATE` changed a row that the same transaction had locked, as on heap. So `DELETE ...
  RETURNING xmax` gives 0, where heap gives the ID of the deleting transaction.
  `INSERT` and `UPDATE ... RETURNING xmin` give the writer's ID, as on heap.

`xmin` differs from heap's in three cases:

- After `pgcolumnar.vacuum`, `vacuum_sorted`, `cluster`, `cluster_hilbert`,
  `VACUUM FULL` or `CLUSTER`, every row reports the ID of the transaction that
  rewrote the table. Heap keeps each row's own `xmin`.
- After `recluster`, `recluster_hilbert` or `merge_small_groups`, each row
  reports the newest `xmin` among the rows merged into its row group. That can be
  newer than the row's own, never older. `compact_rewrite` rewrites each row
  group alone, so its rows keep their own `xmin`.
- Rows that `pgcolumnar.parallel_copy` loads report the IDs of its worker
  transactions. The load commits on its own, so these transactions committed the
  rows, and the caller did not.

A row never reports an `xmin` older than the one it was written with. So a check
for optimistic concurrency, such as `UPDATE ... WHERE id = $1 AND xmin = $2`, can
report a change that did not happen, but it never misses one. After a rewrite
such a check matches no row, and the application reads the row again.
`test/system_columns.sh` checks this behavior.

## Which predicates prune

A scan prunes chunk groups and vectors by reading zone maps. It can only do that
for an operator it can place in an ordering. The scan resolves the operator
through the column type's **btree** operator family. It then accepts the five
btree strategies: `<`, `<=`, `=`, `>=` and `>`. An `IN` list, `= ANY (array)` and
`LIKE 'prefix%'` under byte order prune through them too.

Everything else is filtered after the values are decoded. The rows returned are
correct either way. What differs is how much the scan reads to find them.

On a native table, a `timestamp` column compared with a `timestamptz` constant is
filtered but does not skip. The comparison turns each wall time into an instant in
the session's time zone. Across a spring-forward gap that does not keep their
order, so the zone maps would not bound the rows. A `timestamptz` column compared
with a `timestamp` constant still skips, and so does a comparison of two values of
one type.

A column of a composite type is filtered but does not skip (#2631). Nor does a
column of a domain, an array or a range over a composite. `ALTER TYPE ... ADD
ATTRIBUTE` or `DROP ATTRIBUTE` changes how PostgreSQL orders and hashes the stored
values and rewrites no table, so the stored statistics cannot be trusted. For the
same reason `min`, `max` and `approx_count_distinct` of such a column read its
rows. A query that orders by such a column sorts the rows, even on a table sorted
on it.

Range overlap (`&&`) and containment (`@>`) are another exception. They prune through
a second path. Those operators belong to GiST operator families rather than
btree. The scan resolves them through the range type's default GiST opclass, and
answers them from a statistic the btree minimum and maximum cannot supply.

The minimum and maximum of a range column are taken in that type's own btree
order. That order sorts by lower bound and then upper bound. The largest range in it is
not the range reaching furthest right, so it cannot bound overlap. A
zone map therefore also records the **greatest upper bound** in each unit. A unit
is skipped when every value ends before the probe starts, or every value starts
after the probe ends.

**It is worth nothing at all on a column whose ranges are scattered.** A minimum
and maximum are worth nothing on an unsorted column. This is the same. Measured on
200,000 rows with one `tstzrange` column, one row per minute with hour-long spans,
against the same table shuffled:

| corpus | predicate | units skipped | rows skipped |
| --- | --- | ---: | ---: |
| clustered by time | `span && ` a one-hour window | 19 of 20 | 190,000 of 200,000 |
| clustered by time | `span @> ` a timestamptz | 19 of 20 | 190,000 of 200,000 |
| scattered | either | 0 of 20 | 0 |

The number on an unclustered column is zero, not merely smaller. Cluster the table
on the range column if you want overlap queries to skip anything.

**A range with no upper bound is never pruned from above.** One such value makes
every probe to its right read that unit. The value reaches them all. An
empty range contributes no bound in either direction. Both are recorded
distinctly from "no summary at all". A table written before this existed keeps
today's behaviour, rather than being pruned on a statistic nobody wrote.

### GIN and BRIN are read through bitmap heap scans

Since #2108 a columnar table has bitmap heap scans, on PostgreSQL 15 to 19. The
planner chooses GIN and BRIN indexes, which are bitmap-only. Btree conditions
joined by `OR` or `AND` combine with BitmapOr and BitmapAnd. Before it, both
indexes were built and maintained on every insert, and no plan could read them.
`test/bitmap_scan.sh` compares every answer with heap.

A bitmap names blocks. A columnar block is the run of 291 row numbers its item
pointers give it, not a page of the file. The scan decides in one pass which rows
of a block its snapshot sees. It then fetches them through the statement's
row-group cache. So each column of a row group is decoded once while the scan is
in that group. Measured on 200,000 rows in groups of 10,000, on PostgreSQL 17:

| query | buffers |
| --- | ---: |
| one BRIN block of 291 rows | 122 |
| one row of the same block | 128 |
| a full scan | 3,001 |

What is different from heap:

- **A BRIN range written after the index is not summarized.** The block ranges
  that hold rows when `CREATE INDEX` runs are summarized. Rows written later into
  new ranges are not. Summarizing them later does not work either.
  `brin_summarize_new_values` and `brin_summarize_range` bound their walk by the
  size of the file, not by the table's row numbers. A range past the file's pages
  returns 0. A range inside them that holds rows is refused:

  ```
  SELECT brin_summarize_new_values('cr_brin');
  ERROR:  columnar: partial-range index build is not supported
  ```

  Each call fails on one range more. After the last one, a call returns 0 and the
  ranges are still unsummarized. Do not read that 0
  as a repair. A bitmap scan includes every unsummarized range whole and rechecks
  its rows. So answers stay correct, but those ranges are read in full. In one
  measurement, 40,000 rows were written after an empty table's BRIN index was
  built. A query for 100 rows read 134 lossy blocks, and 4 after `REINDEX`.
- **BRIN sees the table's row numbers, not its file.** BRIN bounds a bitmap by
  the table's block count. A compressed columnar file is far smaller than its row
  numbers: 15 pages against 217 blocks in the test fixture. So while BRIN builds
  a bitmap for a columnar table, the access method reports the blocks of its row
  numbers instead. No range is left out.
- **No prefetching.** Through PostgreSQL 17 the executor prefetches the blocks a
  bitmap names, as pages of the file. For a columnar table they are not. Past
  block 131,072 (row number 38,141,952) of a file under 1 GB, the prefetch opened
  a segment that does not exist and failed the query. So it is turned off for
  columnar tables, and `effective_io_concurrency` does not affect their bitmap
  scans. From PostgreSQL 18 prefetching belongs to the access method, and this
  one does none.
- **A Parallel Bitmap Heap Scan only with the custom scan off.** The columnar
  custom scan replaces a columnar table's partial paths with its own. So with
  `pgcolumnar.enable_custom_scan` on (the default) a parallel plan is the parallel
  custom scan. With it off, a Parallel Bitmap Heap Scan is planned and returns
  heap's rows.
- **Maintenance still costs what it cost.** A columnar insert touches very few
  buffers, so index maintenance is a large multiple of it. Measured on 100,000
  rows, shared buffer hits on the `INSERT` itself:

  | table | no index | with BRIN |
  | --- | ---: | ---: |
  | columnar | 202 | 37,484 |
  | heap | 101,468 | 118,923 |

  The index is also essentially the same size on both storages: 24,576 bytes for
  BRIN and 5,726,208 for GIN on that fixture.

**Use a GiST or an SP-GiST index for a selective overlap or containment query.**
Both build on a columnar table and both answer the query. A columnar index scan
is charged for the row-group decode its per-row fetches force. A broad query may
therefore still be cheaper as a scan.

## Indexes

- An index scan marks the entry of a deleted or updated row once no transaction can
  see the row, as on heap (#2645). Later scans skip a marked entry, and a full btree
  page drops its marked entries. `VACUUM` does not remove entries.
  The entry of a row that was rolled back, or whose row group `VACUUM` has removed, takes
  two looks (#2658). A session that meets such entries passes over them cheaply, and marks
  them, at a later scan. That is once every transaction that was running at the first scan
  has ended. A session that scans only once gains nothing.
  A `SERIALIZABLE` transaction skips marked entries but marks none itself. When the
  primary removes marked entries, it can cancel an older query on a standby. The query's
  snapshot is compared with the newest deletion marked in any table, not in this one.
  With `hot_standby_feedback` on, the primary waits for the query instead.
  `REINDEX` keeps the entry
  of a deleted row only while a transaction that began before the delete is still
  running, as it does on heap. `REINDEX CONCURRENTLY` and `CREATE INDEX
  CONCURRENTLY` keep none of them, also as on heap (#2379). They index the rows
  their own snapshot sees. PostgreSQL waits for every older transaction before the
  new index is used.
- `CREATE INDEX CONCURRENTLY`, `REINDEX INDEX CONCURRENTLY` and `REINDEX TABLE
  CONCURRENTLY` work on a columnar table, and writes continue while they run
  (#2099). PostgreSQL keeps its own locks and waits. The table access method's
  validate pass reads the table under PostgreSQL's reference snapshot. It inserts
  each visible row that the index lacks, which is a row written while the index
  was being built. A unique build that meets a duplicate fails with `23505`, as on
  heap. Like any concurrent build that fails, it leaves an invalid index behind,
  and a failed `REINDEX CONCURRENTLY` leaves a `_ccnew` index. That index is still
  maintained. A leftover unique index still refuses duplicates of its key, and
  every insert still takes its key lock. PostgreSQL checks uniqueness on such an
  index on heap too. Drop it with `DROP INDEX CONCURRENTLY`, whether or not you try again.
  Do not run `compact_rewrite`, `recluster` or another verb that takes `SHARE UPDATE
  EXCLUSIVE` by hand while a concurrent build runs on the same table. The verb waits
  for the build's lock while its statement holds a snapshot, and the build then waits
  for that snapshot, so the two deadlock. One of them fails with `40P01`. When the
  verb began waiting first, the build is the one that fails, and it leaves an invalid
  index behind. `VACUUM` and the maintenance daemon do not have this problem.
  Partial block-range index builds are not supported.

## Constraints on the import path

`pgcolumnar.import_arrow` and `pgcolumnar.import_parquet` apply to each row the
checks an ordinary `INSERT` applies before it writes the row, as `COPY FROM` does.
They compute each stored generated column from its expression, so the file's
value for that column is not used. They then apply `NOT NULL` and each `CHECK`
constraint. When the target is a partition, they apply its partition constraint,
which includes the bounds of the partitions above it. A row that breaks one of
them fails the whole call with the `INSERT`'s error, 23502 or 23514, and the same
DETAIL naming the row. Nothing from the call is stored. A `CHECK` declared
`NOT ENFORCED` (PostgreSQL 18) is not applied, and a constraint added `NOT VALID`
is applied to the new rows, as for an `INSERT` (#2364).

The importers also maintain each index on the target, and they apply the unique
constraints and the exclusion constraints. A column of a domain type is refused
by both importers before a row is read, so no domain constraint is bypassed.

The importers fire triggers and check foreign keys as `COPY FROM` does, whether
or not the target has an index (#2367). Each call is one statement, even when
`import_parquet` reads a directory of files. Its `BEFORE` and `AFTER` statement
triggers fire once, and a transition table (`REFERENCING NEW TABLE`) holds the
rows the call stored. A `BEFORE` row trigger runs before the generated columns
and the constraints, so they apply to the row it returns. A row the trigger
skips is not stored and is not counted in the result. `AFTER` row triggers and
the foreign key checks fire for each stored row when the call ends. A deferred
foreign key is checked at commit. A trigger's `WHEN` condition,
`ALTER TABLE ... DISABLE TRIGGER` and `session_replication_role` apply as they do
for `COPY FROM`. Under `session_replication_role = replica` no foreign key is
checked, as for `COPY FROM`. An import into a partition fires the partition's
own triggers and the row triggers it inherits from its parent. The parent's
statement triggers do not fire.

The import path defers a deferrable constraint to the commit, as ordinary DML
does. An import can therefore break uniqueness for a short time in the middle and
still be correct at the end. Such an import commits, and the server does not
refuse it.

## Vectorized aggregate coverage

The vectorized aggregate path covers one ungrouped shape. That shape is
`SELECT agg(col) FROM t [WHERE ...]`, on one relation or a unique-key inner
Hash Join, with no grouping.

By default the path takes only an aggregate that stored metadata can answer, with no
`WHERE` clause. Set `pgcolumnar.enable_ungrouped_vector_agg` to `on` for the rest of
the shapes below. It is `off` by default.

The target list may contain expressions over the aggregates, such as `count(*)::text`
or `round(avg(a), 2)`. Every aggregate in the list must be a supported one:

- `count`, which includes `count(*)` and `count(col)`.
- `sum` and `avg` on integer and floating-point columns.
- `min` and `max` on any type that has a default ordering.

Each other query uses the scalar plan and stays correct. These include:

- `sum` and `avg` on `numeric` (#785)
- ordered-set aggregates and string aggregates
- aggregates with `DISTINCT`
- `GROUP BY` (which has its own path, below) and `HAVING`
- joins other than a unique-key inner Hash Join
- a reference to a whole row or to a system column

A unique-key inner Hash Join is a filter of the fact table.
The ungrouped fold can run on that shape when
`pgcolumnar.enable_ungrouped_vector_agg` is on.
A dimension with duplicate keys stays on the core Agg plan.
A LEFT join stays on the core Agg plan.
Grouped aggregation over a join is not this path.

A separate path vectorizes `GROUP BY`. It is on by default
(`pgcolumnar.enable_group_vectorization`). The planner takes it only when the
group count cannot exceed `pgcolumnar.groupagg_max_groups`. The table's row count
bounds it, and so do the time buckets for a time-bucket key. It covers
`SELECT <keys>, agg(col) ... [WHERE ...] GROUP BY <keys>` on one columnar
relation. Each key must be non-volatile, hashable, and computable from that
relation. A collatable key must use a deterministic collation. Each output must
be a supported aggregate or a bare key reference. This path also accepts `sum` and `avg` on
`numeric` columns, which the ungrouped path rejects. `pgcolumnar.groupagg_max_groups` caps the group count, default
1,000,000. The cap is checked again at execution against the real count. A
plan made before the cap was lowered, or before the table grew past it, does not
error there. A partial node hands its groups to a core `Finalize HashAggregate`
and carries on. A serial node writes its groups to a sort, which spills within
`work_mem`, and merges them at the end. Raising the cap only keeps the query on
the fast path.


## Join runtime filter

The runtime filter wraps a serial inner Hash Join only.
The outer path must be a direct columnar scan.
LEFT, SEMI, ANTI, and CROSS joins are unchanged.
A parallel Hash Join is unchanged.
A covering projection as the outer path is unchanged.
A mixed-type or mixed-collation join still hashes both sides.
It does not attach a key-range skip in those cases.
A build side past the on-disk bloom saturation cap disables Bloom rather than emitting a saturated filter.
Group skip needs the fact table clustered on the join key.
A scattered join key still holds every key in every group.
Bloom rejection still applies in that case.

## Skipping and collation

A pushed-down filter drives chunk-group skipping only when one condition is true.
The collation of the comparison must match the collation of the column. That is
the collation that put the stored minimum and maximum in order. A comparison with
a different collation still operates as a filter, but it does not drive skipping.
The results therefore never depend on the pushdown.

`ALTER COLUMN ... TYPE ... COLLATE` can change a column's collation without a
rewrite of the table. The stored minimum and maximum of that column are then
dropped, and so is its extent. This applies to the table and to its projections.
The scan then does not skip on that column. A rewrite such as `pgcolumnar.vacuum`
builds the bounds again.

A range column follows a different rule, because a range column has no collation
of its own. PostgreSQL records `attcollation` as 0 for it. The ordering comes from
the collation the range TYPE was declared with, which PostgreSQL records in
`pg_range.rngcollation`:

```sql
CREATE TYPE textrange_en AS RANGE (SUBTYPE = text, COLLATION = "en_US.utf8");
```

That declared collation orders the summary the writer stores. The scan compares
under the same one when it decides whether to skip a unit. So the rule above holds
in substance rather than in wording. The comparison and the summary still agree.
They agree on the range type's collation rather than on the column's. The results
never depend on the pushdown either way.

## Rollups over partitioned tables

A rollup's source can be a partitioned table whose partitions are all columnar
(#2112). These limits apply:

- **Untracked partitions are refused.** A heap partition, or a Parquet
  partition attached directly rather than by `pgcolumnar.tier_partition`, makes
  `create_rollup` and `refresh_rollup` refuse (`0A000`).
- **A copied partition is folded twice.** A partition detached, copied into a
  new table and attached again is a new partition to the rollup. Its rows are
  folded again, beside the history the old partition left. No check can see
  this.
- **Partition changes wait for a refresh.** A refresh and `rebase_rollup` each
  lock every partitioned table in the tree until they commit. The lock is
  `SHARE UPDATE EXCLUSIVE`, and sub-partitioned partitions are locked too.
- **Creating one takes more than `SELECT`.** The lock needs `UPDATE`, `DELETE`,
  `TRUNCATE` or `MAINTAIN` on each partitioned table. `MAINTAIN` exists from
  PostgreSQL 17. `create_rollup` refuses a role that may only read the source
  (`42501`).
- **History can cover other partitions' buckets.** A retired partition's whole
  time range becomes history. On a LIST or HASH partitioned source, or once the
  DEFAULT partition is retired, that range overlaps the buckets of partitions
  still attached. A later delete in one of them then makes `refresh_rollup`
  refuse to recompute history until `rebase_rollup` runs.
- **`pgcolumnar.stats` and `pgcolumnar.expire` refuse a partitioned parent**
  (#2337). Call them on each partition.

## Unlogged tables

`CREATE UNLOGGED TABLE ... USING pgcolumnar`, `ALTER TABLE ... SET UNLOGGED` and
`SET LOGGED`, and `ALTER TABLE ... SET ACCESS METHOD pgcolumnar` on an unlogged
heap table all work (#2105). Until then each was refused with `unlogged columnar
tables are not supported`.

The table's own file writes no WAL. Its catalog rows still do: row groups, column
chunks, zone maps and bloom filters are rows of ordinary logged tables in the
`pgcolumnar` schema. We loaded 1,000,000 rows of `(int, md5 text)`. A logged
columnar table wrote 21 MB of WAL. An unlogged one wrote 3.7 MB, all of it for
the catalog rows.

An unlogged columnar table is empty after a crash, or after a standby is
promoted, as any unlogged table is. PostgreSQL replaces its file with the init
fork. The
catalog rows that described the old file survive, because their tables are
logged, but nothing reads them. The init fork names no storage, so the table
reads empty, and its first write moves it to a new storage id. That write deletes
the old catalog rows. It forgets the files that a `dedup` `parallel_copy` loaded
into the table. It also records the table's declared projections again, empty. Until that write, `pgcolumnar.read_projection` returns no rows for a
declared projection. Indexes are unlogged too and come back empty.

As on heap, a physical standby does not receive an unlogged table's rows and
cannot read the table. `ALTER TABLE ... SET TABLESPACE` moves either
kind of table (#2102).

## Statements made only of storage options

An `ALTER TABLE` that changes only pgcolumnar's storage options never reaches
core. pgcolumnar stores those options in `pgcolumnar.options`, not in
`pg_class.reloptions`, so it takes them out of the statement first. When nothing
else is left, its utility hook ends the statement there. Examples of such
options are `compression`, `stripe_row_limit` and `sort_by`.

Three kinds of code then never see the statement:

- **Event triggers:** `ddl_command_start` and `ddl_command_end` do not fire,
  including an extension's own event triggers.
- **Utility hooks loaded before pgcolumnar:** a library listed before
  `pgcolumnar` in `shared_preload_libraries` is not called. Examples are
  pg_stat_statements and pgaudit. Measured with pg_stat_statements on
  PostgreSQL 18: listed first, it records only the statement that also set
  `parallel_workers`; listed after pgcolumnar, it records both.
- **Core's statement execution,** so core's own DDL processing never runs.
  `log_statement = 'ddl'` still logs the statement, because core logs it when
  it parses it, before any hook.

A statement that also changes a core option, such as `parallel_workers`, still
reaches core and every hook. `pgcolumnar.set_options` and
`pgcolumnar.reset_options` are function calls, so no event trigger fires for
them either.

So an audit can miss changes to these options. Since #2477, a table's owner can
make those changes, not only a superuser. To record them:

- set `log_statement = 'ddl'`, which needs no particular load order. It logs an
  `ALTER TABLE` sent by a client. It does not log a call to `set_options` or
  `reset_options`, or an `ALTER TABLE` run inside a function. Measured on
  PostgreSQL 18;
- list pgaudit and other libraries with a utility hook after `pgcolumnar` in
  `shared_preload_libraries`, so their hook runs first;
- log calls to the two functions, for example with pgaudit's `function` class;
- or read `pgcolumnar.options`, which always holds the current values.

The `create_with_options` suite checks the event-trigger part.

## Replication and backup

- Physical replication and physical backups (`pg_basebackup`, snapshots) include
  columnar tables, which are WAL-logged relations.
- `pg_dump` and `pg_restore` handle columnar tables, and the target server must
  have the extension installed and preloaded. The table data, the indexes and the
  per-table options (`pgcolumnar.set_options`) survive the round trip. The
  projection **storage** does not. Its key is an internal storage id, and a
  restore makes a new one. The projection **declaration** does survive, in
  `pgcolumnar.projection_declaration`, which is keyed by relation and stores
  column names. After a restore, run `pgcolumnar.rebuild_projections()` to build
  the projections again from those declarations. A physical backup (`pg_basebackup`) copies the
  cluster bytewise and preserves them.
- A query on a hot standby can be cancelled with SQLSTATE 40001,
  `terminating connection due to conflict with recovery`, as a heap query can
  after a prune (#2440). This happens when its snapshot is older than a rewrite on
  the primary. A later rewrite, or the append after an end truncation, can write
  into a row group's byte range that the old snapshot still sees. Recovery
  first cancels that snapshot, after `max_standby_streaming_delay`. The snapshot
  never reads the new bytes as if they were the old group. With
  `hot_standby_feedback` on, the primary keeps the range until the standby's
  snapshot ends, and nothing is cancelled.
- Logical decoding reads the WAL records of heap tuples. Columnar data reaches
  WAL as full-page images, and those carry no tuple structure. Logical decoding
  therefore does not emit a change to a columnar table, and logical replication
  does not carry it. Use physical replication for columnar tables.

  A decoding slot is not silent about a columnar table, which is the part worth
  knowing before relying on one. The metadata catalog uses ordinary heap tables.
  A slot therefore delivers the inserts and the updates to `pgcolumnar.storage`,
  `pgcolumnar.row_group`, `pgcolumnar.column_chunk`, `pgcolumnar.zone_map` and
  `pgcolumnar.delete_vector` while the writer writes the table. A consumer with a
  subscription to all tables therefore gets a stream of internal records. This
  includes the encoded chunk descriptors, as bytea. It includes none of the rows
  of the table. Filter
  the `pgcolumnar` schema out of any publication.

  pgColumnar enforces this at the publication (#2106). PostgreSQL itself would
  accept a columnar table in a publication. The subscriber's initial table sync
  would copy its rows. Every later INSERT, UPDATE and DELETE would then be
  missing, with no error on either side.

  - Naming a columnar table in `CREATE PUBLICATION ... FOR TABLE`,
    `ALTER PUBLICATION ... ADD TABLE` or `ALTER PUBLICATION ... SET TABLE` is
    refused with SQLSTATE 0A000, `cannot add relation "t" to publication`. The
    same holds for a partitioned table with a columnar partition. It also holds
    for an inheritance parent with a columnar child, unless the parent is named
    with `ONLY`. The error's detail names the columnar table.
  - `FOR ALL TABLES` and `FOR TABLES IN SCHEMA` (including
    `ALTER PUBLICATION ... ADD TABLES IN SCHEMA`) are accepted with a WARNING
    that names each columnar table the statement brought in. Refusing them would
    make `FOR ALL TABLES` unusable in any database that holds one columnar
    table. `FOR ALL TABLES` also warns that it covers the tables of the
    `pgcolumnar` catalog, which PostgreSQL before 19 cannot exclude from it.
  - Removing a table with `ALTER PUBLICATION ... DROP TABLE` is never refused.

  Two routes still put a columnar table into a publication without any notice.
  The first is to create the table after a `FOR ALL TABLES` or
  `FOR TABLES IN SCHEMA` publication that covers it. The second is to convert a
  table that is already published with
  `ALTER TABLE ... SET ACCESS METHOD pgcolumnar`. Check
  `pg_publication_tables` after either. A publication that an earlier version
  accepted keeps its columnar members; drop them with
  `ALTER PUBLICATION ... DROP TABLE`. A plain dump of such a publication
  replays its `ALTER PUBLICATION ... ADD TABLE` for the columnar table, which
  now fails, while `pg_upgrade` skips the check (`test/pg_upgrade.sh` holds
  that).

  A columnar table can be the **target** of logical replication. Inserts, updates and
  deletes all apply (#2095). A heap table on the publisher can therefore be mirrored
  into a columnar table on the subscriber.

  **This is a decision and not an open item.** pgColumnar uses only the WAL
  mechanisms and record types that PostgreSQL already defines. A decodable
  change for a columnar write needs a record type that carries tuple structure
  for columnar data. That is a new WAL semantic. It is therefore out of scope,
  by the same rule that keeps the extension installable on a stock server.

  The supported way to feed a change consumer is a heap capture table written
  by a row trigger. It is documented in
  [capture changes for replication or CDC](user-guide.md#capture-changes-for-replication-or-cdc).
  Tests pin both halves. `test/logical_decoding_source.sh` asserts that a
  columnar table emits nothing. `test/logical_decoding_cdc_recipe.sh` asserts
  that the capture recipe works and decodes.

  To capture changes from a columnar table today, use a row trigger that writes
  to a heap table and decode that. The recipe is in
  [user-guide.md](user-guide.md#capture-changes-for-replication-or-cdc).

## Import and export type coverage

The import and export functions require the `pg_read_server_files` or
`pg_write_server_files` role, which superusers hold, and run on little-endian
hosts.
They support one-dimensional arrays and composite types built from the scalar
types below, with nulls at every level. Multi-dimensional arrays and types not
listed are rejected.
`read_parquet`, `import_parquet` and the `pgcolumnar_parquet` foreign table
cannot read a file that holds a list of lists or a list of maps. They fail with
SQLSTATE 42804, even for a query that does not use that column. Such a column
has two repeated levels, and a one-dimensional array holds only one, so a read
would lose the inner lists. Declaring it as a scalar fails too (#1917).
`read_parquet` and the foreign table bind by name, so leave the column out of
the list to read the others (#2109). `import_parquet`, and a read with `match_by 'position'`, bind every column by
position, so they cannot leave it out. For those, rewrite the file without that
column, for example with pyarrow.
`import_arrow` refuses a list of lists or a list of maps for an array column
too. The error has SQLSTATE 42804 and names the column (#1932).
`import_arrow` does not read some Arrow layouts, at any depth. They are a
fixed-size list, a list view, a large list view, a union, an interval and a
null-type column. Each is refused with SQLSTATE 42804, and the message names
the column and the Arrow type. It does read a large string, a large binary, a
large list, a string view, a binary view and a run-end encoded column (#2119).
To import a column of an unread layout, convert it first, for example with
pyarrow. Cast a list view or a fixed-size list to a list, and an interval to a
string.
`import_arrow` reads an Arrow column only into a column of the same type family.
For example, it refuses a float64 for a `bigint` column and a string for a
`bigint` column, with SQLSTATE 42804 (#2082). It does not convert the values.
It reads four pairings across families. A signed int64 reads into `timestamp`
or `timestamptz` as microseconds since 1970-01-01. A duration reads into
`bigint` as its count; the unit is not stored. A string reads into `bytea`.
A binary reads into `text`, `varchar`, `json` and `jsonb`. It also reads into a
`numeric` declared without a precision or with one above 38, but not into a
`numeric(p,s)` with `p` up to 38.
A decimal reads only into a `numeric(p,s)` with `p` up to 38. `import_arrow`
refuses a decimal for a `numeric` declared without a precision or with one
above 38, with SQLSTATE 42804. To import such a column, declare the target
as `numeric(p,s)` with `p` up to 38, or cast the column to string first.
`import_arrow` reads an Arrow body compressed with LZ4 or ZSTD only when the
extension was built with that library. Without it, a file compressed with
that codec is refused with SQLSTATE 0A000, and the message names the codec
(#2117). To import such a file, rewrite it with `compression='uncompressed'`,
or build the extension with the library.
`import_arrow` and `read_arrow` fetch an Arrow file from object storage whole,
into memory, before they read it (#2121). An object larger than 1 GB is refused
with SQLSTATE 54000 before it is fetched. Copy a larger file to the server and
read it from a local path, which is read as it goes. `read_arrow` binds its
column definition list by position only, with exactly as many columns as the
file has fields; it cannot skip a field.

| Type | Arrow export | Parquet export | Arrow import | Parquet import |
| --- | --- | --- | --- | --- |
| `int2`, `int4`, `int8` | yes | yes | yes | yes |
| `float4`, `float8` | yes | yes | yes | yes |
| `bool` | yes | yes | yes | yes |
| `text`, `varchar` | yes | yes | yes | yes |
| `bytea` | yes | yes | yes | yes |
| `date`, `time`, `timestamp`, `timestamptz` | yes | yes | yes | yes |
| `uuid` | yes | yes | yes | yes |
| `numeric` | yes | yes (DECIMAL for `numeric(p,s)`, `p` <= 38; otherwise text) | yes (decimal into `numeric(p,s)`, `p` <= 38) | yes (DECIMAL, UINT_64, or text) |
| `json`, `jsonb` | yes | yes (text) | yes | yes (text) |
| one-dimensional array of the above | yes | yes | yes | yes |
| composite of the above | yes | yes | yes | yes |

The reader imports `uuid` from a fixed-length binary column of 16 bytes. It
refuses `uuid` over a fixed-length column of any other width. It imports
`bytea` from a binary column of variable or fixed length. Iceberg writes
`fixed(L)` as a fixed-length column. `parquet_schema` reports one as
`bytea`, or as `uuid` when it is 16 bytes wide. A `FLOAT16` column, a
half-precision float on a 2-byte fixed-length column, imports into `real` or
`double precision`, and `parquet_schema` reports it as `real`. Each value converts
exactly: `real` holds every half-precision value, including subnormals, both
zeros, both infinities and NaN. The column still imports into `bytea` as its two
raw bytes, little-endian. Any other type, such as `integer`, is refused with
SQLSTATE 42804. pgColumnar does not
write `FLOAT16`: it exports `real` as FLOAT. It imports `numeric` from a
DECIMAL column with a precision up to 38. That column holds big-endian
bytes, of fixed or variable length. The reader also imports `numeric` from
an INT32 or an INT64 that holds the unscaled integer. Writers use that form
for a small precision.

An unsigned Parquet integer reads as the value it stores. A `UINT_32` column reads
into `bigint`, and a `UINT_64` column reads into `numeric`, the types that hold its
whole range. `parquet_schema` advises those two types. A narrower type is allowed
too. A value that does not fit it raises `value out of range` (SQLSTATE 22003).
Examples are 2^31 or more read into `integer`, and 2^63 or more read into `bigint`.
`UINT_8` and `UINT_16` read into `integer`, and into `smallint` while each value
fits.

`numeric`, `json` and `jsonb` round-trip through Parquet in every form (#2114).
The exporter writes DECIMAL only for a column that you declare as
`numeric(p,s)`, with `p` up to 38. It writes a `numeric` column with no
precision as text, and a column with `p` above 38 too. A DECIMAL holds at most
38 digits, and no `NaN` or infinity. It writes `json` and
`jsonb` as text. The reader parses a text column into `numeric`, `json` or
`jsonb` with the type's input function, as a cast from `text` does. So an
unconstrained `numeric` comes back exactly, `NaN`, `Infinity` and `-Infinity`
included, `json` keeps its text, and `jsonb` comes back equal. A declared
`numeric(p,s)` rounds a text value as the cast does. A value that is not one of
the type raises SQLSTATE 22P02. pyarrow and other tools read these columns as
strings. Arrow export and import carry `numeric` in either form, and both JSON
types.

`export_arrow` refuses a `timestamp` or `timestamptz` after
294247-01-10 04:00:54.775807. Arrow stores a timestamp as 64-bit microseconds since
1970-01-01, and that is the last value it holds. PostgreSQL timestamps run to
294276-12-31. The export fails with `out of range for an Arrow timestamp`
(SQLSTATE 22008), names the table column, and writes no file. For a value
inside an array or composite column, it names that column, not the array element
or the field. It also refuses `infinity` and `-infinity`, as described below.

`export_parquet` refuses the same values, for the same reason: Parquet also
stores a timestamp as 64-bit microseconds since 1970-01-01. The export fails
with `out of range for a Parquet timestamp` (SQLSTATE 22008), names the table
column, and writes no file.
`parallel_export_parquet` and `tier_partition` write through the same code and
fail the same way. `tier_partition` then leaves the partition as it was.

`export_parquet` also refuses a value that Parquet cannot represent (#2078):

- `infinity` or `-infinity` in a `date`, `timestamp` or `timestamptz` column.
  Parquet stores a date as a count of days and a timestamp as a count of
  microseconds since 1970-01-01, with no infinity. The error is SQLSTATE 22008,
  for example `columnar: a value in column "valid_until" is infinity, which a
  Parquet timestamp cannot represent`.
- `NaN` in a `numeric(p,s)` column with `p` up to 38, which is written as a
  Parquet DECIMAL. A DECIMAL has no NaN. The error is SQLSTATE 0A000, `... is
  NaN, which a Parquet decimal cannot represent`. A `numeric(p,s)` cannot hold
  `Infinity`, so NaN is the only such value.

The error names the table column, also for an element of an array column or a
field of a composite column, and gives the value. No file is written.
`parallel_export_parquet` and `tier_partition` fail the same way, and
`tier_partition` leaves the partition as it was. Before #2078 the export wrote
each of these values as NULL with no message. `tier_partition` then committed
the move, because it checks only the row count, and the values were lost.

Replace such a value before the export, for example with NULL or a far-off
date, if that is what you want. Writing PostgreSQL's own sentinel instead would
give other readers an ordinary, far-off date, so the export does not.

Some special values do round-trip. `NaN`, `Infinity`, `-Infinity` and `-0`
do in `real` and `double precision`. An unconstrained `numeric` keeps `NaN`,
`Infinity` and `-Infinity` too. It is written as text and reads back into
`numeric` (#2114). The first and last finite
`date`, and the first finite `timestamp`, round-trip too. The last finite
timestamp that Parquet holds is 294247-01-10 04:00:54.775807 (see above).

`export_arrow` refuses the same values, for the same reason (#2294). Arrow
stores a `date32` as a count of days since 1970-01-01. It stores a timestamp as
a count of microseconds since then. Neither has an infinity, and a `decimal128`
has no NaN. The errors name Arrow instead of Parquet. A date or timestamp
raises SQLSTATE 22008, for example `columnar: a value in column "valid_until"
is infinity, which an Arrow timestamp cannot represent`. A decimal raises
SQLSTATE 0A000, `... is NaN, which an Arrow decimal cannot represent`. The error names the table column, also for an array
element or a composite field, and no file is written. Before #2294 the export
wrote each of these values as NULL with no message. The same special values
round-trip through `export_arrow` and `import_arrow`. An unconstrained
`numeric` is written as text there too, and `import_arrow` reads it back into
a `numeric` column.

## Write size limits

A row group holds at most `stripe_row_limit` rows, and at most 256 MiB of values
summed over its columns (#2071). Before a row would take the row group past
256 MiB, the writer writes the row group and starts a new one. Wide rows therefore
make row groups with fewer rows than `stripe_row_limit`. For example, 150000 rows
of one 8 KB text column make five row groups, not one. A row larger than 256 MiB
goes in a row group of its own.

A single row may take at most 1056964608 bytes (1 GiB less 16 MiB), summed over
its values (#2178). Each value counts at its uncompressed size with a 4-byte header,
for `text` or `bytea` its `octet_length` plus 4, however small heap stores it. A
value may take at most half that, 528482304 bytes, if its column's zone map keeps
a minimum and a maximum. The zone map stores the value twice. Any type with a btree
ordering keeps them, such as `text`, `bytea` or `jsonb`. A row past either limit is
refused before anything is written, with SQLSTATE 54000 (`program_limit_exceeded`):

```
ERROR:  row is too big for pgcolumnar table "t": size 1200000024, maximum size 1056964608
DETAIL:  The size counts each value uncompressed. The largest value is in column "b1", 200000004 bytes.
HINT:  Store the largest values in a heap table, or split the row across tables.

ERROR:  value in column "doc" of pgcolumnar table "t" is too big: size 629145604, maximum size 528482304
```

Heap can hold such a row, because it TOASTs each value on its own, for example six
200 MB `bytea` values. pgcolumnar stores values inline and builds one row group's
column chunks in one buffer, and PostgreSQL caps a buffer at 1 GiB. Before #2178,
copying such a row failed partway through its write with `string buffer exceeds
maximum allowed length (1073741823 bytes)` or `invalid memory alloc request size`,
or the backend was killed for memory first. A row that compressed well could load,
at a cost of many times its size in memory: 17 GiB for a 1.3 GB row. It is refused
now too. The refusal ends only the statement: after `ROLLBACK TO SAVEPOINT` the
transaction carries on, and nothing of the row is left. A row under the limits can
still need several times its size in memory to write.

The limits hold for every write, rewrites included. Only a row that compressed well
can have been stored past the row limit before #2178. Such a row now stops a rewrite
of its table (`pgcolumnar.vacuum`, `vacuum_sorted`, `recluster`) with the same error.

The 256 MiB is counted before compression, so it holds even for values that
compress to almost nothing. It is not a setting.

Before #2071, a load failed once one column's values in one row group passed
1 GiB, with PostgreSQL's error `string buffer exceeds maximum allowed length
(1073741823 bytes)`. With the default limits, that was a column averaging more
than about 7 KB per row. Lowering `stripe_row_limit` and `chunk_group_row_limit`
is no longer needed for such rows.

### A column type's support function that reads the table being written

The writer calls a column type's own support functions while a row goes into
the write buffer, and while the buffer is written out. These are the hash
function for the per-chunk bloom filter, and the comparison function for the
chunk's minimum and maximum. No flush may touch a buffer in the middle of such
a change (#2486). So when one of those functions runs a query, that query reads
the table without the rows its own statement has buffered so far. Heap
differs. A hash index on the same type calls the same function after each row
is in, and the function's query sees every row so far. Only a support function
that reads the very table being written can observe this. The statement's rows
are all there once it ends. A support function that writes to that table is
refused with SQLSTATE 55000.

## Export size limits

`export_parquet`, `export_arrow` and `parallel_export_parquet` write a table of any
total size. They cap the bytes they buffer for one Parquet row group or Arrow record
batch at `pgcolumnar.export_group_bytes`, 256 MiB by default. A row that would pass
the cap starts a new group. A row larger than the cap goes in a group of its own.

The writers count each row in the form they write it, not the form PostgreSQL
stores it. An unconstrained `numeric` and a `jsonb` are written as text. The text
can be far longer than the stored value: `1e100000` stores in a few bytes but is
written as 100001 digits.

One row can still fail an export. PostgreSQL caps one buffer at 1 GiB. An Arrow
record batch is one buffer, so a row whose written form passes about 1 GiB fails. In
Parquet each column has its own buffer, so a row fails when one of its columns, as
written, passes about 1 GiB. The export then stops with PostgreSQL's error
`string buffer exceeds maximum allowed length (1073741823 bytes)`. pgColumnar does
not raise an error of its own for this case.

A remote export holds one multipart part in memory. `pgcolumnar.objstore_part_size`
is at most 512 MiB, because PostgreSQL caps one allocation at 1 GiB. S3 sets its own
limits, which pgColumnar checks before it uploads past them:

- Each part but the last must be at least 5 MiB. Against AWS S3, Google Cloud Storage
  and Cloudflare R2, a smaller part size is refused with `22023`. The test suites use smaller parts
  against a local test server; against S3, keep the setting at `0` (8 MiB) or at
  5242880 and above.
- An upload holds at most 10000 parts. An export that needs more is refused with
  `54000`. At the default 8 MiB part, that is an object
  of about 78 GiB. Raise the part size for a larger export.

## Compression codecs

For the native table format, `lz4` and `zstd` are available only when the
extension was built with the corresponding system libraries. When the build does not
include a codec, a request for it uses a codec that the build does include.
`pglz` and `none` are always available.

When reading external Parquet files, the reader decodes uncompressed, Snappy,
GZIP, ZSTD, LZ4_RAW, and BROTLI pages. GZIP needs a build with zlib. ZSTD and
LZ4_RAW need the same libraries as the native codecs. BROTLI needs libbrotlidec
(#2124). LZO and the deprecated Hadoop-framed LZ4 (codec 5, as distinct from
LZ4_RAW) are not read. A column the query reads whose codec the build cannot
decode is refused with SQLSTATE 0A000. The message names the file, the column
and the codec, for example `Parquet file "/data/t.parquet" column "s" is
compressed with LZO, which this build cannot decode`. A column the query does not read is not checked. So the Parquet foreign
table can still read the other columns of such a file (#2124). `read_parquet`
and `import_parquet` read every column they declare, so a declared column in
such a codec is refused.

`export_parquet` and `parallel_export_parquet` write the same five codecs
(#2116). Snappy, the default, is part of every build. GZIP, ZSTD and LZ4_RAW need
the same libraries as the reader. A request for one that the build lacks is
refused with SQLSTATE 0A000. It is not written in another codec.

The reader decodes these value encodings, in DATA_PAGE (v1) and DATA_PAGE_V2
pages (#2125):

- PLAIN, and PLAIN_DICTIONARY or RLE_DICTIONARY with a dictionary page.
- RLE, for BOOLEAN columns.
- DELTA_BINARY_PACKED, for INT32 and INT64 columns.
- DELTA_LENGTH_BYTE_ARRAY, for BYTE_ARRAY columns.
- DELTA_BYTE_ARRAY, for BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY columns.
- BYTE_STREAM_SPLIT, for FLOAT, DOUBLE, INT32, INT64 and FIXED_LEN_BYTE_ARRAY
  columns.

DuckDB writes the DELTA encodings and BYTE_STREAM_SPLIT when you set
`parquet_version 'v2'`. pyarrow writes them when you ask for them. A page in an
encoding that is not listed, such as the deprecated BIT_PACKED, is refused with
SQLSTATE 0A000. The message names the encoding, and the detail names the column
and the row group. The reader refuses a page whose encoded values are malformed as
corrupt, with SQLSTATE XX001. It refuses a page whose encoding does not apply to
the column's physical type in the same way. The detail gives the reason.

## Reading external Parquet

The read-in-place surface (`read_parquet`, `parquet_schema`, and the
`pgcolumnar_parquet` foreign-data wrapper) has these limits:

- Reads require the `pg_read_server_files` role, which superusers hold, and run on
  little-endian hosts, as import and export do, since they read a server-side path. A file from a different source is input
  without trust, and the parser for it is code that this project wrote. Refer to
  Security in the administration guide for the trust boundary and the risk that
  stays. Issue #214 tracks the fuzzing.
- A `path` that is a directory reads the `*.parquet` files at any depth below
  it, descending into subdirectories. The reader skips each entry whose name starts
  with `_` or `.`, and it does this for directories and for files. Spark and Hive
  write names of that form, such as `_SUCCESS` beside the data and the output of
  a task in progress under `_temporary`. The reader still reads a path that you
  name directly, whatever its name is. The reader does not go into a directory
  that it reaches through a symbolic link. A link to a parent would make the walk
  continue without end. It does follow a symbolic link to a file. Nesting deeper than 32 levels raises rather than reading part of the
  tree.
- A glob over local files is refused with SQLSTATE 54000 when the directories it
  walks hold more than about 1,000,000 names in all. The count includes names that
  do not match. Read such a tree as a directory instead. Refer to
  [Glob patterns too large to match](sql-reference.md#glob-patterns-too-large-to-match).
- Hive-style partition columns are declared through the foreign table's
  `partition_columns` option, or inferred from the path with
  `hive_partitioning` (#2107): the foreign table option, or
  `read_parquet(path, hive_partitioning => true)`. Inference is off by default.
  It infers only declared columns, so the query's column list still names every
  partition column. `read_parquet` sees no predicate, so it does not prune files.
  A file column with a partition key's name is refused, not overridden by the
  path. The reader takes a value from the directory name,
  after it decodes the percent escapes. A value written as `a%3Db` therefore
  reads as `a=b`. Hive and Spark write `__HIVE_DEFAULT_PARTITION__` as the marker
  for a null partition value, and the reader gives NULL for it, not that string.
  A file must carry a directory component for each declared column. If it does
  not, the reader raises an error. It does not give rows with nulls in the
  partition columns.
- The reader takes the partition values only from the directory components
  between the declared path and the file. For a glob, the path is the part before
  the directory that holds the first glob character. A component above the path
  does not set a column. A file whose own name has the form `col=value` does not set one
  either.
- A predicate that reads only partition columns prunes files, unless it contains
  a volatile function. Pruning decides a clause one time for each file. That
  matches the decision that the executor would make for each row, but only when
  the clause depends on the partition values alone. A volatile call does not meet
  that condition. The reader therefore leaves such a clause to the
  executor and prunes nothing. Stable and immutable functions still prune.
- `parquet_schema` describes the first file of a directory or glob, assuming the
  set is uniform. The read paths still bind every file against the declared
  columns, so a mismatched file raises rather than returning wrong rows. The
  error's DETAIL names the file.
- A `TIMESTAMP` column with nanosecond precision is advised as `bigint`, which is
  exact; declaring it `timestamp` reads it with the sub-microsecond digits
  truncated.
- A legacy `INT96` timestamp reads into `timestamp with time zone` or `timestamp`
  only. Its nanosecond digits are rounded down to whole microseconds. A row group
  of an `INT96` column is never skipped by its statistics, because the format
  defines no order for them.
- The reader takes every `INT96` value as an instant in UTC, as Spark and Hive
  write it. Impala writes `INT96` as wall time with no time zone by default, so
  an Impala file reads shifted. Read into `timestamp`, its values move by the
  session time zone's offset. Read into `timestamp with time zone`, they are taken
  as UTC instants. With the session time zone set to `UTC`, `timestamp` gets the
  wall time Impala wrote. No real Impala file has been tested.
- The reader checks that each column's `repetition_type` is REQUIRED, OPTIONAL or
  REPEATED, and that the row groups add up to the footer's row count. It also
  checks each level histogram against the schema, when the file has one. A file
  without level histograms whose schema marks a column REQUIRED, while its pages
  carry definition levels, still reads wrong values without an error. pyarrow 23
  and 26 write the histograms by default.
- The reader refuses a schema element whose `num_children` is negative or wider
  than a 32-bit integer, with SQLSTATE XX001 (#1921). `parquet_schema` refuses it
  too. It used to return the columns before that element and drop the rest
  without an error.
- The reader refuses a schema element that has no `name`, a field the format
  requires, with SQLSTATE 0A000.
- The reader checks that each compressed page decompresses to the size its page
  header declares (#1910). A page that does not is refused with SQLSTATE XX001.
  Before, the reader did not check a Snappy page's size, so a corrupt Snappy page
  could read wrong values without an error. One case is not checked. When the
  header declares a size of 0, the reader does not decompress a GZIP, ZSTD or
  LZ4_RAW page and takes it as empty. A page that holds values is then refused
  later, when its values are missing. An uncompressed page is not refused when its two header
  sizes differ, in a v1 or a v2 page. The reader reads the bytes the page holds,
  as pyarrow does.
- The reader checks the Thrift type of each required i32 field of a page header,
  and of the page's own header struct (#1935). A field of the wrong type is
  refused with SQLSTATE XX001, as pyarrow refuses it. Optional fields follow
  Thrift's rule instead: one of the wrong type is skipped. So a v2 page's
  `is_compressed` field of the wrong type is skipped, and the page is read as
  compressed, as pyarrow does. pgColumnar refuses a wrong-typed header struct
  even where pyarrow skips it. That differs from pyarrow only for a page that
  carries a second, wrong-typed header struct as well as its own. Then pgColumnar
  refuses a page that pyarrow might read. The footer is not checked this way: the
  reader still reads a footer field by its id alone.
- The reader reads a data page that holds no values (#2077). It decodes the page
  like any other, so it reads such a page where pyarrow 23 reads it and refuses
  it where pyarrow refuses it. For example, a v1 page of a nullable column with
  no body is refused, because it has no definition-level length. The reader also
  refuses a data page whose DataPageHeader is missing, empty, or has no
  `num_values`, and a data page with a negative `num_values`. For a DATA_PAGE_V2
  with no header at all, this is stricter than pyarrow 23, which reads the page
  as empty and drops its values. A page's count comes only from the header
  struct of its own type. A DATA_PAGE uses its DataPageHeader, a DATA_PAGE_V2
  its DataPageHeaderV2, and a dictionary page its DictionaryPageHeader. A struct
  of another type in the same header is ignored. A data page that
  carries only a struct of another type is refused, where pyarrow 23 reads it as
  empty. A header that carries the page's own struct twice is refused. pyarrow 23
  reads such a page when the second struct is complete. A struct that gives its
  own `num_values` twice is refused too, whatever its last value, where pyarrow
  23 keeps the last value. A page header with a Thrift field id outside the
  int16 range is refused as corrupt. pyarrow 23 narrows such an id
  to 16 bits, so 65537 reads as field 1.
  The reader refuses more than 16 pages with no values in a row in one column
  chunk, DATA_PAGE and DATA_PAGE_V2 alike. A dictionary page does not end a run.
  An INDEX_PAGE, or a page type the reader
  does not know, counts as a page with no values and is stepped over. These
  refusals raise SQLSTATE XX001. The run limit stops a crafted file from making
  the reader walk a large area a few bytes at a time. In the files tested,
  pyarrow wrote at most one empty page in a row. pyarrow 23 itself stops reading
  a chunk at a run of two or more empty data pages.
- The reader reads a file in parts and does not load the whole file. It holds the
  footer for the length of the scan. It reads the pages one at a time. Peak memory for the
  raw file data is one page, not one file, so file size is not a limit. What does
  increase with the data is the decoded form of one row group, for the columns
  that the query reads. The reader decodes a row group before it produces the rows
  of that group. A file
  written with larger row groups therefore costs more memory than the same data
  written with smaller ones.
- The column definition list, or a foreign table's column list, binds by name
  (#2109). A name matches a top-level column, or a nested column by its dotted
  path. A composite binds a whole struct, and its fields must name the struct's
  leaf columns in order. A composite over part of a struct, or over leaves of two structs, needs
  `match_by 'position'`. There the list must cover every leaf column in the
  file, and a shorter list is an error rather than a projection.
  Names are compared byte for byte, or with ASCII case folded under
  `match_by 'name_ci'`, never with Unicode case folding.
- An object-storage URL cannot name its host as an IPv6 literal, such as
  `http://[::1]:9000/key`. The reader refuses it with SQLSTATE 0A000. Name the
  endpoint by a host name or an IPv4 address.
- An `s3://` key that contains `*`, `?` or `[` costs a listing of its prefix
  before the read, even when it names one object. The reader looks for an object
  with exactly that key first, and matches the key as a pattern only when none
  exists.
- A remote read is pinned to one version of the object by the ETag of its first
  HEAD. The reader cannot pin the read when the server sends no ETag, only a weak
  one (`W/"..."`), or one longer than 79 characters. That count includes the
  ETag's two quote marks. If such an object is overwritten during the read, the
  query can return rows from both versions without an error. Garage v2.1.0 sends
  a strong ETag; we tested it. Amazon S3
  documents a strong ETag, but we have not tested against it.
  The reader still checks the total length in each 206 `Content-Range`. When it
  differs from the length the HEAD gave, the query fails. The query also fails
  when a GET for bytes inside that length gets 416, because the object shrank. An overwrite that keeps
  the length is not caught.
- The reader treats a changed ETag as a changed object. Some servers send a
  different ETag for the same bytes on different requests. Nodes behind a load
  balancer can do this when each node builds the ETag from its own file time. A read
  from such a server fails with `changed while it was being read`, and running
  the statement again can fail the same way. Set `pgcolumnar.objstore_pin_reads`
  to `off` for such a server (#1866). The read is then not pinned. If another
  client overwrites the object during the read and keeps its length, the query
  can return rows from both versions without an error. The length check stays on.
- The reader pins by version id only when the HEAD sends `x-amz-version-id`
  (#1867). It ignores the id `null`, which S3 gives an object written while
  versioning was off. A GET that names a version needs the
  `s3:GetObjectVersion` permission, and `s3:GetObject` alone is not enough. When
  the store answers such a GET with 403, the reader asks again without the
  version and keeps `If-Match`. That read is then pinned by ETag alone. We tested
  the version pin and the 403 fallback against the suite's fixture server only. Garage v2.1.0 sends no `x-amz-version-id`, so a read from Garage
  is pinned by ETag alone.
- The pin also covers later reads of the same object in a statement (#1894).
  Two reads of one object in a statement, such as a self-join, read the
  version the first read opened. When the store names no version, the second
  read fails with `changed while it was being read` if the ETag or the length
  changed between the two reads. When the first read got no strong ETag (a
  weak one, or one longer than 79 characters), the second read compares only
  the length. An overwrite of the same length then goes unnoticed, and the
  statement can return rows from both versions.
- "The same object" means the same endpoint host, port and path. One
  `s3://` URL on two foreign servers with different endpoints names two
  objects, and each read gets its own pin.
- The pin lasts one top-level statement, so the next statement reads the
  object as it is then. That holds inside one transaction too. It also holds
  when one query string has several statements, such as
  `psql -c 'SELECT ...; SELECT ...'`. The queries that a function or a `DO`
  block runs are part of the statement that runs them, so they share its pin.
  A statement that writes the object drops its pin, so a later read in that
  statement reads the new object. The pin needs `pgcolumnar.objstore_pin_reads`
  on.

### Row-group skipping

Row-group skipping is narrower than the general statement that a group is skipped
when its statistics exclude the predicate. A scan that skips nothing still returns
correct rows; these are the conditions under which it can skip at all:

- The clause must be `column op constant` with a btree comparison operator,
  `column IN (constants)`, or `column IS [NOT] NULL`. A parameterized qual, such
  as one inside a PL/pgSQL function or a generic plan from `PREPARE`, does not
  drive skipping. This is deliberate: the skip set is computed once when the
  scan starts and reused across rescans.
- The column must be a top-level column that is not a list, a map or a
  composite.
- To skip by its minimum and maximum, a column must be stored as a Parquet
  INT32, INT64, FLOAT, or DOUBLE. A byte array read as `text`, `varchar` or
  `bytea` skips too. uuid and boolean columns are filtered but never skipped by their
  bounds. A `numeric` column follows its storage: one written as an INT32 or
  INT64 DECIMAL does skip, one written as a byte-array DECIMAL does not.
- A byte array's bounds are compared as bytes, which is the order Parquet
  defines for them. So `text` equality skips only under a deterministic
  collation. `<`, `<=`, `>` and `>=` skip only under the `C` (or `POSIX`)
  collation, or with the `text_pattern_ops` operators such as `~<~`. Under any
  other collation 'a' sorts before 'B' while the bytes put 'B' first, so the
  bounds would not bound the rows. A `varchar(n)` column does not skip.
- A byte array's bounds are used only under three conditions. The file names
  the column's order (`column_orders`). The bounds are the current `min_value`
  and `max_value` fields. The writer did not flag them inexact. Old writers compared the
  deprecated `min` and `max` as signed bytes, and a truncated maximum is below the
  values it was cut from.
- `IS NULL` skips a row group whose null count is 0, and any row group of a
  `REQUIRED` column. `IS NOT NULL` and every comparison skip a row group that
  holds only NULLs.
- The constant may be of another type in the operator's family. So
  `bigint_col > 5` skips, though `5` is an `int4`. So do `real_col < 0.4` and
  `ts >= DATE '2026-01-01'` on a `timestamp` column. A comparison that casts the
  column instead does not skip. An example is `bigint_col < 5.0`, where `5.0` is a
  `numeric`. A `timestamp` column compared with a `timestamptz` constant does not
  skip either. The comparison turns each wall time into an instant in the session's
  time zone. Across a spring-forward gap that does not keep their order, so the
  statistics would not bound the rows.
- The row group's statistics must carry both a minimum and a maximum, and the
  interval must not be inverted. A corrupt file can carry an inverted interval,
  and so can an old writer that ordered an unsigned column's statistics as
  signed. The reader does not skip on such an interval. A minimum or maximum
  that does not fit the column's declared type also turns skipping off for that
  row group.
- The column's type modifier must not be able to change a value, because the
  statistics hold the stored values, not the values the scan returns. A
  `numeric(p,s)` column does not skip when its scale `s` differs from the file's
  DECIMAL scale. Nor does it skip when its precision `p` is below the file's.
  For example, `numeric(18,1)` reads a stored 99.99 as 100.0, above the group's
  stored maximum. A `timestamp(p)`, `timestamptz(p)` or `time(p)` column with `p`
  below 6 does not skip either, because it rounds the stored microseconds. A column
  with no type modifier, `timestamp(6)`, and `numeric(p,s)` with the file's scale
  and at least its precision still skip.

The `Row Groups Skipped` counter in `EXPLAIN ANALYZE` reports what was actually
skipped.

#### Bloom filters

A file can carry a split-block bloom filter for each column chunk. For an
equality or `IN` clause, the reader reads the filter of each row group that the
bounds did not exclude. It skips the row group when the filter holds none of the
clause's values. `EXPLAIN ANALYZE` then prints `Row Groups Skipped by Bloom
Filter`, the part of `Row Groups Skipped` that only a filter excluded. It is
printed only when a filter was read.

- The filter is used for `text`, `varchar` and `bytea`, under the collation rules
  above for equality. It is used for `integer` and `bigint` stored as INT32 or
  INT64, and for `date`. It is used for `timestamp` and `timestamp with time
  zone` stored in micro or milliseconds of the same kind. A floating-point column never uses it: -0 and +0
  are equal and hash apart. An unsigned column, a DECIMAL and a column with a type
  modifier that can change a value do not use it either.
- An `integer` column compared with a `bigint` constant beyond its range does not
  read the filter.
- A filter is not read when it lies outside the file's body or is larger than
  16 MB. Nor is one that is not a whole number of 32-byte blocks, or that names
  another algorithm, hash or compression than the specification's. The row group is then read as if it had no
  filter.

pyarrow 23 does not write bloom filters. DuckDB writes them for columns it
dictionary-encodes.

#### The page index

A file can carry a column index (each page's bounds and null count) and an offset
index (where each page starts and its first row). pyarrow writes both with
`write_page_index=True`. When a clause's column has both, the reader drops each
page whose bounds exclude the clause, under the same rules as a row group. It
then decodes, in every column the query reads, only the pages that hold a row no
clause excluded. Rows of a skipped page are never returned, and the scan still
rechecks every clause on the rows it does return. `EXPLAIN ANALYZE` prints
`Pages Skipped`, the data pages not decoded over every decoded column, when a
page index was read.

- Pages are skipped only when every column the query reads is a top-level scalar
  column. A list, map or composite column in the query turns it off for the scan.
- Each page is checked against the offset index as it is reached: where it
  starts, the row it starts at, and its row count. At the first disagreement the
  row group is decoded again from its start with no page skipped. An offset
  index is not read when its pages do not start at row 0, do not ascend, or lie
  outside the column chunk. A column index is not read when its lists do not
  have one entry per page.
- A skipped page's bytes are not decompressed or decoded. A remote file still
  reads its column chunks in one request each, so the page index saves work on
  the server and not requests.

From 1.0-alpha3, `pgcolumnar.export_parquet` writes per-row-group statistics, so
a file pgColumnar wrote can be skipped. Two limits apply to what those files
carry:

- Bounds are written for the columns stored as INT32, INT64, FLOAT or DOUBLE:
  `smallint`, `integer`, `bigint`, `real`, `double precision`, `date`, `time`,
  `timestamp` and `timestamp with time zone`. A `text`, `bytea`, `uuid`,
  `boolean` or byte-array `numeric` column carries a null count and no bounds. A
  comparison on one of those filters, but it never skips by bounds. The reader
  can skip on the bounds of a `text` or `bytea` column that another writer
  wrote. `IS NULL` can skip by the null count.
- The export writes no bloom filter and no page index.
- A file exported by 1.0-alpha2 or earlier carries no statistics. Nothing
  rewrites it in place. Export it again to make it skippable.

This exporter writes a `numeric(p,s)` with `p` up to 38 as a byte-array DECIMAL, and any
other `numeric` as text. So a `numeric`
column in a file we wrote never skips. Another writer may store the same column
as an INT32 or INT64 DECIMAL, which does skip.

## Reading Apache Iceberg

The Iceberg read surface is `iceberg_scan`, `iceberg_data_files`, the
`pgcolumnar_iceberg` foreign-data wrapper, and the REST catalog client. It reads a
table at its current snapshot, or at one chosen by id, time, branch or tag. It has
these limits:

- The metadata, manifests, and manifest lists are written by whoever authored the
  table. They are input without trust, parsed by code this project wrote. An
  honest caller names only the trusted `metadata.json`. Refer to Security in the
  administration guide for the trust boundary.
- The reader refuses malformed or hostile metadata rather than crashing or
  returning wrong rows. It rejects a non-regular file, such as a FIFO, named as a
  path. It also rejects a null manifest sequence number, a null or negative
  position-delete position, and a `current-schema-id` that names no schema.
  It refuses a fractional number where the spec wants an integer, and a field
  id outside 0 to 2147483647. It refuses a `format-version` other than 1, 2 or
  3, and a `current-snapshot-id` that is present but not an integer (#1824).
  It also rejects a manifest `content` or `status` value outside the Iceberg
  spec. A file of unknown kind is never skipped as a delete.
- Two metadata ids must fit a 32-bit integer, and only the surface that reads
  an id checks it. The `pgcolumnar_iceberg` foreign-data wrapper refuses a scan
  when `default-spec-id` is out of range. `iceberg_current_snapshot` refuses a
  current snapshot whose `schema-id` is out of range. `iceberg_scan` and
  `iceberg_data_files` read neither id, so they still read such a table.
- Reads apply position deletes, equality deletes, and format-version-3 deletion
  vectors. The data files must be Parquet. The reader accepts the file format in
  any case, so `parquet` and `PARQUET` both read.
- The reader does not apply a format-version-3 field's `initial-default`, the
  value older data files must read for a column added later (#2087). It refuses
  such a field with SQLSTATE 0A000 rather than read those rows as null. The
  refusal applies when the field is an output column, or the column an
  equality delete compares. A query that leaves the field out still reads. A
  `pgcolumnar_iceberg` foreign table refuses any scan when one of its columns
  has an `initial-default`. A null `initial-default` counts as none. The
  reader refuses the field even when every data file carries it, and also in a
  metadata file whose `format-version` is lower than 3.
- The table metadata file may be plain JSON or gzip-compressed. Writers produce a
  gzip file when the table property `write.metadata.compression-codec` is `gzip`,
  and name it `*.gz.metadata.json` or `*.metadata.json.gz`. The reader detects
  gzip by its first two bytes, not by the name. The cap of 64 MiB applies to the
  inflated JSON. A larger file is refused with SQLSTATE 54000.
- Manifests and manifest lists may use the Avro codec `null`, `deflate`,
  `snappy` or `zstandard`. Java Iceberg writes `zstd` or `snappy` manifests when
  the table property `write.manifest.compression-codec` asks for them.
  `zstandard` needs a build with libzstd, and `deflate` needs a build with
  zlib. A build without the library refuses such a file with SQLSTATE 0A000,
  and the message names the codec and the file. A gzip-compressed metadata file
  also needs zlib, and is refused the same way without it.
- The reader refuses `bzip2` and `xz` the same way. pyiceberg can write `bzip2`
  manifests, but Java Iceberg does not offer it. Rewrite such a table with `gzip`
  (deflate) or no compression to read it here.
- A manifest block may decompress to at most 256 MiB, and a whole manifest to at
  most 1 GiB. Past either limit, the read fails with SQLSTATE 54000. A snappy
  block whose stored CRC32 does not match its decoded bytes fails with XX001.
- A zstd frame names the window its decoder needs, and libzstd allocates it
  outside PostgreSQL's memory accounting. The reader allows a window of up to
  128 MiB (2^27 bytes), libzstd's own default limit. No zstd compression level
  names more. Only an explicit window setting, such as long-distance matching,
  can. A frame that names more fails with XX001. So one zstd block can cost up
  to 256 MiB of output plus a 128 MiB window.
- The metadata path and every path the table records may be a local path, or an
  `s3://`, `gs://`, `http://`, or `https://` URL. The reader treats `s3a://` and
  `s3n://`, the Hadoop names for S3, as `s3://`. So a table may record its location
  under one of the three names and its files under another. An `az://` URL is
  refused with SQLSTATE 0A000, because no module reads Azure Blob Storage yet.
  Other schemes, such as `abfs://` or `hdfs://`, are opened as local paths and fail
  with "could not open file".
- A scan holds every applicable equality-delete row in memory until it ends.
  The memory is not bounded by `work_mem`, so a table with very many
  equality-delete rows needs memory in proportion to them.
- A scan also holds its position deletes in memory until it ends (#2126). Each
  delete row costs about 8 bytes. A data file's own deletes cost 8 bytes more
  each while that file is read. Each data-file path is held once, not once per
  row. The memory is not bounded by `work_mem`: 10,000,000 position deletes need
  about 80 MB. A delete row that names no data file the scan reads costs nothing.
  So does one for a file that a `pgcolumnar_iceberg` foreign table prunes.
  A delete file the snapshot lists more than once is read once (#2434).
- A scan holds its deletion vectors in memory until it ends: 8 bytes for each
  position below its data file's row count (#2434). A vector whose data file the
  scan does not read is not decoded, and positions at or past the file's rows
  are not kept. Each Puffin file is read once per scan, whole, up to the 64 MiB
  metadata cap.
- Each metadata file, name mapping, Puffin footer and REST catalog reply is
  parsed whole as jsonb (#2434). So each costs memory in proportion to the JSON
  values it holds. A document holding more than 8,000,000 values or
  1,000,000 objects and arrays is refused with SQLSTATE 54000 before it is
  parsed. A document under both limits can still cost a few hundred MB: 990,000
  empty arrays cost about 250 MB. Each unexpired snapshot adds 3 objects and
  arrays and 21 values to a metadata file that pyiceberg 0.12.0 writes. So the
  defaults allow about 333,000 unexpired snapshots. The fixed cap of 64 MiB on the
  metadata file is usually reached first, near 120,000. No setting raises that cap. A
  superuser can raise the other two; see the
  [configuration reference](configuration.md#iceberg-metadata).
- A struct, list or map column reads into a composite or array type (#2118),
  with at most one repeated level on any path. A list of lists, a list of maps
  or a map of lists is refused with SQLSTATE 0A000: a PostgreSQL array cannot
  hold ragged lists. So are a legacy two-level list in a data file and a nested
  column in a data file without field ids. A nested column is not used for file
  pruning, cannot be an equality-delete column and cannot be read as `jsonb`.
- A promoted column (`int` to `long`, `float` to `double`, or a wider `decimal`)
  reads as its current type. Files from before the promotion are widened.
  Declaring it with a narrower type than a live file stores is refused.
- A `pgcolumnar_iceberg` foreign table checks each column's type against its
  Iceberg field's current type when a scan starts, before it prunes any file
  (#2190). The reader refuses some column types for every file of a field's
  type: `int` or `smallint` over a `long`, say. The scan refuses those with
  SQLSTATE 42804. Without this check, a filter that pruned every refused file
  returned rows where the full scan was refused. So an `int` column over a
  `long` promoted from `int` is refused even while every file still holds the
  pre-promotion INT32: declare it `bigint`. The check covers the column types
  the FDW prunes on: `smallint`, `integer`, `bigint`, `boolean`, `text`,
  `varchar`, `date`, `timestamp` and `timestamptz`. It checks them over the
  Iceberg types `boolean`, `int`, `long`, `date`, `time`, `timestamp`,
  `timestamptz` and `string`. Other combinations are refused per file, as
  `iceberg_scan` refuses them. `iceberg_scan` reads every file and keeps the
  per-file check, so it still reads an `int` column over a promoted `long` whose
  files are all INT32.
- The reader does not write or commit to an Iceberg table, and it does not
  create or delete branches or tags. It reads any snapshot by id, time, branch
  or tag (#2113), but not the changes between two snapshots. It does not prune
  files written under an older partition spec by partition. Column bounds still prune
  them. The REST
  catalog has no `iceberg_snapshots` or `iceberg_refs` form of its own. Pass
  `iceberg_rest_table_location(...)` as the path instead. That read uses the
  server's own credentials, not vended ones. There is no REST foreign table, so
  foreign-table time travel names a `metadata_path`.
- The foreign-data wrapper does not prune `bucket[N]` files for an equality
  compared under a nondeterministic collation. Two equal values there need not
  share bytes, so they need not share a bucket. The wrapper reads every file, and
  the query returns the same rows.

## Object storage address refusal

The object-storage module refuses a host that resolves to a link-local or known
instance-metadata address, even when the host is in
`pgcolumnar.objstore_allowed_endpoints`. The refusal has SQLSTATE 42501. For the
full list of refused addresses, see
[Run object storage safely](best-practices.md#run-object-storage-safely). The
refusal has these limits:

- The module refuses only `100.100.100.200` in `100.64.0.0/10`. The rest of that
  range is shared address space for carrier-grade NAT, which can serve object
  storage legitimately.
- The module recognises the NAT64 prefixes `64:ff9b::/96` and `64:ff9b:1::/48`.
  It cannot recognise a NAT64 prefix that your network chose (a network-specific
  prefix, RFC 6052). An address under such a prefix can reach `169.254.169.254`
  or `100.100.100.200` through the NAT64 gateway, and the module does not refuse
  it. On a network with NAT64, do not list a host that can resolve under its
  prefix.
- Under `64:ff9b:1::/48` the module checks every place the IPv4 address can sit,
  so it also refuses some ordinary addresses behind that prefix.
- Any other address that reaches instance metadata is not refused. Keep the list
  to the hosts you need.

## Object storage credentials from STS

Web identity (#2123) covers `AssumeRoleWithWebIdentity` only. These limits apply:

- A single request that outlasts its credentials is not renewed partway: S3
  checks the signature when the request arrives. Renewal happens between
  requests.
- Aborting an upload after a cancelled export never calls STS, nor does listing
  the uploads left open. Both sign with the cached credentials, or else with
  those of the upload being cleaned up. If those have already expired, the
  cleanup fails, and the incomplete upload stays until the bucket's lifecycle
  rule removes it.
- A failed parallel export deletes the files its workers finished. Each delete
  opens a handle of its own, which calls STS when no credentials are cached.
- A parallel export's dispatcher cleans up its workers' uploads with no upload of
  its own. If it has no cached credentials, that cleanup is refused, and the
  uploads stay until the lifecycle rule removes them.
- Expiry times come from STS as UTC times, and are compared with the server's
  clock. A server clock behind by more than the 10-minute margin renews too
  late, so S3 can refuse requests with `ExpiredToken`. A clock ahead renews
  early. If it is ahead by more than the credentials' lifetime, every expiry
  looks past, and the credentials are renewed at most every 30 seconds.
- Each backend calls STS for itself. An application that opens many short
  connections without a pooler makes one STS call per connection, and can reach
  STS's request rate limits.
- A parallel export's workers are backends too. Each worker calls STS once, and
  so does the dispatcher. A dispatcher whose credentials come within the 10-minute
  margin during the export renews them, which is one more call.
- The ISO partitions (`us-iso-*`, `us-isob-*`, `us-isof-*`, `eu-isoe-*`) and
  `eusc-*` have no derived STS endpoint. Set `AWS_STS_ENDPOINT` for them.
- These sources are not supported:
  - ECS container credentials, because their endpoint is link-local, which the
    module refuses;
  - profiles and the shared config files, including `credential_process`;
  - instance metadata (IMDS);
  - chained `AssumeRole`.
