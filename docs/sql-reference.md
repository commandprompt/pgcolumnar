# SQL reference

Every function is in the `pgcolumnar` schema. Types are shown as in the function
signature. For server settings, see [Configuration reference](configuration.md).

Unless a section says otherwise, the examples use the `events` table of the
[user guide](user-guide.md#create-a-columnar-table). The file
`/data/events.parquet` and the directory `/data/events/` hold Parquet exports of
it.

## Table management

### pgcolumnar.alter_table_set_access_method(t regclass, method text)

Converts a table to another access method, for example from the default heap to
`pgcolumnar` or back.

It runs `ALTER TABLE ... SET ACCESS METHOD`, which rewrites the table in place
and preserves its identity and dependents.

`t` is a `regclass`, so an unqualified name is resolved through the caller's
`search_path` when the function is called. A `text` value is accepted too, through
its implicit cast to `regclass`. Like the extension's other functions, the body
runs with `search_path` set to `pg_catalog, pg_temp`.

<!-- doc-run: fixture
CREATE TABLE events (id bigint, customer_id int, amount numeric(12,2), kind text, ts timestamptz)
  USING pgcolumnar;
INSERT INTO events
SELECT g, g % 1000, g / 100.0, 'sale', now() - g * interval '1 second' FROM generate_series(1, 5000) g;
SELECT pgcolumnar.export_parquet('events', '/data/events.parquet');
SELECT pgcolumnar.parallel_export_parquet('events', '/data/events', 1);
COPY (SELECT g, g % 1000, g / 100.0, 'sale', now() - g * interval '1 second'
        FROM generate_series(5001, 10000) g)
  TO '/data/events.txt';
-->
```sql
SELECT pgcolumnar.alter_table_set_access_method('events', 'pgcolumnar');
```

### pgcolumnar.set_options(...) and pgcolumnar.reset_options(...)

Set or reset per-table storage options. They cover the row group and chunk group row
limits, the compression codec and level, and the encode effort. They also cover the
`sort_by` key, bloom and sketch columns, and the retention. The
same options can be given in `CREATE TABLE ... USING pgcolumnar WITH (...)`,
`ALTER TABLE ... SET (...)` and `ALTER TABLE ... RESET (...)`, which store them
through `set_options`. On a partitioned table that uses `pgcolumnar`
(PostgreSQL 17 and later), the options are defaults for its new partitions. See
[Configuration reference](configuration.md#per-table-storage-options).

The table's owner, or a superuser, may set and reset its options. Any other role
gets `42501`. `set_options` and `reset_options` check the role you are acting
as, which `SET ROLE` changes. They check before and after taking the table's
lock, so a call that waits while the table changes owner is refused. Calling
them needs `USAGE` on the `pgcolumnar` schema. The `CREATE TABLE` and
`ALTER TABLE` routes do not, because PostgreSQL has already checked that you
own the table.

`sort_by name[]` declares a physical sort key, applied by
[`pgcolumnar.vacuum_sorted`](#pgcolumnarvacuum_sortedtablename-regclass-variadic-sort_columns-name)
with no explicit columns. It is not auto-maintained; rows inserted after a sort
append in insertion order, so re-run `vacuum_sorted` to re-establish it, like
PostgreSQL `CLUSTER`. Column names must exist and cannot be virtual generated
columns. The declared key follows `RENAME COLUMN`, and on a typed table
`ALTER TYPE ... RENAME ATTRIBUTE ... CASCADE`, but `DROP COLUMN` leaves it
as it is. If you then rename another column to the dropped name, a bare
`vacuum_sorted` sorts on that column, with no warning. After such a drop, check
the declared key in `pgcolumnar.options`.

`ttl_column name` and `ttl_interval interval` declare a retention. They are read
only by [`pgcolumnar.expire`](#pgcolumnarexpiretablename-regclass-returns-bigint).
`ttl_column` cannot be a virtual generated column (`22023`, #2531).
Declaring a retention does not delete anything on its own. `expire` runs when
you call it, or when the maintenance daemon calls it with
`pgcolumnar.autovacuum_expire` on. Both are needed: either one alone means no
retention. `ttl_column` follows `RENAME COLUMN`, and on a typed table
`ALTER TYPE ... RENAME ATTRIBUTE ... CASCADE`. `DROP COLUMN` of the retention
column clears both `ttl_column` and `ttl_interval`, so `expire` then refuses the
table (55000) until you declare a new retention. A table whose retention column
was dropped on an older build still names the dropped column; `expire` refuses
it with 42703. Declare a new retention on such a table before you give the
dropped name to another column, or `expire` cuts on that column.

`ttl_interval` must be a positive interval. Zero and negative intervals raise
`22023`. A negative interval would put the cutoff in the future, so `expire`
would drop rows that are still inside their retention.

```sql
SELECT pgcolumnar.set_options('events', sort_by => ARRAY['customer_id','ts']);
SELECT pgcolumnar.reset_options('events', sort_by => true);   -- clear it

-- declare a retention; nothing is deleted until expire runs
SELECT pgcolumnar.set_options('events', ttl_column => 'ts',
                              ttl_interval => '90 days');
```

### pgcolumnar.approx_count_distinct(value anyelement) returns bigint

An aggregate: the approximate number of distinct non-NULL values, from a
HyperLogLog of 2048 registers. The standard error is about 2.3%, so most answers
fall within 5% of the exact `count(DISTINCT value)`. It runs on any table, heap
or columnar, and in parallel plans, where it returns the serial answer exactly.

<!-- doc-run: fixture
CREATE TABLE readings (device_id int, ts timestamptz, v float8) USING pgcolumnar;
INSERT INTO readings SELECT g % 100, now() - g * interval '1 second', g FROM generate_series(1, 10000) g;
-->
```sql
SELECT pgcolumnar.approx_count_distinct(device_id) FROM readings;
```

The value's type needs an extended hash function, and a text value a
deterministic collation; anything else is refused with SQLSTATE 0A000. Its hash
and registers are those of the sketches a column named in `set_options(t,
sketch_columns => ...)` stores per row group. A query with no WHERE and no
GROUP BY is answered from those sketches, unless another aggregate in it needs
the rows. Each row group's sketch is merged, and only a group with deleted rows,
or one written before the column was named, is read. The answer is the same as
reading every row. EXPLAIN ANALYZE shows `Columnar Sketch Groups Folded` and
`Columnar Sketch Groups Scanned`.

### pgcolumnar.get_storage_id(rel regclass) returns bigint

Returns the internal storage identifier of a columnar table. Used to join the
`pgcolumnar` catalog tables. Most users read [`pgcolumnar.stats`](#pgcolumnarstatsrel-regclass)
instead.

## Maintenance

`vacuum`, `vacuum_sorted`, `cluster`, `cluster_hilbert`, `recluster`,
`recluster_hilbert`, `compact_rewrite` and `merge_small_groups` rewrite row groups. Each reads the
newest committed rows, and the calling transaction then sees the copies as its
own. At `REPEATABLE READ` and `SERIALIZABLE`, each one checks first that the
groups it rewrites are as the transaction's snapshot sees them. Another session
may have inserted, deleted or rewritten rows in them since. Then the call fails
with SQLSTATE `40001`, `serialization_failure`, and the message
`could not rewrite table "t": rows changed after this transaction's snapshot`.
Retry the transaction, or run the verb at `READ COMMITTED` (#2167). See
[limitations](limitations.md).

A partitioned table has no storage of its own, so these functions refuse one
(#2337, #2348). That covers every function in this section that takes one
table, and `merge_small_groups`, `add_projection`, `drop_projection`,
`export_arrow` and `export_parquet`. The error is `42809`. It says that the relation is a
partitioned table, and hints to call the function on each partition, which
`pg_partition_tree` lists. Each function checks privileges first. So a role that
may not use the table gets that error, and learns nothing about the table.
`parallel_export_parquet` is the exception: it exports the columnar partitions.

### pgcolumnar.vacuum(tablename regclass, stripe_count int DEFAULT 0)

Compacts a columnar table by combining small row groups and reclaiming space held
by rows that were deleted or updated. It holds `AccessExclusiveLock`, so other sessions
cannot read the table while it runs. Use it after bulk deletes or updates, or
after many small load transactions have produced many small row groups.

`stripe_count` is not supported and a non-zero value raises an error. The
argument is retained so existing calls that pass the default keep working. It was
documented as bounding how many row groups are combined in one call. It was never
read, and every call rewrote the whole relation regardless of the value.

To bound the work, use
[`pgcolumnar.compact_rewrite`](#pgcolumnarcompact_rewritetablename-regclass-min_deleted_fraction-float8-default-02-max_groups-int-default-0-returns-bigint),
whose `max_groups` does limit how many row groups are rewritten.

```sql
SELECT pgcolumnar.vacuum('events');
```

A transaction whose snapshot is older than the rewrite's commit cannot read the table
afterwards: its reads fail with `serialization_failure` (40001), and a retry
succeeds. See [limitations](limitations.md) (#2298).

### pgcolumnar.vacuum_sorted(tablename regclass, VARIADIC sort_columns name[])

Compacts a columnar table and stores its rows sorted ascending (NULLS LAST) on
the given columns. Sorted storage makes the per-chunk minimum and
maximum values tight on the sort columns, and it stops them overlapping.
Equality filters and range filters on those columns therefore skip more chunk
groups. Any column with a btree ordering works, and this includes **text**. `cluster()` takes the key types listed under it. Use it for a segment
key (e.g. `customer_id`, `hostname`) whose values are scattered in insertion
order but are often filtered on.

With **no columns**, it applies the `sort_by` key that `set_options` declared for
the table. A bare `CLUSTER` re-applies a remembered index in the same way. It
raises an error if the table declares no key:

```sql
SELECT pgcolumnar.vacuum_sorted('events', 'customer_id');          -- explicit
SELECT pgcolumnar.set_options('events', sort_by => ARRAY['customer_id']);
SELECT pgcolumnar.vacuum_sorted('events');                         -- declared key
```

Re-running `vacuum_sorted` with the same key on a table that is still in that
order is a fast no-op. It skips the rewrite on four conditions. The recorded
key matches. The recorded kind is a sort and not a Z-order. The sorted run
already covers every row group. No row group holds a deleted row.

That last condition is part of the gate because `vacuum_sorted` both orders the
rows and reclaims deleted-row space. A table that is in order but holds deleted
rows is rewritten, so the space is still reclaimed. Deletes, inserts, a
different key, or a table arranged by `cluster()` all fall through to the full
rewrite.

A sort key is a **trade** and not a free gain. A sort by a segment key puts the
rows of each segment together, so a filter on that key skips most groups. It also
spreads each *other* dimension across every group.

For time-series data, a sort by `(segment_key, time)` keeps time in order *inside*
each segment. A query that filters on time alone, across all segments, then
prunes less than the natural time order permits.

Sort by the key that your selective queries filter on. This is a one-shot
reorder, and no operation maintains it. Read
[`pgcolumnar.sort_status`](#pgcolumnarsort_statusrel-regclass) to measure how
much of the order remains.

A transaction whose snapshot is older than the rewrite's commit cannot read the table
afterwards: its reads fail with `serialization_failure` (40001), and a retry
succeeds. See [limitations](limitations.md) (#2298).

### pgcolumnar.cluster(tablename regclass, VARIADIC columns name[])

Rewrites a columnar table with its rows ordered by a Z-order (Morton)
space-filling curve on the columns that you give. `vacuum_sorted` sorts in
ascending order. Thus it makes the minimum and maximum of its first column
tighter. Z-order makes each clustered column tighter at the same time. Range
filters and point filters on more than one column then skip more vectors and more
chunk groups. The results do not change. Only the physical order changes.

The key columns can be boolean, integer, floating-point, `numeric`, `date`,
timestamp, `uuid`, `text`, `varchar` or `char`, or a domain over one of these. A
`text` key orders by its first 8 bytes. That is the C collation's order, and
under any other collation an approximation of it.
Any other type is refused with SQLSTATE 0A000. A virtual generated column is
refused with SQLSTATE 22023 because it has no stored value (#2505).

**Holds `AccessExclusiveLock` for the duration**, like PostgreSQL's own `CLUSTER`
and `VACUUM FULL`, because it rewrites the relation and swaps its file. Reads and
writes on the table block until it completes. Use it for an initial bulk
reorganisation; use [`pgcolumnar.recluster`](administration.md#online-maintenance-and-disk-reclaim)
to reorder a live table without an exclusive lock.

```sql
SELECT pgcolumnar.cluster('events', 'customer_id', 'ts');
```

A transaction whose snapshot is older than the rewrite's commit cannot read the table
afterwards: its reads fail with `serialization_failure` (40001), and a retry
succeeds. See [limitations](limitations.md) (#2298).

### pgcolumnar.cluster_hilbert(tablename regclass, VARIADIC columns name[])

The same reorganisation on the Hilbert curve instead of the Z-order one. Take it
when the clustered columns carry range filters. The Hilbert index has no jumps at
a bit boundary. Keys that are close in the data therefore stay close in storage,
and a range filter reads fewer chunk groups. Everything else matches `cluster`:
the same arguments, the same refusals, the same `AccessExclusiveLock`.

```sql
SELECT pgcolumnar.cluster_hilbert('events', 'customer_id', 'ts');
```

**The curve is sticky.** The table records which curve it was laid on, and
`pgcolumnar.sort_status` reports it as `sorted_kind`. Once a table is on the
Hilbert curve, plain `cluster` and `recluster` on the same key maintain that
curve rather than converting it back. `vacuum_sorted` leaves the table alone,
and the maintenance daemon re-clusters it with Hilbert. To switch curves, name
the other verb, or recluster on a different key.

A transaction whose snapshot is older than the rewrite's commit cannot read the table
afterwards: its reads fail with `serialization_failure` (40001), and a retry
succeeds. See [limitations](limitations.md) (#2298).

### pgcolumnar.recluster(tablename regclass, VARIADIC columns name[]) returns bigint

The online counterpart to `cluster`. Re-establishes the same Z-order clustering
over the given columns, but under `ShareUpdateExclusiveLock`, so concurrent reads
and writes continue instead of blocking. Returns the number of row groups
reclustered.

```sql
SELECT pgcolumnar.recluster('events', 'customer_id', 'ts');
```

Re-running `recluster` with the same key on a table whose clustering is intact is
a fast no-op. The function records the key it last established. It returns 0
without rewriting anything when the recorded key matches, the kind is Z-order,
and the existing sorted run already covers every row group. This is what lets the
maintenance daemon call it on a schedule without churning storage.

On a table laid on the Hilbert curve over the key you name, `recluster`
maintains that curve. It does not convert the table to Z-order.

The rewrite puts each moved row back into every index, so it evaluates the
table's index expressions and partial-index predicates. It runs them as the
table's owner, in a security-restricted operation, whichever role calls it. This
is what `VACUUM` and `CLUSTER` do, and it covers the maintenance daemon, which
calls this function as a superuser.

### pgcolumnar.recluster_hilbert(tablename regclass, VARIADIC columns name[]) returns bigint

The online counterpart to `cluster_hilbert`, and the way to move a Z-ordered
table onto the Hilbert curve. Same arguments, same lock and same return value as
`recluster`; it re-establishes Hilbert clustering rather than Z-order, and
records the curve it applied.

```sql
SELECT pgcolumnar.recluster_hilbert('events', 'customer_id', 'ts');
```

### pgcolumnar.compact(tablename regclass) returns bigint

Retires row groups that are fully deleted, dropping their metadata so scans skip
them. Holds only `ShareUpdateExclusiveLock`, so it runs against a live table.
Returns the number of groups retired.

A group counts as fully deleted only when no transaction can still see its
rows. While a transaction in the same database is older than the `DELETE`,
`compact` retires none of those groups and can return 0. Such a transaction
holds a snapshot or a transaction ID from before the `DELETE` committed. A
prepared transaction or a replication slot holds rows back the same way. Call
`compact` again after that transaction ends.

```sql
SELECT pgcolumnar.compact('events');
```

### pgcolumnar.expire(tablename regclass) returns bigint

Drops row groups whose rows are all older than the retention declared by
`set_options`. Returns the number of groups dropped. Holds only
`ShareUpdateExclusiveLock`, so it runs against a live table.

**This deletes rows.** It runs when you call it, or when the maintenance daemon
calls it with both `pgcolumnar.autovacuum` and `pgcolumnar.autovacuum_expire`
on. The second is off by default. No other operation applies a retention, and
`VACUUM` never does.

Each group it drops is recorded in `pgcolumnar.retired_group`, in the same
transaction. An incremental rollup reads that record to keep the summary of rows
that retention dropped (#1294). No other operation writes there.

It reads no data. A row group records the maximum value of each of its columns.
A group whose maximum is older than the cutoff holds no row still inside the
retention. Its metadata is dropped without decoding anything.

A row group written before `ALTER TABLE ... ADD COLUMN` added the retention
column records no maximum for it. Every row in that group has the default given
in the `ADD COLUMN`, so `expire` compares that value to the cutoff (#2538). A
later `SET DEFAULT` or `DROP DEFAULT` does not change it. With `DEFAULT now()`
that value is the time of the `ALTER TABLE`, so those groups expire once the
retention has passed since then. If the column was added with no default, those
rows are NULL in it, and `expire` keeps the group.

A group is kept whole or dropped whole. A group holding rows on both sides of the
cutoff is kept, and its expired rows stay until every row in that group has
expired. Retention is therefore approximate at the group boundary, and it errs
toward keeping data. A smaller `stripe_row_limit` narrows the boundary.

The retention column must be `date`, `timestamp` or `timestamptz`, and cannot
be a virtual generated column (`22023`, #2531). The table
must have both `ttl_column` and `ttl_interval` declared, or the function raises
an error rather than reporting that it did nothing.

A partitioned table is refused with `42809` and a hint to call `expire` on each
partition (#2337). That includes a parent `USING pgcolumnar` that holds a
retention as a default for its new partitions. `pg_partition_tree` lists the
partitions.

On a `date` column the cutoff is the day containing `now() - ttl_interval`. A row
dated exactly on that day is kept, so a `date` retention keeps a row up to a day
longer than the interval asks. That is the same direction the group boundary errs
in, and for the same reason. It applies to a whole-day interval too, because the
cutoff is measured from the current instant rather than from midnight.

**The cutoff is the calling session's date, not the server's.** `expire` converts
the current instant through the session's `TimeZone`. Two sessions can therefore
retire different groups. Take a three-day retention, with the server at
`2026-09-22 03:21+00`. A session in `UTC` cuts at `2026-09-19`. One in
`Pacific/Midway` cuts at `2026-09-18`, a day earlier. A `timestamptz` column does not have this behaviour,
because it carries its own zone. Set `TimeZone` explicitly in the session that
calls `expire` if you need the boundary to be the same every time.

`expire` works on whole row groups and never rewrites them, so it drops a group
only when every row in it is past the retention. A group that straddles the
cutoff stays whole, and rows older than the retention survive in it.

It decides from row-group metadata alone on a table with no deletes. On a table
that has any deletes it reads the retention column of a candidate group. The
recorded `NULL` count is written once, so a `NULL` that has since been deleted
must not go on pinning the group. Nothing is rewritten either way.

One live `NULL` in the retention column pins its entire row group. A `NULL` has
no age, so the group cannot be known to be wholly expired. Deleting the `NULL`
rows releases the group, and the next `expire` can drop it. This is stronger
than the straddling rule above. A straddling group is released once its newest
row ages past the cutoff. A group holding a `NULL` never is. Keep the retention
column `NOT NULL` if you want `expire` to reclaim the space.

```sql
SELECT pgcolumnar.set_options('events', ttl_column => 'ts',
                              ttl_interval => '90 days');
SELECT pgcolumnar.expire('events');    -- returns groups dropped
```

### pgcolumnar.compact_rewrite(tablename regclass, min_deleted_fraction float8 DEFAULT 0.2, max_groups int DEFAULT 0) returns bigint

Rewrites partially-deleted row groups, those whose deleted fraction is at least
`min_deleted_fraction`, to drop their dead rows and reclaim the space, under
`ShareUpdateExclusiveLock`. `max_groups` caps how many groups a single call
rewrites; 0 means no cap. Returns the number of groups rewritten.

`min_deleted_fraction` must be a number from 0 to 1, both ends included. The
function rejects `NaN`, a negative value and a value above 1. Each raises SQLSTATE
`22023`, `invalid_parameter_value`. `NaN` needs a test of its own because it
compares false against every bound. An accepted `NaN` would match no row group, so
the call would reclaim nothing and still report success.

```sql
SELECT pgcolumnar.compact_rewrite('events', 0.3);
```

The rewrite puts each moved row back into every index, so it evaluates the
table's index expressions and partial-index predicates. It runs them as the
table's owner, in a security-restricted operation, whichever role calls it. This
is what `VACUUM` and `CLUSTER` do, and it covers the maintenance daemon, which
calls this function as a superuser.

### pgcolumnar.merge_small_groups(tablename regclass, min_fill float8 DEFAULT 0.5) returns bigint

Merges runs of small row groups into full ones, and returns the number of groups it
retired. A group is small when it holds fewer rows than `min_fill` times
`stripe_row_limit`. A run is merged only when it holds at least that many rows in all:
75,000 at the defaults. On a smaller table it returns 0; lower `min_fill` to merge there.
`min_fill` must be above 0 and at most 1.

```sql
SELECT pgcolumnar.merge_small_groups('events', 0.1);
```

It moves rows as `compact_rewrite` does: it puts every row of each run it merges back into
every index. It too runs the table's index expressions and partial-index
predicates as the table's owner, in a security-restricted operation, whichever
role calls it. A superuser may call it on any table. See
[administration](administration.md) for what it merges.

### pgcolumnar.row_lock_mark_usage() and pgcolumnar.row_lock_holder_usage()

Report how full the two shared tables of row locks are. `row_lock_mark_usage` returns
`entries_in_use` and `overflow_flushes`, against `pgcolumnar.row_lock_marks`.
`row_lock_holder_usage` returns `relations_counted`, `overflow`, `fast_writes` and
`prepared_entries`, against `pgcolumnar.row_lock_count_entries`. If `overflow_flushes`
or `overflow` rises, raise that setting and restart the server.

### pgcolumnar.truncate(tablename regclass) returns bigint

Gives the reclaimed blocks at the end of the file back to the operating system.
The function does what it can. It takes `AccessExclusiveLock` for the short
physical step, but only if the lock is available. If the table is busy, the
function returns 0 and does not wait. It removes only the space that became free
before the oldest-xmin horizon. Gated by `pgcolumnar.enable_end_truncation`, which is off by
default. Returns the number of blocks truncated.

```sql
SELECT pgcolumnar.truncate('events');
```

### pgcolumnar.vacuum_full(schema name DEFAULT 'public', sleep_time real DEFAULT 0.0, stripe_count int DEFAULT 0)

Runs `pgcolumnar.vacuum` on every columnar table in a schema. `sleep_time` is a
pause in seconds between tables. It skips columnar materialized views. Run
`pgcolumnar.vacuum` on each of them yourself.

`stripe_count` is passed through to `pgcolumnar.vacuum` and is subject to the same
restriction: a non-zero value raises an error.

```sql
SELECT pgcolumnar.vacuum_full('public');
```

### pgcolumnar.analyze(rel regclass, columns text[] DEFAULT NULL)

Collects planner statistics for named columns of a columnar table. It reads each
column once instead of sampling whole rows. **PostgreSQL 18 or later.** On 17 and
below it raises an error. It writes through `pg_restore_attribute_stats`, which does
not exist before 18. The table's owner may run it. It reads the table with the
caller's rights. A read the caller may not make is refused with `42501`, such as a
foreign child table that names a server file.

It reads every row, whatever row-level security policies the table has, because
the statistics serve every role. A superuser can always do that. So can the owner,
unless the table has `FORCE ROW LEVEL SECURITY`: then the owner gets `42501`, not
statistics of only the rows a policy shows them.

<!-- doc-run: needs: PostgreSQL 18 or later -->
```sql
SELECT pgcolumnar.analyze('events', ARRAY['customer_id']);   -- one column
SELECT pgcolumnar.analyze('events');                         -- every column
```

**This is not a faster `ANALYZE`.** That difference decides whether you want it. It
reads every value of the columns you name. Core samples 30,000 rows, whatever the
size of the table. Measured on 3,000,000 rows across 20 columns:

| | time |
| --- | ---: |
| core `ANALYZE`, all 20 columns | 7,169 ms |
| `pgcolumnar.analyze(rel, ARRAY['k'])`, 1 column | 1,092 ms |
| `pgcolumnar.analyze(rel)`, all 20 columns | 90,611 ms |

It wins when you want a **subset** of the columns of a wide table. Core cannot do
that at all. `ANALYZE t (k)` still materialises whole rows, so naming one column
saves about 6 percent. It loses badly for every column. On this shape the crossover
is two to three columns. Prefer core `ANALYZE` unless you analyse a few columns of a
wide table.

The extra cost buys **exactness**. A sample can miss a value held by one row in
500,000. It also collapses range estimates above the largest value it saw. This
function reads the column, so the frequencies and the bounds are counted.

Statistics written, for each named column:

| statistic | |
| --- | --- |
| `null_frac` | exact, from the same read as the rest |
| `n_distinct` | exact |
| `most_common_vals` | exact, and with no significance filter |
| `most_common_freqs` | exact |
| `histogram_bounds` | over the rows the most-common list does not hold |

Core applies a significance filter to its most-common list because that list is
sampled. This one is counted, so the filter does not apply.

Not written: `correlation`, and nothing at the level of the relation.
`pg_class.reltuples` stays at `-1` after this function. That looks alarming and is
not. The row estimate of a columnar table comes from the access method, not from the
catalog, so plans still get the right row count. Run core `ANALYZE` if you want the
catalog populated.

**Nothing schedules this.** Autovacuum does not call it. The same is true of
[`pgcolumnar.vacuum`](#pgcolumnarvacuumtablename-regclass-stripe_count-int-default-0),
but the consequence differs. A stale vacuum wastes space. Stale statistics produce
bad plans, and they do it silently. Re-run this function when the data changes, or
keep core `ANALYZE` scheduled and use this only to sharpen particular columns.

### pgcolumnar.stats(rel regclass)

Requires `SELECT` on the table. The function runs with the privileges of the
extension owner, because it reads pgcolumnar's own catalog tables. It checks the
calling role's privilege on the table before it returns anything.

Returns one row per row group, with these columns:

| Column | Type | Meaning |
| --- | --- | --- |
| `stripeid` | bigint | Row group number within the table. |
| `fileoffset` | bigint | Byte offset of the row group in the relation file. |
| `rowcount` | bigint | Rows written into the row group. |
| `deletedrows` | bigint | Rows in the row group marked deleted. |
| `chunkcount` | integer | Vectors in the row group. |
| `datalength` | bigint | On-disk length of the row group in bytes. |

A partitioned table has no storage of its own. `stats`, `sort_status`,
`maintenance_due` and `analyze` refuse one with `42809` and a hint to call them
on each partition, which `pg_partition_tree` lists (#2337).

```sql
-- total live rows, deleted rows, and size
SELECT sum(rowcount) AS rows,
       sum(deletedrows) AS deleted,
       pg_size_pretty(sum(datalength)) AS size
FROM pgcolumnar.stats('events');
```

### pgcolumnar.sort_status(rel regclass)

Reports how much of a table's sorted order is still in place. Returns one row:

| Column | Type | Meaning |
| --- | --- | --- |
| `sort_key` | name[] | The clustering key in effect. It is the key the last ordering rewrite recorded, or the `sort_by` declared by `set_options`, or NULL. |
| `sorted_kind` | text | How that key is applied: `lexicographic`, `zorder`, `hilbert`, or NULL. NULL means the table was never ordered, or was ordered before pgColumnar recorded this. |
| `total_groups` | bigint | Row groups in the table. |
| `sorted_groups` | bigint | Row groups written by the last ordering rewrite. |
| `appended_groups` | bigint | Row groups written after it. |
| `sorted_rows` | bigint | Rows stored in the sorted groups. |
| `appended_rows` | bigint | Rows stored in the appended groups. |

`pgcolumnar.vacuum_sorted` and `pgcolumnar.cluster` order a table once. Rows
inserted afterwards go in at the end, in insertion order. The sorted part
therefore shrinks in proportion as the table grows. This function measures that
proportion, so you can decide when another sort is worth its cost.

```sql
-- what fraction of the table is still in sorted order, and by what arrangement
SELECT sort_key,
       sorted_kind,
       sorted_rows,
       appended_rows,
       round(100.0 * sorted_rows / nullif(sorted_rows + appended_rows, 0), 1)
         AS percent_sorted
FROM pgcolumnar.sort_status('events');
```

A table that was never sorted reports zero sorted groups. An unsorted
`pgcolumnar.vacuum` returns it to that state, because it rewrites the table
without ordering it.

`sort_key` names the columns, not the arrangement. `pgcolumnar.vacuum_sorted`
sorts on those columns in order. `pgcolumnar.cluster` and
`pgcolumnar.recluster` arrange the same columns on a Z-order curve, which is not
a sort on any one of them. The `_hilbert` forms use a Hilbert curve.

Read `sorted_kind` to tell them apart. Before 1.0-alpha3 this function could
not report it, and the documented way to read it was `pgcolumnar.storage`. That
table carries no `GRANT`, so only a superuser could follow that advice.

The row counts are stored rows. Deleted rows stay stored until a maintenance
operation reclaims them, so they are still counted here. Use
[`pgcolumnar.stats`](#pgcolumnarstatsrel-regclass) to read the deleted count per
group.

Three limits apply. The online `pgcolumnar.recluster` records only the part of
its output it can prove is one contiguous ordered run. With no concurrent writer
that is the whole relation. If another session inserts while it runs, it records
less, sometimes much less, and reports the rest as decay. It never reports less
decay than there is. The counts describe where rows are stored, not whether their
values are still in order. An `UPDATE` stores the new row version at the end,
which counts as appended. The record is internal storage metadata and `pg_dump`
does not carry it, so a restored table reports no sorted groups until you sort it
again.

### pgcolumnar.column_extent(rel regclass, col name)

Shows the bound the planner uses for a column's smallest and largest value, when
it estimates how many time buckets a `GROUP BY date_trunc(...)` or `date_bin(...)`
produces. Returns one row, or none:

| Column | Type | Meaning |
| --- | --- | --- |
| `complete` | bool | Always true when a row is returned. |
| `minimum` | text | The smallest value, printed by the column's type. NULL if the column holds no non-NULL value. |
| `maximum` | text | The largest value, printed the same way. |

The bound is kept in `pgcolumnar.column_extent`, and the planner reads it in one
index lookup however many row groups the table has. Writes widen it when they
commit. Every operation that drops or rewrites row groups recomputes it before
committing: `expire`, `compact_rewrite`, `VACUUM`, `recluster`. So it can be
wider than the data only by rows that are deleted but still stored.

It needs `SELECT` on the table, and it refuses a table whose row-level security
policies apply to the caller (see [limitations](limitations.md#row-level-security)).

No row means the planner reads every row group's zone map instead, which gives
the same answer at a cost that grows with the table. That happens for:

- a column added after some row groups were written;
- a type with no ordering;
- a table written by an earlier version, until its next recompute.

The values are column data, so the caller needs `SELECT` on the table.

```sql
SELECT minimum, maximum FROM pgcolumnar.column_extent('events', 'ts');
```

### pgcolumnar.maintenance_due(rel regclass, compact_due_fraction float8 DEFAULT 0.2, recluster_due_fraction float8 DEFAULT 0.05)

Reports whether an online maintenance verb is worth running on a table, from its
statistics alone. It takes only `AccessShareLock`, as a `SELECT` does, and
rewrites nothing. This is the policy the
`pgcolumnar.autovacuum` daemon consults on each sweep. You can also call it from a
monitoring query. Returns one row:

| Column | Type | Meaning |
| --- | --- | --- |
| `total_rows` | bigint | Stored rows, including deleted rows not yet reclaimed. |
| `deleted_rows` | bigint | Rows deleted but still stored. |
| `deleted_fraction` | float8 | `deleted_rows` over `total_rows`. |
| `sort_key` | name[] | The recorded clustering key, or NULL. |
| `appended_groups` | bigint | Row groups written after the last ordering. |
| `appended_rows` | bigint | Rows in those appended groups. |
| `appended_fraction` | float8 | Appended rows over the sorted plus appended rows. |
| `compact_rewrite_due` | boolean | True when `deleted_fraction` reaches `compact_due_fraction`. |
| `recluster_due` | boolean | True when a sorted run exists and `appended_fraction` reaches `recluster_due_fraction`. |
| `recommendation` | text | The verbs to run, comma-separated, or NULL when nothing is due. |

The two thresholds default to the values the daemon uses. Each must be a number
from 0 to 1, both ends included. The function rejects `NaN`, `NULL`, a negative
value and a value above 1. Each raises SQLSTATE `22023`, the same code and the
same bounds as `pgcolumnar.compact_rewrite`. An unchecked threshold fails silently
rather than loudly. `NaN`, `NULL` or a value above 1 reports nothing as due, which
suppresses maintenance for good. A negative value reports every table as due on
every sweep.

The function is `SECURITY DEFINER` and checks that the caller may `SELECT` the
table. A monitoring role that owns the table can therefore call it without
superuser rights.

```sql
SELECT recommendation FROM pgcolumnar.maintenance_due('events');
```

## Projections

A projection is a named subset of a table's columns stored a second time,
optionally sorted on a key. When a projection covers a query and serves it better
than the base table, the planner scans the projection instead. See
[Administration](administration.md#projections).

### pgcolumnar.add_projection(rel regclass, name text, columns text[], sort_key text[] DEFAULT '{}')

Declares a projection on `rel` named `name`, storing `columns`, sorted on
`sort_key`. When you add the projection, pgColumnar fills it with the rows that exist.

A virtual generated column cannot be in `columns` or `sort_key`; it is refused with `0A000` (#2494).

It takes a SHARE lock on `rel` and holds it until the transaction ends, as
`CREATE INDEX` does (#2215). Writes from other sessions wait for that
transaction, and it waits for theirs, so every row reaches the projection. Reads
do not wait. `pgcolumnar.parallel_copy` into `rel` later in the same transaction
is refused with `55000`, because its workers could not see the uncommitted
projection. Load with `COPY` in that transaction, or commit first.

It can wait for another session's write. It then fills the projection with the
rows that write committed, as well as the rows that were there before (#2273).
At REPEATABLE READ and SERIALIZABLE it also keeps the rows your transaction
still sees, such as rows another session deleted after your transaction
started. So, in that transaction, a query answers the same with and without the
projection.

Like `CREATE INDEX`, two transactions that each add a projection and then write
to the other's table can deadlock. PostgreSQL detects the deadlock and rolls one
of them back.

A transaction whose snapshot is older than the projection does not use it
(#2291). One example is a `REPEATABLE READ` or `SERIALIZABLE` transaction that
began before the projection was added. A cursor declared before it, and a statement
that was already running, are others. Its queries scan the base table, as with
`pgcolumnar.enable_projection_scan = off`. The transaction that adds the projection
does use it, because it reads its own writes. The same applies after `rebuild_projections` and after a
rewrite that rebuilds projections. PostgreSQL treats a new index the same way when
it sets `indcheckxmin`.

```sql
SELECT pgcolumnar.add_projection(
    'events', 'events_by_customer',
    columns  => ARRAY['customer_id', 'amount', 'ts'],
    sort_key => ARRAY['customer_id']);
```

### pgcolumnar.drop_projection(rel regclass, name text)

Drops a projection and frees its storage. It also removes the declaration, so a
later rebuild does not create the projection again.

A projection that is declared but has no storage, as after a restore, is dropped too.
Only its declaration is removed (#2494).

It takes a SHARE ROW EXCLUSIVE lock on `rel` and holds it until the transaction
ends (#2215). Writes from other sessions wait for that transaction, so none of
them writes into the storage being freed. Reads do not wait. As after
`add_projection`, `pgcolumnar.parallel_copy` into `rel` later in the same
transaction is refused with `55000`.

```sql
SELECT pgcolumnar.drop_projection('events', 'events_by_customer');
```

A column a projection stores cannot be dropped with `ALTER TABLE ... DROP
COLUMN`, with or without `CASCADE`. It is refused with `2BP01`; drop the
projection first. A column dropped by a cascade from another object takes the
projection with it, declaration and storage, with a NOTICE `drop cascades to
projection "<name>" on table "<table>"` (#2240). That covers `ALTER TYPE ... DROP
ATTRIBUTE ... CASCADE` on a typed table and `DROP DOMAIN ... CASCADE`. Neither
runs without `CASCADE`.

### pgcolumnar.rebuild_projections(rel regclass DEFAULT NULL)

Builds each declared projection that has no storage, and returns the number that
it built. Give a relation to limit it to one table. Give no argument to cover
each table in the database.

`pg_dump` carries the projection declarations, in
`pgcolumnar.projection_declaration`, but it cannot carry the projection storage.
Run this after a logical restore. The table's owner may run it. With no argument it
covers the tables the caller owns, and every table for a superuser. A second run
builds nothing, so it is safe to run at any time.

You no longer need it after a rewrite. `TRUNCATE`, a rewriting `ALTER TABLE`,
`REFRESH MATERIALIZED VIEW` and the maintenance rewrites re-record their
projections themselves.

Two cases still need this function. The first is a logical restore. The second is
a rewrite that does not pass through `ProcessUtility`, so nothing observes it. A
`TRUNCATE` replicated to a subscriber is one: the logical replication worker calls
`ExecuteTruncateGuts` directly. Run this on the subscriber after one.

A third case looks like this function's job and is not. A declaration that names a
column the table no longer has is reported by a rewrite as

    WARNING:  42703: could not restore projection "p" on "public.t" after rewrite
    DETAIL:   Its declaration names a column the table no longer has.

Do not run this function for that. It re-runs the same declaration and raises the
same missing-column error. Call `pgcolumnar.add_projection()` again instead, with
the same projection name and columns the table has, which is what the `HINT` on
that WARNING tells you.

A declaration that names a virtual generated column is skipped with a WARNING (#2494).
Builds before #2494 could record one, and a dump of such a database carries it.
The other declarations are still built.
Drop the skipped one with `pgcolumnar.drop_projection`, as the WARNING's `HINT` says.
A table rewrite and the first write after an unlogged table's crash reset skip it the same way (#2503).

```sql
SELECT pgcolumnar.rebuild_projections();
```

### pgcolumnar.read_projection(rel regclass, name text) and pgcolumnar.reconstruct_via_projection(rel regclass, name text)

Return a projection's stored rows as text, for verification. They are for
inspection and testing, not for query use. Only superusers can call them unless
granted.

Each checks SELECT on `rel` before anything else about it. A partitioned table
is refused with `42809` and a hint to call the function on each partition, as
the maintenance functions refuse one (#2352).

## Import and export

These functions read and write Arrow IPC files and Parquet files. `export_arrow`
writes the IPC stream format, or the IPC file format on request; `import_arrow`
and `read_arrow` read both. They read
and write files on the server host, so a reader needs the `pg_read_server_files`
role and a writer needs the `pg_write_server_files` role. Superusers hold both.
The Parquet and Arrow functions also read from and write to object storage. See
[Object storage](#object-storage).
They run on little-endian hosts only. They support scalar column types, one-dimensional
arrays, and composite types, with nulls at every level. The functions refuse multi-dimensional arrays
and types that they do not support. See
[Limitations and compatibility](limitations.md).

### pgcolumnar.export_arrow(rel regclass, path text, format text DEFAULT 'stream') returns bigint

Writes the live rows of `rel` to an Arrow IPC file at `path`. Returns the
number of rows written. `path` can be a local
file or an `s3://`, `gs://`, `http://` or `https://` URL. See
[Object storage](#object-storage).

`format` chooses the IPC format, matched in any case (#2121):

- `'stream'`, the default, writes the IPC stream format. The file has no
  `ARROW1` header or footer, so pyarrow reads it with `pyarrow.ipc.open_stream`,
  not `open_file`. The two-argument call writes the same bytes.
- `'file'` writes the IPC file format, which is also Feather v2. It holds
  `ARROW1` padded to 8 bytes, then the same stream with its end-of-stream marker.
  A footer follows with the schema and the offset and lengths of each record
  batch, then the footer's length and `ARROW1` again. `pyarrow.ipc.open_file` and
  `pyarrow.feather.read_table` read it, and so do readers that need random
  access to the record batches.

Any other value is refused with `22023`, and a NULL one with `22004`, before
anything is written. A record batch
holds at most 16384 rows and at most `pgcolumnar.export_group_bytes` of buffered
data, 256 MiB by default, unless one row alone is larger. See
[Export size limits](limitations.md#export-size-limits).

A value that Arrow cannot represent fails the export, and no file is written
(#2294). `infinity` and `-infinity` in a `date`, `timestamp` or `timestamptz`
column raise SQLSTATE 22008. `NaN` in a `numeric(p,s)` column that is written
as `decimal128` raises SQLSTATE 0A000. The error names the table column and the
value. A `timestamp` after 294247-01-10 04:00:54.775807 also raises 22008
(#2085). Float `NaN` and `±Infinity` are written and read back exactly. So are
those of an unconstrained `numeric`, which is written as text. See
[Import and export type coverage](limitations.md#import-and-export-type-coverage).

### pgcolumnar.export_parquet(rel regclass, path text, server name DEFAULT '', compression text DEFAULT 'snappy', compression_level integer DEFAULT NULL, dictionary boolean DEFAULT true) returns bigint

Writes the live rows of `rel` to a Parquet file at `path`. Returns the number of
rows written. `path` can be a local file or an `s3://`, `gs://`, `http://` or
`https://` URL. See [Object storage](#object-storage). A `timestamp` column is
written as INT64 with the TIMESTAMP logical type in microseconds and
`isAdjustedToUTC=false`, a wall time with no converted type. A `timestamptz`
column is written with `isAdjustedToUTC=true`, a UTC instant, and the
`TIMESTAMP_MICROS` converted type. A row group holds at most 65536 rows and at most
`pgcolumnar.export_group_bytes` of buffered data, 256 MiB by default, unless one row
alone is larger. See [Export size limits](limitations.md#export-size-limits).

A value that Parquet cannot represent fails the export, and no file is written
(#2078). `infinity` and `-infinity` in a `date`, `timestamp` or `timestamptz`
column raise SQLSTATE 22008. `NaN` in a `numeric(p,s)` column that is written
as DECIMAL raises SQLSTATE 0A000. The error names the table column and the
value. A `timestamp` after 294247-01-10 04:00:54.775807 also raises 22008
(#2160). Float `NaN` and `±Infinity` are written and read back exactly. So are
those of an unconstrained `numeric`, which is written as text and reads back
into `numeric` (#2114). See
[Parquet types](limitations.md#import-and-export-type-coverage).

#### Compression and dictionary encoding

`compression` names the codec of every column chunk (#2116):

| `compression` | Codec in the file | `compression_level` |
|---|---|---|
| `snappy` (the default) | SNAPPY | none |
| `zstd` | ZSTD | 1 to 22, default 3 |
| `gzip` | GZIP | 1 to 9, default 6 |
| `lz4_raw` | LZ4_RAW | none |
| `none` | UNCOMPRESSED | none |

The name is read in any case. Snappy is part of every build. ZSTD, GZIP and
LZ4_RAW need libzstd, zlib and liblz4 when the extension is built, the same
libraries the reader needs for them. A codec that the build lacks is refused
with `0A000`. These are refused with `22023` before anything is written:
an unknown codec, a level out of range, and a level for a codec without levels. A null `compression` or `dictionary` is refused with `22004`.

With `dictionary` true, the default, a column chunk is dictionary-encoded when
its dictionary and indices are smaller than its PLAIN values. It then gets a
dictionary page and RLE_DICTIONARY data. A column of few distinct values gets
one, and a column of unique values stays PLAIN. `false` writes every chunk
PLAIN. `boolean` columns are always PLAIN.

Before #2116 every chunk was uncompressed and PLAIN. Pass
`compression => 'none', dictionary => false` for that layout.

#### Writing through a server

With `server`, a remote `path` is written with the settings of `server`. The
default `''` names no server. These are the settings that a foreign table of
`server` reads with, so a foreign table on `path` can read the file back.

- The endpoint and region come from the server's `endpoint` and `region`
  options. If the server has no such option, the value comes from
  `AWS_ENDPOINT_URL` or `AWS_REGION` in the environment, whoever the caller is.
  A read does the same.
- The credentials come from your user mapping on the server, or from its
  `PUBLIC` mapping. The environment's keys are used only where a read may use
  them: see [Endpoints and credentials](#endpoints-and-credentials). A role that
  is not a superuser and has no mapping is refused (`28000`).

The function refuses these before it writes anything:

- a null `server` (`22004`). The default is `''` and not null for this reason,
  and so that a third argument given by position still names a server;
- a `server` that does not exist (`42704`);
- a `server` whose wrapper does not have pgcolumnar's Parquet handler,
  `pgcolumnar.parquet_fdw_handler` (`42809`). A wrapper made with that
  handler under another name is accepted, as `tier_partition` accepts it (#1963);
- a caller without `USAGE` on `server` (`42501`).

A local `path` writes no object and uses no endpoint, region or key. The
function still makes every check above and still looks up your credentials on
the server. So a mapping that holds only half a credential refuses a local
`path` too (`28000`).

### pgcolumnar.partition_create_ahead(parent regclass, width interval, ahead int) returns int

Creates columnar partitions of `parent`, each `width` wide, until they reach now
plus `ahead` widths. Returns the number of partitions created. A second call
creates none. The first new partition starts at the highest existing upper
bound. With no partitions, it starts at the width's boundary that holds now.
`parent` must be partitioned by RANGE on one `timestamp` or `timestamptz`
column. It must have no DEFAULT partition and no partition bounded by
`MAXVALUE` (`55000`). A call that would create more than 1000 partitions is
refused before it creates any (`22023`). The function takes
`SHARE UPDATE EXCLUSIVE` on the parent, never `ACCESS EXCLUSIVE`. When the
parent uses `pgcolumnar` and holds options, each new partition gets them as
defaults. See
[Create time partitions ahead](how-to.md#create-time-partitions-ahead).

### pgcolumnar.partition_drop_plan(parent regclass, cutoff timestamptz | timestamp) returns setof text

Returns the statements that retire every partition of `parent` whose upper bound
is at or before `cutoff`, in range order. Each partition gets
`ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY`, then a `DO` block that runs
`DROP TABLE`, or `DROP FOREIGN TABLE` for a partition `tier_partition` moved to
Parquet (the file stays). The block refuses (`55000`) while the partition is
still attached, so a failed detach is never followed by a drop that locks the
parent. A partition that an interrupted concurrent detach
left pending gets `DETACH PARTITION ... FINALIZE` instead. A partition that is
itself partitioned is listed whole. The names are schema-qualified. The
function runs nothing: run each statement at top level, for example with
`\gexec`, because a concurrent detach cannot run inside a function. `cutoff`
must have the key's type; the other type is refused (`42804`), and an untyped
literal is a `timestamptz`. It refuses a parent with the same codes as
`partition_create_ahead` (`55000`), and a NULL cutoff (`22023`).
`pgcolumnar.partition_drop_candidates(parent, cutoff_type)` holds the checks
the two overloads share. See [Drop old time partitions](how-to.md#drop-old-time-partitions).

### pgcolumnar.create_rollup(rollup name, source regclass, ts_column name, width interval, origin timestamptz, group_by name[], agg_functions text[], agg_columns name[], access_method name DEFAULT 'pgcolumnar') returns regclass

Creates a rollup of `source` in the source's schema. A rollup is a view of
`date_bin(width, ts_column, origin)` buckets per `group_by` key, with one column
per aggregate. Each aggregate is a function from `agg_functions` (`count`,
`sum`, `min`, `max` or `avg`) applied to the column at the same position in
`agg_columns`. `*` goes only with `count`. `ts_column` must be `timestamptz`.
The data is kept in a table named `<rollup>__partials`, with access method
`access_method`. The function refuses a width with months, an unknown function,
arrays of different lengths, and a column the source does not have (`22023`).
`source` must be a columnar table, or a partitioned table whose partitions are
all columnar tables. Any other source, including a partitioned table with a
heap or Parquet partition, is refused before anything is created (`0A000`).
Over a partitioned source, the caller must be allowed to lock its partition set,
as `refresh_rollup` does. That needs `UPDATE`, `DELETE`, `TRUNCATE` or
`MAINTAIN` on each partitioned table in it, and `MAINTAIN` exists from
PostgreSQL 17. `SELECT` alone is refused before anything is created (`42501`).
The caller also needs `SELECT` on each partition, because a refresh reads its
row groups. `SELECT` on the parent, or on some of a partition's columns, is
not enough, and is refused the same way. A partition attached later needs the
same grant before the next refresh.
See [Keep a rollup up to date](how-to.md#keep-a-rollup-up-to-date).

### pgcolumnar.refresh_rollup(rollup regclass) returns bigint

Brings the rollup up to date in one statement, and returns the number of
source rows it read. It folds the rows of the row groups added to the source
since the last refresh. For each row group deleted from or rewritten since, it
recomputes from the source the buckets that the group's rows fall in, and
nothing else. Runs at READ COMMITTED only (`25000`).

Row groups that `pgcolumnar.expire` retired are dropped from the refresh's
record, and the rollup keeps their buckets as history. Refuses, changing
nothing, when a bucket to recompute holds history (`0A000`), and after a rewrite
of the source (`55000`).

Over a partitioned source it folds the new row groups of every columnar
partition, and reads only the partitions that have them. A partition that was
detached, dropped or moved to Parquet by `pgcolumnar.tier_partition` keeps its
buckets as history. It refuses a re-attached partition whose buckets are history,
and a rewritten partition (`55000`). It refuses a heap partition, or a Parquet
partition it never tracked (`0A000`). It holds every partitioned table in the
tree, the parent and any sub-partitioned partition, with a `SHARE UPDATE
EXCLUSIVE` lock until it commits. So `ATTACH`, `DETACH` (`CONCURRENTLY` too) and
`DROP` of a partition wait for it, at any level.

It reads every row of the source and partials with `row_security` off, so a
row-level security policy never drops rows from the rollup. A superuser, a
`BYPASSRLS` role, or the table's owner without `FORCE ROW LEVEL SECURITY` reads
every row. Any other caller subject to a policy on the source or partials gets
`42501`, and nothing changes (#2575). Any trigger on the partials table runs
with `row_security` off too.

### pgcolumnar.row_tid(row_number bigint) returns tid

Returns the item pointer that a columnar table gives the row with this row
number. Row numbers start at 1 (`22003` otherwise).

### pgcolumnar.rebase_rollup(rollup regclass) returns bigint

Records the source's current row groups as folded, without changing the rollup,
and returns the number of row groups recorded. It reads every row group to
record the time range of its rows, and keeps the rollup's history. A partition
whose buckets are history and that is out of the tree stays recorded as such, so
re-attaching it later is still refused. Over a partitioned source it locks the
partition set as `refresh_rollup` does. Use it after
a rewrite of the source, or after a refusal to recompute history, when the
rollup is right as it stands. It reads the source and partials with
`row_security` off, as `refresh_rollup` does, and refuses with `42501` if a
policy applies to the caller (#2575).

### pgcolumnar.tier_partition(partition regclass, server name, path text, lock_wait interval DEFAULT '10 seconds') returns bigint

Moves the columnar partition `partition` to a Parquet file at `path`. Then
attaches the file as a foreign table of `server`. The server's wrapper must
have pgcolumnar's Parquet handler, `pgcolumnar.parquet_fdw_handler`. That is
the `pgcolumnar_parquet` wrapper, or a wrapper you made with that handler
under another name (#1963). The foreign table takes the partition's name,
columns (with their collations and generated expressions), owner, bounds,
grants and comment. Returns the number of rows moved.

The function writes the file with the settings of `server`, as
`export_parquet(partition, path, server)` does: the server's endpoint and
region, and your user mapping on the server. A mapping that the object store
rejects stops the move before anything is detached, and the rows stay in the
columnar partition.

After the attach, the function counts the rows through the new foreign
partition, as you, before it commits. If that read fails or counts a different
number, the move rolls back and the rows stay in the columnar partition. This
catches a key that can write but not read. The file that the export wrote stays
in place; a retry with the same `path` overwrites it.

You need both `pg_write_server_files` and `pg_read_server_files`, or superuser:
the function writes the file and then reads it. Every role that queries the
parent after the move needs `pg_read_server_files` and a mapping on `server` that
can read the file.

The function runs as one transaction, at READ COMMITTED only (`25000`
otherwise). It holds `ACCESS EXCLUSIVE` on the parent from the detach until
commit. Every lock waits at most `lock_wait` (`55P03`).

The function refuses these:

- a `path` that a foreign table in this database reads (`58P02`). That is
  the same path, a path under the table's directory, or a path that matches
  the table's glob (#1941). A glob is matched by
  [`path_glob_matches`](#pgcolumnarpath_glob_matchespattern-text-path-text-returns-boolean),
  as the reader matches it (#1957). The scheme and the host of an http(s) URL match in any case,
  and `s3a://` or `s3n://` match `s3://`. A local path is compared as
  written, and again in a folded form (#1965, #1959). The folded form reads
  `//` as `/`, drops a `.` name, and drops a name followed by `..`. In a
  glob, a name such as `\.` counts as `.`, because `glob(3)` removes the
  backslash. So `/w//*.parquet`, `/w/./*.parquet`, `/w/\./*.parquet` and
  `/w/x/../*.parquet` refuse `/w/a.parquet`. The folded form is the file the
  kernel opens only when no symbolic link comes before a `..`. When one does,
  the kernel goes up from the directory the link leads to. The check can then
  refuse a file the reader does not read, and allow the file it does read.
  A symbolic link is not resolved. A relative local path names a file in the
  data directory, where the server opens it. Every comparison also resolves
  it there, by the rule of `path_glob_matches` (#2001, #2004). So a table on
  `x/a.parquet` refuses the same file spelled in full under the data
  directory, and a table on that full path refuses `x/a.parquet`. When
  `path_glob_matches` cannot resolve a relative path soundly (see below), a
  table on a local path refuses every local `path` if either one is relative.
  So does a caller without `pg_read_all_settings`, who cannot read
  `data_directory`. A table on a relative glob is the exception (#2013).
  `path_glob_matches` resolves its pattern without that privilege. So the
  table refuses what its glob matches, and a path under the glob as
  written, as under a directory.
  A remote key is compared as written, because `//` is part of a
  key. A new file under a directory a foreign table reads is refused too;
  docs/how-to.md shows ways around it.
  Only a wrapper with pgcolumnar's Parquet handler has its `path` option read.
  For a `pgcolumnar_iceberg` foreign table, a path under the table location is
  refused: the parent of the directory that holds `metadata_path` (#1949).
  The same two comparisons apply to that location. The Iceberg reader resolves
  a symbolic link in it, but this check does not. So a path in the directory
  the link leads to is not refused.
  The error detail names the foreign table and its path. A control character
  in either prints as `\xHH`, such as `\x0A` for a newline, so the detail
  stays on one line (#1960). A backslash before an `x` prints as `\x5C`, so a
  path that holds the characters `\x0A` does not print like a newline. In a
  `WIN1252` database the euro sign, byte `0x80`, prints as written;
- a `path` when a foreign table's glob is too large to match (`54000`, see
  `path_glob_matches` below). This is a local glob for a local `path`, and an
  `s3://` glob with more than 128 `*` for an `s3://` `path`. The function
  cannot tell whether that table reads `path`, so it refuses. The error
  detail names the foreign table and its glob, escaped as above (#1974). A
  table that does read `path` is reported as `58P02` instead. This holds
  also when its glob is too large as written but not in the folded form.
  The reader bounds a local glob in its own folded form too, so it reads
  such a table (see
  [Glob patterns too large to match](#glob-patterns-too-large-to-match));
- a `DEFAULT` partition (`0A000`);
- a parent with a `UNIQUE` index or primary key (`0A000`);
- a partition that other objects depend on (`2BP01`);
- a relation that is not a columnar partition (`42809`);
- a `server` whose wrapper does not have pgcolumnar's Parquet handler
  (`42809`);
- a caller that is not a member of both `pg_write_server_files` and
  `pg_read_server_files` (`42501`), before anything is written.

See
[Move cold partitions to Parquet](how-to.md#move-cold-partitions-to-parquet).

### pgcolumnar.path_glob_matches(pattern text, path text) returns boolean

Returns true when a foreign table whose `path` is `pattern` expands it, as a
glob, to `path` (#1957). `tier_partition` uses it to find a file that a
foreign table reads. It matches with the Parquet reader's own code:

- For an `s3://` key, the reader's `fnmatch`, with `FNM_PATHNAME` and
  `FNM_PERIOD`. The scheme matches in any case, and `s3a://` and `s3n://`
  match `s3://`.
- For a local path, `glob(3)`, as the reader calls it. The function runs it
  over a tree in memory that holds only `path`, so it reads no directory and
  `path` need not exist. A `path` that ends in `/` is a directory; otherwise
  its last name is a file.

It returns false for a pattern that the reader does not read as a glob:

- a local path without `*`, `?` or `[`;
- an `s3://` URL with none of them in its key;
- any other remote URL.

A local pattern does not match a remote `path`.
A `path` of 4096 bytes (`PATH_MAX`) or more returns false, because no file
can be opened by such a path.

A relative local pattern or `path` names a path under the data directory.
The server's working directory is the data directory, so the reader's
`glob(3)` and `export_parquet` start there. The function first resolves a
relative pattern and a relative `path` against the data directory (#2001).
So `../*/x/a.parquet` matches `x/a.parquet`, and the same file spelled in
full. Here `..` climbs to the data directory's parent, and `*` matches the
data directory's own name. In two cases the function cannot read a relative
pattern as `glob(3)` does, so it answers true for every `path`. One is a data
directory whose name holds `*`, `?`, `[` or `\`. The other is a data
directory that is not the working directory as `getcwd(3)` spells it, such as
through a symbolic link.

A pattern that is too large for glibc to match safely raises error 54000
(`program_limit_exceeded`) instead of an answer:

- a pattern of 4096 bytes or more;
- a local pattern with more than 128 `/` after its first `*`, `?` or `[`;
- an `s3://` pattern with more than 128 `*`.

`glob(3)` uses stack space for each `/` after the first `*`, `?` or `[`.
`fnmatch` uses stack space for each `*`. A larger pattern could crash the
server. The Parquet reader refuses the same patterns with the same error
(#1968, #1972). It counts the levels of a local pattern in a folded form; see
[Glob patterns too large to match](#glob-patterns-too-large-to-match).

A local pattern that makes the walk too long also raises error 54000 (#1973).
Each directory in the tree in memory lists `.` and `..`, as a real one does,
and a name such as `.*` matches both. So each level of `/.*` doubles the
walk. The function stops after 1,000,000 steps of the walk. The number of
steps depends on the glibc `glob(3)` code, not on the PostgreSQL version.
With glibc 2.43, `repeat('/.*', 17)` still answers, and `repeat('/.*', 18)`
is refused after about 60 ms. The function never answers false for a walk it
stopped. The step count starts again at zero for each call, so a refused
pattern does not affect later calls in the same session.

For a local pattern, the function compares each path `glob(3)` returns with
`path`, first as spelled and then in a folded form (#1982). The folded form
reads a run of `/` as one, and drops `.` names and a name followed by `..`. So
`/w//x` matches `/w/x*`. `glob(3)` lists `.` and `..` in each directory, and a
name that spells the leading dot matches them, such as `.*`, `.?`, `.[.]` or
`\.*`. So `/w/x/.*/a.parquet` matches `/w/x/a.parquet`, through
`/w/x/./a.parquet`. A `*`, `?` or `[.]` alone does not match a leading `.`, so
`/w/x/*/a.parquet` does not match `/w/x/a.parquet`. The directories that the
pattern names before its first `*`, `?`, `[` or `\` are taken to exist, so
`/w/x/sub/.?/a.parquet` matches `/w/x/a.parquet`, through `sub/..`. The
function cannot know which directory a wildcard matched. So when a wildcard
name comes before a name that can match `..`, it also assumes that a
directory the wildcard matches exists (#1991). It assumes as well that each
name the pattern spells there exists as a directory. So
`/w/x/*/.?/a.parquet` matches `/w/x/a.parquet`, which the reader reads when
`/w/x` holds any directory. Without such a directory, `tier_partition` then
refuses more than it must. A name such as `??` cannot match `..`, so
`/w/x/*/??/a.parquet` does not match `/w/x/a.parquet`. If the walk with
these assumptions passes 1,000,000 steps, the function answers true. The
folded form does not resolve a symbolic link before a `..`. So it can match a
file the reader does not open, and `tier_partition` then refuses more than it
must. An `s3://` key is not folded: `//` and `.` are part of a key. `tier_partition` also compares the folded forms of the foreign
table's path and the target. So it refuses what the reader opens under either
spelling, unless a symbolic link comes before a `..` (#1965).

```sql
SELECT pgcolumnar.path_glob_matches('s3://b/x[a/b]', 's3://b/xa');  -- true
SELECT pgcolumnar.path_glob_matches('/w/x[a/b]', '/w/xa');          -- false
```

In an `s3://` key a class can match `/`. A local glob is split at every `/`
first, so there `[a` and `b]` are two names. It reads no file, so any role may
call it.

A range such as `[a-c]` follows the database's `LC_COLLATE` setting
(`datcollate`), as in the reader. In `en_US.UTF-8`, `[a-c]` matches `á`; in
`C` it does not. A database with the ICU provider still uses its
`LC_COLLATE`, not its ICU locale. Take a range that ends in a collating
symbol, such as `[!-[.a.]]`. In a UTF-8 locale such as `en_US.UTF-8`, glibc
can answer it differently from one call to the next. The reader has the same
limit, because it calls the same `fnmatch`. So the function is `VOLATILE`,
not `IMMUTABLE`: do not use it in an index or a generated column. It is
`STRICT` and `PARALLEL SAFE`.

### pgcolumnar.import_arrow(rel regclass, path text) returns bigint

Inserts the rows of an Arrow IPC file at `path` into the existing table
`rel`. The column types of the table define the types that the function accepts. Returns the number of
rows inserted.

`path` can be a local file or an `s3://`, `gs://`, `http://` or `https://` URL
(#2121); see [Object storage](#object-storage). An object is fetched whole
before it is read, and one larger than 1 GB is refused with `54000` before it
is fetched. The function checks INSERT on `rel` first, so a caller without
INSERT gets `42501` for a URL too, and nothing is fetched.

A partitioned table is refused with `42809`, as `import_parquet` refuses one,
because it has no storage of its own (#2352). The hint names `pg_partition_tree`,
and `INSERT INTO` the table from `read_arrow`, which routes each row to its
partition.

The file can be in the IPC stream format or in the IPC file format, which
starts and ends with `ARROW1`; `export_arrow` writes both. Feather v2 is the
IPC file format. The function reads the stream inside an IPC file and ignores
its footer.
A message or body length larger than the rest of the file is refused with
`XX001` before any memory is allocated for it.

A record batch body compressed with `LZ4_FRAME` or `ZSTD` is decompressed, so
the default output of `pyarrow.feather.write_feather`, which uses `LZ4_FRAME`,
imports (#2117). A buffer stored uncompressed inside a compressed body, behind
a length of `-1`, is read as it is. Each codec needs its library in the build,
as the `lz4` and `zstd` table codecs do. A build without one refuses a file
compressed with that codec with `0A000`, and the message names the codec. A
buffer is refused with `XX001` when it claims an uncompressed length below `-1`
or above 1 GB. It is refused too when its compressed bytes cannot produce the
length it claims, or do not decompress to exactly that length. A claim is also
refused when it is longer than what its column can read for the batch's rows.
The limit is rounded up to a multiple of 64 bytes. Each buffer's claim is
checked before that buffer is decompressed, so a small file cannot make the
server allocate gigabytes for a few rows. An offsets or views buffer is
decompressed while the bounds are computed, because the bound on the buffer
after it is read from it. Every other buffer is decompressed only after every
claim in the batch has passed. A buffer that no column reads is not decompressed.

A dictionary-encoded column is decoded to its values, for any value type the
target column accepts. The index can be an `int8`, `int16`, `int32` or
`int64`, signed or unsigned. pandas writes a categorical column this way, and
R a factor. A dictionary can sit inside a list, and a dictionary's values can
themselves be dictionary-encoded. In the stream format a dictionary can be
extended by a delta or replaced by a later `DictionaryBatch`. A NULL index, or
an index of a NULL dictionary value, stores NULL. An index outside the
dictionary, and a `DictionaryBatch` whose id no field uses, are refused with
`XX001`.

Temporal columns are read in the unit the file declares, not the unit
`export_arrow` writes. A `date` column accepts `date32` and `date64`. A `time`
column accepts `time32` in seconds or milliseconds, and `time64` in microseconds
or nanoseconds. A `timestamp` column accepts any of the four `Timestamp` units.
Values are converted to PostgreSQL's own units, and a value that cannot be
represented is refused with `22008` rather than stored wrong.

Nanoseconds are narrowed to microseconds, the finest resolution PostgreSQL
stores. Narrowing floors, so an instant before 1970 reports the microsecond it
falls in. Sub-microsecond precision is lost; nothing else is.

An Arrow type from another type family than the target column's is refused
with `42804` rather than read, and the message names the column (#2082). A
`time64` file does not import into a `date` column, and a `float64` file does
not import into a `bigint` column. The reader does not convert values between
type families. Four pairings across families are read. A signed `int64` reads
into a `timestamp` or `timestamptz` column as microseconds since 1970-01-01. A
`Duration` reads into `bigint` as its count, without the unit. A `Utf8` column
reads into `bytea`. A `Binary` column reads into `text`, `varchar`, `json`,
`jsonb`, or a `numeric` declared without a precision or with one above 38. It
does not read into a `numeric(p,s)` with `p` up to 38. A `Null` column is
refused for every target.

The large and view layouts of strings and binaries read as their 32-bit
layouts do (#2119). A `large_string` or `string_view` column reads as a `Utf8`
column does. A `large_binary` or `binary_view` column reads as a `Binary` column
does. A `large_list` column reads as a `List` column does. The large layouts
carry 64-bit offsets. A view column holds a 16-byte view per value. A value of
12 bytes or fewer sits in the view itself. A longer one sits in one of the
record batch's variadic buffers, and the view names the buffer and the offset.
A run-end encoded column reads into whatever its values would read into, at any
depth. Each value is the value of its run, NULL included. The run ends can be
`int16`, `int32` or `int64`. polars writes the large layouts by default, and
recent pyarrow and DuckDB write the views.

The reader refuses these with `XX001`:

- an offset that runs past its buffer, or offsets that decrease;
- a view with a negative length, or one that names a buffer the batch lacks;
- a view that reads past the end of its buffer, or whose prefix is unlike its
  data;
- a negative variadic buffer count;
- run ends that are not positive and strictly increasing, or a last run end
  below the array's length;
- a run-end encoded array whose length is not its parent's. So a batch's
  declared length bounds the rows a small file can expand to.

The reader checks a field's type against the target column even when the
field has no type table (#2186). Such a field is refused with `42804` if the
column cannot hold its type. It is refused as a damaged file, with `XX001`, if
its type has parameters in the Arrow schema. Those types are integer, float,
decimal, date, time, timestamp, duration, fixed-size binary and map. A string,
binary, boolean, list or struct field with no type table still imports. A list,
map or struct field with no child fields is refused with `XX001` too. pyarrow
does not write such files.

A `Decimal` column reads only into a `numeric(p,s)` with `p` up to 38. It is
refused with `42804` for a `numeric` declared without a precision or with one
above 38. Declare the target as `numeric(p,s)` with `p` up to 38, or cast the
column to `Utf8` first.

A nested Arrow type the target column cannot hold is refused with `42804`, and
the message names the column (#1932). An array column reads one `List` level.
A `Map` reads into an array of a two-field composite. A list of lists, or a
plain column, is refused for an array column. A list, map or struct is refused
where the column, or an array's element type, is a scalar. A fixed-size list,
list view, large list view or union column is refused for every column type,
and the message names the Arrow type. A file whose offsets run past
its buffers is still refused with `XX001`.

### pgcolumnar.read_arrow(path text) returns setof record

Returns the rows of an Arrow IPC file at `path` without loading them into a
table (#2121). The call needs a column definition list, as `read_parquet`'s
does. The list binds to the file's fields by position, not by name: the
first column reads the first field, whatever either is called. The list must
have exactly as many columns as the file has fields; a different count is
refused with `42804`. Each column's type follows the rules of `import_arrow`
above for the matching field. A type that `import_arrow` does not read is
refused with `0A000`. A field whose type the column cannot hold is refused
with `42804`. A call without a column definition list is refused with `42601`.

`path` can be a local file or an object-storage URL, as for `import_arrow`.
The file can be in the stream or the file format, compressed or
dictionary-encoded. The caller needs the `pg_read_server_files` role, as for
`read_parquet`. The rows are collected before the first one is returned, in a
tuplestore that spills to disk past `work_mem`. The function is `STRICT`.

```sql
SELECT pgcolumnar.export_arrow('events', '/tmp/events.arrow', 'file');
SELECT count(*), max(amount)
FROM pgcolumnar.read_arrow('/tmp/events.arrow')
     AS t(id bigint, customer_id int, amount numeric(12,2), kind text, ts timestamptz);
```

### pgcolumnar.import_parquet(rel regclass, path text) returns bigint

Inserts the rows of a Parquet file at `path` into the existing table `rel`. The
reader handles uncompressed, Snappy, GZIP, ZSTD, LZ4_RAW, and BROTLI pages, the
PLAIN, dictionary, delta and byte-stream-split encodings, and data-page versions 1
and 2. `path` may name a single
file, a directory (every `*.parquet` file below it is imported, at any depth),
  or a glob pattern. Returns the number of rows inserted.

**Columns bind by position**, not by name as in `read_parquet`. Check that the file's
columns are in the table's order. The import applies constraints and fires triggers, as
`COPY FROM` does.

A partitioned table is refused with `42809`, because it has no storage of its
own. Import into each partition instead.

The example below uses the `events` table of the
[user guide](user-guide.md#create-a-columnar-table). Every column type that
`export_parquet` writes reads back into the same type (#2114). The exporter
writes some types as strings: an unconstrained `numeric`, a `numeric(p,s)` with
`p` above 38, `json` and `jsonb`. They read back too; see
[Import and export type coverage](limitations.md#import-and-export-type-coverage).

```sql
-- round-trip a table through Parquet
SELECT pgcolumnar.export_parquet('events', '/tmp/events.parquet');   -- returns row count
CREATE TABLE events_copy (LIKE events) USING pgcolumnar;
SELECT pgcolumnar.import_parquet('events_copy', '/tmp/events.parquet');

-- import an entire directory of Parquet files
SELECT pgcolumnar.import_parquet('events_copy', '/data/events/');
```

### pgcolumnar.parallel_copy(target regclass, filename text, workers int DEFAULT NULL, dedup boolean DEFAULT false, format text DEFAULT NULL, header "any" DEFAULT NULL, delimiter text DEFAULT NULL, quote text DEFAULT NULL, escape text DEFAULT NULL, null_string text DEFAULT NULL, force_not_null text[] DEFAULT NULL, force_null text[] DEFAULT NULL, encoding text DEFAULT NULL) returns bigint

Loads a text or CSV file into a columnar table with several background workers
at once, as one atomic operation. Returns the number of rows loaded. The caller
needs membership in the `pg_read_server_files` role, which superusers hold, and
INSERT on the target. Each worker runs core `COPY` over a byte range of the
file, so parse and write behavior match `COPY FROM` exactly.

The arguments after `dedup` are `COPY FROM`'s options, and take the same values
(#2110). NULL, the default, means `COPY`'s own default.

- `format` is `'text'` (the default) or `'csv'`. Binary format is refused with
  `0A000`, because a binary file cannot be split at line boundaries.
- `header` is `true`, `false` or `'match'`, as `COPY`'s HEADER, and on
  PostgreSQL 19 also a number of lines to skip. Only the first worker's range
  holds the header lines, and only that worker skips them.
- `delimiter`, `quote`, `escape` and `null_string` are `COPY`'s DELIMITER,
  QUOTE, ESCAPE and NULL. The parameter is `null_string` because `null` is a
  reserved word.
- `force_not_null` and `force_null` are arrays of column names, as `COPY`'s
  FORCE_NOT_NULL and FORCE_NULL lists.
- `encoding` is the file's encoding, as `COPY`'s ENCODING. Without it the
  workers read the file in the calling session's `client_encoding`.

The function checks the options with `COPY`'s own code before it starts any
worker. An option `COPY` refuses is refused with `COPY`'s SQLSTATE and message.

In CSV a quoted field can hold a line break, so the first line break after a
split point can be inside a record. The function therefore reads the file once
from its first byte to find the split points. It follows the quote and escape
characters as `COPY` does, and cuts only at a line break outside quotes. A quote
that never closes moves every later split point to the end of the file. The one
range that holds it then raises `COPY`'s error (`22P04`), and the load rolls
back. A file whose quote or escape character is a carriage return, a line
feed or a non-ASCII byte is loaded by one worker.
Every worker holds its range to the newline style (LF, CRLF or CR) of the file's
first line, as `COPY FROM` does. A file that changes style is refused with
`22P04` wherever the split falls. So is a `\.\r\n` end-of-data line in a file
with LF line ends (#2189).
The workers read the file in the calling session's `client_encoding`, as that
session's `COPY FROM` would, not in their own (the database's or the role's
default). In SJIS, BIG5, GBK, GB18030, UHC, JOHAB and SHIFT_JIS_2004, the second
byte of a character can be `0x5C`. There the split steps over whole characters,
so such a byte is not read as a backslash. In a `SQL_ASCII` database, which
`COPY FROM` does not convert to, every `0x5C` is a backslash, as in `COPY FROM`
(#2188).
`filename` is a local file. An object-storage URL is refused with `0A000`; see
[Object storage](#object-storage). The function checks INSERT on `target` first,
so a caller without INSERT gets `42501` for a URL too.

The target may be one of two kinds:

- A single columnar table. The workers write the one table together. Any
  record-aligned split of the file is correct, so the file needs no ordering.
  If the table has a unique or exclusion index, including a primary key, the
  function refuses more than one worker with `0A000`. Load such a table with
  `workers => 1` or with `COPY`. Each worker keeps its key locks in its prepared
  transaction until every worker has finished. So two workers would wait on each
  other, and the load would hang or fail with a deadlock error. A heap table
  gets `42809` before the refusal, even with a primary key (#2209).
  The function also refuses more than one worker when the table has an enabled
  trigger on INSERT, of any timing or level. Each worker runs the trigger in its
  own prepared transaction, so writes the trigger makes could wait on another
  worker in the same way. A foreign key's internal triggers do not count.
  Both refusals come before the function opens the file, so a missing file gets
  `0A000`, not `58P01` (#2209, #2252).
- A RANGE-partitioned table whose partitions are columnar. Each worker loads a
  distinct set of partitions. The file must be sorted ascending by the partition
  key. The key column may sit anywhere in the row, and its type must be numeric
  or a date/time type. The function reports an error when the file is not sorted.
  The split reads each row's key in text format. So the file must use text
  format, with the default delimiter and NULL string and no header line. Other
  options are refused with `0A000` (#2110).

The load is atomic. Each worker prepares its transaction rather than committing,
and a coordinator commits them together only if every worker succeeded. A bad
row, a full disk, or a constraint failure in any range rolls the whole load back.
The target keeps its earlier contents. The load runs in background workers, so it
commits on its own. It is not part of the calling transaction, and a caller
`ROLLBACK` does not undo it. Set `max_prepared_transactions` to at least the
worker count, because the load prepares one transaction per worker. Set
`max_worker_processes` to at least the worker count plus one, plus the slots the
server's own background workers hold. The load takes one background worker slot
per worker and one for its coordinator. On PostgreSQL 15 to 19 with pgcolumnar
preloaded, the server's own workers hold two slots, so four workers need 7. Four
workers fit in the default of 8 while no parallel query runs. A parallel query's workers take slots too. Both
settings take effect only after a restart.

With `workers` omitted, the worker count is half of `max_parallel_workers`, at
least 1, and both settings above must fit that figure. For a partitioned target
the function lowers `workers` to the partition count when the count is smaller.

#### Refusing a load this table has already taken

A load that commits, whose acknowledgement the client never receives, is retried,
and the rows go in twice. Pass `dedup => true` to refuse the repeat.

With `dedup`, the function records the SHA-256 of the file after a successful
load, in `pgcolumnar.load_fingerprint`. A later load of a file with the same
contents into the same table stores nothing, returns 0, and raises a `NOTICE`
saying why. It does not fail. A file whose contents changed is a different load
and is stored, even at the same path. The fingerprint is of the file's bytes
alone, whatever the format and options, so the same file loaded again with other
options is refused too.

`dedup` is off by default. Discarding rows a caller asked to store is not
ordinary `INSERT` behavior, so it happens only when asked for, and only on this
function.

The record follows the rows (#2318). `TRUNCATE` and `DROP TABLE` delete the
table's records, so a dedup load after `TRUNCATE` stores the file again. A
`TRUNCATE` or `DROP` that rolls back keeps them. A load into a partitioned table
is recorded on that table. A `TRUNCATE` or `DROP` of one of its partitions
deletes that record too, because it removed some of the rows. Rewrites that keep
the rows keep the record: `pgcolumnar.vacuum`, `vacuum_sorted`, `cluster`,
`compact_rewrite`, and `ALTER TABLE ... TYPE`.

Three limits apply.

The fingerprint is recorded after the data commits. A crash between the two
leaves the data stored and unrecorded, so a later retry stores it again. That is
the behavior without `dedup` and is the safe direction.

Two identical loads running at the same time both store their rows. Each checks
the record before either writes it. `dedup` refuses a load that follows a
completed one; it does not serialize concurrent loads.

A refused load still does the work. The rows are read, parsed and written, and
then discarded without being made visible, because the check happens after every
worker has prepared. The alternative costs every load a serial pass over the file
before any worker starts. Measured on a 264 MiB file, that pass takes 42% of the
load, while the fingerprint as implemented has no measurable cost.

```sql
-- refuse a repeat of a load this table has already taken
SELECT pgcolumnar.parallel_copy('events', '/data/events.txt', 4, true);
```

<!-- doc-run: fixture
COPY (SELECT g, now() - g * interval '1 second', g / 8.0 FROM generate_series(1, 5000) g)
  TO '/data/events.txt';
COPY (SELECT g, now() - g * interval '1 second', g / 8.0 FROM generate_series(1, 5000) g)
  TO '/data/events.csv' WITH (FORMAT csv, HEADER true);
CREATE TABLE events_by_day (id bigint, ts timestamptz, val double precision)
  PARTITION BY RANGE (ts);
CREATE TABLE events_by_day_all PARTITION OF events_by_day
  FOR VALUES FROM (MINVALUE) TO (MAXVALUE) USING pgcolumnar;
COPY (SELECT g, timestamptz '2026-01-01 00:00+00' + g * interval '1 second', g / 8.0
        FROM generate_series(1, 5000) g ORDER BY 2)
  TO '/data/events_sorted.txt';
-->
```sql
-- single columnar table, any row order
CREATE TABLE events_load (id bigint, ts timestamptz, val double precision) USING pgcolumnar;
SELECT pgcolumnar.parallel_copy('events_load', '/data/events.txt', 4);   -- returns row count

-- a CSV file with a header line
SELECT pgcolumnar.parallel_copy('events_load', '/data/events.csv', 4,
                                format => 'csv', header => true);

-- RANGE-partitioned target, file sorted ascending by the partition key
SELECT pgcolumnar.parallel_copy('events_by_day', '/data/events_sorted.txt', 4);
```

### pgcolumnar.parallel_export_parquet(target regclass, path text, workers int DEFAULT NULL, compression text DEFAULT 'snappy', compression_level integer DEFAULT NULL, dictionary boolean DEFAULT true) returns bigint

Writes a columnar table to a directory of Parquet files with several read-only
background workers at once. Returns the number of rows written. `compression`,
`compression_level` and `dictionary` are those of `export_parquet`, and every
part is written with them (#2116). The caller needs
membership in the `pg_write_server_files` role, which superusers hold, and SELECT
on the target. The output directory must be empty. It is created if it does not exist. Each worker writes
its own `part-NNNN.parquet` file, and `pgcolumnar.read_parquet` reads the whole
directory back as one relation.

The `path` may also be an `s3://` prefix. Each worker writes one
`part-NNNN.parquet` object under it, exactly as for a local directory. No other
remote scheme is accepted. The export lists its prefix, as the next sentences
explain, and only an `s3://` prefix can be listed. So a `gs://`, `http://` or
`https://` prefix is refused with SQLSTATE 0A000 before any worker starts, and
nothing is uploaded. See
[Object storage](#object-storage) for the endpoint and credential rules, which
are the same as for `export_parquet`. One difference applies to a remote prefix.
The local path is created and checked for emptiness before the export. A remote
prefix is not checked, so a re-run may write into a used prefix. Before it
writes the `_SUCCESS` marker, the export lists the prefix to remove stale parts
a larger prior run left. Its credentials therefore need list permission
(`s3:ListBucket` on AWS) as well as write and delete. If the listing fails,
those stale parts can remain, as described below under "A failed listing can
leave a larger earlier run's parts".

The target may be one of two kinds:

- A single columnar table. The workers split it by row-group ranges, so each
  worker writes a distinct part of the table.
- A partitioned table whose partitions are columnar. Each worker takes a distinct
  set of partitions and writes one file per partition.

The dispatcher takes ACCESS SHARE on the table and on every leaf partition. It
does so before any worker starts, and holds the lock to the end of the
transaction. Each worker takes ACCESS SHARE again in its own transaction. The
caller waits for its workers in the lock manager (#2245). Each worker holds an
advisory lock of class 108 while it runs, and these show in `pg_locks`. Another
session's ACCESS EXCLUSIVE request can queue behind the caller's lock, for
example from `LOCK TABLE`, `TRUNCATE` or `ALTER TABLE`. The workers then queue
behind that request. The deadlock detector moves them ahead of it after
`deadlock_timeout`, and the export goes on. Before, the export waited until
`statement_timeout`. The caller's waits on its workers are not limited by
`lock_timeout`, and `log_lock_waits` does not report them. Its wait for the
table itself is, as before. A worker's error reaches the caller with its
SQLSTATE, detail and hint. So a worker that the deadlock detector picks as the
victim gives the caller `40P01`.

The export is read-only and consistent. The dispatcher exports one snapshot and
every worker imports it. The files together are the committed image of the table
at call time. This holds even when the call runs inside a transaction with
uncommitted rows. There is no coordinator and no shared write state. If any worker
fails, or the statement is cancelled, the dispatcher removes the files it wrote.
It also removes them when every worker has finished but a later step fails:
removing stale parts or writing the `_SUCCESS` marker. Over an `s3://` prefix
the dispatcher deletes the same objects by key. On a cancel or a dispatcher
error, it first waits up to 5 seconds for the stopped workers to exit. It
waits for a local directory and an `s3://` prefix alike. A stopped
worker that was committing its part waits for the store's answer. The store can
apply that commit after a DELETE sent meanwhile. Waiting puts
the DELETE after the commit. A local worker that was renaming its finished part
has renamed it before it exits. A worker that is still running after 5 seconds,
such as one waiting on a store that does not answer, can still leave its part.
Over an `s3://` prefix, the dispatcher then lists the open multipart uploads
under the prefix. It aborts each one whose key is one of this run's part names,
within 10 seconds. A failed cleanup of these uploads never raises an error. It
writes a line to the server log instead, `columnar: parallel_export_parquet could
not clean up the open uploads under "..."`, with the cause. An upload that the
cleanup misses stays open.
Set a bucket lifecycle rule that expires incomplete multipart uploads to reclaim
it, as [Exporting to object storage](#exporting-to-object-storage)
recommends.

**A failed listing can leave a larger earlier run's parts.** The cleanup
above removes a failed run's own parts. So a partial directory is never left for
`read_parquet` to union, with one exception: a failed listing of a remote prefix.
A key that may write but not list fails the run, and the dispatcher removes the
parts this run wrote. Without the listing, though, the export cannot find the
higher-numbered parts that a larger earlier run left in the prefix, so they
remain. A run of 4 workers followed by a failed run of 2 leaves `part-0002` and
`part-0003`, with no `_SUCCESS` marker. A later directory or prefix read would
read those stale objects back as if they were a whole table. So check for
`_SUCCESS` before you read a prefix, and read only a prefix that carries it.

On success the function writes an empty `_SUCCESS` marker at the destination, the
Hadoop and Spark convention. Its presence means a complete run's output is there;
a failed or cancelled run, whose part files the dispatcher removes, leaves none.
The marker is written last, after every worker has finished, so a directory or
prefix that carries it is a whole export. A remote prefix allows a re-run to
overwrite a used prefix. A smaller re-run there first removes the stale
higher-numbered parts a larger prior run left, so the marker certifies exactly
the parts this run wrote. `read_parquet` and the foreign-data wrapper skip it
when they read the directory or prefix. They skip any name below it that begins
with an underscore.

When `workers` is omitted the function derives a value from the target.

Each worker takes one background worker slot, and there is no coordinator. Set
`max_worker_processes` to at least the worker count plus the slots the server's
own background workers hold. On PostgreSQL 15 to 19 with pgcolumnar preloaded,
the server's own workers hold two slots. So the default of 8 fits six workers
while no parallel query runs. A parallel query's workers take slots too. A call
that cannot get a slot fails with SQLSTATE 53000, "could not register pgcolumnar
parallel_export worker".

```sql
-- single columnar table, split across 4 workers
SELECT pgcolumnar.parallel_export_parquet('events_load', '/data/events_out', 4);
-- read the whole directory back as one relation
SELECT count(*) FROM pgcolumnar.read_parquet('/data/events_out')
  AS t(id bigint, ts timestamptz, val double precision);
```

## Reading external Parquet

These read a server-side Parquet file in place, without importing it. They
require the `pg_read_server_files` role, which superusers hold, and operate on
little-endian hosts. In each function, `path`
can be one of three things. It can be a single file. It can be a directory, and
then the function reads all the `*.parquet` files below it at any depth as one
relation, in sorted order. It can also be a glob pattern. A local `path` can be
any of these. An object-storage URL can be an exact key, and an `s3://` URL can
also be a prefix or a pattern. A remote prefix ends in `/`. Every remote read,
of a single key as well as a prefix or pattern, needs the object-store module.
See [Object storage](#object-storage).

The readers return each value as the declared column type, including its type
modifier. They apply it as PostgreSQL's input functions do. A `numeric(p,s)`
column rounds each value to scale `s`. A value with more than `p - s` digits
before the point is an error, SQLSTATE 22003 (`numeric field overflow`). A
`varchar(n)` column refuses a longer value with SQLSTATE 22001 (`value too long`),
unless the extra characters are spaces; those it drops. A `timestamp(p)` or
`time(p)` column rounds to `p` fractional digits. This holds for `read_parquet`,
`import_parquet`, `iceberg_scan` and both foreign-data wrappers, and for array
elements and composite fields. So `CREATE TABLE AS` or `INSERT ... SELECT` from a
reader never stores a value that breaks the declared type. A row that an Iceberg
delete removes is not checked.

### Glob patterns too large to match

The readers refuse a glob pattern that is too large for glibc to match
safely, with error 54000 (`program_limit_exceeded`), before they read
anything (#1968, #1972):

- a pattern of 4096 bytes (`PATH_MAX`) or more, measured for a local
  pattern in its folded form (see below);
- a local pattern with more than 128 `/` after its first `*`, `?` or `[`,
  counted in its folded form;
- an `s3://` pattern with more than 128 `*`. The reader refuses it before it
  lists the prefix.

The reader counts and expands a local pattern in a folded form. In that
form, each run of `/` becomes one `/`, and a `.` name followed by `/` is
dropped. The kernel
opens the same file by either spelling, so the files read do not change. So
`'/w/s[p]' || repeat('/.', 200) || '/a.parquet'` has 201 levels as written,
but 1 in the folded form, and the reader reads `/w/sp/a.parquet`. With
`repeat('/.', 5000)` the pattern is over 4096 bytes as written but not in
the folded form, and the reader reads it too. Two names are kept as written:

- a `.` at the end, or a `.` that only `/` follow, because it makes the
  pattern match only directories. Without it, `glob(3)` matches a pattern
  that ends in `/` against a file, so `'/w/s[p]/a.parquet/./'` would read
  `/w/sp/a.parquet` (#1977 review);
- a name followed by `..`, because when that name is a symbolic link, the
  kernel goes up from the directory the link leads to.

A backslash before a `/` keeps the `/` from being folded with what follows
it, and a name such as `\.` is not dropped. So `tier_partition`, which folds
these as well as a name followed by `..`, can find fewer levels than the
reader does.

`glob(3)` and `fnmatch` use stack space for each such level, and a larger
pattern could crash the server. The limits are those of
[`path_glob_matches`](#pgcolumnarpath_glob_matchespattern-text-path-text-returns-boolean).
The reader checks the pattern before it looks for an object of that exact
name. So an `s3://` key that holds more than 128 `*` cannot be read by name.

The reader also bounds the walk of a local pattern on the filesystem
(#1984). Each real directory lists `.` and `..`, and a name such as `.*`
matches both. So each level of `.*/` in a local pattern multiplies the walk.
The reader counts each directory it opens, each name it reads and each
`stat` as one step. It stops after 1,000,000 steps with error 54000, the
error of `path_glob_matches`, and reads no file. The count covers every
name the walk reads in every directory the pattern reaches, not only the
names that match. So a glob fails when the directories it walks hold more
than about 1,000,000 names in all. That includes a partitioned tree such as
`<tree>/*/*.parquet` whose directories are each small: 400 directories of
2,600 names each are refused. Read such a tree as a directory instead. A
directory read finds every `*.parquet` in its subdirectories and does not
count steps. We measured on PostgreSQL 18 with glibc 2.43. A pattern of 18
levels of `.*/` is refused after about 0.25 s. A glob that matches 2000
files among 12,000 names reads every match.

A cancel, a `statement_timeout`, a `transaction_timeout` (PostgreSQL 17
and later) or `pg_terminate_backend` stops the walk. Before, the walk did not stop for any of them: with 15
levels of `.*/` it ran for minutes, and only SIGKILL stopped it. An
interrupt that raises no error, such as the one
`client_connection_check_interval` sets, does not stop the walk; the reader
handles it once the walk ends.

If a cancel arrives while interrupts are held off, the reader cannot process
it, and the walk stops again at once on every attempt. After 100 such
attempts the read fails with error 57014,
`could not expand pattern "...": interrupted 100 times`.

### pgcolumnar.read_parquet(path text) returns setof record

Returns the rows of a Parquet file. You must supply a column definition list. It
gives the names of the output columns and their types. Each column binds the
file column of the same name (#2109), so the list can name any subset of the
file's columns, in any order. The reader decodes only the columns it binds. It
uses the same rules for type compatibility as the import functions.

A name is matched as PostgreSQL spells it, byte for byte. An unquoted name is
folded to lower case, so a file column named `Region` needs `"Region"` in the
list, or `match_by => 'name_ci'` (below). A name matches a top-level column of the file. It also matches a nested column
by the dotted path `parquet_schema` lists for it. For example, `"s.name"` reads
field `name` of struct `s` as a scalar. A struct
field is never bound by its own name alone: `id` binds a top-level `id`, not
`s.id`.

- A name the file lacks raises SQLSTATE 42703, `column "x" is not in the
  Parquet file`.
- A name that matches two columns raises 42702. Two columns of one name do,
  and so do two that differ only in case under `name_ci`. So does a top-level
  column named `s.id` beside struct `s` with a field `id`.
- Two list columns that bind the same file column, such as `region` and
  `"REGION"` under `name_ci`, or a composite `s` and `"s.id"`, raise 42701.
- A composite column binds a struct by name. Its fields bind the struct's leaf columns in order. Each field must have the
  name of the leaf it binds, or the read raises 42804. Without that check a composite with two fields of one
  type in the other order would read them swapped.

Each error's DETAIL names the file, so a read of a directory, a prefix or a
glob says which of its files does not match. A directory whose files add or
reorder columns reads by name, as long as every file has the columns in the
list. Use `parquet_schema` to see a file's columns and the type to declare for
each. A composite column covers all the leaves of its struct. It stands for
the deepest struct that holds all the leaves it binds. It is NULL only when that
struct, or a struct around it, is NULL. For example, a composite `(b int, c int)`
over `s struct<inner struct<b, c>>` stands for `inner`, so it is NULL when
`inner` is NULL. A composite column whose leaves sit in no one struct is an
error. Two top-level columns are an example, and so is one top-level column under
a one-field composite. Nothing in the file says when that composite is NULL
(#2079).

A string cell read into a `text` or `varchar` column must be valid in the
server encoding (#1821). A cell with an invalid byte sequence or an embedded
NUL byte stops the read with SQLSTATE `22021`, as COPY does. The message names
the Parquet column and the first bad bytes. This applies to the foreign table,
the import functions and `iceberg_scan` too, because they share the reader.
The same check applies to a string read into `numeric`, `json` or `jsonb`.

A string column, a BYTE_ARRAY that is not a DECIMAL, reads into `numeric`,
`json` and `jsonb` (#2114). The type's input function parses each value, as a
cast from `text` does. So `numeric` keeps `NaN`, `Infinity`, `-Infinity` and
its scale, and `json` keeps its text exactly. A declared `numeric(p,s)` rounds
the value as the cast does. A value that is not one of the type raises the
type's own error, `invalid input syntax` (SQLSTATE `22P02`). A value too wide
for a declared `numeric(p,s)` raises `numeric field overflow` (`22003`).
This is how `export_parquet` writes an unconstrained `numeric`, a
`numeric(p,s)` with `p` above 38, `json` and `jsonb`. Other writers' numbers
held as strings, and JSON written as a string with the JSON annotation, read
the same way. Other target types still refuse a string column with `42804`.

```sql
SELECT * FROM pgcolumnar.read_parquet('/data/events.parquet')
  AS t(id bigint, customer_id int, amount numeric(12,2), kind text, ts timestamptz);

-- two of the columns, in another order
SELECT * FROM pgcolumnar.read_parquet('/data/events.parquet')
  AS t(kind text, amount numeric(12,2));

-- read a whole directory
SELECT count(*) FROM pgcolumnar.read_parquet('/data/events/')
  AS t(id bigint, customer_id int, amount numeric(12,2), kind text, ts timestamptz);
```

**Changed in #2109.** Before, the reader bound the list to the file's leaf
columns by position. The list had to hold every leaf column in file order.
A list whose names the file does not have now raises 42703 where it used to read
by position. Add `match_by => 'position'` to keep the old binding. Take a list that named the file's columns in another order, with the same
types. It used to return each value under the other name with no error. It now returns the right columns.
Any other read that succeeded before returns the same rows, or raises one of
the errors above. Those are a name the file lacks, a name two file columns
share, and a composite field named unlike its struct field.

### pgcolumnar.read_parquet(path text, match_by text) returns setof record

Returns the rows of a Parquet file, binding the column definition list as
`match_by` says:

- `name`, the default of `read_parquet(path)`: each column binds the file column
  of the same name, compared byte for byte.
- `name_ci`: the same, with ASCII letters compared without case. A name that
  then matches two columns raises 42702.
- `position`: the binding before #2109. The list must hold every leaf column of
  the file, in file order, and the names are not compared. A list with fewer
  columns is an error whose message gives the file's leaf column count and the
  count the list expands to.

Any other value raises 22023. An untyped literal as the second argument, such as `'{1,2}'`, resolves to this
form, not to the field-id form below. So it is refused as a `match_by` value. Write `ARRAY[1,2]` or `'{1,2}'::int[]` to read
by field id.

```sql
SELECT * FROM pgcolumnar.read_parquet('/data/events.parquet', match_by => 'name_ci')
  AS t(kind text, amount numeric(12,2));

-- any names, every column in file order
SELECT * FROM pgcolumnar.read_parquet('/data/events.parquet', match_by => 'position')
  AS t(c1 bigint, c2 int, c3 numeric(12,2), c4 text, c5 timestamptz);
```

### pgcolumnar.read_parquet(path text, field_ids integer[]) returns setof record

Returns the rows of a Parquet file, binding output columns to file columns by
Parquet field id rather than by name. Output column `i` is bound to the file
column whose field id equals `field_ids[i]`. The reader decodes only those
columns, in the order given, whatever their order in the file. The array length
must equal the column definition list length. This is the projection form Apache
Iceberg uses (#388). A data file written before a column rename still carries the
old name, and columns are selected by id.

The file must carry field ids. A file written without them is an error that
directs you to the by-name form above. Each requested id must match exactly
one scalar column of a compatible type. A compatible type includes Iceberg's two
exact widenings: an integer `INT32` column reads as `bigint`, and a `FLOAT`
column as `double precision`. The by-name form above does not widen. An
absent id is an error. So is an id that matches more than one column, or an
array or composite output column. An id that belongs to a struct, list or map is
refused as nested, whatever the output column's type (#1788). None is a silent
wrong column. Read the ids a file carries with `parquet_schema`. It does not
list the ids of a struct's fields; the `parquet_schema` section below says how
to find them.

<!-- doc-run: needs: a Parquet file that carries field ids -->
```sql
-- the file has columns alpha (id 7), beta (id 3), gamma (id 12);
-- read gamma then alpha, by id, in that order
SELECT * FROM pgcolumnar.read_parquet('/data/events.parquet', ARRAY[12, 7])
  AS t(g int, a int);
```

### pgcolumnar.read_parquet(path text, hive_partitioning boolean) returns setof record

Returns the rows of a Parquet file, directory or glob as the one-argument form
does. With `hive_partitioning` true it also reads Hive-style partition columns
from the path (#2107). A tree written as `year=2024/region=eu/part-0.parquet`
carries two column values in its directory names, and the files hold only the
other columns. With `hive_partitioning` false the call reads as the one-argument
form.

`read_parquet(path text, match_by text, hive_partitioning boolean)` combines
the two options: the partition columns read from the path, and the other
columns bind as `match_by` says. Name the arguments, as in
`read_parquet(path, match_by => 'name_ci', hive_partitioning => true)`.

A declared column is a partition column when its name is the key of a
`key=value` directory component below the path's root. The root is the path
itself for a file, a directory or a prefix. For a glob it is the part before the
directory that holds the first glob character, so `'/data/t/*/*.parquet'` has the
root `/data/t/`. A component above the root does not set a column, and neither
does a file named `col=value.parquet`. Keys are taken from every file the path
names, and every file must then carry every one of them. A file without one is
refused with `HV004`, and the message names the file. Keys that no declared
column names are ignored.

The value is percent-decoded first, so `us%2Fwest` reads as `us/west`.
`__HIVE_DEFAULT_PARTITION__`, which Hive, Spark and pyarrow write for a null
value, reads as NULL. The text is then converted with the declared type's input
function. A value that does not convert raises that type's error, such as
`22P02`. A context line names the column, the value and the file.

A partition column has no file column, so the binding skips it. By name, it is
never refused as missing (`42703`). By position, it does not count among the
file's leaf columns. The other columns bind as in the one-argument form, by name
unless `match_by` says otherwise, so they may come in any order.

A partition column that the file also holds as a top-level column is refused
with `42702`, naming the column and the file. The reader does not choose one of
the two values. Under `match_by => 'name_ci'` the names compare without case, so
a file column `Region` clashes with the key `region`, since `region` would bind
it. The keys themselves match the declared names exactly. A declared column that
is neither in the file nor a partition key gets the error it gets without
`hive_partitioning`. That is `42703` by name and `42804` by position.

`hive_partitioning` is off unless you turn it on, because a value read from a
directory name changes the rows a query returns. With it off, a declared
partition column is refused as a column the file lacks. The error has a context
line that names the key and says to read it with `hive_partitioning => true`.

`read_parquet` is a function, so it sees no predicate and reads every file. To
skip the files that a predicate on a partition column excludes, use a foreign
table with the `hive_partitioning` option.

<!-- doc-run: needs: a Hive-partitioned Parquet tree -->
```sql
-- /data/sales/year=2024/region=eu/part-0.parquet holds (id, amount)
SELECT year, region, sum(amount)
  FROM pgcolumnar.read_parquet('/data/sales/*/*/*.parquet', hive_partitioning => true)
       AS t(id bigint, amount int, year int, region text)
 GROUP BY 1, 2;
```

### pgcolumnar.parquet_schema(path text) returns table(column_name text, data_type text, nullable bool, field_id int)

Reports the top-level columns of a Parquet file and the PostgreSQL type each maps
to, without reading the data. Useful for writing the column definition list for
`read_parquet` or a foreign table. For a directory or glob it describes the first
file. The type it reports holds every value the column can store. So an unsigned
`UINT_32` column reports `bigint`, and a `UINT_64` column reports `numeric(20,0)`.
A `FLOAT16` (half-precision) column reports `real`, which holds each of its values
exactly. It also reads into `double precision`, and into `bytea` as its raw bytes.

A millisecond or microsecond timestamp column that holds instants
(`isAdjustedToUTC=true`, or the older `TIMESTAMP_MILLIS` or `TIMESTAMP_MICROS`
type) is reported as `timestamp with time zone`. A column of wall times
(`isAdjustedToUTC=false`) is reported as `timestamp without time zone`. Each
advised type reads the value unchanged. See
[Timestamps and time zones](user-guide.md#read-parquet-files-in-place).

A legacy `INT96` timestamp column, which Spark, Hive and Impala write, is reported
as `timestamp with time zone`. The reader takes an `INT96` value as an instant in
UTC, as Spark and Hive write it. Impala writes wall time instead, so its values
read shifted; see [Limitations](limitations.md#reading-external-parquet). A read keeps
whole microseconds and drops the nanosecond digits by rounding down. The column
also reads into `timestamp`, which gets the wall time in the session time zone.
A value whose nanoseconds fall outside the day, or whose Julian day is outside the
timestamp range, is refused with SQLSTATE 22008. The DETAIL names both the Julian
day and the nanoseconds the file stores.

The rows are the column definition list that `read_parquet` needs: declare one
column per row, with the reported type. A nested column that `read_parquet` reads
as one column gets one row under its own name:

- A list of a scalar reports that type's array type, for example `bigint[]`.
- A struct of scalar fields reports its field list, for example
  `composite (a bigint, b text)`. Create a composite type with those fields,
  `CREATE TYPE s_t AS (a bigint, b text)`, and declare the column as `s_t`.
  A field name that needs quotes comes quoted, so the list works as written.

`read_parquet` reads any other nesting leaf by leaf, so `parquet_schema` reports
one row for each leaf. A map, a list of structs, a struct of a struct and a struct
that holds a list are examples. Each row is named by the leaf's path in the file,
joined with dots, for example `m.key_value.key`. Its type is an array type when
the leaf repeats. So a map with string keys and bigint values reports
`m.key_value.key` as `text[]` and `m.key_value.value` as `bigint[]`. A dotted name
must be quoted in a column definition list, because the reader binds it by that
name.
Two rows can share a name, for example when the file also has a top-level column
named `s.t.list.element`. That name raises 42702 by name; read such a file with
`match_by => 'position'`.

`data_type` is NULL for a leaf that no column type reads correctly. A leaf under
two repeated levels, such as the elements of a list of lists, is one example.
`read_parquet` cannot read a file that holds such a leaf. Declared as an array,
the leaf fails with SQLSTATE 42804, because a one-dimensional array would lose
the inner lists. Declared as a scalar, it fails as unexpectedly repeated.
`read_parquet` and the `pgcolumnar_parquet` foreign table bind by name, so leave
the column out of the list to read the others (#2109). `import_parquet`, and a
read with `match_by 'position'`, bind every column by position and refuse the
file (#1917).

`nullable` for a nested column says whether the column itself can be NULL. A
NULL list element or struct field does not make it true. On a leaf row it is true
when an OPTIONAL element sits on the leaf's path above its first repeated element.

`field_id` for a list or struct row is the column's own id. A leaf row carries
the leaf's own id. The ids of a struct's fields do not appear when the struct has
its own row. `read_parquet(path, ids)` still reads a struct field by its id, as a
scalar column. Read those ids with another Parquet tool, for example pyarrow's
`ParquetFile(path).schema`.

When a reader refuses a declared column type, the message names the function or
foreign-data wrapper you used, for example
`column "c" has type money, which pgcolumnar.read_parquet does not support`.

`field_id` is the Parquet schema field id the column carries. Formats such as
Apache Iceberg use it to select columns by id rather than by name. It is NULL when
the writer emitted no field id. A field id of 0 is a real value, so a NULL and a 0
mean different things.

```sql
SELECT * FROM pgcolumnar.parquet_schema('/data/events.parquet');
```

### pgcolumnar.read_avro_manifest(path text) returns table(status int, content int, file_path text, file_format text, record_count bigint, file_size_in_bytes bigint, partition text, sequence_number bigint)

Decodes an Apache Iceberg Avro manifest file and reports its data-file entries.
Each row is one entry: the file path, format, row count, byte size, partition,
and the entry's data sequence number. The partition is rendered as `name=value`
(see [How a partition value is shown](#how-a-partition-value-is-shown)). The
sequence number is NULL when the entry inherits it from the manifest. That is
the usual case for a freshly written manifest. It is the ordering key for
reading tables with deletes. A position delete applies to data files with a
lower or equal sequence number, the same commit or earlier. An equality delete
applies to a strictly lower one. The caller needs the `pg_read_server_files`
role, which superusers hold. This is the first step of Iceberg support (#388).
It is a standalone Avro object-container reader, decoded against the schema
embedded in the file, so a v3 manifest reads structurally. It reads a local
file. An object-storage URL is refused with `0A000`; see
[Object storage](#object-storage). A caller without `pg_read_server_files` gets
`42501` for a URL too. It does not resolve a table's snapshot or apply delete
files. To read a whole table, use `iceberg_scan`.

<!-- doc-run: needs: an Iceberg table -->
```sql
SELECT file_path, record_count, partition
  FROM pgcolumnar.read_avro_manifest('/data/warehouse/db/events/metadata/abc.avro');
```

### pgcolumnar.read_manifest_list(path text) returns table(manifest_path text, manifest_length bigint, content int, partition_spec_id int, added_files_count int, existing_files_count int, deleted_files_count int, added_rows_count bigint, existing_rows_count bigint, deleted_rows_count bigint, sequence_number bigint, min_sequence_number bigint, added_snapshot_id bigint)

Decodes an Apache Iceberg snapshot manifest-list Avro file and reports its
`manifest_file` entries. Each row names one manifest the snapshot points at. It
carries the manifest's length, content type (0 data, 1 deletes), and partition
spec. It also carries the added, existing, and deleted file and row counts the
writer recorded. The caller needs the `pg_read_server_files` role, which
superusers hold. This is step two of Iceberg support (#388). It reads the same
Avro object-container format as `read_avro_manifest`, decoded against the schema
embedded in the file. A v3 manifest list therefore reads structurally. It reads
a local file. An object-storage URL is refused with `0A000`; see
[Object storage](#object-storage). A caller without `pg_read_server_files` gets
`42501` for a URL too. It does not resolve a table's current snapshot or open the
manifests it names. To read a whole table, use `iceberg_scan`.

<!-- doc-run: needs: an Iceberg table -->
```sql
SELECT manifest_path, added_files_count, added_rows_count
  FROM pgcolumnar.read_manifest_list('/data/warehouse/db/events/metadata/snap-123.avro');
```

### pgcolumnar.iceberg_current_snapshot(metadata_path text) returns table(snapshot_id bigint, parent_snapshot_id bigint, sequence_number bigint, timestamp_ms bigint, operation text, manifest_list text, schema_id int)

Reads an Apache Iceberg table `metadata.json` and reports the current snapshot
the table declares. The file may be plain or gzip-compressed (`*.gz.metadata.json`
or `*.metadata.json.gz`). The current snapshot is the one whose id equals the file's
`current-snapshot-id`. The row carries its sequence number, commit timestamp,
and operation (`append`, `overwrite`, `delete`, `replace`). It also carries the
manifest-list file the snapshot points at and its schema id. It returns one row,
or no rows when the table has no current snapshot. The caller needs the
`pg_read_server_files` role, which superusers hold. The metadata path can be a
local file or an `s3://`, `http://` or `https://` URL, as for `iceberg_scan`.
A remote path is read with the server process environment's credentials. The
function reports the `manifest_list` path as the file records it, without
opening it. Decode that file with `read_manifest_list`, or read the table with
`iceberg_scan`.

<!-- doc-run: needs: an Iceberg table -->
```sql
SELECT snapshot_id, operation, manifest_list
  FROM pgcolumnar.iceberg_current_snapshot('/data/warehouse/db/events/metadata/v3.metadata.json');
```

### pgcolumnar.iceberg_data_files(metadata_path text) returns table(file_path text, file_format text, record_count bigint, partition text)

Lists the live data files of an Apache Iceberg table at its current snapshot.
It resolves the current snapshot from `metadata.json`, reads that snapshot's
manifest list, then each manifest. It returns one row per data-file entry: the
file path, format, row count, and partition rendered as `name=value` (see
[How a partition value is shown](#how-a-partition-value-is-shown)). The
caller needs the `pg_read_server_files` role, which superusers hold. It returns
no rows when the table has no current snapshot.

The absolute paths recorded in the table are rebased onto the table's actual
location. That location is taken from where `metadata.json` sits. A table copied
to a new directory therefore still reads. A recorded path that points outside
the table location is refused, not read.

A data file that the current snapshot removed is not live, so it is skipped. A
copy-on-write delete or a filtered overwrite records the file it replaced this
way, as a manifest entry with status 2 (DELETED).

Delete files are refused, not ignored. A snapshot that carries a live delete
file raises an error here. It does not return rows the table says are gone. To
read a table that uses deletes, use `iceberg_scan`, which applies position,
equality, and deletion-vector deletes. A delete file that the current snapshot
removed is not live, so it is skipped too. A rewrite or compaction that removes
every old delete file leaves a delete manifest that holds only such entries
(#1829); that table lists normally. A delete manifest that holds a live
data-file entry is corrupt, and is refused with SQLSTATE XX001.

#### How a partition value is shown

`iceberg_data_files` and `read_avro_manifest` show the partition as text. Each
field is `name=value`, and fields are joined by commas. The text is always valid
in the database encoding, and each value can be read back exactly:

| Partition value | Shown as | Example |
|---|---|---|
| integer, long, and the `date`, `time`, `timestamp`, `bucket`, `truncate` and temporal transform results | the stored integer (days, hours or microseconds for the temporal ones) | `id=7`, `ts_day=19783` |
| boolean | `true` or `false` | `flag=true` |
| decimal | the exact value, with the column's scale | `price=-0.50` |
| float, double | the shortest text that reads back as the same value | `x=0.1` |
| binary, fixed, uuid | `\x` and lowercase hex, as `bytea` prints it | `b=\xfffe` |
| string | the value, with `%`, `,`, `=`, control characters and DEL written as `%` and two hex digits | `s=a%2Cb%3Dc` |
| NULL | the field name alone, with no `=` | `s` |

An empty string is `s=`, so it differs from NULL. In a database whose encoding is
not UTF8 or SQL_ASCII, a non-ASCII string is also percent-encoded, byte by byte
of its UTF-8 form (`city=caf%C3%A9`). So is a string that is not valid UTF-8.
Field names follow the string rule.

<!-- doc-run: needs: an Iceberg table -->
```sql
SELECT file_path, record_count, partition
  FROM pgcolumnar.iceberg_data_files('/data/warehouse/db/events/metadata/v3.metadata.json');
```

### pgcolumnar.iceberg_scan(metadata_path text) returns setof record

Reads an Apache Iceberg table at its current snapshot. You supply a column
definition list. Each output column name is resolved to a field id through the
table's current schema. Every live data file is then read, projected by those
ids. Iceberg selects columns by field id. A data file written before a column
was renamed still reads. The name in the file need not match, only the id. The
caller needs the `pg_read_server_files` role, which superusers hold.

The output column names must be fields of the table's current schema; a name
that is not is an error. Matching is case sensitive against the schema, so quote
a mixed-case name in the column definition list to preserve its case. Only
Parquet data files are read.

The table may live in object storage. A metadata path of `s3://`, `http://`, or
`https://` reads the metadata, manifests, data files, and delete files from the
endpoint. The endpoint must be listed in `pgcolumnar.objstore_allowed_endpoints`,
and credentials come from the process environment, the same way `read_parquet`
reads a remote file. The results are identical to reading the same table from a
local path.

A data file written outside Iceberg carries no field ids. Such a file is read
through the table's `schema.name-mapping.default` property, which maps each
field id to the column names an id-less file may use. Each id-less column is
bound to the field id whose mapping lists its name. A file that carries field
ids ignores the mapping. An id-less file with no such property is refused,
because the specification defines no positional fallback, and the error names
the property. The mapping is read for top-level scalar columns. Equality
deletes bind their columns through the same mapping, so an imported table that
later receives an equality delete still reads (#2088).

A struct, list or map field reads into a composite or array type (#2118). A
struct reads into a composite type whose attributes name the struct's fields.
They bind by exact, case-sensitive name, so the composite may hold any subset
of the fields in any order. A list reads into a one-dimensional array of its
element's type. A map reads into an array of a composite type with exactly two
attributes, named `key` and `value`, one element per entry in file order. A leaf
inside takes the same types as a top-level column, and a promoted leaf widens
the same way. Each node binds by its Iceberg field id, so a renamed, reordered
or re-added nested field reads correctly. A struct field added after a file was
written reads as null in that file. The same holds for `iceberg_rest_scan` and
the `pgcolumnar_iceberg` foreign-data wrapper.

<!-- doc-run: needs: an Iceberg table -->
```sql
CREATE TYPE point_xy AS (x int, y int);
CREATE TYPE tag_kv AS (key text, value int);
SELECT id, pos, tags, attrs
  FROM pgcolumnar.iceberg_scan('/data/warehouse/db/events/metadata/v3.metadata.json')
    AS t(id bigint, pos point_xy, tags text[], attrs tag_kv[]);
```

Null and empty come from the data file's definition levels, never from the
Iceberg `required` flags. A null struct is distinct from a struct whose fields
are all null, and a null list from an empty one. Deletes apply to nested
columns as they do to scalar ones.

These forms are refused when the schema is bound, before any data file is
opened, so no filter can hide the refusal:

- Two repeated levels on one path, such as a list of lists, a list of maps or a
  map of lists, raise SQLSTATE `0A000`. A PostgreSQL array cannot hold ragged
  lists. The message names the column and the inner type. The foreign-data
  wrapper raises this only when a query reads the column.
- A declaration that does not fit the field raises `42804`. A struct declared as
  a scalar is one, and a list declared as a composite is another. So is a map
  composite with an attribute other than `key` and `value`. A domain anywhere inside a
  nested column, or a leaf type the field cannot be read as, is refused too.
- A composite attribute that names no field of the struct raises `42703`.
- A nested field with an `initial-default` raises `0A000`, as a top-level one
  does.

A data file is refused when it stores a nested column in a form Iceberg writers
do not produce. A legacy two-level list raises `0A000`. So does a nested column
in a file without field ids, because the name mapping binds only top-level
primitive columns. A map key that is not REQUIRED raises `XX001`, as do
inconsistent repetition or definition levels. The error names the data file.

A projected column that the file does not carry reads as null. This covers a
column added to the schema after the file was written. It also covers a column
an id-less file has but the mapping does not bind. The file's other columns
return their real values.

A column whose type was promoted reads as its current type. Iceberg allows three
promotions: `int` to `long`, `float` to `double`, and a `decimal` to a larger
precision at the same scale. A data file written before the promotion still
stores the old type, and its values are widened as they are read. Declare such a
column with the current schema's type: `bigint`, `double precision` or `numeric`.
Files from before and after the promotion read together. An equality delete on a
promoted column applies to both, whichever type its own file stores. A declared
type narrower than a file's stored type is refused. So a column declared with its
pre-promotion type errors once a file written after the promotion is live.

Row-level deletes are applied, each kind under its own Iceberg sequence rule.
A position delete drops the row ordinals it lists from the data file it names.
It applies when that data file's data sequence number is at or below the
delete's. A position delete can affect data written in the same commit, so the
two may share a sequence number. An equality delete drops every data row that
equals a delete row on all of the delete file's `equality_ids` columns. It
applies only when the data file's sequence number is strictly below the
delete's. An equality delete never affects data from its own commit. A null
delete value matches a null data value, and only a null. Columns in the delete
file beyond `equality_ids` do not take part in the match. A delete that is not
strictly newer than any data file has no effect and is skipped.

Format version 3 encodes position deletes as deletion vectors. A deletion
vector is a compressed bitmap of row ordinals, stored as a blob in a Puffin
file and scoped to one data file. It applies under the same sequence rule as a
position delete file. When a deletion vector applies to a data file, position
delete files for that file are ignored. The Iceberg specification requires the
writer to fold their deletes into the vector. A snapshot may carry at most one
deletion vector per data file; a second one is refused. The blob's checksum,
its offsets against the Puffin footer, and its recorded cardinality are all
verified, and a mismatch is refused. Deletion vectors in a table below format
version 3 are refused, as is a compressed Puffin footer.

An equality delete written under a partitioned spec is applied within its
partition. Its stored partition values are compared against each data file's,
and it removes rows only from data files in the same partition. A delete for a
partition that holds no data removes nothing. Some equality-delete forms are
refused rather than ignored. A table using them errors instead of returning
rows it should have removed. A delete column is refused when its type has no
supported mapping; the supported types are `int`, `long`, `string`, `boolean`,
and `date`. A delete column that is no longer in the table's current schema is
refused. A delete column missing from an older data file is also an error.
So is a delete column that an id-less data file's name mapping does not bind. A
partition value the reader cannot compare exactly, such as a floating-point
value, is refused. The recorded file paths are rebased
onto the table's actual location and resolved against a path boundary. A
relocated table reads, and a path pointing outside the table is refused.
Applying equality deletes reads each affected data file's delete columns
twice. A probe pass computes the row ordinals to drop. Each applicable
equality-delete file is read once per scan into an in-memory hash table keyed
on its `equality_ids` columns. The probe hashes each data row once per delete
file and walks only that hash's bucket. There it compares the data row only
with delete rows that have the same hash. The cost therefore grows with the number of data
rows times the number of applicable delete files, plus the number of delete
rows. It no longer grows with data rows times delete rows. All delete rows stay
in memory until the scan ends. With `client_min_messages = debug1`, the scan
reports the probe of each data file in a `DEBUG1` message. It gives the data
rows, the delete files and rows, the bucket rows visited, the longest walk, the
comparisons, and the rows matched.

A malformed manifest is refused, not read as far as it parses. A manifest entry
that records no data-file path is an error, as is a manifest whose embedded Avro
schema is not well formed. An enum value outside the Iceberg spec is refused with
`XX001` and the value in the message. A data file `content` or an entry
`status` must be 0, 1 or 2. A manifest list `content` must be 0 or 1.

<!-- doc-run: needs: an Iceberg table -->
```sql
SELECT id, region, sum(amount)
  FROM pgcolumnar.iceberg_scan('/data/warehouse/db/events/metadata/v3.metadata.json')
    AS t(id bigint, region text, amount int)
  GROUP BY id, region;
```

### pgcolumnar.iceberg_rest_table_location(catalog_uri text, namespace text, table_name text) returns text

Also `iceberg_rest_table_location(catalog_uri text, namespace text[], table_name text)`.
See [Name a namespace](#name-a-namespace).

Resolves a table named by an Iceberg REST catalog to the URI of its current
metadata file. The function calls the catalog over HTTP or HTTPS. It reads the
catalog configuration, loads the table, and returns the reported metadata
location. That location is an ordinary metadata path, so it is read with
`iceberg_scan` and the other functions above.

The catalog endpoint is subject to `pgcolumnar.objstore_allowed_endpoints`, the
allow-list that governs every other remote access. The module refuses a host
that resolves to a link-local range or a known instance-metadata address, whether
or not it is listed. See
[the refused ranges](best-practices.md#run-object-storage-safely).
The request is carried by the `pgcolumnar_objstore` module, so no additional TLS
library is loaded into the server process. HTTPS requires the module to be built
with OpenSSL, as for object storage.

The first argument is either a catalog URI or the name of a foreign server. A
value beginning with `http://` or `https://` is a URI. Any other value names a
server. A server name can never look like a URI, so the two forms never collide.

When the first argument is a URI, the token comes from the environment. It is
read from the `PGCOLUMNAR_ICEBERG_REST_TOKEN` variable in the server process. It
is never a function argument, so it does not appear in the statement log or in
`pg_stat_activity`. A catalog that needs no token is queried without one.

When the first argument names a server, the catalog URI comes from the server
and the token comes from the current role's user mapping. The role needs `USAGE`
on the server, as `dblink` requires for a named server. Without it the call is
refused with SQLSTATE 42501 before any mapping is read or any request is made,
even through a `PUBLIC` mapping. So `REVOKE USAGE ON FOREIGN SERVER` takes the
server away from a role. The token lives in
`pg_user_mapping`, which is not world-readable, so one role's token is not
visible to another. A role with no mapping and no token is refused. A superuser,
or a mapping that sets `credentials_required 'false'`, uses the environment token
instead.

A user mapping may carry OAuth2 client credentials rather than a static token.
When it sets `oauth_client_id` and `oauth_client_secret`, the catalog is asked to
mint a bearer by the client-credentials grant. The request goes to
`oauth_token_uri` when set, otherwise to `{catalog_uri}/v1/oauth/tokens`, with an
optional `oauth_scope`. The client secret travels in the request body, never a
URL or a log line. A mapping that sets only one of the pair is refused before any
request is made, even when it also sets a static `token`. A mapping that sets a
`token` and the complete pair uses the token and mints no bearer.

The function requires the `pg_read_server_files` role, like the other Iceberg
functions. The server form also requires `USAGE` on the server.

#### Name a namespace

Every REST function that takes a namespace accepts it in two forms:

- **`text`**, with levels separated by dots, such as `'analytics.daily'`. The
  function splits the text on every dot. So this form cannot name a level that
  itself contains a dot.
- **`text[]`**, one element per level, such as `ARRAY['analytics', 'daily']`.
  Each element is one level, exactly as given, so a level may contain a dot:
  `ARRAY['analytics.v2']` is the single level `analytics.v2` (#1865).

A bare string literal, such as `'analytics'`, selects the `text` form. The
`text[]` array must have one dimension, at least one element, and no `NULL`
element. Otherwise the call fails with SQLSTATE 22023 (22004 for a `NULL`
level).

A level may be empty. The Iceberg REST catalog accepts a namespace with an
empty level, so pgcolumnar sends it as given. A `text[]` element `''` is an
empty level. In the `text` form, a leading, trailing or doubled dot makes one,
as in `'.db'`, `'db.'` or `'db..x'`, and so does `''`. A stray dot often makes
one by mistake. So when the catalog answers 404 (not found), the error carries
a hint that names the empty level, such as
`Level 2 of 3 of the namespace is empty` (#1891). Both 404 errors carry it: "no
such namespace" (SQLSTATE 3F000) and "no such table" (SQLSTATE 42P01).

A namespace whose only level is empty, `ARRAY['']` or `''`, is refused with
SQLSTATE 22023 (#1922). The refusal comes before any request, including a
server's OAuth token request, so it does not depend on whether the catalog can
be reached. Its request path would hold
an empty segment, such as `/v1/namespaces//tables`. The Apache Iceberg REST
catalog answers that path with HTTP 400, and a proxy may collapse `//` to `/`.
The REST spec has no other way to write it. The error's hint reads
`Level 1 of 1 of the namespace is empty`.

`iceberg_rest_table_location` and `iceberg_rest_scan` refuse an empty table
name, `''`, with SQLSTATE 22023 (#1931). The error reads
`iceberg: the table name is empty`. The refusal comes before any request,
including a server's OAuth token request. The request path would end in an
empty segment, as in `/v1/namespaces/db/tables/`. A proxy that strips the
trailing slash would send it to the table list instead.

A table named `.` or `..` is refused with SQLSTATE 22023 too (#1948). So is a
namespace whose path segment would be `.` or `..`, such as `ARRAY['..']`. Such a
segment is a dot segment. A server or proxy that normalises the path removes
it, so `/v1/namespaces/db/tables/..` would reach `/v1/namespaces/db` instead.
The refusal comes before any request, including a server's OAuth token
request. On a catalog whose separator is `.`, the `text` forms `'.'` and `'..'`
are refused as well. Their levels join to `%2E` and `%2E%2E`, which a
normaliser may decode to dots. That check follows the request for
`/v1/config`, which names the separator. A name that only holds dots, such as
`a.b`, `...` or `.hidden`, is not a dot segment and is sent as given. So is
`ARRAY['db','..']`, whose path segment is not only dots.

A catalog cannot be asked about a level that contains its own namespace
separator, because the catalog would split that level in two. The function
then fails with SQLSTATE 22023 before it sends any request that names the
namespace. The Apache Iceberg REST
catalog uses `.` as its separator. On it, no form can name a level that
contains a dot, and pgcolumnar refuses `ARRAY['a.b']`. The check applies to the
`text` form too. For example, on a catalog with the default separator, a level
that holds the byte 0x1F is refused.

The error message names the level. It shows a control byte as `\xNN`, such as
`db\x1Fx`.

Every REST function first reads the catalog configuration (`GET /v1/config`) and
follows it:

- The `prefix` goes after `/v1/` in every later request. A prefix may contain
  `/`, such as `catalogs/main`; each part is sent as its own path segment.
- The `namespace-separator` joins the levels of a multi-level namespace in a
  request. The default is the unit separator, sent as `%1F`. The Apache Iceberg
  REST catalog advertises `%2E`.
- A key can be set in more than one place. The value in `overrides` wins.
  Next comes a top-level key of the same name, and last the value in `defaults`.

<!-- doc-run: needs: an Iceberg REST catalog -->
```sql
-- URI form: the token, if any, comes from the server environment, not the query
SELECT pgcolumnar.iceberg_rest_table_location(
         'https://catalog.example.com', 'analytics', 'events');
--> s3://warehouse/analytics/events/metadata/00042-....metadata.json

-- a namespace level that contains a dot: give the levels as text[]
SELECT pgcolumnar.iceberg_rest_table_location(
         'https://catalog.example.com', ARRAY['analytics.v2'], 'events');

-- server form: the token is per-role and stays in pg_user_mapping
CREATE SERVER cat FOREIGN DATA WRAPPER pgcolumnar_iceberg_catalog
  OPTIONS (catalog_uri 'https://catalog.example.com');
GRANT USAGE ON FOREIGN SERVER cat TO analyst;
CREATE USER MAPPING FOR analyst SERVER cat OPTIONS (token 's3cr3t');

SELECT count(*) FROM pgcolumnar.iceberg_scan(
  pgcolumnar.iceberg_rest_table_location('cat', 'analytics', 'events'))
  AS t(id bigint, region text, amount int);
```

The `pgcolumnar_iceberg_catalog` wrapper has a validator but no handler, so its
servers cannot be selected from as tables. It accepts `catalog_uri` and an
optional `warehouse` on a server. The `warehouse` selects a warehouse on a
multi-warehouse catalog and is sent as the `?warehouse=` parameter on the
`GET /v1/config` request. On a user mapping it accepts `token`, the OAuth2 options
(`oauth_client_id`, `oauth_client_secret`, `oauth_scope`, `oauth_token_uri`), and
`credentials_required`. A secret on a server, where options are world-readable,
is rejected. Setting `credentials_required 'false'` is restricted to a superuser.

When the catalog answers with an error status, the call fails with one of these
SQLSTATEs:

| Catalog reply | SQLSTATE |
|---|---|
| HTTP 401 or 403 | `28000` |
| HTTP 404 of type `NoSuchNamespaceException` | `3F000` |
| any other HTTP 404 | `42P01` |
| any other status but 200 | `08P01` |

When the reply carries the catalog's own error message, the error detail repeats
it as `The catalog said: <message>`. The message is cut to 512 bytes.

A catalog reply larger than 64 MiB is refused with `54000`, with the message
`columnar: response from "<url>" exceeded 67108864 bytes`.

A list that spans several pages, such as the tables in a namespace, gets the
same 64 MiB cap for all of its pages together. It is also refused with `54000`.

### pgcolumnar.iceberg_rest_scan(catalog_uri text, namespace text, table_name text) returns setof record

Also `iceberg_rest_scan(catalog_uri text, namespace text[], table_name text)`.
See [Name a namespace](#name-a-namespace).

Reads a table named by an Iceberg REST catalog at its current snapshot. It takes
a column definition list exactly like `iceberg_scan`. The catalog resolves the
table to its metadata location. That location is read through the same path, so
field-id projection and every delete rule apply unchanged. The catalog and
authentication rules are those of `iceberg_rest_table_location` above, including
the allow-list, the link-local refusal, and the environment bearer token.

The metadata location must be remote, such as `s3://` or `https://` (#2435). A
`file://` or schemeless location would let the catalog pick any server file
the caller may read. So it is refused with SQLSTATE 22023, unless a superuser
turns on `pgcolumnar.iceberg_rest_allow_local_metadata`. A test setup that
serves local tables needs that.

A catalog can vend storage credentials in its `loadTable` reply. The data,
metadata, and delete files are then read with those credentials, not the server
environment. Each file gets its own credential. For each file, the reader uses
the `storage-credentials` entry whose `prefix` is the longest match for the
file's location. A file that no prefix covers uses the flat `config` keys. If
the flat `config` vends no keys either, the read fails with SQLSTATE 28000 and
names the file. The server's own `AWS_*` credentials are never used for a table
whose catalog vends credentials. An entry, or a flat `config`, counts as a
credential only when it has both `s3.access-key-id` and `s3.secret-access-key`.
Vended credentials do not bypass the allow-list. The endpoint is still checked.
A table that vends no credentials is read with the ambient environment, as
before.

<!-- doc-run: needs: an Iceberg REST catalog -->
```sql
SELECT region, sum(amount)
  FROM pgcolumnar.iceberg_rest_scan('https://catalog.example.com',
                                    'analytics', 'events')
    AS t(id bigint, region text, amount int)
  GROUP BY region;
```

### pgcolumnar.iceberg_rest_namespaces(catalog_uri text) returns setof text

Lists the namespaces of a catalog, one per row, at every level. A multi-level
namespace is returned dot-joined, for example `analytics.daily`. Same catalog and
authentication rules as above.

The catalog lists only the direct children of a namespace. So the function asks
for the top level, then asks for the children of each namespace it finds
(`?parent=`). That is one request for the top level, plus one for each
namespace. A namespace can be up to 64 levels deep. If the catalog has a
namespace 65 levels deep, the function raises an error.

The function needs every one of these requests to succeed. If the catalog
answers an error to any of them, the function raises that error and returns no
rows. This includes a catalog that does not accept `?parent=`. On such a
catalog, list the tables of a namespace you know with `iceberg_rest_tables`.

Some catalogs also list nested namespaces at the top level. The function
returns each namespace once.

The dot-joined form is ambiguous: the single level `a.b` and the two levels
`a`, `b` both come out as `a.b`. To tell them apart, use
`iceberg_rest_namespace_levels`. An empty level keeps its dot: the levels `""`,
`x` come out as `.x` (#1922).

### pgcolumnar.iceberg_rest_namespace_levels(catalog_uri text) returns setof text[]

Lists the same namespaces as `iceberg_rest_namespaces`, each as a `text[]` of
its levels (#1865). The single level `a.b` comes out as `{a.b}`, and the two
levels `a`, `b` as `{a,b}`. You can pass a row back unchanged as the namespace
argument of the other REST functions, with two exceptions, described next. A
row with an empty level, such as `{db,""}`, passes back too (#1891). The
function also lists the children of such a namespace, such as `{db,"",x}`,
and their children, such as `{db,"",x,y}` (#1939).

A level may contain the catalog's separator. No request can name such a
namespace, so the function returns it but does not ask for its children.
Passing that row back fails with SQLSTATE 22023.

A catalog may also hold the namespace whose only level is empty. The function
returns it as `{""}`. Passing that row back fails with SQLSTATE 22023 too
(#1922). The function still asks for its children, with an empty `?parent=`.
The Apache Iceberg REST catalog reads an empty `?parent=` as `{""}`, so a child
such as `{"",x}` is listed, and passes back. A catalog that reads an empty
`?parent=` as the top level gives no children of `{""}`.

The rows `{"."}` and `{".."}` are listed too, and passing either back fails
with SQLSTATE 22023 (#1948). The function asks for their children with
`?parent=.` or `?parent=..`. A query value is not a path segment, so a
normaliser leaves it alone.

<!-- doc-run: needs: an Iceberg REST catalog -->
```sql
SELECT ns, t
  FROM pgcolumnar.iceberg_rest_namespace_levels('https://catalog.example.com') AS ns,
       LATERAL pgcolumnar.iceberg_rest_tables('https://catalog.example.com', ns) AS t;
```

> **Caution:** One level that holds the catalog's namespace separator makes
> this whole query fail with SQLSTATE 22023. The default separator is the byte
> 0x1F. Some catalogs use `.`, such as the Apache Iceberg REST catalog. Skip
> those rows first. On a catalog whose separator is `.`:

<!-- doc-run: needs: an Iceberg REST catalog -->
```sql
SELECT ns, t
  FROM pgcolumnar.iceberg_rest_namespace_levels('https://catalog.example.com') AS ns,
       LATERAL pgcolumnar.iceberg_rest_tables('https://catalog.example.com', ns) AS t
 WHERE NOT EXISTS (SELECT FROM unnest(ns) AS level WHERE level LIKE '%.%');
```

On a catalog with the default separator, replace `level LIKE '%.%'` with
`strpos(level, chr(31)) > 0`.

The row `{""}` also makes the whole query fail with SQLSTATE 22023 (#1922). To
skip it, add `AND ns <> ARRAY['']` to the `WHERE` clause. The rows `{"."}` and
`{".."}` do too (#1948). Add `AND ns NOT IN (ARRAY['.'], ARRAY['..'])` to skip
them.

### pgcolumnar.iceberg_rest_tables(catalog_uri text, namespace text) returns setof text

Also `iceberg_rest_tables(catalog_uri text, namespace text[])`.
See [Name a namespace](#name-a-namespace).

Lists the table names in a namespace, one per row.

Both list functions follow the catalog's `next-page-token`, so a catalog that
splits a list into pages is read to the end.

<!-- doc-run: needs: an Iceberg REST catalog -->
```sql
SELECT * FROM pgcolumnar.iceberg_rest_namespaces('https://catalog.example.com');
SELECT * FROM pgcolumnar.iceberg_rest_tables('https://catalog.example.com', 'analytics');
```

### The pgcolumnar_parquet foreign-data wrapper

Exposes a Parquet file, directory, or glob as a foreign table. The scan streams
one row group at a time. It holds a single row group rather than the whole file.
A `LIMIT` the plan satisfies early leaves the rest of the file undecoded. It
pushes work down: row groups whose min/max statistics exclude the
query's predicate are skipped, and only referenced columns are decoded. Skipping
requires a `column op constant` clause over an integer or floating-point column
with a constant of the same type; [limitations.md](limitations.md) lists the
conditions. A scan that skips nothing still returns correct rows.

The wrapper skips no row group on a column whose type modifier can change a
value, because the statistics hold the stored values. Examples are
`numeric(18,1)` over a file whose DECIMAL scale is 2, which reads a stored 99.99
as 100.0, and `timestamp(3)`, which rounds microseconds. A `timestamp(6)` column,
or a `numeric(p,s)` column with the file's own scale and at least its precision,
still skips.

The `path` option can name a local file, directory, or glob, or an
object-storage URL. A remote URL is an exact object, a prefix ending in a slash,
or a pattern, expanded the same way as a local path. For a remote server the
endpoint and credentials come from the server and user-mapping options described
in [Object storage](#object-storage).

Table options: `path`, `match_by`, and `partition_columns` or `hive_partitioning`
for a Hive-style layout. `match_by` is `name` (the default), `name_ci` or
`position`, as for `read_parquet(path, match_by)`. By name, the table declares any
subset of the file's columns, in any order (#2109). Any other value is refused
with SQLSTATE HV024. `partition_columns` names the columns whose values come from
`col=value` directory components rather than from the files.
`hive_partitioning 'true'` infers them instead (#2107). A declared column is then
a partition column when its name is a key of a `key=value` directory component
below the path. The section on `read_parquet(path, hive_partitioning => true)`
gives the rules for the values, the null marker and the errors. The two options cannot both be set
(`HV021`), and `hive_partitioning` takes a boolean (`HV024`). It is off by default,
because an incorrect value would change the rows that a query returns, with no
message. A partition column, declared or inferred, has no file column, so every
`match_by` binding skips it, and the other columns bind as `match_by` says. A
predicate on a partition column removes complete
files before the reader opens them. The plan shows this as `Files Pruned`, and
`Files` counts the files that opened.

```sql
CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet;
CREATE FOREIGN TABLE events_parquet (id bigint, customer_id int, amount numeric(12,2),
                             kind text, ts timestamptz)
  SERVER pq OPTIONS (path '/data/events/');

-- events/dt=2026-01-01/region=eu/part-0.parquet
CREATE FOREIGN TABLE events_p (id int, amount numeric(12,2), dt date, region text)
  SERVER pq OPTIONS (path '/data/events', partition_columns 'dt,region');

-- the same tree, with dt and region inferred from the path
CREATE FOREIGN TABLE events_h (id int, amount numeric(12,2), dt date, region text)
  SERVER pq OPTIONS (path '/data/events', hive_partitioning 'true');

SELECT sum(amount) FROM events_parquet WHERE ts >= '2026-01-01';

-- EXPLAIN ANALYZE reports Row Groups, Row Groups Skipped, Row Groups Decoded,
-- Columns Read, Columns Total, and Files. It adds Row Groups Skipped by Bloom
-- Filter when a bloom filter was read, and Pages Skipped when a page index was.
EXPLAIN (ANALYZE, COSTS OFF) SELECT id FROM events_parquet WHERE ts >= '2026-01-01';
```

### Iceberg time travel: snapshot_id, as_of and ref

`iceberg_scan`, `iceberg_data_files` and both forms of `iceberg_rest_scan` each
take an optional last argument that picks the snapshot to read (#2113). Each
function has three overloads, one per kind of selector:

- `snapshot_id bigint` reads the snapshot with that id.
- `as_of timestamptz` reads the table as it was at that time. The reader looks
  in `snapshot-log`, not in `snapshots`, and takes the entry with the greatest
  `timestamp-ms` at or before `as_of`. On a tie the first such entry wins, as in
  Iceberg Java. A future `as_of` or `infinity` reads the latest entry. An
  `as_of` before the first entry, `-infinity`, or a table with no
  `snapshot-log` is refused with SQLSTATE 22023.
- `ref text` reads the snapshot a branch or tag points at. The name is matched
  exactly, case included. `main` always exists: when the metadata has no `main`
  ref, as in a format v1 table, it is the current snapshot.

The selectors are not combined: no overload takes two, so naming two gives
42883. A commit to a branch other than `main` is not in `snapshot-log`, so an
`as_of` read never lands on one. List what a selector can name with
`iceberg_snapshots` and `iceberg_refs`.

The columns bind through the schema of the snapshot read, as in Spark and
Iceberg Java's `SnapshotUtil.schemaFor`. A snapshot id, an `as_of` and a tag
use the snapshot's own `schema-id`. So a column dropped later still reads, and a
column added later is refused with 42703. A branch, `main` included, uses the
table's current schema, so `ref => 'main'` reads the same as no selector. Trino
uses the snapshot's schema for a branch too. A snapshot with no `schema-id`
uses the current schema. `schema.name-mapping.default` is read from the current
properties, because Iceberg properties are not versioned.

An `as_of` argument is a `timestamptz`. A `timestamp` or `date` literal is read
as local time in the session's `TimeZone`, the usual PostgreSQL rule. An
untyped literal such as `'2026-01-01'` or `'5'` picks the `ref` overload. When
no such ref exists, the error's hint says to write `as_of =>` or
`snapshot_id =>`, or to cast the value.

The selector overloads are not `STRICT`. A NULL path, or a NULL catalog,
namespace or table name, returns no rows, as the one-argument forms do. A NULL
selector is refused with 22004.

| Refusal | SQLSTATE |
|---|---|
| no snapshot with that id; the detail says so when `snapshot-log` still names it | 42704 |
| no ref with that name | 42704 |
| the `snapshot-log` entry chosen for `as_of` names a snapshot that has expired | 42704 |
| `as_of` before the first entry, `-infinity`, or no `snapshot-log` | 22023 |
| a NULL selector | 22004 |
| corrupt metadata: a non-integer id or time in `snapshot-log` or a ref, a ref type other than branch or tag, a ref to a missing snapshot, a snapshot id listed twice in `snapshots`, a `schema-id` missing from `schemas`, or a `main` ref that disagrees with `current-snapshot-id` | XX001 |

A missing manifest list of an old snapshot fails as it does for the current
one, and the error context names the snapshot. An expired snapshot is never
replaced by an older one.

<!-- doc-run: needs: an Iceberg table -->
```sql
SELECT * FROM pgcolumnar.iceberg_scan('/data/warehouse/db/events/metadata/v3.metadata.json',
                                      snapshot_id => 4341544866785983806) AS t(id bigint, region text);
SELECT * FROM pgcolumnar.iceberg_scan('/data/warehouse/db/events/metadata/v3.metadata.json',
                                      as_of => '2026-11-30 00:00+00') AS t(id bigint, region text);
SELECT * FROM pgcolumnar.iceberg_scan('/data/warehouse/db/events/metadata/v3.metadata.json',
                                      ref => 'v1') AS t(id bigint, region text);
```

### pgcolumnar.iceberg_snapshots(metadata_path text) returns table(snapshot_id bigint, parent_snapshot_id bigint, sequence_number bigint, timestamp_ms bigint, operation text, manifest_list text, schema_id int, is_current boolean, in_snapshot_log boolean)

Lists every snapshot in the table's `snapshots` array, one row each, with the
columns of `iceberg_current_snapshot`. `is_current` marks the current snapshot.
`in_snapshot_log` says whether `snapshot-log` names it: only those snapshots
can be reached with `as_of`. The function is `STRICT` and needs the
`pg_read_server_files` role.

<!-- doc-run: needs: an Iceberg table -->
```sql
SELECT snapshot_id, timestamp_ms, operation, is_current, in_snapshot_log
  FROM pgcolumnar.iceberg_snapshots('/data/warehouse/db/events/metadata/v3.metadata.json');
```

### pgcolumnar.iceberg_refs(metadata_path text) returns table(name text, type text, snapshot_id bigint, max_ref_age_ms bigint, min_snapshots_to_keep int, max_snapshot_age_ms bigint)

Lists the table's branches and tags, one row each, with the retention settings
the ref carries (NULL when it carries none). When the metadata has no `main`
ref, a `main` branch row at the current snapshot is added, as resolution does.
The function is `STRICT` and needs the `pg_read_server_files` role. For a table
named by a REST catalog, pass `iceberg_rest_table_location(...)` as the path.

<!-- doc-run: needs: an Iceberg table -->
```sql
SELECT name, type, snapshot_id
  FROM pgcolumnar.iceberg_refs('/data/warehouse/db/events/metadata/v3.metadata.json');
```

### The pgcolumnar_iceberg foreign-data wrapper

Exposes an Apache Iceberg table as a foreign table. Unlike `iceberg_scan`, which
is a set-returning function that receives no predicate, the foreign table gets
the query's quals and prunes data files two ways. A predicate on an
identity-partitioned column removes whole files by their partition value. An
equality predicate on a `bucket[N]`-partitioned column removes files whose stored
bucket differs from the constant's. A predicate on an integer or boolean column
removes whole files whose stored minimum and maximum exclude it. An unpartitioned
column can prune this way. All read from the manifest, so a file is skipped
without a read. Pruning is only an optimization. A file that is not pruned is read
normally, so a predicate the wrapper cannot decide never changes the rows
returned. Field-id projection and every delete rule are those of `iceberg_scan`.
A foreign table reads a nested Iceberg column (a struct, list or map) into a
composite or array column, as `iceberg_scan` does (#2118). A column declared
with a type that does not fit its field refuses every query with `42804`, even
one that does not read that column. A column with two repeated levels is
refused only by a query that reads it, a whole-row reference included. A filter
on a nested column is applied above the scan and never prunes a file.

The table option `metadata_path` names the table's current `metadata.json` (a
local path or an object-storage URL). At most one of `snapshot_id`, `as_of` and
`ref` picks a snapshot, with the meaning and schema rule of
[Iceberg time travel](#iceberg-time-travel-snapshot_id-as_of-and-ref). The
validator checks the whole option list on CREATE and on ALTER, and refuses two
selectors or a bad value with SQLSTATE HV024. `snapshot_id` is a base-10 64-bit
integer: an optional `-`, then digits, nothing else. `as_of` is stored as text
and read again at every scan. So it accepts only one ISO 8601 form, which reads
no session setting and no clock:

```
YYYY-MM-DD[T or space]hh:mm[:ss[.f]]  then  Z  or  +hh  or  -hh, optionally followed by [:]mm
```

The fraction has 1 to 6 digits, the offset is at most 15 hours, and the date
must exist in the Gregorian calendar. The word `infinity` (lower case) is also
accepted. Everything else is refused. That includes `now`, `today`, `epoch` and
the other special words, and zone names and abbreviations such as `UTC` or
`EST`. It also includes other date orders such as `01/02/2026`, and a time with
no offset. Each of those means a
different instant under a different `DateStyle`, `TimeZone`,
`timezone_abbreviations` or time of day. The scan resolves the selector once, at
its start. It reads every part of the table at that snapshot and schema, so a
`metadata_path` replaced during the scan cannot mix two states. The wrapper
takes no server or user-mapping options. It reads a remote table with the server process
environment's credentials, as `iceberg_scan` does (see
[Endpoints and credentials](#endpoints-and-credentials)). The wrapper requires
the `pg_read_server_files` role. `EXPLAIN (ANALYZE)` reports `Files Pruned`.

Partition pruning covers the identity, `bucket[N]`, `truncate[W]`, and temporal
transforms. Identity partitioning prunes on any predicate. `bucket[N]` prunes on
an equality predicate on the source column under a deterministic collation.
Iceberg buckets a string by its UTF-8 bytes, and under a nondeterministic
collation two equal strings can differ in bytes. So such an equality reads every
file. `truncate[W]` prunes on a predicate
on an integer source column. `day()` on a date source column prunes on a
predicate on that column.

The `year()`, `month()`, `day()`, and `hour()` transforms also prune on a range
or equality predicate. They apply to a `timestamp` or `timestamp with time zone`
source column, and `year()` and `month()` apply to a `date` column as well.
`day()` on a date keeps the exact path above. Each of these buckets spans a range
of source values. So a file whose bucket equals the predicate constant's bucket
is read, not skipped, and the row filter runs on it. A `timestamp with time zone`
value is compared as its UTC instant, matching the catalog. Metrics pruning
covers integer and boolean columns; other column types are read in full.

A column whose type modifier can change a value is never used to prune. Examples
are `varchar(2)`, which reads a stored `'eu  '` as `'eu'`, and `timestamp(0)`,
which reads `00:59:59.7` as `01:00:00`. The manifest holds the stored value, so
it does not describe the value the scan returns.

<!-- doc-run: needs: an Iceberg table -->
```sql
CREATE SERVER ice FOREIGN DATA WRAPPER pgcolumnar_iceberg;
CREATE FOREIGN TABLE events (id bigint, region text, amount int)
  SERVER ice OPTIONS (metadata_path '/data/warehouse/db/events/metadata/v3.metadata.json');

-- reads only the region=eu data file; EXPLAIN ANALYZE shows "Files Pruned: 1"
SELECT sum(amount) FROM events WHERE region = 'eu';
```

## Object storage

The Parquet read and export functions, `export_arrow`, `import_arrow`,
`read_arrow` and the Iceberg reader accept an object-storage URL wherever they
accept a local path. So do the
`pgcolumnar_parquet` and `pgcolumnar_iceberg` foreign-data wrappers. The third
wrapper, `pgcolumnar_iceberg_catalog`, takes no path.
`file_split_offsets`, `parallel_copy`, `read_avro_manifest` and
`read_manifest_list` read local files only. Each of them refuses a URL in any of
the schemes below with SQLSTATE 0A000 before it reads anything, for example
`columnar: parallel_copy does not read "s3://bucket/data.txt"`. These URL schemes
are recognized:

| Scheme | Meaning |
| --- | --- |
| `s3://bucket/key` | An S3 or S3-compatible object. The request is signed with AWS Signature Version 4. |
| `s3a://bucket/key`, `s3n://bucket/key` | The Hadoop names for S3, matched in any case. The readers read them as `s3://bucket/key`: the Parquet functions, `import_arrow`, `read_arrow`, the `pgcolumnar_parquet` wrapper and the Iceberg reader. The exports refuse them with SQLSTATE 0A000, for example `columnar: export_parquet does not write "s3a://bucket/t.parquet"`, with a hint that names the `s3://` URL. The local-only functions above refuse them too. |
| `gs://bucket/key` | A Google Cloud Storage object, read and written through the interoperable XML API. It signs with the same Signature Version 4 as `s3://`, so a GCS HMAC key is given as `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`. The endpoint defaults to `https://storage.googleapis.com` and the region to `auto`; set `AWS_ENDPOINT_URL` to override. |
| `http://host[:port]/path` | A plain-HTTP object. The request carries no credential, but the data crosses the network in clear, so use it on a trusted network only. |
| `https://host[:port]/path` | An HTTPS object. Available when the object-store module was built with OpenSSL. The server certificate is verified. |
| `az://container/key` | Reserved for Azure Blob Storage, which no module reads yet. pgcolumnar treats the URL as remote, not as a local path, and refuses it with SQLSTATE 0A000: `reading "az://..." is not supported`, or, without the object-store module, `reading "az://..." requires the object-store module`. |

A reader rewrites an `s3a://` or `s3n://` URL to `s3://` before it lists, signs or
opens anything. So the request, the endpoint and the credentials are those of the
`s3://` URL. Error messages name the `s3://` URL too, because that is the URL that was
requested. Only the start of the URL counts: `xs3a://` or `s3ax://` is a local path.

Requests to an `http://` or `https://` URL are never signed and carry no
credential, for reads and for exports alike. An export sends one `PUT`, or, for a
large object, the multipart `POST` and `PUT` requests and the `DELETE` that aborts a
failed upload. None of them has an `Authorization` header. Use these schemes for a
server that accepts unsigned requests, and `s3://` or `gs://` for a store that needs
credentials. If such a server refuses a request with HTTP 403, the error hint says
the request was unsigned.

Credentials go over plain HTTP only when an `s3://` or `gs://` URL has an `http://`
`AWS_ENDPOINT_URL`. The request is then signed, and the signature, the access key ID
and any `AWS_SESSION_TOKEN` cross the network in clear. The secret access key is
never sent.

S3 requests use path-style addressing (`endpoint/bucket/key`) by default. Set
`pgcolumnar.objstore_s3_addressing` to `virtual` for virtual-host addressing
(`bucket.endpoint/key`), which is what AWS now prefers; the endpoint allow-list
still authorizes the endpoint, not the per-bucket hostname.

Object-storage support lives in a separate module, `pgcolumnar_objstore`, which
loads on the first use of a remote URL and never before. A build or an install
without it reads and writes local files as before, and a remote URL reports that
the module is required.

A remote path is read as an exact key, a prefix, or a pattern. An `s3://` URL
that names an object reads that one object, with no listing. A key that holds
`*`, `?` or `[` is the exception described below. The read starts
with one HEAD, then fetches the footer and the column data with ranged GETs. When
the HEAD returns a strong ETag of at most 79 characters, every GET sends that
ETag in an `If-Match` header. The 79 includes the ETag's two quote marks. If
another client then overwrites the object during the read, the server answers 412. The query then fails with `changed while it was
being read`, instead of returning rows from two versions. Run the statement again
to read the new version. When the HEAD also returns `x-amz-version-id`, as a
versioned S3 bucket does, every GET asks for that version with `versionId=`. An
overwrite during the read then leaves the read on the version it started on,
and the query succeeds. A GET that names a version needs the
`s3:GetObjectVersion` permission. If the store answers such a GET with 403, the
reader asks again without the version, for the rest of that read, and keeps
`If-Match`. The reader also compares the total length in each 206
`Content-Range` with the length from the HEAD. When they differ, the query fails
with `changed while it was being read`, whatever the server sends as ETag. The
query fails the same way when a GET for bytes inside the HEAD's length gets 416:
the object has shrunk. Without a strong ETag of at most 79 characters and
without a version id, the read is not pinned. A server that sends no ETag, a
weak one, or a longer one pins the read only by version id (see
[limitations](limitations.md#reading-external-parquet)). Set
`pgcolumnar.objstore_pin_reads` to `off` for a server whose ETag changes from
one request to the next: the reader then sends no `If-Match` and no
`versionId`. Two reads of one object in a statement, such as a self-join, read
one version (#1894). The second read asks for the version the first one
opened. When the store names no version, the second read fails with `changed
while it was being read` if the ETag or the length changed in between. With
no strong ETag, only a change of length is caught. The pin lasts one
top-level statement (see
[limitations](limitations.md#reading-external-parquet)). An
`s3://bucket/prefix/` URL that ends in a slash lists every object under the
prefix, at any depth, like a local directory. An `s3://bucket/prefix/*.parquet`
URL lists the literal prefix and matches the pattern segment by segment, like a
local glob. Listing is a paged ListObjectsV2 call. Below a prefix, `_SUCCESS`,
`_temporary`, and other names that begin with `_` or `.` are skipped, as they are
below a local directory. The prefix you name may itself begin with `_` or `.`,
such as `s3://bucket/_landing/`. A pattern matches names as a local glob does.
It matches a name that begins with `_`. It matches a name that begins with `.`
only when the pattern spells the dot, such as `.*.parquet`. The scheme is
compared without case, so `S3://` reads as `s3://` does. Hive
`partition_columns` work over a remote prefix. The object-store module issues the
listing, as it issues every remote read.

Only the key of an `s3://` URL, the part after the bucket, can be a pattern. The
scheme and the bucket never are. An `http://` or `https://` URL is always one
object, so a `?` in it starts a query string, which is sent to the server. A key
may itself contain `*`, `?` or `[`, because S3 allows them. When an `s3://` URL
holds one of these characters, the reader lists the prefix and first looks for
an object with exactly that key. If one exists, the reader reads that object
alone, whatever its suffix. Only when none exists is the key matched as a
pattern. A backslash before a character makes the pattern match that character
literally, so `s3://bucket/a/q\?.parquet` matches only `a/q?.parquet`. A read
from a host written as an IPv6 literal in brackets, such as
`http://[::1]:9000/`, is refused with SQLSTATE 0A000. When an `http(s)://` URL
has a query string, the reader and the writer add their own parameters to it
with `&`. Examples are `versionId=` and `uploadId=`.

On write, `parallel_export_parquet` treats an `s3://` URL as a prefix, and
refuses every other remote URL before any worker starts. It writes one
`part-NNNN.parquet` object under the prefix per worker, and an empty `_SUCCESS`
marker beside them on completion. Trailing slashes on the prefix make no
difference: `s3://bucket/out/`, `s3://bucket/out//` and `s3://bucket/out` all
write `out/part-0000.parquet` and `out/_SUCCESS`. The scheme may be written in
any case, so `S3://bucket/out` writes the same keys. Before it writes the marker,
the export deletes any `part-NNNN.parquet` directly under `out/` that a larger
earlier run left behind. It looks only directly under `out/`, so objects under
`outer/`, `out2/` or a deeper prefix such as `out/sub/` are never touched. The prefix must name something under the bucket:
`s3://bucket/` and `s3://bucket` are refused before any worker starts, with
SQLSTATE 22023. The workers use the calling session's values of
`pgcolumnar.objstore_allowed_endpoints`, `pgcolumnar.objstore_s3_addressing` and
`pgcolumnar.objstore_part_size`, including any set with `SET`. The endpoint is
checked against the session's allow-list before any worker starts, so a refused
endpoint fails before anything is uploaded. Every other write function writes a
single object at the exact key.

Remote paths carry the same privilege as local ones. A read needs
`pg_read_server_files` and a write needs `pg_write_server_files`, over and above
any table privilege.

### Endpoints and credentials

The endpoint and the credentials come from the server process environment, from
the catalog, or from both.

The function API (`read_parquet`, `export_parquet`, `export_arrow`,
`import_parquet`, `parquet_schema`) has no server object. Its endpoint and
credentials come from the environment of the server process:

| Variable | Meaning |
| --- | --- |
| `AWS_ENDPOINT_URL` | The object-storage endpoint, `http://...` or `https://...`. Optional. With no endpoint, an `s3://` URL reads from AWS at `https://s3.<region>.amazonaws.com` for the region below (see [the endpoint derived from the region](#the-endpoint-derived-from-the-region)); `gs://` defaults to `https://storage.googleapis.com`. |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | The access key pair. |
| `AWS_SESSION_TOKEN` | A session token, when the credentials are temporary. Optional. |
| `AWS_REGION` or `AWS_DEFAULT_REGION` | The signing region, and with no endpoint the AWS region to read from. `AWS_REGION` wins. |
| `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_ARN` | A web identity token file and the role to assume with it, used when there is no access key pair. See [web identity](#credentials-from-a-web-identity-token). |
| `AWS_ROLE_SESSION_NAME` | The role session name for web identity. Optional; the default is `pgcolumnar-<pid>`. |
| `AWS_STS_ENDPOINT` | The STS endpoint for web identity, `https://...` only. Optional; the default is `https://sts.<region>.amazonaws.com`. |

#### The endpoint derived from the region

When neither the server's `endpoint` option nor `AWS_ENDPOINT_URL` names an
endpoint, an `s3://` URL reads from the AWS endpoint of its region (#2123). The
region comes from the server's `region` option, then `AWS_REGION`, then
`AWS_DEFAULT_REGION`.

| Region | Endpoint |
| --- | --- |
| `cn-*` (the aws-cn partition) | `https://s3.<region>.amazonaws.com.cn` |
| any other region, including `us-gov-*` | `https://s3.<region>.amazonaws.com` |

- The endpoint is always `https`. Add its host to
  `pgcolumnar.objstore_allowed_endpoints`, for example
  `s3.us-east-1.amazonaws.com`. Under virtual-host addressing that one entry
  also covers `<bucket>.s3.us-east-1.amazonaws.com`.
- A region must look like one. Its first part has 2 to 4 lowercase letters.
  One or more parts of letters follow, then a number of 1 or 2 digits, each
  after a hyphen. It has at most 32 characters in all. Anything else, such as
  `us-east-1a` (a zone), `US-EAST-1` or `us-1`, is refused with 22023 before
  any host is built.
- The AWS partitions whose endpoints differ (`us-iso-*`, `us-isob-*`,
  `us-isof-*`, `eu-isoe-*` and `eusc-*`) are refused with 0A000. Set the
  `endpoint` option for them.
- Under virtual-host addressing, a bucket name with a dot is refused with 22023,
  because AWS's certificate does not cover it. Set
  `pgcolumnar.objstore_s3_addressing = 'path'` to read it.
- With no endpoint and no region, the read is refused with 28000.
- A configured endpoint keeps any region, so services that name their own, such
  as Garage, or use `auto`, such as Cloudflare R2, are not affected.
- FIPS endpoints, dual-stack endpoints and S3 Express One Zone are not derived.
  Set the `endpoint` option to use them.

#### Credentials from a web identity token

With no access key pair, an `s3://` read can take temporary credentials from AWS
STS (#2123). This is how Amazon EKS gives a pod an IAM role (IRSA). The module
reads the token from the file `AWS_WEB_IDENTITY_TOKEN_FILE` names. It calls
`AssumeRoleWithWebIdentity` for the role in `AWS_ROLE_ARN`, and signs the read
with the credentials STS returns.

- **Order.** A user mapping's access key pair wins. Then a user mapping's
  `role_arn`, described below, then `AWS_ACCESS_KEY_ID`, then web identity.
- **Who may use it.** Web identity is the server process's identity. The rule
  for its access keys applies: a superuser, with or without a user mapping, or
  a role whose mapping a superuser marked `credentials_required 'false'`. This
  is checked on every read, before any cached credentials are used.
- **A direct read has no user mapping.** `read_parquet` on an `s3://` URL is open
  to a role with `pg_read_server_files` and EXECUTE on the function. It uses the
  server's identity, web identity included, as it uses the environment's access
  keys.
- **STS.** The endpoint is `AWS_STS_ENDPOINT`, or `https://sts.<region>.amazonaws.com`
  for the read's region (`.amazonaws.com.cn` for `cn-*`). It must be `https`,
  because the reply carries credentials; an `http://` endpoint is refused with
  28000. An endpoint holding a space or a control character is refused with
  22023. So is one carrying userinfo (`user:password@`), and the message names
  the variable, never the URL. Add its host to
  `pgcolumnar.objstore_allowed_endpoints`, for example
  `sts.us-east-1.amazonaws.com`.
- **The token.** It is sent only in the body of a `POST`, never in a URL. It
  appears in no error message and in no server log line. The file is read
  again each time STS is called, so a rotated token is used. The file must be a
  regular file, so a FIFO or a directory is refused at once with 28000. So is
  an empty, unreadable or oversized file, or one holding a NUL byte. The limit
  is 16 kB, not counting a trailing newline.
- **Caching.** Each backend keeps the credentials and calls STS again 10 minutes
  before they expire. A reply with no expiry, or one that expires within 10
  minutes, is not kept for the next read.
- **Renewal during a read or a write.** The expiry is checked before each
  request is signed. So a long read or a multipart export renews its
  credentials partway through. A request that has started is never signed
  again.
  - Within 10 minutes of the expiry, a request first tries to renew. If that
    fails, it raises a WARNING that names the STS error, and goes on with the
    current credentials, which are still valid. It tries again no sooner than
    30 seconds later. A reply that expires within 10 minutes is also not
    renewed again for 30 seconds.
  - At or past the expiry, the renewal must succeed. If it fails, the request
    fails with the error STS raised: 28000 for a refusal, and 08006 for an
    STS that cannot be reached.
  - Aborting an upload after a cancelled or failed export never calls STS, nor
    does listing the uploads left open. Both sign with the cached credentials,
    even inside the 10 minutes, or else with those of the upload being cleaned
    up. With neither, they are refused with 28000. Deleting a failed parallel
    export's finished files is not covered: each delete may call STS.
  - A cancel or a `statement_timeout` during a renewal ends the request, with
    57014. Only an STS refusal, an oversized reply or a connection failure is
    downgraded to the WARNING above.
  - A renewal assumes the role the read began with, without checking again
    who may use it. A cursor opened by a superuser still renews after `SET ROLE`.
  - An expiry that STS gives as already past, as a clock behind the server's
    would, counts as no usable expiry. The credentials are used, and renewed no
    more than once every 30 seconds.
  - An expiry later than 12 hours away, the longest session STS issues, is
    treated as 12 hours.
- **Refusals.** An STS error, or any status other than 200, is refused with
  28000, naming the status and any error code. A reply over 64 kB is refused
  with 54000. A reply without a usable access key, secret or session token is
  refused with 28000.
- **The reply.** The credentials come from the one `<Credentials>` element that
  is outside every comment, CDATA section and `<Error>` element, and only from
  inside it. A reply with no such element or more than one, or with a value
  given twice inside it, is refused with 28000. A value holding `&` or `<` is
  refused, never decoded.
- **The session name.** An `AWS_ROLE_SESSION_NAME` outside STS's pattern is
  refused with 22023.

`AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_STS_ENDPOINT` come only from the
environment. No server, user mapping or table option names them, so no SQL role
can make the server read a file or send it somewhere else.

Two calls take a server instead: `export_parquet(rel, path, server)`, and
`tier_partition`, which writes through it. They resolve the endpoint and the
credentials as the foreign-data wrapper does, as described next.

For the `pgcolumnar_parquet` foreign-data wrapper the endpoint and credentials
come from the catalog, which keeps them out of a world-readable place. The
non-secret settings go on the server and the secret ones go on a user mapping:

<!-- doc-run: needs: an S3 object store, and a role named analyst -->
```sql
CREATE SERVER s3 FOREIGN DATA WRAPPER pgcolumnar_parquet
  OPTIONS (endpoint 'https://s3.example.com', region 'us-east-1');

CREATE USER MAPPING FOR analyst SERVER s3
  OPTIONS (access_key_id '...', secret_access_key '...');

CREATE FOREIGN TABLE events (id int, ts timestamp, amount numeric(12,2))
  SERVER s3 OPTIONS (path 's3://reports/events.parquet');
```

The wrapper accepts `endpoint` and `region` only on the server, and
`access_key_id`, `secret_access_key`, `session_token`, `role_arn` and
`credentials_required` only on a user mapping. Any other placement is an error at
`CREATE` or `ALTER` time.

A user mapping's `role_arn` names the role to assume with the server's web
identity token, instead of `AWS_ROLE_ARN` (#2123). Every role that trusts the
server's token can be assumed with it, so only a superuser may set `role_arn`
(42501 otherwise). It is used only when the mapping may use the server's
identity at all, that is with `credentials_required 'false'`; otherwise the read
is refused with 28000. A mapping cannot set both `access_key_id` and `role_arn`
(22023). `pg_user_mapping` is not world-readable, so a secret placed there is not
exposed the way a server option is.

None of these values may contain a carriage return or a line feed. The region,
the access key id and the session token are written into request headers. A CR
or LF in one would split a header (#2410). `CREATE` and `ALTER` refuse such a
value with SQLSTATE 22023, naming the option and never echoing the value. The
same refusal applies to the `AWS_*` variables above and to the `s3.*` values a
REST catalog vends, at the read that uses them. A value stored before this check
existed is refused when a request would be signed with it, before anything is
sent.

An endpoint's port, when it names one, is a decimal number from 1 to 65535, and
only a `/` may follow it (#2412). `CREATE` and `ALTER` refuse any other port on a
server's `endpoint` with SQLSTATE 22023, so `http://host:9000x`, `http://host:8O`
and `http://host:0` fail when the server is defined. Before this check, the
digits up to the first other character were the port and the rest was dropped.
The first of those connected to port 9000 and the second to port 8. The same rule
applies to `AWS_ENDPOINT_URL` and to a REST catalog's vended `s3.endpoint`, at the
read that uses them. It also applies to the port of an `http://` or `https://`
URL given to `read_parquet`, to `export_parquet`, or as an Iceberg REST catalog's
URI. Each refusal names where the endpoint came from.

A server with no `endpoint` or `region` option takes that value from
`AWS_ENDPOINT_URL` or `AWS_REGION` (or `AWS_DEFAULT_REGION`) in the environment.
With no endpoint from either place, the endpoint is derived from the region, as
[described above](#the-endpoint-derived-from-the-region).
This applies to every caller, because an endpoint and a region are not secrets.

A read resolves the scanning user's mapping first, then a `PUBLIC` mapping. When a
mapping supplies no credentials, the server process environment is used only in
two cases. The caller is a superuser. Or a superuser has marked the mapping
`credentials_required 'false'`. Ambient credentials are a privilege, not a
default. An ordinary role with no mapping is refused rather than given the server
process identity.

The `pgcolumnar_iceberg` wrapper works differently. It takes no server or
user-mapping options, so it has no per-role credentials and no
`credentials_required`. It reads with the server process environment, as
`iceberg_scan` does, for every role that may read the foreign table. Its gate is
the `pg_read_server_files` role.

### The endpoint allow-list

`pgcolumnar.objstore_allowed_endpoints` lists the endpoints the module may
connect to. It is empty by default, which refuses every remote endpoint. A role
that can read server files therefore cannot use the extension to reach an
arbitrary host. A superuser sets it to the endpoints the deployment uses:

```sql
ALTER SYSTEM SET pgcolumnar.objstore_allowed_endpoints = 's3.example.com';
SELECT pg_reload_conf();
```

Each entry is a host or a `host:port`. A request whose endpoint matches no entry
is refused before any connection is made. The link-local ranges and the known
cloud instance-metadata addresses are refused unconditionally, whether or not
they appear in the list. These include `169.254.169.254` and Alibaba Cloud's
`100.100.100.200`. For every refused range, see
[Run object storage safely](best-practices.md#run-object-storage-safely). The
setting is superuser-only, so a role cannot widen its own reach.

### Exporting to object storage

`export_parquet` and `export_arrow` write to an `s3://` URL as well as a local
path. A small object goes in one request. A large one is written as a multipart
upload. It becomes visible at its final name only when the upload completes, so a
reader never sees a partial object. An export that fails before its last request
removes what it wrote, including an incomplete multipart upload. The last request
is different, as the next paragraphs explain.

A request whose body is over 1 MiB, a single request or a part, sends its headers
first with `Expect: 100-continue`. It waits up to one second for the store to
answer them before it sends the body. A store can refuse the request from its
headers alone, with a 403 for example. The export then reports that status and its
hint, over `https://` as well as `http://`. A store that ignores `Expect` costs
that second once per object written. After a wait runs out, the later parts of
that object go without `Expect`. A store that answers `417` gets the request again without
`Expect`. A `2xx` answer to the headers alone still gets the body, and stands as
the answer once the body is sent.

This cleanup holds when you cancel or terminate the export while it waits for the
store to start the upload. The export then has no id for that upload. It lists
the open uploads for its own key and aborts each one, within 10 seconds. Uploads
at other keys stay open. An upload that another writer started at the same key is
aborted too. This works for `s3://` and `gs://` URLs.

A multipart upload holds at most 10000 parts of `pgcolumnar.objstore_part_size`
bytes each, 8 MiB by default. An export that needs more parts fails with SQLSTATE
54000 before it sends part 10001, and aborts the upload. Raise the part size for
an object over about 78 GiB. AWS S3, Google Cloud Storage and Cloudflare R2
refuse parts under 5 MiB, except the last. To those stores, an export with a
smaller part size fails with SQLSTATE 22023 when it starts a multipart upload,
before it sends a part. An object smaller than one part still goes in one
request. An object of exactly one part starts a multipart upload, so it fails
with 22023 too. Other stores are not checked.

The export reads each reply from the store by the HTTP/1.1 framing rules. A reply
with neither a `Content-Length` nor chunked framing ends when the store closes
the connection; a 204 reply has no body. Some stores send such a reply to a
write and keep the connection open. The export then waits 60 seconds and fails
with "timeout reading". A chunked or close-delimited write reply over 1 MiB fails
the export with "response exceeded". This holds even when the store has already
written the object.

The last request commits the object. It is the single request of a small object,
or the request that completes a multipart upload. Once the store has that whole
request, a cancel or terminate waits for its answer. The wait ends when the answer
arrives, or when the store sends nothing for 60 seconds. A store that keeps
sending slowly can make it wait longer. If the store accepted the request, the
export issues a warning that it wrote the object. The statement can still end with
the cancel error. The new object is then at the key and has replaced any earlier
object there. A store cannot take a committed object back.

If the connection closes during that wait, the export does not send the request
again. It fails with an error that says the store may have written the object.
Check the key to see whether it holds the new object.

A backend killed with `SIGKILL`, or a lost connection to the store, can still
leave an incomplete multipart upload. To reclaim one, set a bucket lifecycle rule
that expires incomplete multipart uploads after a few days.

Export to object storage is not transactional. An export whose transaction later
rolls back has already written the object. This is true of a local export as
well, and is more visible when the artifact is remote and shared.

## Visibility map inspection

These report the state of the columnar visibility-map fork that serves
index-only scans. They are for diagnostics.

### pgcolumnar.vm_is_visible(rel regclass, blk int)

Tells you if the block (chunk group) has the all-visible mark. Only superusers
can call it unless granted.

### pgcolumnar.vm_selftest(rel regclass, blk int)

Runs a set and clear self-test against the visibility map for one block. Only
superusers can call it unless granted.
