# Administration

This guide is for database administrators operating columnar tables. It covers
storage layout, compression, compaction, index-only scans, projections,
monitoring, backup, and security.

## Storage layout

A columnar table is one PostgreSQL relation plus rows in the `pgcolumnar` catalog
tables. pgColumnar puts data in this order:

- A **row group** is the unit of write. Each write transaction appends one or
  more row groups of up to `pgcolumnar.stripe_row_limit` rows.
- pgColumnar divides each row group into **chunk groups** of up to
  `pgcolumnar.chunk_group_row_limit` rows. Within a chunk group each column is a
  **chunk**, compressed on its own and encoded in fixed 1024-value **vectors**. A
  zone map holds the minimum and maximum of each chunk group. A scan skips a whole
  chunk group when its filter cannot match that range.
- Each chunk records its minimum and maximum and an optional bloom filter, and a
  per-vector zone map records the finer minimum and maximum ranges.

Deletes and updates do not rewrite data. They mark rows in a row mask. Space is
reclaimed by compaction (see below).

Inspect the layout with [`pgcolumnar.stats`](sql-reference.md#pgcolumnarstatsrel-regclass).

## Compression

The default codec is `zstd` at level 3. Set the default for new data with
`pgcolumnar.compression` and `pgcolumnar.compression_level`, or per table with
[`pgcolumnar.set_options`](configuration.md#per-table-storage-options).

| Codec | Notes |
| --- | --- |
| `none` | No block codec. Not reliably the cheapest to write or the largest on disk; see below. |
| `pglz` | Built in, always available. |
| `lz4` | Available when built with `liblz4`. Fast decompression. Without it, chunks are stored uncompressed. |
| `zstd` | Available when built with `libzstd`. Without it, chunks are stored uncompressed. Higher compression at a given speed than `pglz`; the level trades size against write cost. |

A codec change applies to data written after the change. To apply it to existing
data, rewrite the table with [`pgcolumnar.vacuum`](sql-reference.md#pgcolumnarvacuumtablename-regclass-stripe_count-int-default-0).

### Compression and the encoding cascade

**`pgcolumnar.compression` is not only a codec choice. It also changes which
lightweight encodings your data gets.**

Before the block codec runs, each column chunk takes a lightweight encoding.
The choices include dictionary, run-length, delta, frame-of-reference, and FSST
for strings.

Whether an encoding is kept is decided after the configured codec has run. What
reaches disk is the encoded stream compressed, so that is the size the decision
has to compare. A column chunk keeps its encoding only when the encoded values,
compressed, are smaller than the raw values compressed. The decision therefore
reads `pgcolumnar.compression`.
[`pgcolumnar.enable_post_codec_encoding_choice`](configuration.md#compression),
on by default, controls this test. Off keeps the encoding chosen before the codec.

With `none` there is no codec to compare through. The chunk-level FSST test is
skipped, and FSST is kept whenever it was built. **`none` is a different cascade,
not the same cascade with compression removed.**

Two consequences surprise people.

**`none` is not reliably the cheapest to write.** On a high-entropy text load,
`zstd` drops FSST for the whole chunk. Skipping the per-vector FSST encode saves
more than the codec costs. Measured on 200,000 rows per shape, as backend
instruction counts, `zstd` against `none`:

    high-entropy hex text     0.92
    repetitive text           0.99

Neither shape made `none` the cheaper one.

**A codec is not guaranteed to make the table smaller than `none`.** On the hex
load above, `zstd` produced a table 1.4 percent *larger*. Dropping FSST cost more
than the codec saved. FSST is kept only when it wins by
[`pgcolumnar.fsst_min_gain_percent`](configuration.md#compression). A smaller win
is given up on purpose, to avoid paying the per-vector encode for little return.

Neither effect is a reason to avoid compression. On compressible data the codec
is worth far more than either. On the repetitive text above it produced a table
12 times smaller. Treat both as reasons to **measure your own corpus**, rather
than to assume `none` is the cheap end of a single axis.

## Row-group sizing

`pgcolumnar.chunk_group_row_limit` (default 10000) sets how many rows share one
minimum and maximum in a chunk group. Smaller chunk groups skip more precisely on
selective range filters but hold less data per group. `pgcolumnar.stripe_row_limit` (default
150000) sets the write unit. The defaults suit most workloads. Change them for a
table with `pgcolumnar.set_options` when a specific access pattern
calls for it, and measure the result.

`pgcolumnar.stripe_row_limit` is the setting that governs the cost of a fetch by
index. A fetch decodes the row group that holds the row. A large row group makes
each fetch expensive. Lower this setting for a table that takes many point
lookups. `pgcolumnar.chunk_group_row_limit` does not change this cost. Use
`stripe_row_limit` for this, not `chunk_group_row_limit`.

Do not lower `pgcolumnar.stripe_row_limit` below **1024**. A vector is a fixed 1024
values, so a smaller row group never fills one and FSST is not applied to text
columns. Measured at the
accepted minimum of 1000, a text column stored at 106.4% of its raw bytes against
54.7% at 1200 (#1017). Lower it to 1024 or above, not to the floor.

**Use about 20,000 rows if your queries read or update whole rows by key**
(#2751). An `UPDATE` of one row reads every column too.
Measured on 600,000 rows with 14 columns of usual types. Each statement reads or
updates one random row in its own transaction:

| `stripe_row_limit` | `SELECT *` | `UPDATE` | table size | scan of 3 columns |
| --- | ---: | ---: | ---: | ---: |
| 150000 (default) | 39.3 ms | 41.5 ms | 33.7 MB | 351 ms |
| 50000 | 11.9 ms | 11.6 ms | 33.5 MB | 347 ms |
| 20000 | 3.5 ms | 4.0 ms | 33.7 MB | 343 ms |
| 10000 | 1.9 ms | 2.3 ms | 33.8 MB | 346 ms |
| 5000 | 1.1 ms | 1.5 ms | 33.8 MB | 346 ms |

A smaller row group has a cost on other data. On 10 million rows of very regular
data, the table grew from 9 MB to 19 MB at 20000, and to 23 MB at 10000. The load
took about a quarter longer at 10000. A sum over the whole table took the same
time. A range of two hours took 3.7 ms, 4.0 ms and 4.9 ms. A smaller row group
makes more metadata to read, so do not go lower than needed.

Change the setting of a table, and then rewrite the rows it already has:

```sql
SELECT pgcolumnar.set_options('events', stripe_row_limit => 20000);
SELECT pgcolumnar.vacuum('events');
```

`pgcolumnar.vacuum` holds `AccessExclusiveLock` for its whole run. Without it, only
new rows go into smaller row groups.

`pgcolumnar.fetch_cache_keep` can help too. A backend keeps up to 4 MB of decoded
columns for its next statement. A larger value helps when the decoded columns of
the rows it reads fit in it. Every backend can then hold that much memory.

## Compaction and vacuum

There are two distinct operations, and the difference matters:

- **Standard `VACUUM`** (manual or autovacuum) runs the columnar table's vacuum,
  which sets visibility-map bits used by index-only scans and maintains
  statistics. It frees a row group once every row in it is deleted. A later
  `compact_rewrite`, `recluster` or `merge_small_groups` can then use the space. An
  `INSERT` always appends, so it does not. It does not rewrite a group that still holds live rows.
- **`pgcolumnar.vacuum`** (a function) rewrites the table, combining row groups and
  reclaiming space held by deleted and updated rows.

**`pgcolumnar.vacuum` holds `AccessExclusiveLock` for its whole run.** It rewrites
the relation, so reads and writes on that table stop until it finishes. Treat it as
a maintenance window on a large table, not as a routine command. The online
functions below reclaim space without stopping anything. Use them first.

Run `pgcolumnar.vacuum` after bulk deletes or updates, or after many small load
transactions have produced many small row groups:

```sql
SELECT pgcolumnar.vacuum('events');
```

To store rows sorted on a column so range filters on it skip more row groups,
use `pgcolumnar.vacuum_sorted`. It also rewrites the relation and also holds
`AccessExclusiveLock` for its whole run. `pgcolumnar.recluster` does the same
reordering online:

```sql
SELECT pgcolumnar.vacuum_sorted('events', 'customer_id');
```

A sort is one operation and not a setting. Rows inserted after it go in at the
end, in insertion order. The sorted part of the table therefore shrinks in
proportion as the table grows. Read `pgcolumnar.sort_status` to measure it, and re-sort when
the unsorted part has grown enough to matter to your queries:

```sql
SELECT sorted_rows, appended_rows FROM pgcolumnar.sort_status('events');
```

To compact every columnar table in a schema, use `pgcolumnar.vacuum_full`.

`pgcolumnar.vacuum_sorted` sorts ascending on its columns, which tightens the
minimum and maximum of the leading column. To make several columns tighter at the
same time, use `pgcolumnar.cluster`. It puts the rows in the order of a Z-order
(Morton) curve on the columns that you give. Range filters and point filters on
more than one column then skip more groups:

```sql
SELECT pgcolumnar.cluster('events', 'customer_id', 'ts');
```

**`pgcolumnar.cluster` holds `AccessExclusiveLock` until it completes.** The
PostgreSQL commands `CLUSTER` and `VACUUM FULL` do the same. It rewrites the
relation and replaces the file. Thus reads and writes on the table stop until it
completes. Use it for a first bulk reorganisation, on a table that you can make
unavailable.
`pgcolumnar.recluster` does the same operation online. The text below describes
it. Use it on a table that stays available. The two functions do not change query
results. They change only the order of the physical storage.

Leave autovacuum on. It maintains visibility-map bits and statistics for columnar
tables. Schedule `pgcolumnar.vacuum` separately based on delete and update volume.

### Which maintenance functions stop the table

Every maintenance function is one of two kinds. The kind is set by whether it
rewrites the relation:

| function | lock | table available during it |
| --- | --- | --- |
| `pgcolumnar.vacuum` | `AccessExclusiveLock` | no |
| `pgcolumnar.vacuum_sorted` | `AccessExclusiveLock` | no |
| `pgcolumnar.cluster`, `cluster_hilbert` | `AccessExclusiveLock` | no |
| `VACUUM FULL`, `CLUSTER` | `AccessExclusiveLock` | no |
| `pgcolumnar.compact` | `ShareUpdateExclusiveLock` | yes |
| `pgcolumnar.compact_rewrite` | `ShareUpdateExclusiveLock` | yes |
| `pgcolumnar.merge_small_groups` | `ShareUpdateExclusiveLock` | yes |
| `pgcolumnar.recluster`, `recluster_hilbert` | `ShareUpdateExclusiveLock` | yes |
| `pgcolumnar.expire` | `ShareUpdateExclusiveLock` | yes |
| `pgcolumnar.truncate` | `ShareUpdateExclusiveLock`, plus a conditional `AccessExclusiveLock` | yes |
| standard `VACUUM` and autovacuum | `ShareUpdateExclusiveLock` | yes |

The first ones need the exclusive lock because they replace the file. The
others work in place and run beside your queries.

Schedule those in a maintenance window. Anything that runs
unattended, such as a cron entry, should call the online ones.

### The maintenance daemon (pgcolumnar.autovacuum)

pgColumnar's online maintenance verbs, `compact`, `compact_rewrite` and
`recluster`, live in extension functions. PostgreSQL's autovacuum never calls them. Without a
schedule, a table's dead rows and clustering decay accumulate unattended. The
`pgcolumnar.autovacuum` daemon runs those verbs for you.

It is off by default. When it is on, a launcher wakes every
`pgcolumnar.autovacuum_naptime` seconds (default 60) and starts one worker per
database. Each worker asks `pgcolumnar.maintenance_due()` which columnar tables
have crossed a threshold, then runs the verbs that are due. On a table with
enough deleted rows these are `compact` and then `compact_rewrite`. The server log
has a line for each verb that changed a row group.

With `pgcolumnar.autovacuum_expire` also on (default off), each worker first
runs `pgcolumnar.expire` on every table that declares a retention. Each `expire`
runs in its own transaction. One that fails is logged and skipped, and the
compaction that follows still runs. The switch is separate because `expire` deletes rows:
turning the daemon on does not by itself apply a retention.

The daemon calls only the online `ShareUpdateExclusiveLock` verbs. It never
calls `vacuum`, `vacuum_sorted`, or `cluster`. So it does not block readers.
Writers wait for a `recluster` or `compact_rewrite` only from the moment it
holds its locks until it commits. Before that the verb waits for writers, up to
`pgcolumnar.rewrite_lock_timeout` (default 10 s). Until its transaction commits, a
new READ COMMITTED DELETE or UPDATE waits up to `deadlock_timeout` behind it. So
a steady stream of short ones does not starve it. Writers at REPEATABLE READ
or SERIALIZABLE do not wait. A writer that read a row group the verb then retired
fails with SQLSTATE 40001 and should retry.
If writers keep its locks busy that long, the verb stops with SQLSTATE 55P03.
The daemon logs a skip and tries the table again at the next sweep. Each verb
runs in its own transaction, and a verb that fails or is cancelled ends the
table's pass. It also yields the way autovacuum does: it cancels its own maintenance
the moment a statement needs a stronger lock on the table.

```
-- turn it on (SIGHUP, no restart)
ALTER SYSTEM SET pgcolumnar.autovacuum = on;
SELECT pg_reload_conf();
```

The thresholds are reloadable. `pgcolumnar.autovacuum_compact_threshold` is the
deleted fraction (default 0.2). `pgcolumnar.autovacuum_recluster_threshold` is
the appended fraction (default 0.05). A table is reclustered only when it has a
recorded clustering key, from a prior `recluster` or from
`set_options(..., sort_by => ...)`. The launcher needs `pgcolumnar` in
`shared_preload_libraries`, which the extension already requires.

### Online maintenance and disk reclaim

The online maintenance functions run under ShareUpdateExclusiveLock, so reads and
writes continue during them:

- `pgcolumnar.compact('events')` retires row groups that are fully deleted.
- `pgcolumnar.compact_rewrite('events', 0.2)` rewrites row groups whose deleted
  fraction is at least the given threshold.
- `pgcolumnar.merge_small_groups('events')` merges runs of small row groups into
  full ones. Each statement that writes a few rows ends its own row group, so a
  table filled by single-row INSERTs holds one row group per row. The function
  merges adjacent groups that each hold fewer rows than `min_fill` (default 0.5)
  times `stripe_row_limit`, and returns how many groups it retired. It merges a run only
  when the run holds at least that many rows in all: 75,000 rows at the defaults. On a
  smaller table it returns 0. Lower `min_fill` to merge there. Each merged
  run keeps its rows in order. It moves to the end of the table: its rows get
  new row numbers after every other row. Inside a `REPEATABLE READ` or
  `SERIALIZABLE` transaction it refuses in two cases. It raises SQLSTATE 40001
  when a row it would move changed after the transaction's snapshot. It raises
  55006 when the transaction has pending deferred triggers. It waits for
  open writers of the table, up to `pgcolumnar.rewrite_lock_timeout`, and then
  stops with SQLSTATE 55P03, having changed nothing. Writers wait for it as they
  wait for `compact_rewrite`; see
  [the maintenance daemon](#the-maintenance-daemon-pgcolumnarautovacuum). The
  daemon does not run it. It puts every row it moves back into each index. Like
  `compact_rewrite`, it runs the table's index expressions and partial-index
  predicates as the table's owner, in a security-restricted operation,
  whichever role calls it.
- `pgcolumnar.recluster('events', 'customer_id')` reorders live rows on a column
  without an exclusive lock.

These reclaim space for reuse within the file but do not shrink the file on disk.
To return trailing reclaimed blocks to the operating system, use
`pgcolumnar.truncate`:

```sql
SELECT pgcolumnar.truncate('events');
```

`pgcolumnar.truncate` is opt-in. It returns space only when
[`pgcolumnar.enable_end_truncation`](configuration.md#maintenance-and-disk-reclaim)
is `on`. The setting is off by default, and only a superuser can set it. While
it is off, the function does nothing. The function does what it can. It takes a short
`AccessExclusiveLock`, but only if the lock is available immediately. If the lock
is not available, the function returns 0 and does not wait. Thus it does not
block a table that is busy. It cannot run inside a transaction block. Run it
after a large delete followed by `pgcolumnar.compact`, when the freed space is at
the end of the file.

## Index-only scans

An index-only scan reads the index and not the table. pgColumnar can use one when
two conditions are true. First, the index contains all the columns of the query.
Second, the rows have the all-visible mark. A columnar visibility-map fork
supplies this:

- `VACUUM` marks a row group all-visible when its inserting transaction is old
  enough and the group has no deletes.
- Any insert, update, or delete clears the bit for the affected group.
- `VACUUM` checks a group again, under the lock a delete takes on it, right
  before it marks the group. So a delete that commits while `VACUUM` runs is never
  answered from the index. A delete in a group that `VACUUM` is marking waits
  for it. The wait lasts about as long as marking one block (#2268).
- The fork's size follows the table's rows, not its highest row number (#2313).
  `VACUUM` sets bits only below a bound of 64 times the blocks the rows fill.
  The bound is never less than one 8 kB page of the fork. Rows past the bound
  are read from the table, so they give heap fetches. `VACUUM` also truncates a fork that is
  already longer than the bound, unless you run `VACUUM (TRUNCATE false)` or set
  the `vacuum_truncate` storage parameter to `false`. It skips the truncation,
  without waiting, while another session uses the table.

Index-only scans are on by default (`pgcolumnar.enable_index_only_scan`). To make a
covering query use an index-only scan, run `VACUUM` on the table after the last
write.
Check with `EXPLAIN (ANALYZE)`: an index-only scan reports `Heap Fetches: 0`.

## Projections

A projection stores a subset of a table's columns a second time, optionally
sorted on a key. The planner reads a projection and not the base table when two
conditions are true. First, the projection contains all the columns of the query.
Second, the projection gives a better result. An example is a range query on a
key. The key is in a random order in the base table, but it is the sort key of
the projection.

Declare a projection:

```sql
SELECT pgcolumnar.add_projection(
    'events', 'events_by_customer',
    columns  => ARRAY['customer_id', 'amount', 'ts'],
    sort_key => ARRAY['customer_id']);
```

When you add the projection, pgColumnar fills it with the rows that exist. New inserts write to
the base table and its projections. Updates write there too, because an update
creates a new row version. Projection scans are on by default
(`pgcolumnar.enable_projection_scan`). Drop a projection with
`pgcolumnar.drop_projection`.

`pg_dump` and `pg_restore` do not carry the projection storage. Its key is an
internal storage id, and a restore makes a new one. They do carry the
declaration, which `pgcolumnar.projection_declaration` holds by relation and
column name. After a logical restore, run `pgcolumnar.rebuild_projections()`. It
builds each declared projection that has no storage and returns the number that
it built. A second run builds nothing. A physical backup (`pg_basebackup`)
preserves the projections themselves, which `test/replication.sh` verifies
against a standby.

A projection adds write cost and storage, because inserts and updates both write
it. Add one
for a query pattern that a covering, sorted column subset serves, and measure the
result. Confirm the plan uses it with `EXPLAIN`, which names the chosen projection.

## Monitoring

`pgcolumnar.stats(rel)` reports per-row-group row counts, deleted-row counts, chunk
counts, and byte sizes. Use it to see fragmentation and decide when to compact:

```sql
SELECT count(*)                         AS row_groups,
       sum(rowcount)                    AS rows,
       sum(deletedrows)                 AS deleted,
       round(100.0 * sum(deletedrows)
             / nullif(sum(rowcount), 0), 1) AS pct_deleted,
       pg_size_pretty(sum(datalength))  AS size
FROM pgcolumnar.stats('events');
```

A high deleted-row percentage or a large number of small row groups indicates that
`pgcolumnar.vacuum` would help.

## Concurrent unique inserts

A columnar table can have a unique index. For such a table,
`pgcolumnar.enable_unique_insert_lock` puts concurrent inserts of the same key in
sequence. It uses an advisory lock with the scope of the transaction. Thus two
inserts of the same key conflict correctly. The setting is on by default. `pgcolumnar.unique_lock_buckets` (default 128) sets the advisory-lock
buckets per unique index. A transaction holds at most 1024 of them at default
settings, and past that one lock per further unique index it inserts into (#2377). Leave the lock on unless you have a
specific reason to change it.

## Decoded row-group cache

An index scan on a columnar table fetches rows one row number at a time. Without
a cache each fetch would decode the whole row group again, so the module keeps
decoded columns between fetches.

What a DBA needs to know about it:

- It holds up to four row groups per backend, and it is per statement. Its
  memory is freed when the top-level statement ends, not at commit. Queries
  that a function or a `DO` block runs share the cache of the statement that
  runs them. Before the #2179 review, the end of every statement only forgot
  the entries, and their memory stayed allocated until the transaction ended.
- It caps the decoded bytes it retains at 32 MB. A column that does not fit is
  kept only while fetches stay in its row group. Only one row group keeps such
  columns at a time. A fetch into another row group releases them, and the next
  visit decodes them again. A wide row group therefore costs one decode per
  visit. An `UPDATE` fetches every old row in row order, so it decodes each row
  group once (#2179). Before #2179 such a column was decoded again on every
  fetch.
- It is not configurable. There is no setting to size or disable it.
- The planner knows about the cap. It charges an index scan for the decode its
  per-row fetches force, which is what `pgcolumnar.enable_index_fetch_penalty`
  governs.

An earlier and unrelated cache of decompressed chunk groups was removed in #303.
Its only entry point had lost its caller, so the code did nothing.

## Backup and restore

A columnar table is an ordinary WAL-logged relation.

- **Physical backup** (`pg_basebackup`, file-system snapshots) and **physical
  replication** include columnar tables and their WAL.
- **Logical backup** (`pg_dump`) writes the table definition, including `USING
  pgcolumnar`, and its data with `COPY`. Restore requires the `pgcolumnar` extension
  installed and present in `shared_preload_libraries` on the target server.

Install and preload the extension on any server that restores or replicates a
columnar table, because reading the table requires the access method.

`pg_dump` carries the definition of a rollup, but not the row groups it folded.
After a logical restore, `pgcolumnar.refresh_rollup` refuses with SQLSTATE 55000.
If the rollup is current, run
[`pgcolumnar.rebase_rollup`](sql-reference.md#pgcolumnarrebase_rolluprollup-regclass-returns-bigint)
once. Refreshes then work again. A physical copy keeps the table identifiers
that the check compares, so it needs no rebase.

A physical copy moves between hosts of the same byte order. The native format
stores integers in host byte order, which the format specification states. This
is the same rule that PostgreSQL's own heap format follows, so a columnar table is
no more restricted than the rest of the cluster. An independent validation on
2026-08-05 moved a data directory from x86_64 to aarch64 and read it correctly.
Both of those are little-endian. A move to a big-endian host is not supported and
is not tested.

## Object storage

The Parquet functions, `export_arrow`, the Iceberg reader, and the
`pgcolumnar_parquet` and `pgcolumnar_iceberg` foreign-data wrappers reach object
storage. They accept an `s3://`, `http://`, or `https://` URL where they accept a
local path. So do `import_arrow` and `read_arrow`. `file_split_offsets` and
`parallel_copy` read local files only. The support lives in a separate module,
`pgcolumnar_objstore`, loaded on the first remote use.

Remote access is default-deny. `pgcolumnar.objstore_allowed_endpoints` lists the
hosts the module may reach, as `host` or `host:port`, comma-separated. It is empty
by default, so no remote host is reachable until an administrator lists it. It is a
superuser-only setting, so a role cannot widen its own reach. The module refuses
the link-local ranges and the known instance-metadata addresses even when they are
listed. This covers `169.254.169.254`, Alibaba Cloud's `100.100.100.200`, AWS's
IPv6 `fd00:ec2::254` and Google's IPv6 `fd20:ce::254`. Some paths to a metadata
address are not refused, such as an address behind a NAT64 prefix your network
chose, so keep the list narrow. For every refused range, see
[Run object storage safely](best-practices.md#run-object-storage-safely).

```ini
# postgresql.conf
pgcolumnar.objstore_allowed_endpoints = 's3.amazonaws.com, minio.internal:9000'
```

Credentials for the function API come from the server process environment:
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_REGION` or
`AWS_DEFAULT_REGION`, and `AWS_ENDPOINT_URL`. The `pgcolumnar_parquet` foreign-data
wrapper can take `access_key_id`, `secret_access_key`, `session_token`, and
`credentials_required` from its server and user mapping instead, so each role uses
its own credentials. The `pgcolumnar_iceberg` wrapper takes no such options: it
reads with the server process environment, as `iceberg_scan` does. An `s3://`
request is signed with AWS Signature Version 4.

`pgcolumnar.objstore_s3_addressing` selects path-style or virtual-host addressing,
and `pgcolumnar.objstore_part_size` sets the multipart part size for an export. See
the [Configuration reference](configuration.md#object-storage).

## Apache Iceberg

The Iceberg reader and the `pgcolumnar_iceberg` foreign-data wrapper read data,
metadata, and delete files over the same object-storage transport. They are
governed by the same `pgcolumnar.objstore_allowed_endpoints` allow-list and the
same link-local refusal as every other remote access.

A REST catalog needs a bearer token. It is read from the
`PGCOLUMNAR_ICEBERG_REST_TOKEN` server environment variable, or per role from a
foreign server and user mapping of the `pgcolumnar_iceberg_catalog` wrapper. The
per-role token lives in `pg_user_mapping`, which is not world-readable, so one
role's token is private from another. A role needs `USAGE` on the server to use
it, and is refused with SQLSTATE 42501 without it, even through a `PUBLIC`
mapping. A token is never a function argument, so it
does not appear in the statement log or in `pg_stat_activity`. A user mapping may
carry OAuth2 client credentials instead, and the client secret travels only in the
token-request body.

The Iceberg functions require the `pg_read_server_files` role, like the other read
functions.

## Security

### Server-side file access

Some `pgcolumnar` functions read or write a file on the server host rather than
operating only on rows. Each gates on the matching server-file role, enforced in C
at the point of use. This is the convention core uses for `COPY ... FROM 'file'`
and `COPY ... TO 'file'`.

| function | direction | required privilege |
| --- | --- | --- |
| `pgcolumnar.import_parquet(rel, path)` | reads a server file | `pg_read_server_files` |
| `pgcolumnar.read_parquet(path)` | reads a server file | `pg_read_server_files` |
| `pgcolumnar.parquet_schema(path)` | reads a server file | `pg_read_server_files` |
| a scan of a `pgcolumnar_parquet` foreign table | reads a server file | `pg_read_server_files` |
| `pgcolumnar.import_arrow(rel, path)` | reads a server file | `pg_read_server_files` |
| `pgcolumnar.read_arrow(path)` | reads a server file | `pg_read_server_files` |
| the `iceberg_*` functions, `read_avro_manifest`, `read_manifest_list`, and a scan of a `pgcolumnar_iceberg` foreign table | reads a server file | `pg_read_server_files` |
| `pgcolumnar.tier_partition(...)` | writes and reads a server file | both roles |
| `pgcolumnar.file_split_offsets(path, workers)` | reads a server file | `pg_read_server_files` |
| `pgcolumnar.parallel_copy(target, path, workers)` | reads a server file | `pg_read_server_files` |
| `pgcolumnar.export_parquet(rel, path)` | writes a server file | `pg_write_server_files` |
| `pgcolumnar.export_arrow(rel, path)` | writes a server file | `pg_write_server_files` |
| `pgcolumnar.parallel_export_parquet(target, path, workers)` | writes a server file | `pg_write_server_files` |

A superuser holds both roles, so a superuser reaches every function. A read
function needs `pg_read_server_files`. A write function needs
`pg_write_server_files`. A role without the matching role is refused in C at the
point of use.

Most of these functions also reach an object-storage URL. They are
`import_parquet`, `read_parquet`, `parquet_schema`, a `pgcolumnar_parquet` scan,
`export_parquet`, `export_arrow`, `parallel_export_parquet`, `import_arrow`, `read_arrow`
and the Iceberg functions. `file_split_offsets` and `parallel_copy` read local files only. A remote path is
gated by a second control, the endpoint allow-list, in addition to the
server-file role. See [Object storage](#object-storage) below.

Two layers keep an unprivileged role out. The `pgcolumnar` schema does not grant
`USAGE` to `PUBLIC`, so a role without schema access cannot reach the functions. A
role that does reach them is then refused by the role check unless it holds the
matching server-file role.

`test/server_file_privilege.sh` holds this table as data. It asserts that a role
without the role is refused, and that a role with the role reaches the file. It
also fails if a function that takes a file path is missing from the list. A new
server-file function therefore cannot slip past the boundary.

Every other `pgcolumnar.*` function runs with ordinary table privileges.

This matches core, where `pg_read_server_files` and `pg_write_server_files` let a
DBA delegate server-file access without a superuser. It is a deliberate change from
the earlier pre-release rule, which required superuser. The read functions that
parse Parquet or Arrow now reach a parser this project wrote from a role short of
superuser. Give an untrusted file the care described below, and see the parser
fuzzing status in that section.

### The file is untrusted input

A Parquet file or an Arrow file from a different source is input without trust.
The parser for these formats is code that this project wrote. The metadata in the
file controls that parser directly. Thus a file that is incorrect or hostile is a
surface for code execution. It is not only a problem of data quality. The read functions now gate on
`pg_read_server_files` rather than superuser. So the exposed condition is a role
with that grant which reads a file a different person made. This is the usual
data-lake condition and not an unusual one. The role has trust, but the file is
external.

The mitigation for that residual risk is fuzzing. The nightly runs fuzz both the
Parquet and the Arrow parser. Fuzzing lowers the risk but does not remove it. Import only the files that you made, or that you got from a source
that you trust.
