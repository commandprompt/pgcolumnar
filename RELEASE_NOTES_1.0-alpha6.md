# pgColumnar 1.0-alpha6 release notes

Previous release: 1.0-alpha4 (2026-09-17)

pgColumnar is a columnar table access method for PostgreSQL 15 to 18, and is
tested against PostgreSQL 19 beta 4. This is the fifth alpha. There is no
1.0-alpha5: that name was used only during development. These notes are for anyone
who runs alpha4 and is deciding whether to upgrade.

This release has five themes:

- **Much more of PostgreSQL works.** Row locks, `ON CONFLICT DO UPDATE` and foreign
  keys to a columnar table work now. So do `CREATE INDEX CONCURRENTLY`, GIN and BRIN
  indexes, `VACUUM FULL`, `TABLESAMPLE` and unlogged tables.
- **Time series.** Retention, partitions, cold storage, rollups and bucketed
  queries.
- **More external data.** Iceberg time travel and nested columns, more Parquet and
  Arrow formats, compressed Parquet exports, and AWS web identity credentials.
- **Encoding, as measured.** Tables that this release writes are smaller. On the
  ClickBench sample, the same data takes 20.6% fewer bytes.
- **Correct answers and safer files.** Many cases of lost, duplicated or wrong
  rows are fixed. A damaged file is refused instead of read as wrong values.

Three things need your attention before you upgrade:

- This release changes how column chunks are stored. Once it writes to a table,
  an alpha4 build refuses to read that table. Read "On-disk format".
- `read_parquet` and the Parquet foreign table now match columns by name, not by
  position. Read "Before you upgrade".
- Some other calls that worked in alpha4 now return a different answer or an
  error. Read "Before you upgrade".

The upgrade takes one command per database. See "Upgrading" at the end.

## Contents

- Highlights
- Before you upgrade: changes that may need action
- On-disk format
- New functions and behaviour
- Smaller tables and faster queries
- Settings
- Fixed defects
- Security hardening
- Test and CI changes
- Known issues
- Upgrading
- Scope and limitations

## Highlights

- **Row locks** (#2095). `SELECT ... FOR UPDATE` and the other three lock modes
  work, with `NOWAIT` and `SKIP LOCKED`. So do `INSERT ... ON CONFLICT DO UPDATE`
  (#2094) and foreign keys that refer to a columnar table (#2096). See "Row locks
  and what they make possible".
- **Concurrent updates act as on heap** (#2425). At `READ COMMITTED`, an `UPDATE`
  that waited for another one acts on the row's new version, instead of failing.
- **More of PostgreSQL works on columnar tables.** `CREATE INDEX CONCURRENTLY`,
  bitmap scans for GIN and BRIN, `VACUUM FULL`, `CLUSTER`, `TABLESAMPLE`,
  `WHERE CURRENT OF`, `SET TABLESPACE` and unlogged tables. See "PostgreSQL
  commands that now work".
- **Storage options in plain SQL** (#2115). `CREATE TABLE ... USING pgcolumnar
  WITH (...)` and `ALTER TABLE ... SET (...)` work, and the table's owner can use
  them.
- **Time series.** Seven features for time-series tables. The maintenance daemon
  can apply retention. pg_partman and two new functions manage time partitions.
  A cold partition can move to a Parquet file. Incremental rollups keep
  per-bucket aggregates. See "Time series".
- **Distinct counts from stored sketches** (#1309). A new aggregate,
  `pgcolumnar.approx_count_distinct`, estimates distinct values. On a column
  that keeps sketches, it answers from them: 0.8 ms on 8.75 million rows,
  against 254 ms reading the rows.
- **`GROUP BY` is vectorized by default** (#1292). This changes a default:
  `pgcolumnar.enable_group_vectorization` is now `on`. A grouped query that
  passes `pgcolumnar.groupagg_max_groups` now finishes instead of raising an
  error (#1300).
- **Iceberg time travel** (#2113). Read a table as of a snapshot, a time, a branch
  or a tag. Struct, list and map columns read too (#2118).
- **Parquet and Arrow.** Exports are compressed and dictionary-encoded (#2116).
  The readers accept every codec and encoding that pyarrow, DuckDB and Spark
  write by default. Arrow files can be read in place and from object storage.
- **Smaller tables.** On ClickBench `hits_0.parquet` (1,000,000 rows, 105
  columns), stored chunk bytes fell from 81,869,112 to 64,984,810.
- **Wide tables scan faster** (#2478). A scan no longer pays for columns the query
  does not name.
- **Many defects fixed.** They include rows lost or duplicated, wrong answers,
  and backend crashes. See "Fixed defects".
- **Security hardening.** Online maintenance runs a table's index functions as
  the table's owner, not as a superuser (#2053). See "Security hardening".

## Before you upgrade: changes that may need action

Each change below can make a call that worked in alpha4 behave differently.
Check whether your application relies on the old behaviour.

**Storage and transactions**

- **An alpha4 build cannot read a table this release has written to** (#1137).
  Plan any rollback before you upgrade. See "On-disk format".
- **A concurrent `UPDATE` or `DELETE` of one row behaves as on heap** (#1421,
  #2425). At `READ COMMITTED`, the second statement waits, checks its `WHERE`
  against the new version of the row, and then changes it. Before, it failed. At
  `REPEATABLE READ` and `SERIALIZABLE` it fails with `40001`, not `23505`, so an
  application that retries on `serialization_failure` now retries. Two multi-row
  `UPDATE`s that reach shared rows in opposite orders can deadlock (`40P01`), as
  on a heap table.
- **`SERIALIZABLE` detects more conflicts** (#2498). A read now takes a predicate
  lock on the whole table. More transactions can fail with `40001`. Retry them.
- **A snapshot older than a table rewrite fails with `40001`** (#2298). This holds
  after `pgcolumnar.vacuum`, `vacuum_sorted`, `cluster`, `cluster_hilbert`, `VACUUM
  FULL` and `CLUSTER`. Before, the table read as empty, with no error.
- **The rewrite verbs refuse in two more cases**, with `55006`. One is an open cursor of
  the same session on the table (#2319). The other is a deferred trigger that still
  waits in the same transaction (#2288).
- **`pgcolumnar.vacuum` and the cluster verbs check unique indexes** (#2181). A
  table that already holds a duplicate key is refused with `23505`.
- **`CREATE PUBLICATION ... FOR TABLE` refuses a columnar table** (#2106), with
  `0A000`. Logical decoding sends no change for such a table, so a subscriber
  silently missed every change. `FOR ALL TABLES` still works, with a warning.
  A columnar table's options can be set under one too, and a rollup refreshed (#2563).
- **A row larger than 1,056,964,608 bytes is refused with `54000`** before
  anything is written (#2178).
- **The next `expire` can drop groups it kept before** (#2538). This happens when
  the retention column was added with `ADD COLUMN ... DEFAULT`. Rows written before
  that now expire by the default's value.
- **`pgcolumnar.reset_options` refuses a relation that is not columnar**
  (#1265). It used to report success on a heap table, a partitioned table or a
  view. It now raises SQLSTATE `42809`.
- **`pgcolumnar.column_extent` refuses a table whose row-level security policies
  apply to the caller.** It raises `row-level security is in force`.
- **Run `pgcolumnar.vacuum_sorted` again on a table whose sort key lost a
  column under alpha4** (#2069). Dropping a column of the sort key now clears
  the table's ordering mark. A mark that alpha4 left after such a drop stays.
  Until you run `vacuum_sorted` again, do not rename another column to the
  dropped column's name: `ORDER BY ... LIMIT` on it can return rows in the
  wrong order.
- **A row group can hold fewer rows than `stripe_row_limit`** (#2071). The
  writer now also ends a row group before its values pass 256 MiB, summed over
  the columns. Wide rows, such as large `jsonb` documents, therefore make more,
  smaller row groups.

**Reading Parquet and Iceberg data**

- **Columns are matched by name** (#2109). `read_parquet` and the
  `pgcolumnar_parquet` foreign table bind each declared column to the file column
  of the same name. You can declare any subset, in any order. A name the file does
  not have raises `42703`. To keep the old binding, pass `match_by =>
  'position'`, or set the foreign table option `match_by 'position'`. Check every
  existing foreign table and column list: one whose names are in another order
  than the file now returns different columns.
- **An Iceberg column with an `initial-default` is refused** with `0A000` (#2087).
  Before, older rows read as NULL.
- **A page whose levels exceed the column's maximum is refused** with `XX001`
  (#2332). Before, it gave wrong rows.
- **A Parquet timestamp read into the other PostgreSQL timestamp type is
  converted in the session's time zone** (#1706). Before, a wall-time column
  read into `timestamptz` was taken as UTC. Same-type reads are unchanged, and so
  is any read in a UTC session.
- **`export_parquet` writes a `timestamp` column as a wall time** (#1706). Other
  readers, such as pyarrow, DuckDB and Spark, took it as a UTC instant before.
  `timestamptz` is still written as an instant.
- **`parquet_schema` advises different types** (#1807, #1893, #1814). It
  advises `timestamp with time zone` for a column that holds instants. It
  reports a nested column under its top-level name. It advises `bigint` for an
  unsigned 32-bit column and `numeric(20,0)` for an unsigned 64-bit column.
- **A declared type modifier now applies to every value read** (#1790).
  `numeric(p,s)` rounds to scale `s` and refuses an overflow with `22003`.
  `varchar(n)` refuses a longer value with `22001`.
- **A string cell that is not valid in the server encoding is refused** with
  `22021` (#1821). Before, invalid UTF-8 came back as text, and an
  `INSERT ... SELECT` could store it.
- **A list of lists can no longer be read into an array column** (#1917).
  Before, it was flattened without an error. It is now refused with `42804`.
  A query that leaves the column out can read the file.
- **A remote pattern no longer skips names that begin with `_` below the
  literal prefix** (#1784). `s3://bucket/out/*/*.parquet` now reads
  `out/_temporary/x.parquet`, as a local glob does. To skip Spark staging
  output, read the prefix `s3://bucket/out/`, or use a pattern such as
  `s3://bucket/out/[!_]*/*.parquet`.
- **A remote read fails when another client overwrites the object during the
  read** (#1805, #1867, #1894). The error is `changed while it was being read`
  (SQLSTATE `55000`). Before, the read could return rows from both versions.
  A server whose ETag changes on every request now fails every read. For such a
  server, set `pgcolumnar.objstore_pin_reads` to `off` (#1866).

**Importing files**

- **`import_arrow` and `import_parquet` apply constraints and fire triggers**, as
  `COPY FROM` does (#2364, #2367). That covers `NOT NULL`, `CHECK`, the partition
  constraint, foreign keys, and row and statement triggers. Before, they stored
  rows that an `INSERT` refuses.
- **`import_arrow` refuses a type that does not match the column** with `42804`
  (#2082). Before, a `float64` read into `bigint` stored its bit pattern.
- **`pgcolumnar.import_arrow` refuses text that is not valid in the database
  encoding** with `22021`. This covers `text`, `varchar`, `json` and `jsonb`
  targets, and a value holding a NUL byte. Before, such a value was stored, and
  later queries on the column failed. A `bytea` column still takes the bytes
  unchanged.
- **`import_arrow` refuses `decimal256`, `decimal32` and `decimal64`** with `42804`
  (#2081). Before, `decimal256` imported wrong values with no error.

**Iceberg REST catalogs**

- **A missing namespace is SQLSTATE `3F000`, not `42P01`** (#1820). A missing
  table is still `42P01`.
- **The server form of the `iceberg_rest_*` functions needs `USAGE` on the
  server** (#1819). Grant `USAGE` on the `pgcolumnar_iceberg_catalog` server to
  each role that uses it. Without it, the call fails with `42501`.
- **Some names are refused with `22023` before any request.** These are an
  empty table name (#1931) and an empty namespace (#1922). They also include a
  name or level of `.` or `..` (#1948). So is a level that holds the catalog's
  namespace separator (#1865).
- **A catalog may not name a local file** (#2435). A `metadata-location` that is a
  `file://` or a plain path is refused with `22023`. For a test catalog that serves
  local tables, a superuser can turn on
  `pgcolumnar.iceberg_rest_allow_local_metadata`.
- **A user mapping with a static `token` and only one half of an OAuth2 client
  pair is refused** with `28000` (#1794).

**Exports and object storage**

- **Parquet exports are compressed** (#2116). `export_parquet`,
  `parallel_export_parquet` and `tier_partition` now write Snappy pages, with
  dictionaries where they are smaller. For the old layout, pass `compression =>
  'none', dictionary => false`.
- **An export refuses a value the format cannot hold** (#2078, #2294, #2160,
  #2085). These are infinite dates and timestamps, timestamps after the year
  294247, and `NaN` in a decimal column. Before, each was written as NULL or as a
  wrong date.
- **`parallel_copy` with 2 or more workers refuses more tables.** One is a
  single table with a unique index, primary key or exclusion constraint (#2080). The
  other is a table with an `INSERT` trigger (#2187). Use `workers => 1` or `COPY`. A partitioned
  target with a primary key still loads in parallel.
- **An object-store port or endpoint that is not valid is refused** (#2412, #2424).
  `http://host:9000x` used to connect to port 9000. `pgcolumnar.objstore_s3_addressing`
  accepts only `path` and `virtual` (#2091).
- **`pgcolumnar.objstore_part_size` refuses a value above 512 MiB** (#1812). If
  `postgresql.conf` sets a larger value, PostgreSQL logs a warning and uses the
  8 MiB default.
- **A part size under 5 MiB fails early on AWS S3, Google Cloud Storage and
  Cloudflare R2** (#1857). The export fails with `22023` when it starts a
  multipart upload. Those stores used to refuse it only after every part had
  gone up.
- **`parallel_export_parquet` refuses some targets before any worker
  starts.** It refuses a `gs://`, `http://` or `https://` prefix with `0A000`
  (#1832). It refuses a bare bucket such as `s3://bucket/` with `22023`
  (#1782).
- **The exports write `s3://` only.** An `s3a://` or `s3n://` target is refused
  with `0A000` (#1930). The readers accept both aliases as `s3://`.
- **`tier_partition` refuses more calls** (#1795). It now writes with your user
  mapping on the server, not with the server process environment. It needs
  both `pg_write_server_files` and `pg_read_server_files`. A role that is not a
  superuser and has no mapping on the server is refused with `28000`. It also
  refuses a target that any foreign table reads; see "Security hardening".

## On-disk format (#1137)

Each columnar table records a format version, `pgcolumnar.storage.format_version`.
This release changes it as follows:

- **This release writes version 2.** Every table it creates starts at 2.
- **It reads versions 1 and 2.** It reads every table alpha4 wrote. It refuses
  any other version, with SQLSTATE `0A000` (`unsupported columnar native format
  version`), before it reads any data.
- **A write raises a table from 1 to 2. A read never does.** An alpha4 table
  stays at 1 until this release first writes a row group into it. Until then,
  alpha4 can still read it. That covers `INSERT`, `COPY`, the new row versions of
  `UPDATE`, `compact_rewrite`, `recluster` and `parallel_copy`. `SELECT` never
  moves it, and neither does `DELETE`. A rewrite builds new storage, which
  starts at 2.
- **alpha4 refuses a version 2 table on every read path.** It does not return a
  wrong answer. Measured with an alpha4 build on PostgreSQL 17: a sequential scan
  and 40 single-row fetches were all refused. That held for a table this release
  created and for an alpha4 table it then appended to. A query on a table with a
  covering projection was refused too.

Why the version moved: each column chunk carries an encoding descriptor (a small
header that records how the chunk's values are encoded). Its version moves from 2
to 3, because a chunk with no nulls no longer stores a validity bitmap (#1130).
An alpha4 build that read such a chunk returned NULL for some rows that hold a
value. Measured before this change: 16 of 40 single-row fetches returned NULL,
and the other 24 raised an error. The format version is what turns that wrong
answer into a refusal.

The native data format stays PGCN v1. The metapage version is unchanged.

## New functions and behaviour

### Row locks and what they make possible

#### Row locks (#2095)

`SELECT ... FOR UPDATE`, `FOR NO KEY UPDATE`, `FOR SHARE` and `FOR KEY SHARE` work
on a columnar table. In alpha4, each raised an error. `NOWAIT` and `SKIP LOCKED`
work too. The lock modes conflict and wait as they do on heap.

These work now because of row locks:

- `INSERT ... ON CONFLICT DO UPDATE` (#2094). `ON CONFLICT DO NOTHING` works too
  (#1341). In alpha4, it failed as soon as one row had no conflict.
- A foreign key that refers to a columnar table (#2096). You can also convert a
  table that foreign keys refer to.
- `BEFORE ROW` triggers on `UPDATE` and `DELETE` that need the row locked (#2098).
- Logical replication of `UPDATE` and `DELETE` into a columnar table. Replication
  out of a columnar table still does not work.

Two functions, `pgcolumnar.row_lock_mark_usage()` and
`pgcolumnar.row_lock_holder_usage()`, show how full the shared lock tables are.

At `REPEATABLE READ`, one case differs from heap. When an online rewrite moved the
row after the snapshot, a lock stronger than `FOR KEY SHARE` fails with `40001`.
See [docs/limitations.md](docs/limitations.md), section "Row locking".

#### Concurrent updates (#2425)

At `READ COMMITTED`, a statement that waited for another transaction's `UPDATE`
now follows the row to its new version and rechecks its `WHERE`. This holds for
`UPDATE`, `DELETE` and every row lock. It also holds when `compact_rewrite`,
`recluster` or `merge_small_groups` moved the row.

### PostgreSQL commands that now work

Each of these raised an error on a columnar table in alpha4, except the bitmap
scans, which the planner could not choose.

| command | note |
| --- | --- |
| `CREATE INDEX CONCURRENTLY`, `REINDEX ... CONCURRENTLY` | #2099 |
| Bitmap heap scans: GIN and BRIN indexes, and indexes joined with `AND` or `OR` | #2108 |
| `VACUUM FULL`, `CLUSTER`, and `REPACK` on PostgreSQL 19 | #2103. `REPACK (CONCURRENTLY)` is still refused. |
| `CREATE UNLOGGED TABLE`, `SET UNLOGGED`, `SET LOGGED` | #2105. Loading 1,000,000 rows wrote 3.7 MB of WAL, against 21 MB for a logged table. |
| `ALTER TABLE ... SET TABLESPACE` | #2102 |
| `TABLESAMPLE`, with `SYSTEM` and `BERNOULLI` | #2104 |
| `UPDATE` and `DELETE ... WHERE CURRENT OF` a cursor | #2100, #2464, #2513 |
| Reading `xmin`, `xmax`, `cmin` and `cmax` | #2101. `xmin` is the writing transaction. The other three read as 0. |

### Storage options in plain SQL (#2115)

```sql
CREATE TABLE t (id bigint, body text) USING pgcolumnar WITH (compression = 'zstd');
ALTER TABLE t SET (compression_level = 9);
ALTER TABLE t RESET (compression_level);
```

All the options of `pgcolumnar.set_options` work this way. The table's owner can set
them without being a superuser (#2477). On PostgreSQL 17 and later, a partitioned
table can hold options too. Each new partition copies them.

### Merging small row groups (#2254)

Each statement that writes a few rows makes its own row group.
`pgcolumnar.merge_small_groups(table, min_fill)` joins runs of small groups into
full ones, while other sessions read and write. In alpha4, only
`pgcolumnar.vacuum` did that, under an exclusive lock. The maintenance daemon does
not run it.

### Time series

Each feature below has a section in [docs/how-to.md](docs/how-to.md), and each
statement is checked by a test suite.

#### The maintenance daemon can apply retention (#1290)

A table declares a retention with `pgcolumnar.set_options(..., ttl_column,
ttl_interval)`. With `pgcolumnar.autovacuum_expire` on, as well as
`pgcolumnar.autovacuum`, each daemon pass runs `pgcolumnar.expire` on every such
table. The setting is off by default, because `expire` deletes rows.

`expire` drops whole row groups whose rows are all older than the cutoff. It
now records each group it retires in a new catalog, `pgcolumnar.retired_group`.
When the column's extent shows that nothing can qualify, it answers in one
index lookup instead of reading every row group's zone map (#1310).

#### Time partitions (#1291, #1297)

pg_partman 5.4.1 manages columnar partitions on PostgreSQL 15 to 19. Set
`default_table_access_method` to `pgcolumnar` for the partitions it creates;
without it, every partition is heap. The how-to shows the setup.

Without pg_partman, `pgcolumnar.partition_create_ahead(parent, width, ahead)`
creates columnar partitions ahead of the incoming rows. It never takes an
`ACCESS EXCLUSIVE` lock on the parent.

`pgcolumnar.partition_drop_plan(parent, cutoff)` returns the statements that
drop every partition older than the cutoff: a concurrent detach and a drop
each, run with `\gexec`. It never takes an exclusive lock on the parent, and a
drop refuses while its partition is still attached.

#### Cold partitions move to Parquet (#1295)

`pgcolumnar.tier_partition(partition, server, path, lock_wait)` writes a cold
columnar partition to a Parquet file. It attaches the file in the partition's
place, as a foreign partition with the same name, bounds, grants and comment.
It runs in one transaction. The parent is locked `ACCESS EXCLUSIVE` from the
detach until commit. Every lock it takes waits at most `lock_wait`.

#### Incremental rollups (#1294)

`pgcolumnar.create_rollup` defines aggregates per `date_bin` bucket and
`group_by` key: `count`, `sum`, `min`, `max` and `avg`.
`pgcolumnar.refresh_rollup` brings the rollup up to date in one statement. It
folds in the row groups added since the last refresh. It recomputes the buckets
of row groups that were deleted from or rewritten. The rollup equals a full
recompute of the same query, except that a `float8` average can differ in the
last digits.

Retention keeps the rollup's history: buckets keep their rows after `expire`
drops the raw data. A refresh refuses (`0A000`) and changes nothing when it
would have to recompute such a bucket. After a rewrite of the source, for
example by `pgcolumnar.vacuum`, a refresh refuses with `55000`.
`pgcolumnar.rebase_rollup` accepts the source as it is now.

A rollup can also read a partitioned table whose partitions are all columnar
(#2112). A partition that is detached, dropped or moved to Parquet keeps its
buckets as history.

#### Bucketed queries (#1292, #1293)

`GROUP BY` is vectorized by default. The planner takes the grouped path only
when the group count cannot exceed `pgcolumnar.groupagg_max_groups`. The
table's row count bounds the groups, and so do the time buckets for a
`date_bin` or `date_trunc` key. The planner estimates the number of buckets
from the time column's range, read in one index lookup (#1304).

`max(ts)` and `min(ts)` on a `timestamptz` column are answered from each row
group's stored bounds, without reading column data. This holds for row groups
with no deleted rows. The how-to has a recipe for the latest reading per device.

#### Gap filling and approximate aggregates (#1296)

The how-to has recipes to fill gaps, carry the last value forward and
interpolate. The `hll` and `tdigest` extensions work over columnar tables and
give exactly what they give over heap. Tested: hll 2.19 on PostgreSQL 15 to 18,
and tdigest 1.4.3 on 15 to 19. hll 2.19 does not build against PostgreSQL 19.

#### Retention accepts a `date` column

`pgcolumnar.expire` now accepts a `date` retention column. Before, it accepted
only `timestamp` and `timestamptz`.

For a `date` column, the cutoff is rounded down to the start of its day. As a
result, `expire` can keep a row up to one day older than the retention window.
It never removes a row that is inside the window.

### Distinct-count sketches (#1309)

`pgcolumnar.approx_count_distinct(value)` is a new aggregate. It estimates the
number of distinct non-NULL values with a HyperLogLog sketch of 2048 registers.
Its standard error is about 2.3%. It works on any table and in parallel plans.

A columnar table can also keep a sketch per row group for chosen columns:

```sql
SELECT pgcolumnar.set_options('t', sketch_columns => ARRAY['user_id']);
```

Each row group written from then on stores about 2 KB per named column, in the
new catalog `pgcolumnar.sketch`. Keeping a sketch added about 3% to insert time
for a `bigint` column and 4% for a 96-byte text column. A table that names no
column pays nothing.

With no `WHERE` and no `GROUP BY`, `approx_count_distinct` on such a column
merges the stored sketches. It reads only the row groups that have deleted rows
or no sketch. The answer equals reading every row. On 8.75 million rows it took
0.8 ms, against 254 ms reading the rows and 310 ms for `hll_add_agg`.
`EXPLAIN ANALYZE` reports `Columnar Sketch Groups Folded` and `Columnar Sketch
Groups Scanned`.

Both the aggregate and the option refuse a type with no extended hash function,
and a nondeterministic collation, with `0A000`.

### Grouped queries finish past the group cap (#1300)

In alpha4, a vectorized `GROUP BY` that grew past
`pgcolumnar.groupagg_max_groups` raised an error. That could happen to a
prepared statement after the cap was lowered or the table grew. Now the query
finishes with the answer core PostgreSQL gives.

- For `count`, `min`, `max`, and `sum` and `avg` over integer and float columns,
  the node hands its groups to a core `Finalize HashAggregate` at the cap.
  `EXPLAIN ANALYZE` reports `Columnar Group Table Flushes` and `Columnar Group
  Table Peak Memory`.
- For `sum` and `avg` over `bigint` and `numeric`, the node writes its groups to
  a sort at the cap. The sort spills within `work_mem`. The node merges the
  groups at the end.

See [docs/configuration.md](docs/configuration.md) for how to size the cap.

### Text, `uuid` and `numeric` clustering keys (#2111)

`pgcolumnar.cluster`, `cluster_hilbert`, `recluster` and `recluster_hilbert` accept
`text`, `varchar`, `char`, `uuid` and `numeric` columns. A `text` or `uuid` key is
ordered by its first 8 bytes. Only which groups a query skips depends on that,
never the answer.

### Loading CSV files in parallel (#2110)

`pgcolumnar.parallel_copy` reads CSV as well as text files, and takes `COPY`'s
options for headers, delimiters, quotes, NULLs and encoding.

### Reading Parquet, Arrow and Iceberg data

**Parquet**

- **Columns by name** (#2109). See "Before you upgrade".
- **Hive partition columns** (#2107). `read_parquet(path, hive_partitioning =>
  true)` reads columns from directory names such as `year=2024`. The foreign table
  has the same option.
- **More skipping** (#2120). The foreign table skips row groups by text statistics
  and bloom filters, and pages by the page index. `EXPLAIN ANALYZE` reports `Row
  Groups Skipped by Bloom Filter` and `Pages Skipped`.
- **More formats.** The reader decodes the delta and byte-stream-split encodings
  (#2125), BROTLI pages (#2124) and `FLOAT16` columns (#2122). A codec that the
  build lacks is refused by name.
- **More column types.** A legacy `INT96` timestamp reads as `timestamptz` (#1870).
  A fixed-length binary column reads into `bytea` (#1792). An unsigned integer
  reads as the value it stores (#1814).

**Arrow**

- **Read in place** (#2121). `pgcolumnar.read_arrow(path)` returns the rows of an
  Arrow file without importing it. It and `import_arrow` also read from object
  storage.
- **Both formats.** `import_arrow` reads the Arrow stream and file formats,
  including Feather v2 (#1806). `export_arrow` can write the file format, with
  `format => 'file'` (#2121).
- **More layouts.** Compressed and dictionary-encoded files read (#2117), as do the
  large, view and run-end encoded layouts (#2119).

**Iceberg**

- **Time travel** (#2113). The scan functions take a snapshot id, a time, or a
  branch or tag. The foreign table takes the same as options.
  `pgcolumnar.iceberg_snapshots` and `pgcolumnar.iceberg_refs` list them.
- **Nested columns** (#2118). Struct, list and map columns read. A list of lists is
  still refused.
- **Compressed metadata.** Every Iceberg function reads gzip metadata files (#1815),
  and manifests compressed with snappy or zstandard (#2124).
- **Type promotion** (#1789). A column promoted from `int` to `long`, or from
  `float` to `double`, reads across data files from both sides.
- **REST catalogs.** The functions follow the catalog's `GET /v1/config` (#1793).
  Nested namespaces work, and the list functions follow paging. A namespace level
  that contains a dot can be named as a `text[]`, such as `ARRAY['a.b']` (#1865).
  A new function, `iceberg_rest_namespace_levels`, lists namespaces in that form.
- **`iceberg_data_files` after a copy-on-write delete** (#1791, #1829). It lists
  such a table instead of refusing it.
- **Many position deletes** (#2126). A scan holds each in about 8 bytes, and frees a
  manifest's memory when it has read it (#2434).

### Object storage and exports

- **AWS web identity credentials** (#2123). With no access key, an `s3://` read can
  take temporary credentials from AWS STS, as an Amazon EKS pod does. They are
  renewed before they expire. With a region and no endpoint, a read goes to AWS.
- **Compressed Parquet exports** (#2116). Choose `none`, `snappy`, `gzip`, `zstd` or
  `lz4_raw`, a level, and whether to use dictionaries.
- **`s3a://` and `s3n://` paths** (#1825, #1930). The readers accept them as `s3://`.
- **Dropped and generated columns export.** A table with a dropped column exports
  (#2076). On PostgreSQL 18, a `VIRTUAL` generated column exports its values
  (#2491). Before, it exported NULL.
- **Two new settings.** `pgcolumnar.objstore_pin_reads` turns off the version
  pin of a remote read (#1866). `pgcolumnar.export_group_bytes` caps the bytes
  an export buffers for one row group (#1811). See "Settings".
- **A remote read sees one version of each object** (#1805, #1867, #1894). The
  reader pins the version it opened, for the whole statement. A versioned
  object is read at that version, even if it is overwritten during the read.
- **`export_parquet(rel, path, server)`** (#1795). This new form writes with the
  named server and your user mapping on it. `tier_partition` uses it.
- **Large columns export** (#1811). `export_parquet` and `export_arrow` export a
  table with more than 1 GiB of one column in a row group.
- **A prefix or pattern can name a directory that begins with `_` or `.`**, such
  as `s3://bucket/_landing/` (#1784).
- **`pgcolumnar.path_glob_matches(pattern, path)`** (#1957) is a new function. It
  answers whether the Parquet reader's glob matches a path.
  `tier_partition` uses it.

## Smaller tables and faster queries

### Smaller tables

#### An encoding is kept only when it is smaller after compression (#1132)

The writer chooses an encoding, such as bit-packing, by comparing uncompressed
sizes. The block codec (`zstd` or `lz4`) then compresses the result. An
encoding can shrink the bytes and still make the compressed chunk larger,
because it hides patterns the codec would have found.

The writer now compresses both the encoded chunk and the raw chunk and keeps the
smaller. Measured on the ClickBench sample:

| measure | before | after |
| --- | ---: | ---: |
| stored bytes | 81,869,112 | 78,109,810 (-4.59%) |
| `ClientEventTime` column | 3,530,536 | 1,777,051 (-49.7%) |

The price is write CPU: 4.40% more backend instructions on the same load. Query
results are unchanged.

`pgcolumnar.enable_post_codec_encoding_choice` controls this. It is on by
default. Set it to `off` to restore the earlier choice.

#### A chunk with no nulls stores no validity bitmap (#1130)

A validity bitmap is one bit per row that records which rows are NULL. The
writer stored it for every chunk, uncompressed, even when no row was NULL. It
now leaves the bitmap out of any chunk that holds no null. The decision depends
on the rows written, not on a `NOT NULL` constraint. A nullable column with no
nulls in a chunk also saves the space.

Measured on the ClickBench sample, which has no nulls:

| measure | before | after |
| --- | ---: | ---: |
| stored bytes | 78,109,810 | 64,984,810 (-16.80%) |
| validity bitmap bytes | 13,125,000 | 0 |
| chunks without a bitmap | 0 of 735 | 735 of 735 |

Both changes apply to data this release writes. Data written before the upgrade
keeps its old layout until it is rewritten. This was measured on PostgreSQL
17. A row group that alpha4 wrote kept descriptor version 2 after the upgrade.
The next insert wrote version 3. The table read back every row correctly.

### Range pruning (#1144)

A query with `&&` (overlap) or `@>` (contains) on a range column now skips
chunk groups that cannot match. Before this release, both operators read every
chunk group.

The zone map (the per-group summary the scan uses to skip data) gains the
greatest upper bound of the range column. The minimum and maximum it already
held cannot answer overlap, because a range type sorts by lower bound first.

Measured on 200,000 rows of `tstzrange` in 20 chunk groups:

| table | groups read, before | groups read, after |
| --- | ---: | ---: |
| clustered on the range column | 20 | 1 |
| rows in random order | 20 | 20 |

Clustering is a precondition, not an option. On a table whose ranges are
scattered, every group holds a bound near the maximum, so nothing is skipped.

Three further points:

- A range with no upper bound is never skipped from above.
- The scan compares under the collation the range type was declared with.
- Data written before the upgrade has no summary. It is read in full, and never
  skipped wrongly, until it is rewritten.

See [docs/limitations.md](docs/limitations.md), section "Which predicates
prune".

### Catalog work in a large database

pgColumnar keeps its metadata in catalogs that every columnar table in a
database shares. Many lookups read a whole catalog to find one table's rows. In
a database with many columnar tables, each lookup paid for every other table.
This release routes those lookups through each catalog's existing index. No
index is added and no catalog changes.

An index probe costs more than reading a catalog of one or two pages. So a
lookup uses the index only when the catalog has at least
`pgcolumnar.index_min_blocks` pages. The default is 3. It was chosen from
measurements at 24 catalog sizes on PostgreSQL 15, 17 and 19.

Measured on PostgreSQL 17 with 400 other columnar tables that have projections,
in catalog buffers read:

| operation | catalog | before | after |
| --- | --- | ---: | ---: |
| one-row `DELETE` | `row_group` | 45 | 19 |
| `INSERT` | `storage` | 19 | 13 |
| `pgcolumnar.vacuum_sorted` | `storage` | 128 | 93 |
| `pgcolumnar.truncate` | `free_space` | 26 | 17 |

Other paths that changed:

- **Planning.** Planning a query read `pgcolumnar.storage` in full for the
  newest table. It now reads the table's own row through its metapage. Measured
  on a 37-page catalog: 37 blocks per planned query before, 4 after.
- **Retiring a row group.** Compaction made 7 sequential catalog scans per
  retired row group, plus 3. It now uses the catalogs' indexes instead, once
  they reach `pgcolumnar.index_min_blocks` pages.
- **`DELETE`.** The session that ran a `DELETE` scanned `delete_vector` in full
  once per row group it touched. It now uses the index.
- **Empty catalogs.** `pgcolumnar.options` and `pgcolumnar.projection` are empty
  until you set an option or add a projection. Planning no longer probes their
  indexes while they are empty or small.

### Covering projections and the planner

A covering projection is a sorted copy of some of a table's columns, which a
query can scan instead of the table. These changes affect which plan the planner
chooses. They do not change query results.

- **Parallel scan of a covering projection.** The planner can now scan a covering
  projection in parallel. Before, a plan had to give up either the projection or
  the parallel workers.
- **A projection scan is priced from its own pages.** The planner used the size
  of the whole relation file. That file holds the base table and every
  projection.
- **A base scan is no longer priced from its projections' pages**, for the same
  reason.
- **A projection is priced from what its sort order can skip.** The cost used to
  assume half the table for every query. It now follows the selectivity of
  conditions on the sort key. A condition that mentions the sort key but cannot
  use it to skip, such as `sk BETWEEN 1 AND 2000 OR kind = 'odd'`, earns no
  discount.

### Other speed-ups

- **Wide tables** (#2478). A scan's cost now follows the columns the query names. A
  filtered count on one column of a 1,600-column table, with 1,000,000 rows, took
  2,980 ms in alpha4 and 329 ms now.
- **`UPDATE` no longer slows down as the table grows.** It read the whole row-group list
  for every row (#2374). It also decoded a wide column again each time (#2179).
  An `UPDATE` of 80,000 rows in 80 row groups took 1,909 ms in alpha4 and 257 ms now.
  With 5,000 rows of 8 KB, it passed 90 seconds in alpha4, and takes 2.9 seconds now.
- **`INSERT` into a table with row triggers** (#2369) and **foreign-key checks**
  (#2168) no longer do work that grows with the table for each row. An `INSERT` of
  16,000 rows with an `AFTER ROW` trigger took 6,267 ms in alpha4 and 167 ms now.
- **An index fetch decodes only the columns the query reads** (#2057). On a table of
  41 columns, 300 fetches of the last column took 56 ms in alpha4 and 4 ms now.
- **`REINDEX CONCURRENTLY` drops deleted rows' entries** even while another session
  holds an old snapshot (#2379).
- **Iceberg deletes.** `iceberg_scan` applies equality deletes through a hash
  table (#1817). Before, 50,000 rows against 32,000 delete keys took 6 s. It
  finds each data file's position deletes through an index (#1868). On a table
  of 32 data files and 106 delete rows, the scan visits 104 rows instead of
  3392.
- **`pgcolumnar.stats()` and `pgcolumnar.sort_status()`** no longer read more as
  the database holds more columnar tables (#1637). With 20 other tables,
  `stats()` read 104 blocks of the table and `sort_status()` read 170. Each now
  reads 1. `refresh_rollup` had the same defect and is fixed too (#1614).
- **A join whose filtered dimension is empty** no longer reads the fact table
  (#1447).
- **A `cidr` or `varchar` column, or a domain over either, skips chunk groups**
  (#1433). Before, such a column was read in full.
- **Parquet row-group skipping uses a constant of another integer or float
  type** (#1712). `WHERE id > 150000` on a `bigint` column now skips row groups.

### Some writes are slower than in alpha4

The new checks and the smaller encodings cost time on some writes. These are the medians
of three runs on PostgreSQL 18, on one machine, with 1,000,000 rows of five columns:

| statement | alpha4 | 1.0-alpha6 |
| --- | ---: | ---: |
| `INSERT ... SELECT` of 1,000,000 rows | 3,100 ms | 3,603 ms |
| `DELETE` of 100,000 rows | 74 ms | 115 ms |
| `UPDATE` of 100,000 rows, no index | 909 ms | 723 ms |
| `UPDATE` of 20,000 rows, with a primary key | 388 ms | 462 ms |
| `INSERT` of 200,000 rows, with a primary key | 994 ms | 1,055 ms |
| full scan with `sum` and `max` | 18 ms | 19 ms |
| `GROUP BY` with 1,000 groups | 181 ms | 76 ms |

The cost of a `DELETE` depends on which rows it deletes. A second machine ran the first
two statements 12 times on each version. There, the `INSERT` took 14% longer. The `DELETE`
took 40% longer for adjacent rows, and 17% longer for scattered rows.

The table takes 3% less space. Measure your own load before you upgrade a system that
writes heavily.

## Settings

Eleven settings are added, and three existing ones change. None is removed.

| setting | type | default | purpose |
| --- | --- | --- | --- |
| `pgcolumnar.autovacuum_expire` | boolean | `off` | Let the maintenance daemon run `pgcolumnar.expire` on tables that declare a retention. |
| `pgcolumnar.enable_post_codec_encoding_choice` | boolean | `on` | Keep an encoding only when it is smaller after block compression. `off` restores the earlier choice. |
| `pgcolumnar.export_group_bytes` | integer | `268435456` (256 MiB) | The most bytes an export buffers for one Parquet row group or Arrow record batch. Range 1024 to 256 MiB. |
| `pgcolumnar.iceberg_json_max_containers` | integer | `1000000` | The most JSON objects and arrays one Iceberg document may hold. Superuser only. |
| `pgcolumnar.iceberg_json_max_values` | integer | `8000000` | The most JSON values one Iceberg document may hold. Superuser only. |
| `pgcolumnar.iceberg_rest_allow_local_metadata` | boolean | `off` | Let an Iceberg REST catalog name a local metadata file. Superuser only. |
| `pgcolumnar.index_min_blocks` | integer | `3` | Page count at or above which a catalog lookup uses the catalog's index. `0` always uses the index. |
| `pgcolumnar.objstore_pin_reads` | boolean | `on` | Pin each remote read to the version of the object it opened. Turn it off only for a server whose ETag changes on every request for the same bytes. |
| `pgcolumnar.rewrite_lock_timeout` | integer | `10000` (10 s) | How long an online rewrite tries to take its locks before it stops. |
| `pgcolumnar.row_lock_count_entries` | integer | `1024` | Tables that the shared count of row-lock holders tracks. Set at server start. |
| `pgcolumnar.row_lock_marks` | integer | `65536` | Entries in the shared table of row marks. Set at server start. |

These existing settings change:

| setting | change |
| --- | --- |
| `pgcolumnar.enable_group_vectorization` | The default is now `on`. It was `off`. `off` restores alpha4's plans. |
| `pgcolumnar.objstore_part_size` | The range is now 0 to 512 MiB. It was 0 to `INT_MAX`. |
| `pgcolumnar.objstore_s3_addressing` | Only `path` and `virtual` are accepted. It took any text, and read all but `virtual` as `path`. |

The release also adds developer settings for the test suites. Leave them alone. See
[docs/configuration.md](docs/configuration.md) for every setting.

## Fixed defects

### Rows lost, duplicated or wrong

- **An `INSERT` after a table rewrite in the same transaction lost its rows**
  (#2067).
- **A row could get the item pointer of another row** after about 8.3 million
  writing transactions (#2073). Index scans missed rows, and a primary key took
  duplicates. Short transactions now use far fewer row numbers (#2180), and the
  writer refuses to pass the end.
- **A statement could see its own changes** (#2247, #2267). A self-join `UPDATE` or
  `DELETE` through an index gave wrong results. A cursor saw rows written after it
  was opened.
- **A `VACUUM` that ran beside deletes brought back a deleted row** with every
  column NULL (#2263), or failed with a duplicate key error (#2264).
- **Rows were missing from a projection** (#2273, #2215). This happened when it was
  added while other sessions wrote.
- **Two sessions could both commit rows that break an exclusion constraint** or a
  deferrable unique constraint (#2063).
- **A foreign-key action changed rows its snapshot could not see** (#2462), at
  `REPEATABLE READ` and `SERIALIZABLE`.
- **`parallel_copy` could load other rows than `COPY`** (#2084, #2188, #2189, #2202).
  This happened with escaped line breaks, an end-of-data line, another client
  encoding, or mixed line endings.
- **A reload with `dedup => true` after `TRUNCATE` loaded no rows** (#2318).
- **`expire` could remove rows inside the retention** (#2070, #2177). This happened
  when another column took the retention column's old name.
- **A query on a hot standby could read other rows** (#2440). This happened when the
  primary reused the space of a rewritten row group.
- **A plpgsql `EXCEPTION` block that rolled back lost the enclosing statement's
  rows** (#1341, #1360). An `INSERT ... SELECT` that called such a function on
  each row kept 1 row of 5000. This happened when the block wrote to the table,
  and also when it only read it.
- **A unique index could hold two rows with one key** (#1341). An insert that
  raced an uncommitted delete of the same key did not wait for it. When the
  delete rolled back, the key had two rows.
- **An index built after a `DELETE` missed rows** for a transaction whose
  snapshot began before the build (#1341).
- **`pgcolumnar.recluster` duplicated rows** inserted while it waited for its
  row groups (#1633).
- **Changing a column's collation gave wrong answers** (#1327).
  `ALTER COLUMN ... TYPE text COLLATE <other>` kept zone maps ordered under the
  old collation. Such a change now forgets the column's stored bounds.
- **`min` and `max` with a `COLLATE` override ignored it** (#1771).
- **A `timestamp` column compared with a `timestamptz` constant lost rows across
  a spring-forward gap** (#1738).
- **An ungrouped aggregate ignored a `WHERE` that names no column** (#1435).
  `SELECT count(*) FROM t WHERE (SELECT false)` returned every row's count.
- **A rewriting `ALTER TABLE` or `REFRESH MATERIALIZED VIEW` dropped the
  table's own options** for the rows it rewrote (#1309). The rows were written
  with the default options.
- **`pgcolumnar.analyze()` could skip columns without saying so** (#1276), on a
  table with a covering projection.
- **Repeated values made a column unreadable** (#2061). This held for `uuid`,
  `interval`, `timetz`, `name`, `macaddr`, `tid` and `point` columns. Three
  equal values were enough. The `INSERT` succeeded, but every later read,
  `DELETE`, `ANALYZE`, `pgcolumnar.vacuum` and `pg_dump` failed with `corrupt
  encoded chunk`. The stored bytes were always correct, so such a table becomes
  readable without a rewrite.
- **A TID scan returned a row of another block** (#2058). `WHERE ctid =
  '(0,292)'` returned the row at `(1,1)`, and an `UPDATE` or `DELETE` with that
  condition changed or removed that row. A ctid that no row can have now
  returns no row, as on heap.
- **A join runtime filter under a correlated subquery or `LATERAL` join
  returned the first run's rows** on every later run (#2062).
- **An ungrouped aggregate over a join onto a unique key could return a wrong
  count** (#2066). This happened when the join compared text under another
  collation than the fact column's. A join with an equality operator other than the type's
  default gave the same kind of wrong count. Such a join now runs as a plain
  hash join.
- **An index-only scan returned rows that a committed `DELETE` or `UPDATE`
  removed** (#2059, #2169, #2268). This happened when a `VACUUM` ran at the same
  time.
- **`ORDER BY ... LIMIT` returned rows in the wrong order** after the sort
  column was dropped and another column was renamed to its name (#2069). See
  "Before you upgrade" for tables that alpha4 left with such a mark.
- **`import_arrow` stored wrong values** from two kinds of column. It now refuses
  `decimal256` (#2081), and it reads large binary and large string columns (#2097).

### Crashes and errors that should not happen

- **On PostgreSQL 17 and later, every `UPDATE` failed on a columnar table with a
  foreign key** (#2450).
- **A `COMMIT` with a temp table created `ON COMMIT DELETE ROWS` failed** after a
  write to that table (#2496).
- **A temp table that a crash left behind stopped autovacuum** in its database
  (#2497).
- **A bulk `UPDATE`, `DELETE` or `INSERT` over many partitions ran out of lock
  memory** (#2371, #2377).
- **`recluster` and `compact_rewrite` deadlocked with writers** (#2074, #2184), or
  made a writer fail with `40001` (#2543).
- **A type whose hash or comparison function runs a query crashed the writer**
  (#2486).
- **A build with assertions stopped on a `COMMIT` or `ROLLBACK` of a failed
  transaction** (#2358).
- **`COMMIT PREPARED` or `ROLLBACK PREPARED` in the session that prepared a
  columnar write crashed the backend** (#1323).
- **A partitioned table that names `pgcolumnar` could abort the backend**
  (#1259). Functions such as `pgcolumnar.stats` now treat the partitioned parent
  as not columnar.
- **`pgcolumnar.import_parquet` crashed the server on a partitioned parent**
  (#1263). It now refuses a target without storage.
- **An `ALTER TABLE` on a partitioned columnar table could open partitions
  without a lock.** An assert-enabled build aborted.
- **A join with a `WHERE` that names no column failed** (#1437), and an
  assert-enabled build aborted.
- **A deep glob pattern crashed the Parquet reader** (#1968, #1972). Such a
  pattern is now refused with `54000`.
- **An export to an `http://` or `https://` URL crashed the backend** (#1779).
- **A `DELETE` failed when its condition called a function that deleted
  another row of the same table** (#1394).
- **A NOLOGIN role could not run `parallel_export_parquet`, `parallel_copy` or
  the parallel flush** on PostgreSQL 15 and 16.
- **A failed or twice-cancelled parallel flush leaked shared memory** until the
  server restarted (#1745, #1747).
- **The join fold crashed the backend when a correlated subquery or `LATERAL`
  join ran it again** (#2128). The fold is the ungrouped vectorized aggregate
  over a unique-key join. It failed with signal 11 on the second rescan.
- **`import_arrow` and `import_parquet` aborted the backend on a table with a
  projection** (#2092). This happened on PostgreSQL 18 and 19 builds with
  assertions, and PostgreSQL restarted every session.
- **A TID scan of `'(0,0)'` aborted the backend** on a build with assertions
  (#2058).
- **An `INSERT` failed when one column's values passed 1 GiB in a row group**
  (#2071). With the default limits, a column averaging more than about 7 KB per
  row failed with `string buffer exceeds maximum allowed length`.
- **Parallel work could wait forever.** This held for `pgcolumnar.parallel_flush`
  (#2072, #2182, #2256), `parallel_copy` (#2161, #2187, #2211, #2229) and
  `parallel_export_parquet` (#2183, #2245). The workers waited for a lock that the
  deadlock detector could not see.
- **`avg()` over a `float8` or `real` column raised `value out of range:
  overflow`** where heap returns `Infinity` (#2068). The returned average was
  never wrong.
- **A deferred foreign key on a columnar referencing table checked a deleted
  row** (#2060). A row inserted and then deleted before commit failed the
  commit with `23503`.
- **A `pgcolumnar.parallel_copy` loader that failed closed its file twice**
  (#2083). The second `close()` could hit a descriptor that by then belonged to
  another file.

### Catalog and maintenance

- **`CREATE MATERIALIZED VIEW ... USING pgcolumnar ... WITH DATA` and
  `ALTER TABLE ... ALTER COLUMN TYPE` left a wrong catalog entry** (#1275,
  #1211). See "After the upgrade: repair entries alpha4 left wrong".
- **A columnar materialized view can hold per-table options** (#1265).
- **`REINDEX` reclaims the entries of deleted rows** that no snapshot can see
  (#1407). Before, it reclaimed none.
- **Rollups.** Dropping a rollup's source no longer leaves the rollup broken, and
  dropping a rollup removes its partials and catalog rows (#1376). `pg_dump`
  now carries a rollup's definition (#1377).
- **In the upgrade window, an error names the fix.** Before you run
  `ALTER EXTENSION pgcolumnar UPDATE`, `DROP TABLE`, `TRUNCATE` and
  `pgcolumnar.vacuum()` fail and change nothing. The error now has a hint that
  names `ALTER EXTENSION pgcolumnar UPDATE`.
- **A build with a `PG_CONFIG` that gives no PGXS now stops with an error**
  (#1344). Before, it could wait forever.
- **The plan from `pgcolumnar.partition_drop_plan` failed on a partition whose
  name contains `$pgcolumnar_drop$`** (#1334).

### Parquet, Arrow and Iceberg data

Each fix below replaced a wrong answer, or an error that named the wrong cause.

- **Parquet values.** The readers apply declared type modifiers (#1790). They
  read unsigned integers (#1814) and a column that is NULL in every row under
  GZIP, ZSTD or LZ4_RAW (#1786).
- **Lists and structs.** `read_parquet` reads a required list, a required struct and a
  list inside a struct as pyarrow does (#2079, #1916). Before, some read as NULL or
  empty.
- **Iceberg foreign tables.** A column read as NULL after another column was added
  or dropped (#2353). A filter on a `decimal` declared as an integer dropped rows
  (#2086), and so did a filter past the year 294247 (#2230).
- **Iceberg tables.** `iceberg_scan` reads `file_format` spelled `parquet`
  (#1825). The `pgcolumnar_iceberg` wrapper no longer prunes `bucket[N]` files
  under a nondeterministic collation (#1818). A struct, list or map column
  declared with a scalar type is refused instead of read as NULL (#1788).
  `iceberg_data_files` shows every partition value exactly (#1816).
- **Iceberg REST catalogs.** A reply that ends when the server closes the
  connection is read (#1787). Before, a table with about 41 or more snapshots
  could not be read through the Apache Iceberg REST catalog.
- **Arrow.** `import_arrow` refuses a nested type the column cannot hold with
  `42804` (#1932). Before, a large list imported as wrong values.

### Exports and object storage

- **`parallel_export_parquet` to `s3://`.** A prefix that ends in `/` no longer
  writes `prefix//part-NNNN.parquet` (#1782). The export no longer deletes
  parts under a sibling prefix (#1782). A run that fails removes its parts
  (#1781). The workers obey the session's object-store settings (#1780).
- **Cancelled exports.** A cancelled export no longer leaves multipart uploads
  open on `s3://` (#1810, #1864) or `gs://` (#1854). An export cancelled after
  the store committed the object now says that it wrote it (#1813). A second
  cancel no longer reports `errstart was not called` (#1741).
- **Store replies and limits.** An export reads a reply that ends when the store
  closes the connection (#1830). It checks the S3 multipart limits before it
  sends a part (#1857). A store that refuses an upload before it reads the
  body is reported with its `403` (#1902).
- **Interim replies and dropped connections.** A read accepts an interim HTTP reply,
  such as `103 Early Hints` (#2090). It retries once when a server closed an idle
  connection (#2246).
- **Leftover files and connections.** An export that ends with its backend removes
  its temporary file (#2075). A failed read inside a savepoint closes its
  connection (#2089).
- **Reads.** Prefix and pattern reads work under
  `pgcolumnar.objstore_s3_addressing = 'virtual'` (#1783). An exact `s3://` key
  that holds `*`, `?` or `[` reads that object alone (#1785). An `http(s)://`
  URL with a query string gets well-formed requests (#1904).
- **Errors.** An object-store error names the URL you gave, not
  `s3://<bucket>/_` (#1869). Three refusals give advice that fits them (#1796).
- **Functions that read local files only now say so.** `file_split_offsets`,
  `parallel_copy`, `read_avro_manifest` and `read_manifest_list` refuse an object-storage URL with `0A000` (#1886, #1913,
  #1918). Before, they failed with "could not open file".

## Security hardening

- **Online maintenance runs index functions as the table's owner** (#2053). This
  covers `compact_rewrite`, `recluster`, `recluster_hilbert` and
  `merge_small_groups`. Before, a table owner could put a function in an index and
  have the maintenance daemon run it as a superuser. If you run alpha4 with the
  daemon on, or run these functions as a superuser, upgrade.
- **Every function of the extension fixes its `search_path`** (#2483). An object with
  the same name in the caller's path is no longer used.
- **Privileges are checked again after a wait for a lock** (#2472, #2476). A `REVOKE`,
  a change of owner or a new policy that commits during the wait now counts.
- **Request headers cannot be split** (#2410). A line break in an S3 region, key id,
  token or endpoint is refused.
- **A password in an endpoint is no longer shown** in an error or the log (#2424).
- **Hostile files cannot reserve large memory** from a small claim (#2433, #2434). This
  covers Parquet pages, Avro manifests and Iceberg metadata.
- **Row-level security.** A vectorized aggregate no longer runs a
  non-leakproof function on rows a policy hides. `pgcolumnar.column_extent`
  refuses a table whose policies apply to the caller.
- **Iceberg REST server privileges** (#1819). The server form of the
  `iceberg_rest_*` functions checks `USAGE` on the server before it reads a user
  mapping.
- **Planning an Iceberg foreign table** no longer reads server files for a role
  the scan would refuse. Before, `EXPLAIN` showed such a role the row count, and
  revealed whether a server path exists.
- **`pgcolumnar.truncate()` checks ownership first** (#1384). Before, a role
  that does not own the table could queue for its lock and hold up other
  sessions. It could also learn what kind of relation it named.
- **Cloud metadata addresses** (#1808, #1848). The object-storage module refuses
  the IPv6 metadata addresses of AWS and Google Compute Engine, and Alibaba
  Cloud's `100.100.100.200`. It also refuses them behind the standard NAT64
  prefixes. This holds even when the host is listed in
  `pgcolumnar.objstore_allowed_endpoints`.
- **`tier_partition` no longer overwrites a file that a foreign table
  reads.** It refuses a target read through a directory or a glob (#1941). It
  refuses one spelled another way (#1936, #1965), one under an Iceberg location
  (#1949), and one reached through a relative path (#2001, #2004). It matches
  each glob with the reader's own code (#1957). A symbolic link is still not
  resolved; [docs/how-to.md](docs/how-to.md) states this limit.
- **`tier_partition` writes with your credentials** (#1795). Before, it wrote
  with the server process environment's keys.
- **Bounded glob expansion** (#1973, #1984). A glob that would walk more than
  1,000,000 names is refused with `54000`, and a cancel stops it. Before, a
  short pattern could run for minutes, grow the backend to 2.2 GB and ignore
  `statement_timeout`.
- **Damaged files are refused, not misread.** The Parquet reader refuses a
  footer, schema or page header that it cannot parse exactly. See #1822, #1852,
  #1855, #1910, #1921 and #1935. The Iceberg reader refuses malformed numbers and
  out-of-range values in metadata and manifests (#1823, #1824, #1853, #1878).
  Each could give a wrong result with no error.
- **Chunked replies from a remote server.** A hostile chunk size made a remote
  read write past its buffer. The backend died with a segmentation fault, and
  PostgreSQL restarted every session. An allow-listed endpoint could send it,
  or anyone who could change a plain `http://` reply. A ranged read now refuses
  such a reply with `08P01`, and a REST reply or listing with `54000`.
- **Iceberg locations.** A file path could escape an Iceberg table's location.
  It spelled `..` in a form that only the server reads as `..`: `..;`, `..?`,
  `..#`, or a backslash as a separator. Such a path is now refused with `22023` before
  any request is sent.
- **Paged REST lists.** An Iceberg REST catalog could make a backend hold
  unbounded memory by sending page after page of a list. The pages of one list
  now share the 64 MiB reply cap. A larger list is refused with `54000`.
- **Request paths.** The Iceberg REST functions refuse names that would make an
  empty, `.` or `..` path segment (#1922, #1931, #1948). A proxy could have sent
  such a request to another resource.

## Test and CI changes

These change no product behaviour.

- Each check exists in a shell suite and in a pytest suite. CI runs the pytest
  cluster tests on PostgreSQL 17 and 18, and the nightly also runs them on aarch64.
- Every SQL example in the how-to, the user guide and the SQL reference now runs in a
  test, or says what it needs (#2093).
- CI and the nightly install a pinned version of pyarrow (#2529).
- Several tests no longer fail when another session holds an old snapshot, or when the
  machine is busy.

## Known issues

Two defects are open:

- **`pgcolumnar.analyze` and `pgcolumnar.rebuild_projections` need a superuser** (#2561).
  The table's owner gets `42501`. After a logical restore, run `rebuild_projections` as
  a superuser.

- **A `FOR ALL TABLES` publication blocks changes to storage options** (#2563).
  `set_options`, `reset_options`, `CREATE TABLE ... WITH (...)` and `ALTER TABLE ... SET
  (...)` fail with `cannot update table "options"`. Until this is fixed, name the
  published tables instead.

These behaviours can surprise you:

- **Logical decoding sends no change for a columnar table** (#2106). Use physical
  replication, or capture changes with a row trigger. The user guide shows how.
- **An online rewrite can make a `REPEATABLE READ` transaction fail** with `40001`.
  This happens when it locks, updates or deletes a row that the rewrite moved after
  its snapshot. Retry the transaction.
- **A rollup refresh refuses some changes** (#1294). It refuses when it would
  recompute a bucket that holds retained history. A delete from a row group that also
  reaches such a bucket is refused too. Run `pgcolumnar.rebase_rollup` if the rollup
  is right as it is.
- **Setting a codec can make a table larger, on high-entropy text** (#1074). This is
  unchanged from alpha4. Measured on this release, 200,000 rows of random
  64-character hex text:

  | `pgcolumnar.compression` | relation bytes | against `none` |
  | --- | ---: | ---: |
  | `none` | 7,045,120 | 100% |
  | `lz4` | 7,045,120 | 100% |
  | `zstd` | 7,127,040 | 101.16% |

  If a table stores long high-entropy text, measure both settings. See
  [docs/features.md](docs/features.md).

[docs/limitations.md](docs/limitations.md) lists every known limit.

## Upgrading

### Before you start

- You need:
  - the alpha6 build
  - the same `PG_CONFIG` you installed alpha4 with
  - permission to restart the server
  - the right to run `ALTER EXTENSION` in each database that has the extension
- List the databases you can connect to. You will visit each one:

  ```sql
  SELECT datname FROM pg_database WHERE datallowconn;
  ```

### Steps

1. Run `make install` with the same `PG_CONFIG`.

   This also installs the object-storage module, `pgcolumnar_objstore`. The
   alpha6 library ignores an alpha4 module, with a warning, so install both
   from the same build.

   **WARNING:** Plan any rollback before you write with alpha6. Once alpha6
   writes to a table, that table carries format version 2, and alpha4 refuses to
   read it. A table alpha6 has only read stays readable by alpha4. To roll back
   after alpha6 has written, restore from a backup taken before the upgrade.

2. Restart the server, so that it loads the new library.
3. Connect to one database from the list.
4. Check whether the extension is installed there:

   ```sql
   SELECT extversion FROM pg_extension WHERE extname = 'pgcolumnar';
   ```

   If the query returns no row, skip to step 7.

5. Run:

   ```sql
   ALTER EXTENSION pgcolumnar UPDATE;
   ```

6. Run the query from step 4 again.

   Expected result: `1.0-alpha6`.

7. Repeat steps 3 to 6 for every other database in the list.

### What the upgrade changes

- It adds columns to four catalogs: `zone_map.max_upper`, `options.sketch_columns`,
  `row_group.source_xmin`, and `delete_vector.updated`, `moved` and `key_updated`.
- It adds eight catalogs: `retired_group`, `column_extent`, `rollup`, `rollup_group`,
  `rollup_leaf`, `sketch`, `row_forward` and `row_lock_record`. The rollup catalogs
  carry row-level security, so each role sees only the rollups it owns. `pg_dump`
  carries the rows of `pgcolumnar.rollup`.
- It widens the transaction ids in `pgcolumnar.free_space` to 64 bits (#2445).
- It adds these functions: `approx_count_distinct`, `column_extent`, `create_rollup`,
  `iceberg_refs`, `iceberg_rest_namespace_levels`, `iceberg_snapshots`,
  `merge_small_groups`, `partition_create_ahead`, `partition_drop_candidates`,
  `partition_drop_plan`, `path_glob_matches`, `read_arrow`, `rebase_rollup`,
  `refresh_rollup`, `row_lock_holder_usage`, `row_lock_mark_usage`, `row_tid` and
  `tier_partition`.
- It adds new arguments or forms to `export_arrow`, `export_parquet`,
  `parallel_export_parquet`, `parallel_copy`, `read_parquet`, `iceberg_scan`,
  `iceberg_data_files`, `iceberg_rest_scan`, `iceberg_rest_table_location` and
  `iceberg_rest_tables`.
- It fixes the `search_path` of the extension's functions.
- `alter_table_set_access_method` takes a `regclass`, not a `text` name.
- `pgcolumnar.column_extent` starts empty for existing tables. Until a table's
  next `expire`, `compact_rewrite`, `VACUUM` or `recluster`, the planner reads
  its zone maps instead. The answer is the same; only planning costs more.
- It replaces `pgcolumnar.set_options`. The new version also accepts a columnar
  materialized view and the `sketch_columns` option.
- It replaces `pgcolumnar.reset_options`. The new version refuses any relation
  that `set_options` refuses. A script that called it on a heap table, a
  partitioned table or a view used to succeed. It now raises an error.
- It replaces `pgcolumnar."analyze"`. The new version finds a table's storage
  through the table's metapage.
- It replaces `pgcolumnar.stats` and `pgcolumnar.sort_status`. Each now reads
  the table's storage id once.
- No table data is converted, and no table's format version changes. A table
  moves from version 1 to 2 the first time alpha6 writes to it.
- It does not repair a catalog entry that alpha4 left wrong. See "After the
  upgrade: repair entries alpha4 left wrong".

### After the upgrade: repair entries alpha4 left wrong

Two alpha4 defects, fixed in this release (#1211, #1275), left a table's storage
row naming a relation that no longer exists. The upgrade does not repair rows
that already exist. The table still reads and writes correctly, and `DROP TABLE`
still removes the row. Repair them anyway, so the catalog describes your tables.

This was measured on PostgreSQL 17, on tables created under alpha4. After the
upgrade, the rows stayed wrong through reads, inserts, `pgcolumnar.analyze()`
and `VACUUM`. Each repair below made them correct.

1. In each database, find the rows that name no relation:

   ```sql
   SELECT s.storage_id, s.relation_oid
   FROM pgcolumnar.storage s
   WHERE NOT EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = s.relation_oid);
   ```

   If the query returns no row, this database needs nothing.

2. For each columnar materialized view, run:

   ```sql
   REFRESH MATERIALIZED VIEW view_name;
   ```

   **CAUTION:** the next step takes an `ACCESS EXCLUSIVE` lock and rewrites the
   whole table. Run it when the table can be locked for that long.

3. For each columnar table that ran `ALTER TABLE ... ALTER COLUMN ... TYPE`
   under alpha4, rewrite it once. Converting a column to its own type with
   `USING` forces the rewrite and changes no data:

   ```sql
   ALTER TABLE table_name ALTER COLUMN column_name TYPE column_type USING column_name;
   ```

4. Run the query from step 1 again.

   Expected result: no row.

See [docs/installation.md](docs/installation.md) for the full upgrade procedure.

## Scope and limitations

- This is an alpha. Interfaces may change before 1.0.
- Cascading encodings (one encoding applied on top of another) are not in this
  release. No measurement has shown a size win (#1139).
- `pgcolumnar.vacuum_full` still skips columnar materialized views.
- A database built from the development tree can report version `1.0-alpha5`. No
  upgrade script starts there, so `ALTER EXTENSION pgcolumnar UPDATE` fails in it.
- On PGXN this release is `1.0.0-alpha.6`, while `CREATE EXTENSION` reports
  `1.0-alpha6`. PGXN requires a semantic version, which needs three integer
  components. The two names refer to the same release.

The complete, itemized list of changes is in [CHANGELOG.md](CHANGELOG.md).
