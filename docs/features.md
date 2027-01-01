# Features

This document lists what pgColumnar provides. For how to use each capability see
the [user guide](user-guide.md) and [administration](administration.md); for
settings see the [configuration reference](configuration.md); for constraints see
[limitations](limitations.md).

## Storage and format

- Column-oriented storage in the relation's main fork, so the buffer manager,
  WAL, and page checksums apply. Data is stored in the native format, PGCN v1. A new table
  records format version 2, a revision of it. The format is specified in
  [../design/NATIVE_FORMAT_AND_INTERFACE_SPEC.md](https://github.com/commandprompt/pgcolumnar/blob/main/design/NATIVE_FORMAT_AND_INTERFACE_SPEC.md).
- The writer selects the value encoding for each vector. It estimates each
  candidate on a strided sample and then applies only the best two. It does not
  apply each candidate to the whole vector. On a load of 6,000,000 rows this
  removes approximately one third of the write time, with no measured cost to the
  ratio. `pgcolumnar.encoding_sample_rows = 0` restores the
  exhaustive behavior.
- The writer puts the rows into row groups, the unit of the write. It divides each
  row group into chunk groups, a band of up to `pgcolumnar.chunk_group_row_limit`
  rows. Within a chunk group, each column is a chunk, compressed on its own and
  encoded in fixed-size vectors. A zone map holds the minimum and maximum of each
  chunk and each vector. A scan skips a whole chunk group when its filter cannot
  match that range.

## Encodings and compression

- Type-aware value encodings, applied to each chunk before compression. These are
  run-length (RLE), frame-of-reference with bit-packing (FOR), delta,
  delta-of-delta, and Gorilla XOR for floats. A dictionary encoding also covers
  low-cardinality columns, including text, and FSST covers longer text values.
  Each chunk takes the smallest encoding the writer compares. The block codec then
  runs on the encoded stream.
- Block compression with four codecs: `none`, `pglz`, `lz4`, and `zstd` with a
  level. The writer compresses each column chunk separately. It stores a chunk
  without compression if the compression makes it no smaller.

**A codec can make a table larger on high-entropy text** (#1074).

The writer keeps FSST only when it beats the alternative by
`fsst_min_gain_percent`. It measures both sides after the block codec has run.
Storing the FSST codes uncompressed is not one of the options it compares.

A codec that shrinks the plain text past that margin drops FSST. The result can be
bigger than the same rows written with `compression = none`.

Measured on 200,000 rows of random hex text, with the codec read back from
`pgcolumnar.column_chunk.block_codec` rather than assumed:

| `pgcolumnar.compression` | bytes | against `none` |
| --- | --- | --- |
| `lz4` | 10,663,464 | 99.997% |
| `none` | 10,663,789 | 100% |
| `zstd` | 10,853,334 | 101.777% |

`lz4` is unaffected because it declined on half the chunks and FSST stayed. If a
table stores long high-entropy text, measure both settings. Do not assume a
stronger codec writes less.

## Scan and execution

- Column projection: a scan decodes only the columns the query references.
- Chunk-group skipping: the per-chunk zone map lets a filtered scan skip chunk
  groups that cannot match a pushed-down `column op const` qualifier. A per-chunk
  bloom filter additionally skips groups on an equality probe whose value is
  provably absent, for hashable columns whose collation is deterministic. This
  covers the types that have no collation, such as IDs and UUIDs. It also covers
  text under an ordinary deterministic collation. It does not cover a
  nondeterministic collation, because two equal values there need not share a
  hash. The executor always re-applies the full qualifier, so skipping never
  changes results.
- Vectorized aggregate. The zone-map metadata answers an ungrouped `count`, `min` or
  `max` with no filter, and `sum` and `avg` on `smallint` and `integer`. When an index
  can answer the `min` or `max`, the index does. With
  `pgcolumnar.enable_ungrouped_vector_agg` on, a fold over the decoded values answers
  more: filtered aggregates, and `sum` and `avg` on `bigint` and floating-point columns.
  That setting is off by default. `count(*)` with no filter is one case of
  this: it is answered from each row group's stored row count and reads no column
  data. Set `pgcolumnar.enable_vectorization` to `off` to force an ordinary
  aggregate over the scan instead. `GROUP BY` is vectorized too, by default. The
  scan groups and aggregates in one pass over the reader. The planner takes this
  path only when the groups cannot exceed `pgcolumnar.groupagg_max_groups`. The
  table's row count bounds them, and so do the time buckets for a `date_bin` or
  `date_trunc` key. It takes
  plain columns and `date_bin` or `date_trunc` keys, and `count`, `sum`, `avg`,
  `min` and `max`. Set `pgcolumnar.enable_group_vectorization` to `off` to turn
  it off. Within it, the batch fold needs plain-column
  keys and `count`, `sum` or `avg`. It also needs a filter of only the
  comparisons the scan keys express. There it reads each
  column's values directly instead of one row at a time. `EXPLAIN` reports
  `Columnar Batch Fold` on the node. Other shapes read row at a time and return
  the same results.
- Column statistics. `ANALYZE` samples rows from across the row groups. It stores
  the null fraction, the distinct counts, the most-common values, the histograms
  and the correlation. The planner then estimates predicate selectivity from that
  data. Correlation lets the planner detect the locality that
  `pgcolumnar.vacuum_sorted` and Z-order clustering create.
- A fetch by row number decodes only the columns that the executor asks for. It
  keeps the decoded row group for the rest of the statement. An index-driven read
  of a wide table therefore does not decode the columns that it will not return.
- TID range scans. A query such as
  `WHERE ctid >= '(1340,62)' AND ctid < '(1400,0)'` reads only the row groups
  that hold the range. The columnar custom scan does not use the range. It tests
  `ctid` on each row, and the planner can still choose it when parallel workers
  make it cheap. A cursor over a ctid range gets a Material node, so
  `FETCH BACKWARD` and `FETCH LAST` work.
- Serial join runtime filter for a star-schema Hash Join.
  A serial inner Hash Join can skip fact-table groups using the build-side key range.
  It can also reject non-matching rows with a Bloom filter of those keys.
  The GUC `pgcolumnar.enable_join_runtime_filter` is on by default.
  Group skip needs the fact table clustered on the join key.
  It does not wrap LEFT, SEMI, ANTI, CROSS, parallel, or projection scans.
- Ungrouped vectorized aggregate over a unique-key inner Hash Join, when
  `pgcolumnar.enable_ungrouped_vector_agg` is on.
  A unique dimension is a filter of the fact table, so the fold can keep running.
  Duplicate-key dimensions and LEFT joins stay on the core Agg plan.
- Parallel scan across a table's row groups.
- Read stream prefetch of block reads on PostgreSQL 17 and later
  (`pgcolumnar.enable_read_stream`).

The vectorized aggregate and skipping change how a result is computed, never the
result. See [limitations](limitations.md) for the exact aggregate and type
coverage.

## Indexes and index-only scans

<!--
The first bullet below is the whole claim, and it keeps its own bullet on purpose.
test/index_am_support.sh reads it out of this page and exercises every method
it names. The suite accepts one form of words and refuses anything else in that
bullet. Prose added there gets a loud refusal rather than a silent pass.

The suite checks only the methods that bullet names. An exclusion written
anywhere else on this page is checked against nothing. So do not write one here.
A method that does not work belongs in limitations.md, with its own evidence.
-->

- `CREATE INDEX` builds `btree`, `hash`, `gist` and `spgist` indexes over a
  columnar table.
- Every row is assigned a stable row number and synthetic item pointer at insert
  time, so ordinary index scans fetch rows by item pointer.
- A GiST or SP-GiST index is how a range column answers an overlap or a
  containment query. Those operators never prune chunk groups on a scan. See
  [which predicates prune](limitations.md#which-predicates-prune).
- Index-only scans: a columnar visibility-map fork records which chunk groups are
  all-visible. Lazy `VACUUM` sets a chunk group's bit only when the group has no
  deletes and was inserted before the oldest snapshot horizon. Any write clears the
  bit, and WAL records both operations. A covering index query answers an
  all-visible chunk group from the index tuple. For any other group it uses the row
  fetch that checks the snapshot. An index-only answer therefore never returns a
  row the snapshot cannot see. On by default (`pgcolumnar.enable_index_only_scan`).

GIN and BRIN indexes, and btree conditions combined with BitmapOr and BitmapAnd,
are read through bitmap heap scans (#2108). How they differ from heap is described
in [limitations](limitations.md#gin-and-brin-are-read-through-bitmap-heap-scans).

## Projections

- pgColumnar supports multiple projections, following the C-Store model.
  `pgcolumnar.add_projection(table, name, columns, sort_key)` declares an extra
  physical copy of a subset of the columns. That copy has its own sort order. It
  shares the row identity of the table. Every insert fans
  out to each projection. So does every update, because an update writes a new
  row version with a new row number. A delete needs no fan-out, because the base
  delete vector hides the old row number from projection scans. A projection
  stored sorted has tight per-chunk minimum and maximum ranges.
- The planner scans a projection instead of the base table when it covers the
  query's columns and its leading sort column is restricted. `EXPLAIN` shows
  `Columnar Projection: <name>`. Deletes and MVCC visibility come from the base,
  and `pgcolumnar.vacuum` keeps projections aligned.
  `pgcolumnar.drop_projection(table, name)` frees one. On by default
  (`pgcolumnar.enable_projection_scan`).

## Transactions, MVCC, and DML

- Reads see the transaction's own inserts and deletes while staying isolated from
  other transactions. Deletes and the old side of updates are marked in a row mask
  without rewriting row groups. Pending work is discarded on transaction and
  savepoint rollback, with correct attribution across `ROLLBACK TO`.
- Unique and primary-key constraints are enforced on insert and at index build
  time. NOT NULL and CHECK constraints are enforced through the insert path.
- Temporal constraints work on PostgreSQL 18 and later. A `PRIMARY KEY` or
  `UNIQUE` constraint declared `WITHOUT OVERLAPS` is enforced exactly as it is on
  a heap table. PostgreSQL 19 adds `UPDATE ... FOR PORTION OF`, which produces
  the same result set on either storage. Such a constraint needs a GiST index
  over the key. A scalar part of that key therefore needs `btree_gist`, which
  ships with contrib.
- Concurrent inserts of the same unique key are serialized so the conflict is
  always caught, controlled by `pgcolumnar.enable_unique_insert_lock`. See
  [limitations](limitations.md) for the exact behavior.
- `INSERT`, `UPDATE`, `DELETE` and `MERGE` all work on a columnar table.
  `MERGE` needs no index on the target and takes every arm the server offers,
  including `WHEN MATCHED ... DELETE`. A columnar table can be the source as well
  as the target.
- `WHEN NOT MATCHED BY SOURCE` and `RETURNING merge_action()` work too, on
  PostgreSQL 17 and later. Those two clauses are the server's, added in 17. On
  PostgreSQL 15 and 16 they are a syntax error before the access method sees
  them.
- A `MERGE` costs what its arms cost. Its updates and deletes mark rows rather
  than rewriting row groups, exactly as a plain `UPDATE` or `DELETE` does.
  `VACUUM` frees a row group once every row in it is deleted. `pgcolumnar.vacuum` and
  `pgcolumnar.compact_rewrite` also reclaim partly deleted groups. See
  [workload and access patterns](limitations.md#workload-and-access-patterns).

## Transactions, locks and constraints

- `SELECT ... FOR UPDATE`, `FOR NO KEY UPDATE`, `FOR SHARE` and `FOR KEY SHARE`, with
  `NOWAIT` and `SKIP LOCKED` (#2095).
- `INSERT ... ON CONFLICT DO NOTHING` and `DO UPDATE`.
- Primary keys, unique and exclusion constraints, and foreign keys in both directions.
- `UPDATE` and `DELETE ... WHERE CURRENT OF` a cursor.
- All four isolation levels. `SERIALIZABLE` takes a predicate lock on the whole table for a scan, and on the row for a read by key.
- A columnar table can receive logical replication, with inserts, updates and deletes.
  It cannot be the source; see [limitations](limitations.md).

## Time series

- `pgcolumnar.expire` drops row groups past a declared retention, and the maintenance
  daemon can run it.
- `pgcolumnar.partition_create_ahead` and `pgcolumnar.partition_drop_plan` manage time
  partitions.
- `pgcolumnar.tier_partition` moves a cold partition to a Parquet file.
- `pgcolumnar.create_rollup` and `pgcolumnar.refresh_rollup` keep per-bucket aggregates.
- `pgcolumnar.approx_count_distinct` estimates distinct values, from stored sketches on
  a column named in `sketch_columns`.

## Schema changes

- Storage options in `CREATE TABLE ... WITH (...)` and `ALTER TABLE ... SET (...)`. On
  PostgreSQL 17 and later, a partition copies its parent's options (#2115).
- `CREATE INDEX CONCURRENTLY` and `REINDEX CONCURRENTLY`, `ALTER TABLE ... SET
  TABLESPACE`, and unlogged tables.

- `ALTER TABLE ... ADD COLUMN` on a table that holds rows, with no rewrite. A row
  group that the writer wrote before the column existed carries no chunk for that
  column. The reader then supplies the missing value of the column. That value is
  NULL, or the constant default declared with the column. This matches the
  fast-default behavior of a heap table.
- `pgcolumnar.alter_table_set_access_method(table, method)` converts a table to or
  from columnar storage. The table keeps its identity and the objects that depend on it.

## Maintenance

- `VACUUM FULL` and `CLUSTER`, and `REPACK` on PostgreSQL 19, rewrite a table as on heap.
- `pgcolumnar.merge_small_groups(table)` joins runs of small row groups while other
  sessions read and write.
- `pgcolumnar.vacuum(table)` rewrites a table's live rows into full row groups,
  combining small row groups, reclaiming deleted-row space, and rebuilding indexes.
  `pgcolumnar.vacuum_full(schema)` does the same across a schema.
- `pgcolumnar.vacuum_sorted(table, col [, col ...])` rewrites a table stored sorted
  on the given columns, ascending with nulls last. A sorted key gives tight per-chunk ranges that
  do not overlap. Range predicates and ordered scans therefore skip more chunk
  groups. The sort key also compresses better under the RLE and delta encodings. It is a one-time reorder, like `CLUSTER`: rows inserted afterward
  append in insert order until the next call.
- `pgcolumnar.cluster(table, col [, col ...])` orders the rows by a Z-order
  (Morton) curve on several columns at once. They can be numbers, dates, timestamps, booleans, `uuid`
  or text. Point and range filters on
  more than one clustered column then skip more groups. It holds
  `AccessExclusiveLock`, like core `CLUSTER`, so it is an eager bulk operation.
- `pgcolumnar.cluster_hilbert(table, col [, col ...])` does the same on the
  Hilbert curve instead. The Hilbert curve has no jumps at a bit boundary, so keys
  close in the data stay close in storage. **Prefer it when the clustered columns
  carry range filters**. Measured on 200,000 rows over two columns, it read 1.24x
  to 2.04x fewer chunk groups than Z-order. The advantage is largest on the most
  selective queries. Everything else matches `cluster`.

### Online reclaim and clustering

These verbs run against a live table under `ShareUpdateExclusiveLock`, so reads
and writes continue.

- `pgcolumnar.compact(table)` retires row groups that are fully deleted and drops
  their metadata, so scans skip them.
- `pgcolumnar.compact_rewrite(table, min_deleted_fraction, max_groups)` rewrites
  partially deleted row groups to drop their dead rows and reclaim the space.
  `max_groups` bounds how many one call rewrites.
- `pgcolumnar.recluster(table, col [, col ...])` re-establishes the same Z-order
  as `cluster` online. It is a fast no-op when the recorded key is intact.
- `pgcolumnar.recluster_hilbert(table, col [, col ...])` is the online counterpart
  to `cluster_hilbert`, and the way to move a Z-ordered table onto the Hilbert
  curve.
- `pgcolumnar.expire(table)` drops row groups whose rows have all passed the
  retention declared with `set_options(ttl_column, ttl_interval)`. A group with
  one live row is kept whole, so nothing inside the retention is dropped. You
  call it by name, or the maintenance daemon calls it when
  `pgcolumnar.autovacuum_expire` is on.
- `pgcolumnar.truncate(table)` returns the reclaimed end blocks to the operating
  system, taking a brief `AccessExclusiveLock` only when it is free.

### Reporting and the maintenance daemon

- `pgcolumnar.stats(table)` reports per-row-group row counts, deleted-row counts,
  chunk counts, and byte sizes. `pgcolumnar.sort_status(table)` reports how much of
  the declared sort order remains. `pgcolumnar.maintenance_due(table, ...)` reports
  whether a table has crossed the compact and recluster thresholds.
- `pgcolumnar.autovacuum` is a background maintenance daemon. When on, a per-database
  worker runs `compact_rewrite` and `recluster` on a schedule for tables that
  `maintenance_due` reports as due. With `pgcolumnar.autovacuum_expire` also on,
  it runs `expire` on every table that declares a retention. It runs only these
  online operations, so it never takes an exclusive lock, and it yields to a
  stronger lock a session requests.

## Parallel bulk ingest

- `pgcolumnar.parallel_copy(target, path [, workers [, dedup]] [, COPY options])`
  loads a COPY text or CSV file with several background workers at once, as one
  atomic operation. It takes `COPY`'s format, header, delimiter, quote, escape,
  NULL, FORCE_NOT_NULL, FORCE_NULL and encoding options (#2110). It
  returns the row count. With `dedup => true` a repeat load of the same file
  contents into the same table stores nothing and returns zero. A retry after a
  failure therefore cannot double-load. The columnar encode step is CPU bound, so more workers speed up a large
  load, up to the physical core count.
- Each worker runs core `COPY` over a byte range of the file, so parse and write
  behavior match `COPY FROM` exactly. There is no second parser to keep correct.
- The load is atomic. Each worker prepares its transaction, and a coordinator
  commits them together only when every worker succeeded. Any failure rolls the
  whole load back, and the target keeps its earlier contents.
- The target is a single columnar table or a RANGE-partitioned table with
  columnar partitions. A single table needs no row order. A partitioned target
  needs the file sorted ascending by the partition key, whose type must be
  numeric or a date/time type.
- See the [SQL reference](sql-reference.md#pgcolumnarparallel_copytarget-regclass-filename-text-workers-int-default-null-dedup-boolean-default-false-format-text-default-null-header-any-default-null-delimiter-text-default-null-quote-text-default-null-escape-text-default-null-null_string-text-default-null-force_not_null-text-default-null-force_null-text-default-null-encoding-text-default-null-returns-bigint)
  and [Benchmarks](benchmarks.md#parallel-bulk-ingest).

## Interoperability

- Export to Arrow and Parquet: `pgcolumnar.export_arrow(table, path)` and
  `pgcolumnar.export_parquet(table, path)`, both without a libarrow or libparquet
  dependency. An exported Parquet file carries per-row-group
  statistics: a null count for every column, and bounds for the INT32, INT64,
  FLOAT and DOUBLE columns. A reader can then skip the row groups a predicate
  excludes. See [Row-group skipping](limitations.md#row-group-skipping) for what carries a
  bound.
- Parallel Parquet export: `pgcolumnar.parallel_export_parquet(table, dir, workers)`
  writes a columnar table to a directory of Parquet files with several read-only
  background workers, one file each. It gives a near-linear speedup, returns the
  row count, and `pgcolumnar.read_parquet` reads the directory back.
- Import from Arrow and Parquet: `pgcolumnar.import_arrow(table, path)` and
  `pgcolumnar.import_parquet(table, path)`, into a target table that exists. The
  import maintains each index on the target. It also applies the unique
  constraints and the exclusion constraints. It therefore cannot leave the table
  in a state that ordinary DML would refuse. The Parquet reader parses the Thrift
  metadata. It reads uncompressed pages and pages compressed with Snappy, GZIP,
  ZSTD, LZ4_RAW, or BROTLI. It decodes
  the PLAIN, dictionary, delta and byte-stream-split encodings, from data-page version 1
  and version 2.
- Both directions cover scalar types, one-dimensional arrays, and composite types
  (Arrow List and Struct, Parquet LIST and group), with nulls at every level. The
  functions require a server-file role, `pg_read_server_files` to read or
  `pg_write_server_files` to write, which superusers hold. They run on
  little-endian hosts. See the
  [SQL reference](sql-reference.md#import-and-export) and the
  [type-coverage table](limitations.md#import-and-export-type-coverage).

- `pgcolumnar.read_arrow(path)` reads an Arrow file without importing it. The Arrow
  functions read the stream and file formats, including Feather v2.
- A Parquet export is compressed and dictionary-encoded by default (#2116).

## Reading external Parquet in place

- `pgcolumnar.read_parquet(path) AS t(...)` reads a server-side Parquet file's
  rows without importing them. It matches columns by name, or by position with
  `match_by => 'position'`. `pgcolumnar.parquet_schema(path)` reports its
  columns, one row per column `read_parquet` declares, and the PostgreSQL type
  each maps to.
- The `pgcolumnar_parquet` foreign-data wrapper exposes a Parquet file as a
  foreign table: `CREATE FOREIGN TABLE ... SERVER ... OPTIONS (path '...')`.
- A `path` that is a directory reads each `*.parquet` file below it, at any
  depth, as one relation. A glob pattern expands in the same way. Both use a
  sorted order that does not change between runs.
- The foreign-table scan streams one row group at a time. It holds one row group
  rather than the whole file, and a `LIMIT` the plan meets early leaves the rest
  undecoded. It also pushes work down. It skips a row group when the minimum and
  maximum statistics exclude the query predicate, and it decodes only the columns
  the query refers to. `EXPLAIN ANALYZE` reports the row groups read, skipped, and
  decoded, the columns read, and the number of files.
  Skipping covers numbers, dates, timestamps and text under byte order. It also uses
  bloom filters and the page index; see [limitations.md](limitations.md) for the exact
  conditions.
- Hive-style partitioning. A foreign table that declares `partition_columns`,
  or sets `hive_partitioning 'true'` to infer them, reads a `col=value`
  directory name as a column, and so does `read_parquet(path,
  hive_partitioning => true)` (#2107). A predicate on such a column
  removes complete files before the reader opens them. A file that pruning
  removes therefore costs no I/O.
  `EXPLAIN ANALYZE` reports `Files Pruned`.
- UUID and numeric columns are read from their Parquet representations, and the
  reader handles millisecond, microsecond, and nanosecond time units.
- Files are read on demand rather than loaded whole. The reader reads the footer
  first, then reads each page only when the scan reaches it. Memory use therefore
  stays flat regardless of file size, so disk, not memory, bounds the file. A row
  group that predicate pushdown excludes is never read from disk at all, and
  `parquet_schema` reads only the footer.

## Object storage

- Every path that reads or writes a Parquet file also accepts an `s3://`,
  `http://`, or `https://` URL. This covers `read_parquet`, `export_parquet`,
  `import_parquet`, `parquet_schema`, the `pgcolumnar_parquet` foreign-data
  wrapper, and the Iceberg reader. `export_arrow`, `import_arrow` and `read_arrow` take a
  URL too. A `gs://` URL reaches Google Cloud Storage. The support lives in a separate
  module, `pgcolumnar_objstore`, loaded on the first remote use.
- `s3://` requests are signed with AWS Signature Version 4. An `https://` request
  verifies the server certificate when the module is built with OpenSSL. An export
  writes a small object in one request, and a large object as a multipart upload
  that is visible only when it completes.
- Credentials come from the server process environment: `AWS_ACCESS_KEY_ID`,
  `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_REGION`, and
  `AWS_ENDPOINT_URL`. With no access key, a web
  identity token gives temporary credentials (#2123). The `pgcolumnar_parquet`
  foreign-data wrapper can read them from its server and user mapping instead. The `pgcolumnar_iceberg` wrapper
  always uses the server process environment.
- `pgcolumnar.objstore_allowed_endpoints` gates every remote scheme. It is empty
  by default, so no host is reachable until an administrator lists it. The
  module refuses the link-local ranges and the known instance-metadata
  addresses even when they are listed. See
  [the refused ranges](best-practices.md#run-object-storage-safely).

## Apache Iceberg

Read-only support for Apache Iceberg tables, at the current snapshot or at one chosen by
id, time, branch or tag (#2113). `pgcolumnar.iceberg_snapshots` and
`pgcolumnar.iceberg_refs` list them. Struct, list and map columns read (#2118).

- `pgcolumnar.iceberg_scan(metadata_path) AS t(...)` reads a table given a column
  definition list. It resolves each output column to a schema field id, so a data
  file written before a column rename still reads. The metadata path may be local
  or an object-storage URL.
- It applies row-level deletes of all three kinds. A position delete drops named
  row ordinals. An equality delete drops rows matching on its `equality_ids`,
  including a partition-scoped delete. A format-version 3 deletion vector applies a
  Puffin roaring bitmap. Each kind follows its own sequence rule.
- A data file written outside Iceberg, with no field ids, is read through the
  table's `schema.name-mapping.default` property. A file with neither field ids nor
  such a mapping is refused rather than guessed.
- `pgcolumnar.iceberg_current_snapshot` and `pgcolumnar.iceberg_data_files`
  introspect a table. `pgcolumnar.read_avro_manifest` and
  `pgcolumnar.read_manifest_list` read the Avro building blocks.

### REST catalog

- `pgcolumnar.iceberg_rest_scan(catalog_uri, namespace, table)` reads a table named
  by a catalog rather than a metadata path. `iceberg_rest_table_location`,
  `iceberg_rest_namespaces`, `iceberg_rest_namespace_levels`, and
  `iceberg_rest_tables` resolve and list a catalog. A namespace is a dotted
  `text` or a `text[]` of levels; the `text[]` form names a level that contains
  a dot.
- A bearer token comes from the `PGCOLUMNAR_ICEBERG_REST_TOKEN` environment
  variable. It can instead come per role from a foreign server and user mapping of
  the `pgcolumnar_iceberg_catalog` wrapper. The mapping holds the token in
  `pg_user_mapping`, where it is not world-readable.
- A user mapping may carry OAuth2 client credentials instead of a static token.
  The catalog then mints a short-lived bearer by the client-credentials grant.
- A catalog can vend short-lived storage credentials in its reply. The reader then
  reads the table files with those credentials, not the server environment.

### Foreign-data wrapper and file pruning

- The `pgcolumnar_iceberg` foreign-data wrapper exposes an Iceberg table as a
  foreign table with a `metadata_path` option. Unlike `iceberg_scan`, it receives
  the query predicate, so it prunes whole data files before it opens them.
- Partition pruning covers identity, `bucket[N]` (murmur3), `truncate[W]`, and the
  temporal transforms. It prunes `year`, `month`, `day`, and `hour` on a timestamp
  or timestamptz column, and `year`, `month`, and `day` on a date column. Metrics
  pruning covers integer and boolean columns by their stored minimum and maximum,
  when the Iceberg field is an `int`, `long` or `boolean`. `bucket[N]` pruning on
  an integer or text column needs an Iceberg `int`, `long` or `string` field.
  Neither rule prunes an Iceberg `decimal` read as `int` or `bigint` (#2086), a
  `date` read as an integer, or a `binary` read as `text`. The filter then reads
  those files and returns the same rows.
- Pruning is only an optimization. A predicate the wrapper cannot decide reads the
  file and returns the same rows. `EXPLAIN (ANALYZE)` reports `Files Pruned`.
