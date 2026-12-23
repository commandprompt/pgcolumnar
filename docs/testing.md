# Testing

These harnesses ship with the source, not with the distribution. The paths
below are in the git repository. A PGXN distribution carries the extension, its
documentation and the regression fixtures. It does not carry the test harness.
The suite needs several PostgreSQL installs and a container. It cannot run from
an unpacked tarball. From a distribution, use `make installcheck`. That runs the
`pg_regress` and isolation suites, which do ship. For everything below, clone
<https://github.com/commandprompt/pgcolumnar>.

The test suite builds and installs the extension, starts a throwaway cluster,
exercises the access method, and checks results. Each script takes a `pg_config`
and is self-contained:

```sh
test/smoke.sh   /path/to/pg_config   # create, insert, scan, drop
test/phase2.sh  /path/to/pg_config   # compression, projection, min/max skip, filter
test/phase3.sh  /path/to/pg_config   # delete, update, MVCC, savepoints, temp tables
test/phase4.sh  /path/to/pg_config   # btree/hash indexes, constraints, conversion
test/phase5.sh  /path/to/pg_config   # custom scan, pushdown, options, vacuum
test/phase6.sh  /path/to/pg_config   # aggregate correctness
test/audit.sh   /path/to/pg_config   # regression tests for audited defects
test/concurrency.sh      /path/to/pg_config  # concurrent same-chunk-group deletes
test/unique_conc.sh      /path/to/pg_config  # concurrent same-unique-key inserts
test/differential.sh     /path/to/pg_config  # heap-vs-columnar oracle
test/recovery.sh         /path/to/pg_config  # crash recovery and atomicity
test/fuzz.sh             /path/to/pg_config  # seeded randomized differential
test/hardening.sh        /path/to/pg_config  # corrupt-input robustness (native catalogs)
test/concurrent_diff.sh  /path/to/pg_config  # concurrent DML vs a heap oracle
test/parallel.sh         /path/to/pg_config  # parallel scan plan and results vs a heap oracle
test/sorted_projection.sh /path/to/pg_config # pgcolumnar.vacuum_sorted results and skipping
test/index_only.sh       /path/to/pg_config  # index-only scan and the visibility-map fork
test/projections.sh      /path/to/pg_config  # multiple projections and projection scan
test/arrow_export.sh     /path/to/pg_config  # Arrow IPC export read back with pyarrow
test/parquet_export.sh   /path/to/pg_config  # Parquet export read back with pyarrow and DuckDB
test/parquet_export_stats.sh /path/to/pg_config # row-group statistics in exported files
test/arrow_import.sh     /path/to/pg_config  # Arrow IPC import
test/parquet_import.sh   /path/to/pg_config  # Parquet import
test/arrow_nested.sh     /path/to/pg_config  # nested Arrow export
test/parquet_nested.sh   /path/to/pg_config  # nested Parquet export
test/arrow_nested_import.sh   /path/to/pg_config  # nested Arrow import
test/parquet_nested_import.sh /path/to/pg_config  # nested Parquet import
test/native_parquet_schema.sh    /path/to/pg_config  # parquet_schema type inference
test/native_read_parquet.sh      /path/to/pg_config  # read_parquet in place
test/native_parquet_fdw.sh       /path/to/pg_config  # pgcolumnar_parquet foreign tables
test/native_parquet_pushdown.sh  /path/to/pg_config  # FDW row-group predicate skipping
test/native_parquet_projection.sh /path/to/pg_config # FDW column projection pushdown
test/native_parquet_units.sh     /path/to/pg_config  # TIME/TIMESTAMP unit handling
test/native_parquet_flba.sh      /path/to/pg_config  # uuid, decimal, fixed binary reads
test/native_parquet_codecs.sh    /path/to/pg_config  # GZIP, ZSTD, LZ4_RAW page reads
test/native_parquet_hardening.sh /path/to/pg_config  # crafted-file decode guards
test/native_parquet_multifile.sh /path/to/pg_config  # directory and glob reads
test/native_parquet_streaming.sh /path/to/pg_config  # page-at-a-time reads, page guards
test/native_parquet_partition.sh /path/to/pg_config  # Hive partition columns and pruning
test/native_cancel.sh    /path/to/pg_config  # scan cancellation during a group load
test/wal_envelope.sh     /path/to/pg_config  # WAL discipline: core mechanisms only
test/decode_interrupts.sh /path/to/pg_config  # decode path stays interruptible
test/native_fetch_cache.sh /path/to/pg_config # fetch-by-row-number group cache
test/native_fetch_position.sh /path/to/pg_config # reaching a fetched row without walking
test/native_writer.sh    /path/to/pg_config  # native format catalog output
test/native_roundtrip.sh /path/to/pg_config  # native write then read round-trip
test/native_encoding.sh  /path/to/pg_config  # native per-vector encoding cascade
test/native_zonemap.sh   /path/to/pg_config  # native zone maps
test/zonemap_estimate_sample.sh /path/to/pg_config  # the planner's zone-map sample
test/write_minmax_fastpath.sh /path/to/pg_config # direct zone min/max comparison
test/native_skip.sh      /path/to/pg_config  # native chunk and vector skipping
test/native_agg.sh       /path/to/pg_config  # native aggregate paths
test/native_agg_deletes.sh /path/to/pg_config  # per-row-group fold when rows are deleted
test/native_bloom.sh     /path/to/pg_config  # native per-chunk bloom filters
test/native_vecskip.sh   /path/to/pg_config  # native per-vector skipping
test/native_index.sh     /path/to/pg_config  # native index and index scan
test/native_dml.sh       /path/to/pg_config  # native delete and update
test/native_ios.sh       /path/to/pg_config  # native index-only scan
test/native_projection.sh /path/to/pg_config # native projections
```

Every script in that list is executable and names its interpreter on its first
line. Run it directly, as shown, or as `bash test/smoke.sh` if you prefer. The
matrix always uses the second form, so a script's own mode is invisible to it.
`harness_selftest` checks the mode instead, because a documented command that
fails with `Permission denied` is a defect a green matrix cannot see.

## Defects are fixed, not documented

A limitation written into the documentation stops looking like a defect. It reads
as a design choice, people plan around it, and nobody reopens it. So a defect is
resolved one of two ways, and writing it down is neither:

- **Fix it.** Filing an issue is tracking, not resolving; an issue with no change
  behind it is a defect the project has decided to keep.
- **Or measure it and show it is not a defect**, then record the numbers so the
  next person does not re-litigate it. `design/EXTERNAL_AUDIT_2026_07.md` closes
  the `ColumnarDeleteVectorBufferedDeleted` nested scan this way. The shape is
  real. The measured cost is linear and not quadratic. The obvious cache made it
  slower.

`docs/limitations.md` is for the items that are out of scope, or that an external
constraint blocks. An extension cannot change WAL behaviour. A supported
PostgreSQL major lacks an API. It is not a parking space. Anything in it that is unfixed only
because nobody has fixed it does not belong there.

When a fix lands, sweep the docs in the same change. `ANALYZE` collecting no
statistics sat in `limitations.md` as a limitation after the implementation had
already merged, which is worse than either state alone.

## Discover a set, never a maximum

A test that discovers what it will assert about must discover all of it. A proxy
names the right object today. It names a different one the moment the property
regresses, and it goes green in exactly that case.

`test/advisory_lock_class.sh` guards #430: no advisory lock pgColumnar takes may
sit in a SQL-reachable class. It discovered that lock with one row:

```
ORDER BY objsubid DESC LIMIT 1
```

An insert takes more than one. `PGCOLUMNAR_LOCKCLASS_STORAGE_ROW` is 102 and
`PGCOLUMNAR_LOCKCLASS_UNIQUE_KEY` is 103. The maximum is the unique-key lock only
while the unique-key lock is the highest-numbered one. Put the unique-key class
back to 2, which is the #430 defect itself, and the maximum becomes 102. That is
the storage-row lock, and it is still unreachable. Measured on PG 18, with the
object forced to rebuild:

```
the suite discovered   classid=2 objid=1410065408 field4=102
the suite reported     7 passed + 0 failed        PASSED
```

The unique-key lock now sat in the two-int4 space any application can address,
and the suite reported the property holding.

One wrong premise disabled two arms. The discovery fed the contention arm below
it, and that arm contended for the tag it had discovered. The tag was now the
wrong one, so nothing blocked and the arm passed. Two arms moving together with
the defect is worse than one vacuous arm, because both keep looking like
evidence.

Asserting over the whole set has no such gap, and it is the stronger claim: no
lock an insert takes may be SQL-reachable. Under the same mutation the set form
reddens both arms and names the tag (#1154):

```
got [reachable: (16572,77,field4=2)] want [unreachable]
```

The rule generalises past locks. A suite often discovers "the" thing it is about:
the newest file, the largest group, the last log line, the highest-numbered
anything. Ask what the population is, then assert over it. A representative is an
assumption about the failure nobody has seen yet.

Two neighbours of this rule came out of the same proof. First, an arm that
depends on an earlier arm having passed reports on the earlier arm. The
duplicate-key check at the end of that suite re-used a row the contention arm had
inserted. The mutation reddened it too, for a reason unrelated to duplicate keys,
so it plants its own key now. Second, a mutation is evidence only once two things
are shown: that it applied, and that the runtime moved. A header edit rebuilds
nothing here (#1158), so every cell above prints the `.so` md5.

## A cost comparison must vary one term

Two estimates are evidence about a cost term only when everything else is held
fixed. If a second thing moves with the term, the arm stays green while the term
goes to zero.

`test/native_groupagg.sh` asserts that the grouped path prices the folding it
does (#349). It compared one aggregate against ten, and the ten read ten
different columns. A scan projecting ten columns costs more than one projecting
one column, whatever the folding charge is. Measured on PG 18 over 20,000 rows,
against a build whose folding charge no longer scales with the aggregate count:

```
                            control   mutant
distinct columns, 1 agg      350.50   350.50
distinct columns, 10 aggs   1253.01   803.01     803.01 > 350.50, arm green
one column,       1 agg      350.50   350.50
one column,       10 aggs    800.50   350.50     the whole difference is folding
```

The 452.51 that survives the mutation is the scan's projection cost. The 450.00
that does not is `cpu_operator_cost` times 20,000 rows times nine extra
aggregates, which is the term under test.

The path has to be forced, and the reason is worth keeping. With the folding
charge applied, ten `avg(a)` over one column is priced out of the grouped path,
so the planner picks core's own aggregate node. Removing the charge makes the
grouped path win it. Without `enable_hashagg = off` and `enable_sort = off` the
comparison silently changes which node it is reading, which is the same defect
one level up.

That argues for a premise the arm did not have: assert that the plan being costed
is the node under test, on both sides. `Columnar Vectorized Group Keys` appears in
no other node. A positive grep for it therefore proves the node, rather than
testing an absence that any other plan would also satisfy.


## Differential oracle

`test/differential.sh`, `recovery`, `fuzz`, `hardening`, and `concurrent_diff`
share `test/lib.sh`. It is a differential oracle that compares heap with
columnar. A query runs against a heap mirror and against the columnar table.
Heap is therefore the oracle for correctness.

There are two comparisons, and which one a query needs depends on whether it
asks for an order:

| Helper | Compares | Use it for |
| --- | --- | --- |
| `diff_query` | A result-set hash that does not depend on row order | Any query that does not name an `ORDER BY`. Most of them. |
| `diff_query_ordered` | The rows in the order the query returned them | Any query that names an `ORDER BY`. |

`diff_query` sorts the rendered rows before hashing them, so it cannot fail on a
wrong row order. That is correct for a query that never asked for an order. It is
wrong for a query that did: an `ORDER BY` the oracle cannot fail on is not an
assertion. Use `diff_query_ordered` there. `test/selftest` enforces the split in
both directions, so a new ordered comparison cannot land on the order-blind
oracle and go unnoticed.

One caution, because the guard pushes new comparisons toward the ordered helper.
`diff_query_ordered` makes the row order part of the assertion. The query's
`ORDER BY` must therefore be a **total** order over the rows it returns. If it is not, the
two sides can differ in how they break a tie and the test flaps instead of
getting stronger. Order on a unique column, or on enough columns to leave no
ties. All five current ordered sites satisfy this: three order on a unique `id`,
and `sorted_projection`'s `ORDER BY k, v` selects exactly `k, v`, so tied rows are
identical.

`test/pbt/run.sh` is a separate, PostgreSQL-independent C property test of the
value-stream codecs (round-trip over randomized and boundary inputs):

```sh
test/pbt/run.sh [seed] [iterations]
```

## A plan assertion must read what ran

`EXPLAIN` without `ANALYZE` has no execution to report, so a node prints what it
intends to do. An arm named for something having happened cannot be satisfied by
that.

`columnar_vector.c` prints the batch-fold marker two ways, and says why:

```
ExplainPropertyText("Columnar Batch Fold",
                    (state->haveStats ? state->batchFolded
                                      : state->batchEligible) ...
```

`batchEligible` is decided at Begin from the query shape alone. `batchFolded`
records that the fold ran, and `haveStats` is true only under
`EXPLAIN (ANALYZE)`. A shape can be predicted eligible and still take the row
path at execution. The same source comment names that case: a column added after
some row groups. Under a plain `EXPLAIN` it reads `yes`.

Measured on PG 18, by making the fold return early while the Begin-time
prediction stays untouched (#1149):

```
suite                     build     the "actually ran" arm
plain EXPLAIN (before)    MUTATED   PASS    cannot fail for its own reason
EXPLAIN ANALYZE (after)   MUTATED   FAIL    got [no ... Columnar Batch Fold: no]
either form               clean     PASS
```

The other arms of that suite stayed green in both mutated cells. That includes
the arm comparing the folded aggregate with the unfolded one, because the row
path returns the right answer. Nothing else could notice, which is the point.

Two spellings this needs. `TIMING OFF` keeps the arm out of `PGC_SKIP_TIMING`'s
territory, because it is a plan-shape assertion rather than a measurement. Keep
stderr as well: an `EXPLAIN (ANALYZE)` that errors otherwise leaves an empty plan
and a red arm with nothing in it to read.

The general form is short. When an arm says a thing happened, find the field that
records happening, and check the observation reaches it. A marker that means two
different things under two invocations is not a marker until the invocation is
pinned.

## A check after compact or truncate must wait for the horizon

This section is for anyone who writes a suite that reads what `compact` retired
or what `truncate` removed.

`compact` retires a dead row group only when no transaction in the database is
older than the `DELETE`. `truncate` removes a freed range only when no
transaction is older than the `compact` that freed it. While such a transaction
is open, the call returns 0. An autoanalyze or a session that another test left
open is enough. A suite that calls `compact` once then measures an empty free
list (#1975, #1979).

Do these three things:

1. Create the fixture tables `WITH (autovacuum_enabled = false)`. Otherwise an
   autovacuum retires the groups itself, and `compact` finds none to retire.
2. Call the statement through the shared helper, with the count you expect:

   ```sh
   retired="$(pgc_retry_past_horizon 18 "SELECT pgcolumnar.compact('n');")"
   ```

   ```python
   from pgc_horizon import retry_past_horizon
   retired, calls = retry_past_horizon(conn, "SELECT pgcolumnar.compact('n')", 18)
   ```

   The helper runs the statement again every 0.5 s, up to 60 calls, until the
   counts add up. The shell helper prints `<total>/<calls>`. A third argument
   (`calls=` in Python) sets a different call limit.
3. Check the total as a number, for example
   `check_num "compact retired every dead group" "${retired%/*}" "18"`.

When the total is still short after the last call, the helper prints what holds the
horizon back (#1981). Each line names a session with its pid, backend type,
database, state, `backend_xmin`, `backend_xid`, transaction start and query, or
a prepared transaction or replication slot. For example:

```
  [SET pgcolumnar.reclaim_coalesce = on; SELECT pgcolumnar.compact('n');] returned 0 of 18 in 60 calls. What holds the horizon back:
    session pid=3946121 backend_type=client backend database=regress state=active backend_xid=- backend_xmin=759 xact_start=2026-11-02 15:48:11.251063+00 query=SELECT pg_sleep(40)
```

An error from the statement stops the wait at once. The shell helper prints it,
and the Python helper raises it, so an error does not read as a held horizon.

### A compact that must run once

Sometimes `compact` must run once, inside a statement that the check reads, so
the helper cannot repeat it. `native_fetch_group_memo` does this (#1993). Then
wait until nothing holds the horizon at the `DELETE`, check that count, and run
the statement once:

```sh
blockers="$(pgc_wait_delete_past_horizon fd)"
check_num "no transaction older than the DELETE from fd was open before the same-statement compact" "${blockers%/*}" "0"
```

```python
from pgc_horizon import wait_delete_past_horizon
blockers, calls = wait_delete_past_horizon(conn, "fd")
```

The helper reads the newest `DELETE` from the `xmin` of the table's rows in
`pgcolumnar.delete_vector`. It counts and waits the same way as the freed-range
helper below. Once the count is 0 it stays 0: a snapshot taken later has a newer
`xmin`.

`catalog_delete_index`, `maintenance_crash` and `maintenance_rollback` wait the
same way (#2010). Each `compact` they check runs only once, so it cannot be
repeated. `maintenance_rollback` and the first loop of `maintenance_crash` read
`compact` inside its open transaction. The second loop of `maintenance_crash`
reads what `compact` committed, after the crash. `catalog_delete_index` also
waits before its `VACUUM` readings: the vacuum reads a group's deletes only
past the horizon.

### A check that truncate does nothing must wait too

A check that `truncate` leaves the file alone, for example with
`pgcolumnar.enable_end_truncation` off, has the opposite problem. While a
transaction older than the `compact` is open, `truncate` leaves the file alone
anyway. The check then passes whatever it means to test (#1988).

So wait until nothing holds the horizon at the freed range, then call
`truncate`, and check the count of what still holds it:

```sh
blockers="$(pgc_wait_freed_range_past_horizon n)"
check_num "GUC off: no transaction older than the compact was open" "${blockers%/*}" "0"
```

```python
from pgc_horizon import wait_freed_range_past_horizon
blockers, calls = wait_freed_range_past_horizon(conn, "n")
```

A check that a rewrite reuses freed space needs the same wait. `compact_rewrite`
reuses a freed range only when no transaction is older than the one that freed
it. Otherwise it appends, and the file grows. `native_scale` waits with this
helper before the rewrites in rounds 2 to 4, which its steady-state check
compares (#2010). `native_reclaim` waits with it before each of its four
repeated reclusters, whose file size its plateau check compares.

The helper reads the newest `freed_xid` in `pgcolumnar.free_space` for the
table. It counts what has a transaction ID or `xmin` not newer than that:

- each session with a transaction ID, in any database;
- each session with a snapshot (`backend_xmin`) in the current database, and
  each session with no database, such as a walsender;
- each prepared transaction, in any database;
- each replication slot, physical or logical.

A standby with `hot_standby_feedback` on is counted through one of two of these
terms. When the standby streams through a replication slot, the primary keeps
the standby's oldest `xmin` in that slot, the last term. With no slot, the
primary keeps it in the standby's walsender, the second term.
`replication.sh` checks that the helper counts both (#1999).

A snapshot with no transaction ID in another database does not hold truncate
back. A transaction ID in another database does (#1992). truncate's own snapshot
takes as its `xmin` the oldest transaction ID running in any database, and that
`xmin` is part of the horizon. An ID equal to `freed_xid` counts too: a snapshot
taken just before the `compact` has the `compact`'s own ID as its `xmin`. The
helper counts one thing the horizon skips: a backend running `VACUUM`. That only
makes the wait longer.

It asks every 0.5 s, up to 60 times. The shell helper prints `<count>/<calls>`.
When the count is not 0 after the last call, it prints what holds the horizon
back, as above. When the table has no freed range, there is nothing to compare
against. The helper then stops after one call and gives no count: the shell
helper prints `none/1`, and the Python helper returns `None`. A check that wants
0 then fails.

`truncate` also returns 0, and leaves the file alone, when it cannot take its
ACCESS EXCLUSIVE lock on the table at once (#1994). First it takes SHARE UPDATE
EXCLUSIVE, and waits for it. Then it asks for ACCESS EXCLUSIVE without waiting.
That request fails while another session holds a weaker lock on the table, or
waits for any lock on it. The weaker locks are ACCESS SHARE, ROW SHARE and ROW
EXCLUSIVE. A
session that holds SHARE UPDATE EXCLUSIVE or a stronger lock makes `truncate`
wait instead.

So any check that wants `truncate` to return 0 counts the locks too. The session
that makes the call counts the other sessions' locks on the table in
`pg_locks`, just before and just after the call. It counts every lock, which
covers both cases. The check wants both counts to be 0. In `native_truncate`,
`truncate_alone` (shell) and `_truncate_alone` (Python) do this for each call
that wants 0.

The counts are separate statements, so a lock taken and released between a
count and the call goes unseen. No other session uses the table while the
suite runs, so the gap only matters if one did.

## Before merging: build every major

```sh
test/build_all_versions.sh
```

No clusters and no suites, only a compile against each installed major, about a
minute for all five. Run it before merging anything that touches a version guard,
a table access method callback signature, or `columnar_compat.h`.

The per-PR gate runs the suites on two majors. This is the correct trade for test
time. But the gate cannot see a defect on a major that it never builds. An
example: `scan_analyze_next_block` changed signature at PG17. A change guarded
the callback at PG18 instead. PG15, PG16, PG18 and PG19 all built. `main` did not
compile on PG17 at all, and a two-major gate still reported it green. This check
catches that in a minute. The full matrix remains the thorough answer.

Do not leave a branch broken on a supported major while a fix is pending. Land
the fix.

## The version matrix

The matrix helper builds and runs every suite across a set of PostgreSQL majors
in one pass. Each major gets its own new build directory. Give the helper the
`pg_config` path of each major. With no arguments it uses PostgreSQL 15 through 19:

```sh
test/run_all_versions.sh /usr/local/pg15/bin/pg_config ... /usr/local/pg19/bin/pg_config
```

All suites pass on PostgreSQL 15 through 19. PostgreSQL 19 is validated against
19beta4; revalidation against the final PostgreSQL 19 release is pending that
release.

**A suite has three outcomes, and two of them are not failures.** Read which one
you got before deciding whether something is wrong.

| outcome | exit | when |
| --- | :-: | --- |
| `PASSED` | 0 | the suite ran its checks and they held |
| `SKIPPED (ran no checks)` | 66 | the feature under test does not exist on this major, or pyarrow is not installed |
| `FAILED` | 1 | a check failed, **or** a tool the suite measures with is missing |

The matrix prints `suites that ran: n of m (skipped: k)` for each major, and names
the skipped suites. A skip counts in `k`, not in `n`.

**A missing dependency fails rather than skips, except pyarrow.** The box cannot
gate that suite, and reporting a pass would claim coverage nobody has. Two
dependencies come from outside this repository:

| suite | needs | where it comes from |
| --- | --- | --- |
| the Arrow and Parquet suites | `pyarrow` | `pip install pyarrow`, as the user the suites run as |
| `temporal.sh` | `btree_gist` | PostgreSQL **contrib**. A PGDG package ships it; a source build configured without contrib does not |

**Without pyarrow, the Arrow and Parquet suites report `SKIPPED` and the run does
not fail** (#1215). A box without pyarrow is a supported developer configuration.
The matrix still names each skipped suite. The nightly workflow installs pyarrow
and stops if the suites' interpreter cannot import it, so CI does not lose these
suites silently.

Build and install `contrib/btree_gist` against each source tree when the matrix
runs against source builds. To run knowingly without it, or without any other
dependency, waive it:

```sh
PGC_ALLOW_MISSING_BTREE_GIST=1 test/temporal.sh /path/to/pg_config
PGC_ALLOW_MISSING=1            test/run_all_versions.sh
```

A waived suite reports `SKIPPED` and exits 66, so the coverage loss stays visible
in the skipped count rather than becoming a pass.

Measured on PostgreSQL 18, one suite, four configurations:

| configuration | exit | verdict |
| --- | :-: | --- |
| `btree_gist` present | 0 | `PASSED`, 5 checks |
| `btree_gist` absent | 1 | `FAILED` |
| `btree_gist` absent, waived | 66 | `SKIPPED` |
| PostgreSQL 17, feature absent | 66 | `SKIPPED (ran no checks)` |

## Cross-major upgrade

`pg_upgrade` is the path that a user takes to a new major. It is also the point
where an access method with its own catalog is most likely to fail. The relation
forks carry the data. The `pgcolumnar.*` tables carry the metadata. Both must
survive the transfer, and the new side must have the extension. `test/pg_upgrade.sh` runs it
and asserts the rows, the content hash, the access method and the per-table
options all come across.

It needs two majors at the same time and runs the upgrade two times for each
pair. It is therefore not part of the per-PR gate, and it is off by default. Ask for it:

```sh
PGC_RUN_UPGRADE=1 test/run_all_versions.sh
```

That runs each adjacent pair of the majors being tested, in both transfer modes.
`link` shares the data files with the old cluster and `copy` does not, and they
fail differently, so both are run. A single pair can also be run directly:

```sh
test/pg_upgrade.sh /usr/local/pg17/bin/pg_config /usr/local/pg18/bin/pg_config link
```

Run it before a release. `docs/limitations.md` makes a claim: data that one build
writes reads back identically on any build of the same format version, on each
supported major. This suite is the only thing that tests that claim. It is opt-in
rather than per-PR because of its cost, and not because it is optional. A claim
in the documentation with only a suite that nobody runs behind it is how coverage
becomes stale without notice.

## Extension upgrade

`PGC_RUN_UPGRADE=1` also runs `test/extension_upgrade.sh`, once, against the first
major in the list. It covers a different upgrade from the one above: not a new
PostgreSQL major, but a new build of pgColumnar on the same one.

Every function the extension installs records the name of a C symbol. When a build
changes those names, the recorded names stop resolving, and the extension is inert
until `ALTER EXTENSION pgcolumnar UPDATE` runs. A build cannot see that, and neither can a suite that
creates the extension from scratch. That is why it needs its own gate.

The suite installs `v1.0-alpha`, the oldest release, and creates a columnar table with rows in it.
It then installs the tree under test over the top and runs the update. Reads, writes,
table creation and a maintenance call must all still work.

It also asserts that every C function owned by the extension has a link name inside the
`pgcolumnar` namespace. That catches the next rename as well as the last one.

It builds the old version, so it needs to be told where to find it. Given a git ref
it builds from a throwaway clone, which needs a checkout with tags:

```sh
git fetch --tags
test/extension_upgrade.sh /usr/local/pg18/bin/pg_config v1.0-alpha
```

The container loop copies the tree without `.git`, so the ref form cannot work there.
Pass a directory holding the old source instead:

```sh
test/extension_upgrade.sh /usr/local/pg18/bin/pg_config /root/pgcolumnar-1.0-alpha
```

Through the runner, give it the same directory by environment:

```sh
PGC_RUN_UPGRADE=1 PGC_UPGRADE_OLD_SRC=/root/pgcolumnar-1.0-alpha \
    test/run_all_versions.sh
```

## Format downgrade

`PGC_RUN_UPGRADE=1` also runs `test/format_downgrade.sh`, once, against the first
major in the list. It checks the other direction: what an older build does with a
table that this build has written to.

From 1.0-alpha6, a table that this build writes carries format version 2, and
1.0-alpha4 refuses any version except 1. A table that this build only reads keeps
version 1. The suite tests that promise with both real libraries. It installs
`v1.0-alpha4` and writes two tables with it. It upgrades to the tree under test,
reads one table, appends to the other and creates a third. Then it puts the
alpha4 library back under the upgraded catalog. The old library must still read
the table that was only read. It must refuse the other two with SQLSTATE `0A000`,
on a scan and on an index fetch.

It finds the old source the same way as the extension upgrade suite, from a ref or a
directory. Pass the directory by environment through the runner:

```sh
PGC_RUN_UPGRADE=1 PGC_DOWNGRADE_OLD_SRC=/root/pgcolumnar-1.0-alpha4 \
    test/run_all_versions.sh
```

The suite puts the tree's own library back when it exits, so a suite that runs after
it never finds the old one installed.

Without it, in a tree that has no `.git`, the suite reports **SKIP** and the matrix
records `SKIP`. It does not report a pass, because a gate that goes green having run
nothing is the defect this suite exists to catch. It does not report a failure either. Being unable to
obtain an old build is a property of the environment, not of the code under test.

## make installcheck

The conventional entry point for a PostgreSQL extension:

```sh
make installcheck PG_CONFIG=/path/to/pg_config
```

It runs `sql/pgcolumnar.sql` against `expected/pgcolumnar.out`, then the seven
isolation specs under `test/isolation/specs`. The target server must have
`pgcolumnar` in `shared_preload_libraries`; without it the `CREATE EXTENSION` in
the test fails, which is the correct outcome.

This is a smoke test, not the gate. It compares a columnar table against a heap
mirror across the main paths and confirms the race specs still hold. The gate is
the version matrix above, which asserts properties with explicit controls rather
than comparing output to a recorded file. Expected-output tests are kept
deliberately thin here: their failure mode is to regenerate the expected file,
which converts a defect into a new baseline.

## Coverage

```sh
test/pytest/run_coverage.py /path/to/pg_config
```

Builds instrumented, runs the pytest cluster files against that build, and
writes an HTML report to `coverage/html`. It runs nightly and uploads the report
as an artifact. The pytest log (`coverage/pytest.log`) is uploaded with it, so a
test that fails inside the coverage job can be read rather than only counted.
It runs as an ordinary user, because the pytest harness does. The three files
that install another build into the prefix are left out, and
`SWAPS_THE_PREFIX` in the runner says why for each.

`test/run_coverage.sh` does the same over the shell suites (#2038).

There is no threshold and nothing fails on the number, deliberately. A coverage
threshold creates pressure to write tests that execute lines rather than tests
that prove properties. The report answers the question a passing suite cannot:
which code does nothing execute at all. Read it for the gaps and not for the percentage. Expect the percentage to be
low in some places where the code is correct. A table access method carries
defensive branches that should never run. `columnar_compat.h` carries version
shims, and only one arm of each shim compiles for a given major.
## Continuous integration

Three workflows run in GitHub Actions.

**On every pull request and push to `main`** (`.github/workflows/ci.yml`): a
build against PostgreSQL 15, 16, 17 and 18, on x86_64 and on aarch64. There is
also a build against the PostgreSQL 19 beta, from source. Each build treats a
compiler warning as a failure. The suites run on 17 and 18. The build preflight
catches an API change between majors. The suite run catches a change in
behaviour.

Every suite in the `SUITES` list of `test/run_all_versions.sh` runs in both
workflows, except the four timing suites that `PGC_SKIP_TIMING` drops. A suite
outside that list runs in no job. `native_scale` was outside
it until #2018. It checks compaction, recluster and reclaim against a heap
mirror at 500000 rows, and nothing ran it. It is in the list now, and its pytest
twin runs in the pytest-cluster job. The nightly runs the suite on 15 to 18 on
x86_64 and on 18 on aarch64. The twin runs at 200000 rows in CI
(`SCALE_N=200000` in the pytest-cluster jobs), because those jobs run close to
their time limit. The pytest-cluster jobs also set `PGC_SKIP_TIMING=1`, so a
twin's wall-clock ratio declines there (#2370). No CI job measures those ratios,
because the suites jobs skip the shell twins under the same flag. Only a local
`run_all_versions.sh` run without the flag measures them. The suite checks that every `recluster` and
`compact_rewrite` call returned a group count. A failed call rolls back, so
parity still holds and the file stops growing, and only that check sees it.
Each of the four reclaim rounds also has two checks. The delete must remove its
whole slice, and `compact_rewrite` must rewrite at least one group.
A rewrite that returns 0 leaves the file the same size, and the plateau check
alone reads that as reuse (#2024).
On a shared 8-core machine under heavy load
it took 36 s of test time at 200000 rows and 157 s at 500000. Its server used
at most 120 MB of memory and its data directory 301 MB of disk.

**Nightly at 06:00 UTC** (`.github/workflows/nightly.yml`): the full packaged
suite matrix across 15 to 18 on x86_64, and the current major on aarch64. The
nightly run also includes the ASAN and UBSAN sanitizer gate, against an
instrumented PostgreSQL, and the coverage report. The sanitizer gate,
`test/pytest/run_san.py`, runs the pytest twins of 25 suites with every
violation fatal. Each instrumented process writes its report to a file
(`log_path`), and a report fails its suite even when every test passed (#2038). It also runs the
extension-upgrade guard. That guard builds `v1.0-alpha`, the oldest release, on PostgreSQL
18, loads data into it, and upgrades it in place. A capability-sweep job runs every suite
that uses pyarrow twice on PostgreSQL 18. One run has the package installed and
the other has it masked. The job compares the set of check names each run
recorded. A suite may keep its names and record a skip under each one. It may
instead decline as a whole with a failure. What it may not do is lose a check
without recording either. The same job then runs each of those suites' pytest
twins the same two ways, with `PGC_REQUIRE` unset, and compares every test's
check names (#2417). A twin's test may keep its names, or decline by name on
pyarrow. It may not fail, and it may not lose a name without declining. Per-PR CI
cannot see this, because it always has pyarrow. That job is not part of the suite
matrix. The two shell runs and two pytest sessions over those suites and their twins take most of half an hour. That is a nightly cost, not one every pull
request should pay. A pytest-cluster job runs the
pytest corpus on 15 through 18, the same majors as the suites above it. Per-PR
CI runs that job on 17 and 18. The ends of the range are what the nightly adds,
and the ends are where the gap was. An arm reddened on 15 that had never run on
15 anywhere. Nothing could say whether it had flaked before. The sanitizer build stays in a cache, because it takes longer to build
than to run the suites against it.
A final job, red-nightly, opens an issue when any of those fail. The next green
run closes it. A scheduled run has no pull request to be red on, so nothing else
surfaces a failure here. This gate once ran red for 25 consecutive nights behind
a green per-PR gate.

The aarch64 run executes the suites rather than only building them. Misaligned
reads, the class most often expected to differ by architecture, are already
reported by the sanitizer gate on any host. A second architecture adds what a sanitizer on
x86_64 cannot see. x86_64 puts stores in a more strict order than aarch64. Thus a
missing barrier in concurrent code can be invisible on one architecture and a
defect on the other. The suites that would show it must run.

### What the sanitizer gate cannot see

A green sanitizer run does not mean there is no over-read. AddressSanitizer
reports a read past an **allocation**. `palloc` sub-allocates chunks out of an
8 KB block. The sanitizer sees that block as one live object. So a read past a
chunk's logical end usually lands inside the block. That memory is allocated and
addressable, and the read is not reported. Detection depends on where in its
block the chunk happened to sit.

Measured on the instrumented build. The injected read is one byte past a
`palloc(8)`:

| the chunk sat | ASAN | Valgrind, `USE_VALGRIND` build |
| --- | --- | --- |
| at the end of its 8 KB block | reports | reports |
| interior to its block | **silent** | reports |

This is structural, not a configuration mistake. PostgreSQL has no ASAN poisoning
hooks. `aset.c` marks chunk padding for Valgrind with
`VALGRIND_MAKE_MEM_NOACCESS`, and AddressSanitizer has no equivalent. A
`USE_VALGRIND` build under memcheck does see these reads. It is the right
instrument for a decode-path audit. It is not in CI, because it is far too slow
for one.

One class no memory tool can report is a read that stays **inside** an allocated
buffer. `bitunpack` receives a pointer into a larger `palloc`'d blob. A modest
over-read of the packed body lands in that same chunk. It produces wrong values
rather than a fault. That is not a memory error, so nothing flags it.

The consequence for review is narrow but important. A clean sanitizer run is not
evidence that a bounds calculation is correct. What protects those is the
arithmetic itself, and the reference oracles described under the differential
oracle above. Read "ASAN clean" as its true meaning: no use-after-free, no escape
from the allocation, and no alignment fault.

**On documentation changes** (`.github/workflows/docs.yml`): builds and publishes
the site at
[commandprompt.github.io/pgcolumnar](https://commandprompt.github.io/pgcolumnar/).

PostgreSQL 19 cannot be installed in CI: PGDG does not package it in stable,
testing or snapshot. It is compiled there anyway, from source, and the build stays
in a cache. To be unable to install a major is not a reason to stop compiling
against it. The newest major is also where header and API tightening lands.

That distinction was not free. A set-returning function used
`tuplestore_begin_heap` without including `utils/tuplestore.h`, which arrives
transitively behind `funcapi.h` through PostgreSQL 18 and does not on 19. It compiled on each major that CI could install. It failed only on
the one that CI could not install. A green CI run therefore sat on a tree that did
not build. The local matrix caught it
before merge; nothing in CI would have.

The suites on 19 remain local. The five-major matrix covers them and stays the
release gate.

Two suites do not run in CI and run locally instead. The first is the cross-major
upgrade gate above. The second is the set of timing suites, because a shared
runner cannot hold their wall-clock ratios steady. Skipping them there is a deliberate trade. A gate that goes red for
reasons unrelated to the change teaches its readers to discount red, which is
worse than not running it.

## Running on a shared machine

This section is for anyone who runs suites on a machine that others also use.
It assumes that runs are serialised with a lock file and `flock(1)`. Several
sessions then build and install into the same `/usr/local/<prefix>/lib`.

Do these four things:

1. Build, install and test in one lock hold. Run the suite without
   `PGC_SKIP_BUILD`, or run the whole sequence inside one `flock` command.
2. Take the lock with `flock <lock> bash test/smoke.sh`. Do not use
   `flock -F <lock> bash test/smoke.sh`, and do not take the lock on a
   descriptor, as in `( flock 9; bash test/smoke.sh ) 9>lock` or
   `exec 9>lock; flock 9`. In those forms the suite holds the only copy of the
   descriptor, so the harness cannot close it. Every server the suite starts
   then holds the lock until the server stops.
3. Start a server by hand with `flock -o <lock> <command>`. Without `-o`, the
   server inherits the lock's descriptor and holds the lock until it stops.
4. Stop a throwaway cluster before the lock hold ends.

The harness also protects a run (#1915):

- When a suite loads `test/portlib.sh`, it closes every descriptor whose lock
  another live process took. Under `flock <lock> bash test/smoke.sh`, that process
  is `flock` itself. It keeps its own descriptor, so runs stay serialised, but
  no server that the suite starts holds the lock. A lock that the suite's own
  process took stays held, and so does a lock taken with `flock -F` or on a
  descriptor (step 2).
- `pgc_setup` refuses a library that this tree did not install (#959).
- `pgc_summary` fails the run when the installed library changed after
  `pgc_setup`. It prints both digests, for example
  `FAIL  the installed library changed during this run: 44d276203348 at setup, 8777edbdfec1 now (/usr/local/pgsql/lib/pgcolumnar.so)`.
- `harness_selftest` part 580 checks that `test/rebuild.sh` did not touch the
  installed library. It reads the library's inode, size and modification time
  before and after the rebuild, and reads the target that the rebuild printed.
  It reads the time to the nanosecond, so it sees a write in the same second
  (#1950). A library missing before or after the rebuild fails the check, on a
  shared box and in GitHub Actions. This includes a library that another
  session's `rebuild.sh` deletes during the part, because `rebuild.sh` removes
  the library before it installs. A separate check confirms that both live
  readings have this form, so a reading put back to whole seconds fails. When the
  library changed and the rebuild did not target it, the part skips that check
  and prints what it measured (#1942). Usually another session's install into
  the same prefix causes this. A write by the rebuild outside its target would
  look the same. The part cannot tell who wrote the library, because root owns
  every install. The skip line prints both readings, the owner and the
  rebuild's target. In GitHub Actions no other
  session installs, so the same change fails the check there.
- The pytest corpus starts servers through `subprocess`, which closes inherited
  descriptors. Its session teardown raises when the library changed during the
  session.

A suite with its own harness that does not call `pgc_setup` gets the first
protection only. `test/harness_isolation.sh` and `test_harness_isolation.py`
check all of this.

## Stopping a run

The matrix runs itself again from a private copy in `/tmp`, and it runs its
suites as background jobs. A signal that you send by pattern therefore does not
reach the correct process. It also leaves the suites running, and they keep their
clusters and their ports. Use:

```sh
test/run_all_versions.sh --stop
```

That reads the run lock, signals the owner, and lets it stop the suites and then
their clusters through `pg_ctl`. It also clears a lock left by a run that is no
longer alive. Interrupting a run with Ctrl-C does the same cleanup.

## Documentation style

The user-facing documentation follows ISO 24495-1:2023, *Plain language - Part 1:
Governing principles and guidelines*. The standard gives four governing
principles. Readers get what they need. Readers can easily find what they need.
Readers can easily understand what they find. Readers can easily use what they
find.

Under the third principle, the project writes to these practices:

- one main idea to a sentence
- short sentences
- familiar words, and a necessary term defined at first use
- active voice, with the actor named
- present tense
- articles kept
- a real verb rather than a noun built from one
- one term for one thing
- no idiom and no figurative language

`test/docs_style.sh` checks the rules that a machine can check. It runs in the
matrix, so a document that drifts goes red.

```sh
test/docs_style.sh
```

It enforces four rules over `docs/*.md` and `README.md`. Two come from the
standard and two are house rules:

- a maximum of 25 words to a sentence (a proxy for a principle of the standard)
- no phrase from an idiom list (a proxy for a principle of the standard)
- no em dash and no en dash (house rule)
- no double hyphen used as a dash in prose (house rule)

Two of those four rules take a principle from the standard and measure it with
something this project chose. The standard asks for short sentences and does not
give a number, so the 25-word limit is the proxy. The standard warns against
figurative language and publishes no list, so the idiom list is the proxy too.
That list is short and it is curated from the phrases these authors write, such
as `fall back`, `hand-rolled` and `in flight`. Neither figure comes from ISO
24495-1.

The two dash rules are typographic preferences of this project. They are named
as house rules so that nobody mistakes a preference for a requirement.

`CHANGELOG.md` is a record of what happened at the time it happened. To rewrite a
landed entry would edit history. The gate therefore checks it for dash characters
only.

**Conformity to ISO 24495-1 is not claimed.** Only one of the four principles has
any mechanically checkable content, and only in part. The standard's own test for
the fourth principle is that a reader acts on the document successfully. No
checker can perform that test. A green run means the measurable subset holds. It
does not mean the documentation is plain. An unverifiable claim of conformity
would be worse than an honest partial one.

`design/` holds internal engineering records and is not checked. Code comments
are not checked either. Both exist to explain why a thing is the way it is, and
that reasoning is worth more than the uniformity would be.
