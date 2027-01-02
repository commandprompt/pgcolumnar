# Performance and visibility lessons

What the work after 1.0-alpha6 taught us about finding slow paths, and about testing changes to visibility. Read this before you change how delete marks, row groups or snapshots are read, or before you add a cache. Each issue named here holds the full measurements.

## Where the time went

The slow paths shared one cause: work done once per row that belongs once per group, statement or flush. Each stayed hidden until a limit was passed.

| Issue | What triggers it | What was repeated |
|---|---|---|
| #2611 | index fetches in an order unlike the table's, over more than 4 row groups | decoding a group |
| #2619 | one statement marks more than `pgcolumnar.row_lock_marks` rows across two or more columnar tables or partitions | a catalog write for almost every row |
| #2622 | a query range reaches the deleted end of an indexed column, after many `DELETE`s in one transaction | reading every version of the group's delete record, while planning |
| #2645 | a key whose row many transactions updated | looking up every old version, because index entries of dead rows were never marked |
| #2647 | a key whose row one transaction updated many times | reading the catalog about delete marks that the transaction made itself and already had in memory |
| #2656 | `max()` of an indexed column over many small row groups | reading every group's metadata, because the planner's cost took the groups to be full |
| #2661 | `ANALYZE` over many small row groups | reading every group's metadata for each group sampled, because a reader of one group still read the whole list |
| #2665 | `compact_rewrite` over many small row groups | deleting and inserting one joined catalog row again for each group; every search then read the dead versions |
| #2664 | one `DELETE` or `UPDATE` over many small row groups | walking two lists with an entry for each group, to find the group of each row and its delete marks |
| #2651 | many one-row deletes in one transaction | walking every version of the group's delete marks that the transaction wrote, and every bit of the mask |
| #2675 | an `AFTER ROW` trigger whose function runs no query, on a table with many row groups | reading every group's metadata for each new row, because the row was still in the write buffer and so in no group |
| #2676 | many one-row writes in one transaction | walking a list of the transaction's earlier writes, although a hash of the same marks existed |
| #2684 | many writes of more than 64 rows in one transaction | the same walk, over the writes that are too large for that hash |
| #2690 | many writes in one transaction, each in its own `EXCEPTION` block | walking the empty buffers that each earlier block had passed to its parent; with a projection, each also kept 2.3 MB |

## Finding the next one

- Compare with a heap table of the same shape.
- Change one thing at a time: rows, row groups, partitions, or physical order against index order. Also compare many statements in one transaction with autocommit.
- Go past each limit. A test that stays below 65,536 marks or 4 row groups shows nothing.
- Time planning and execution separately before you name a cause. #2622 first looked like slow reading, and it was planning.
- State the trigger only after you have varied it. #2619 first looked like a limit of about 70 partitions, and the trigger was the number of rows.
- **Ordinary loads.** Before you call a slowdown fixed, run other common loads beside heap, not only the one in the report. With #2724 thought done, a range read of three keys still failed 80% of the time.
- **A cause that you can change.** Change the limit or the setting that you blame, and measure again. If nothing moves, the cause is another one. Then vary one size in small steps and look for the jump.
- **A buffer that a callee changes.** `PgColumnarUpsertDeleteVector` merges the stored marks into the mask it gets. Code that reads the mask after the call then works on every deleted row of the row group.

## Letting PostgreSQL remove something for good

- The horizon can go back, as when a standby's feedback starts again. A removal must log a transaction at least as new as the newest deleter, not the horizon of that moment (#2646).
- Code that core calls while it holds an index page locked must not open a catalog. A lock wait there has no deadlock check.
- Core's `SERIALIZABLE` checks take an MVCC snapshot to be the transaction's own. A snapshot made by hand fails an assertion there.
- The horizon of a temporary table passes other sessions' running transactions. Do not read shared tables with it.

## Adding a cache

- List every kind of snapshot that reaches the code: MVCC, `SnapshotSelf`, `SnapshotAny`, dirty and non-vacuumable. The planner uses a non-vacuumable one to look up the end of an index.
- Test that the cache is not stale. In one statement, change the rows and read again. Then roll the change back and read once more.
- `TRUNCATE` in the transaction that created the table reuses its storage id and row numbers. A memory of rows or delete marks must be dropped there. In #2655 it was not: index reads missed new rows, and a duplicate primary key was accepted. Since #2714 the row numbers and group numbers go on, and start again only past half of the row numbers. A test of such a guard must move the table there first, with `pgcolumnar.reserve_row_numbers_test`. Without that it passes when the guard is gone.
- A read under `SnapshotAny` also sees the catalog rows that are dead, for example from before an in-place `TRUNCATE`. Test such a read with two `TRUNCATE`s in one transaction, and with row groups of different sizes before and after. 400 random write sequences without a `TRUNCATE` did not find #2714.
- `DROP EXTENSION` and `CREATE EXTENSION` start the storage ids again, so a new table can get the id of a dropped one. A memory that lasts longer than the transaction needs the table's file in its key. Without it, a new table lost index entries for good (#2668).
- Remove each part of the cache's key as a mutant. If no test fails, that part is untested or not needed.
- Compare the memory that an entry holds with the size of its values. In #2749 a work array stayed in each cached column and doubled it, so half as many columns fitted.

## Testing a speed fix

- Count something that does not depend on timing, such as planning buffers from `EXPLAIN (BUFFERS, FORMAT JSON)`.
- Run the test on the old code first, and check that it reaches the slow path. For #2622, `id < 3000` did not reach it and `id BETWEEN 1 AND 500` did.
- Never assert on a time rounded to milliseconds. Queries became fast enough to read 0, and CI went red (#2612).
- Look at what is left behind. After the statement and before the commit, read the shared state, such as `pgcolumnar.row_lock_mark_usage()`. Then time the next statement, and one in another session. In #2626 every row was right, but the next `DELETE` took 9.8 s instead of 6 ms.
- Time a fix that reads more versions at 1, 500, 2,000 and 4,000 changes in one transaction. One lookup hides the growth (#2615).
- Check a plan with the default settings too. A check that turned parallel workers off hid a plan that read the whole table (#2663).
- Make a new table for each setting that you compare. A one-row `UPDATE` moves its row into a small new row group, where every setting is fast. In #2751 a shared table showed 1.3 ms for a setting that takes 23 ms.
- Read rows in an order that changes the row group each time, with many changes that the snapshot does not see. The first version of #2748 took 22.6 s there, and main 0.3 s. Rows of one group hid it.
- Count the catalog scans of a statement with `pg_stat_get_xact_numscans()` on the catalog's index, inside its transaction. For #2712 it gave 2 scans a row for a row lock and 4 for a conflict check.
- Random sequences of several sessions differ from heap where the documented rules differ, and the first difference hides the rest. Compare every answer with those of main too. Then run a broken build, to show that the comparison can fail. For #2712 the fix matched main in 400 sequences, and a mutant differed in 16 of 150.
- When a mutant survives and the counters do not change either, that code does nothing useful. Ask what harm it can do.
- When a review finds a fault, run its new test on the faulty version. The first test for #2626 passed there, because a later flush cleaned up.
- Try the same steps on main too. It can have an older form of the fault, as it did for #2626.
- Count what a check reads for each row with `pg_stat_get_xact_tuples_returned()` on the catalog's index. In #2768, a read of 500 rows at `SERIALIZABLE` read 120,000 entries.
- When you see one speed difference in a path that the change does not touch, run both builds again in the opposite order. It was noise in #2768.
- Measure a changed lookup after an `UPDATE` that rolled back too. Also let rows go round more partitions than a cache has places. #2772 passed every check and was slower in both cases (#2775).
- Run a count of catalog reads on PG 15 to 19. In #2775 an `UPDATE` met the rolled back index entries only on PG 15, and the first fix failed only there.
- When two kinds of snapshot fill one cache in turn, each can undo what the other kept. Trace who reads, with `errbacktrace()` in a scratch build. The cause in #2775 was not the one that I had guessed.
- Compare timings in the order old, new, new, old, and read the load average. A busy machine doubled some times in #2775 and hid a real slowdown of 30%.

## Testing a visibility change

The suites are not enough for these changes. Run each check on the base as well as on the change.

- **Random sequences.** Run the same random statements from two sessions on a heap table and a columnar table, and compare every read. Include `REPEATABLE READ` and `SERIALIZABLE`. This showed #2609 in 21 of 250 sequences.
- **Write skew.** Under `SERIALIZABLE`, two conflicting transactions must not both commit. A catalog read with a snapshot that is not MVCC can skip PostgreSQL's conflict check. Try `INSERT` against `DELETE`, with and without a prepared plan. The first version of #2615 passed the sequences and failed here.
- **Every serial order.** Write skew alone misses cases. Run random histories of three transactions, two at `SERIALIZABLE` and one ordinary, and compute what each serial order would give. Run the same history on heap. A result that matches no serial order is a bug only when heap refuses the history, or gives a result that does match. An ordinary transaction is outside the guarantee, so heap has a few such results too. This showed #2733, where an ordinary `DELETE` in the same row group hid the conflict. Older checks had no such third transaction.
- **Who reads the dirty answer.** Two kinds of caller ask for the state of a row under a dirty snapshot. A unique check asks whom to wait for, and so does a row lock that follows an open update. A rule that is right for one can be wrong for the other. The first fix for #2736 put its rule in the shared code, and `FOR KEY SHARE` stopped waiting. After such a change, run `row_locking`, `row_locking_conc`, `rc_follow` and `row_lock_pin`.
- **A delete that rolls back alone.** A row that a transaction inserted and then deleted under a savepoint is not gone yet. `ROLLBACK TO` brings it back, so another session's insert of the same key must wait. The key lock hides a fault here, so turn off `pgcolumnar.enable_unique_insert_lock` in the test (#2738).
- **Who is reported.** Code that reports only the writer of one row can name the wrong writer and still pass simple tests. Let several random transactions write rows of one group, and compute from their order which reader must conflict. Then count missed and needless conflicts apart. For #2748, a mutant that took the first writer passed every suite and missed 35 of 271.
- **A version that goes while you read.** A writer that rolls back can have its catalog versions vacuumed at once, all of them. They also held the marks of earlier writers. Code that made a list of versions must drop such a version and search again, not stop. Only a build that waits between the two steps shows this, unless the marks are in TOAST: see the next point (#2748). Test it with one version and with three.
- **A writer that rolls back while its marks are read.** This needs no special build when the marks are in TOAST (#2753). `VACUUM FULL` of the TOAST table of `pgcolumnar.delete_vector` queues behind the open writer. The reader has looked at the writer, and its read of TOAST then queues behind the vacuum. After `ROLLBACK`, the rows are gone first. Check that the reader waits for a `relation` lock, because small marks stay out of TOAST and then nothing is tested. Also check that the older versions are small, or the reader waits too early. `test/dirty_fetch_xid.sh` does this.
- **The planner's look at an index end.** Its snapshot also returns versions that a committed writer has replaced (#2759). Nothing keeps their TOAST once the last old snapshot ends. An old snapshot that ends at the right moment, and `VACUUM FULL` of the TOAST table, show it every time.
- **A full mark table.** Repeat with partitions and a small `pgcolumnar.row_lock_marks`.
- **Several versions of one record.** One transaction can have made many versions of a group's delete record. Decide which of them your snapshot may use, and test it.
- **Hidden conflicts.** Other snapshot reads can catch a conflict that the changed code misses, and hide the bug. Planning, aggregates and any read before the transaction has an id all do this. Use a prepared statement with `plan_cache_mode = force_generic_plan`, call `pg_current_xact_id()` first, and let the other transaction commit before the read (#2615).
- **A writer that is still running.** Test a conflict with the writer before its commit, and again after it. A read by key in the first version of #2741 missed an open `INSERT` in 6 of 18 cases.
- **The plan that you think you test.** `enable_seqscan = off` does not stop the columnar custom scan. Set `pgcolumnar.enable_custom_scan = off` too, and check the plan with `EXPLAIN` in the test. A probe for #2741 passed on every build, and on a mutant, because it never used the index.
- **Several rows in one statement.** A memory that is kept between two fetches of one statement can hide a writer that came in between. Pause between the rows, and let the other session write there. This showed 140 misses of 180 in #2741. Repeat with rows in two row groups.
- **A row that a rewrite moved.** Run `compact_rewrite` or an online recluster between the transaction's snapshot and its first prepared read. Try each order of the move and the write. In #2742 a prepared read missed the writer in 44 of 490 cases on main, and heap missed none.
- **A transaction that is still open.** Leave the rewrite or the writer uncommitted while the other session reads, and commit it after. On main before #2743, the open writer was missed in 26 of 385 cases.
- **A writer in a savepoint.** Its rows carry the id of the subtransaction, and the conflict check wants the id of the top transaction. The parent is not enough, because savepoints can be nested. Removing that step in #2743 failed no test, but `pgcolumnar.expire` in a savepoint was then missed.
- **An older catalog.** The library can run with the catalog of an earlier version. Drop or hide the newer table, such as `row_forward`, and run the same probes. #2741 missed 4 of 90 conflicts there.
- **A block that commits.** Where code treats an enclosing statement specially, test the inner block both failing and committing. Also try an `AFTER` trigger, because no later row of the statement comes to clean up after it (#2626).
- **A catalog read that is not one moment.** Under a dirty snapshot, an index scan takes the entries first and reads the rows after. Another session can replace the row and commit in between. Then the scan finds neither version. For delete marks, every deleted row of the group then looked live, and `ON CONFLICT DO NOTHING` lost a row (#2721). So do not trust "no row found" there. If the scan saw no index entry at all, nothing was missed. That holds only while your statement holds a snapshot, which keeps the old entry in the index. On PG 15 and 16, `old_snapshot_threshold` must be off too. Clear `xs_heaptid` before the scan if you test that, because PostgreSQL does not.
- **A race that a stress run does not show.** Plain load gave 0 faults in 272,000 inserts on code that had #2721. First add random sleeps of 0 to 3 ms at the weak point of the base, until the stress run fails there. Then run the change with the same sleeps, and compare the numbers of operations too. An open old snapshot, or keys that rarely meet the changed group, can hide the fault.
- **A version on another page.** An `UPDATE` that stays on its page (HOT) hides such a race. The old entry then leads to the new version. Fill the page first, and check that the row's `ctid` moves to another page.
- **A row that rolls back.** A dirty read also finds a row whose writer is still open. Your snapshot does not keep such a row: when the writer rolls back, a vacuum can remove its catalog rows at once. Code that finds the row first and decodes it later must expect it to be gone (#2727). A lookup that finds nothing must say so. There, null pointers went to an operator and the server crashed.
- **A row group that is gone.** Its rows were deleted, or `compact_rewrite` moved them. Ask the rewrite's map before you call a row deleted. A first plan for #2721 did not, and an exclusion constraint let two conflicting rows in.
- **A cost that the plan avoids.** Time a shape that reads past the first match, and print its plan with `EXPLAIN (VERBOSE)`. A join on a unique key has `Inner Unique: true` and stops at the row's old index entry. In #2743, 2,000 lookups by such a join looked equally fast before and after. The same lookups by `CROSS JOIN LATERAL (SELECT ... OFFSET 0)` took 2.3 s before and 4.1 s after.
- **One more catalog read for each row.** Run `row_lock_count` after any change to row fetches or conflict checks. It limits the catalog scans, and it stopped the first version of #2725 with 6,002 scans where 4,500 are allowed. Do not raise the limit: find a way not to read.
- **Which keys to time.** Time new keys, and existing keys with and without delete marks. Time one row with many old versions, and keys that were just rolled back. The last kind was missed in #2728, and became slower.
- **A probe that tests nothing.** A stress run with 0 faults proves nothing until it fails on the base. Count the event that you depend on, and stop when it did not occur. One run for #2723 showed 0 faults because `compact_rewrite` had moved no row. It rewrites only a group that has both deleted and live rows.
- **A control that must fail.** Race a build without the protection beside the fix. In #2768 the control missed no conflict in three versions of the probe, so those versions tested nothing. An `UPDATE` adds an index entry, and the lock on the index page found the conflict. A `DELETE` adds none. It also moved no row until each group held a deleted one. Then the control missed 460 conflicts and the fix none.
- **The order of two steps.** Build each order with a pause between the steps, and let the other session read there. Read by `ctid` as well as by key. By key, the index already has the row's new entry, and its lock hides the fault (#2768).
- **A mutant that survives in a guard.** Ask whether another guard does the same work. In #2768 it did, and removing the older check was simpler and faster than repairing it.
- **An `UPDATE` that is still running.** Its marks are in shared memory and not in the catalog, so a dirty read calls the row live. Insert the same key from another session during the statement, and compare with heap. Then let the first session delete the row. The first version of #2771 gave 23505 at once, where heap waits and succeeds. A race that looks only for duplicate keys does not show a needless error.
- **A row that is lost without an error.** Compare the whole result with heap, not only the errors. On main, `INSERT ... ON CONFLICT DO NOTHING` skipped its row while another session's `UPDATE` of the key was running. That session then deleted its row, and the key was gone. OffgridwithJD found it by comparing 392 cases (#2771).
- **A fallback that reads a whole list.** At `SERIALIZABLE` it reports every writer that the snapshot does not see. Transactions then fail with no real conflict (#2766). Planning reads the list silently and hides the fallback. Use a prepared statement with a generic plan.
- **A read without a snapshot.** `ANALYZE` reads with none. It crashed the server at `SERIALIZABLE` (#2769). After a change to how a read starts, run each maintenance command with `default_transaction_isolation = serializable`.
- **A mutant that crashes.** Find out why before you set it aside. One such crash led to #2727, which was already in main and in 1.0-alpha6.
- **The whole pytest set.** Run all of it, not only the suites you chose. The shell suites open a new session for each query, so they cannot catch a cache that lives too long in one session.

## A test that fails at random

- Read the first failure before you run it again. #2624 passed on its second try, and had a real cause: two locks look the same to the test about once in 1,024 tables.
- A backend drops its temporary tables after its client has gone. Before a test counts catalog rows in the whole database, it must wait for the other sessions to end (#2620).
- Force the rare state. Show that the old test fails in it and the new one passes.

## A test that fails now and then

Find the cause before you run the job again. Run the test's own steps in a loop on main's code, with many sessions at once. If main fails too, the pull request is not the cause. Then run the old and the new test under the same load.

Causes found so far:

- `COMMIT` frees its locks one after another. A waiter that wakes up can still find one held (#2640).
- Any other session's snapshot stops `VACUUM (FREEZE)`, and delays the marking of index entries. Autovacuum's `ANALYZE` holds one. Repeat the step until the premise holds, for a limited time (#2643, #2645).
- An object that a test leaves in the extension's schema breaks another test file on the same worker (#2639).
- A session sends its statistics when it ends. `pg_stat_force_next_flush()` flushes only the caller's own. In shell suites, call `pgc_stats_settle` before a reset and before a reading. Otherwise a check that wants 0 can pass on a count that has not arrived (#2706).
- `log_executor_stats` prints major and minor page faults, with the backend's totals in brackets. A pattern that expects zero major faults finds no line after the first one (#2701).
- `test_rollup.py` can fail with `57014` at "a refresh folds a bulk append". The refresh is quadratic (#2583), and on a busy machine it passes the 120 s statement timeout. On main it took 54 s at one time and 140 s at another.
- A table that a test leaves behind gives the maintenance daemon other work first. A later test that waits for the daemon then fails (#2690). Drop every table that a test makes. To check, run both files in one cluster, on the branch and on main.
- On a heap table, PostgreSQL may prune a page before it removes the index entries. The `PRUNE` record then has the conflict horizon, and the index's `DELETE` record says 0. A test that reads WAL must look at both (#2746). To force it, let another session hold a snapshot of 20 ms, in the same database, while the row is updated.
