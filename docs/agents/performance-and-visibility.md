# Performance and visibility lessons

What the work after 1.0-alpha6 taught us about finding slow paths, and about testing changes to visibility. Read this before you change how delete marks, row groups or snapshots are read, or before you add a cache. Each issue named here holds the full measurements.

## Where the time went

The slow paths shared one cause: work done once per row that belongs once per group, statement or flush. Each stayed hidden until a limit was passed.

| Issue | What triggers it | What was repeated |
|---|---|---|
| #2611 | index fetches in an order unlike the table's, over more than 4 row groups | decoding a group |
| #2619 | one statement marks more than `pgcolumnar.row_lock_marks` rows across two or more columnar tables or partitions | a catalog write for almost every row |
| #2622 | a query range reaches the deleted end of an indexed column, after many `DELETE`s in one transaction | reading every version of the group's delete record, while planning |

## Finding the next one

- Compare with a heap table of the same shape.
- Change one thing at a time: rows, row groups, partitions, or physical order against index order. Also compare many statements in one transaction with autocommit.
- Go past each limit. A test that stays below 65,536 marks or 4 row groups shows nothing.
- Time planning and execution separately before you name a cause. #2622 first looked like slow reading, and it was planning.
- State the trigger only after you have varied it. #2619 first looked like a limit of about 70 partitions, and the trigger was the number of rows.

## Adding a cache

- List every kind of snapshot that reaches the code: MVCC, `SnapshotSelf`, `SnapshotAny`, dirty and non-vacuumable. The planner uses a non-vacuumable one to look up the end of an index.
- Test that the cache is not stale. In one statement, change the rows and read again. Then roll the change back and read once more.
- Remove each part of the cache's key as a mutant. If no test fails, that part is untested or not needed.

## Testing a speed fix

- Count something that does not depend on timing, such as planning buffers from `EXPLAIN (BUFFERS, FORMAT JSON)`.
- Run the test on the old code first, and check that it reaches the slow path. For #2622, `id < 3000` did not reach it and `id BETWEEN 1 AND 500` did.
- Never assert on a time rounded to milliseconds. Queries became fast enough to read 0, and CI went red (#2612).

## Testing a visibility change

The suites are not enough for these changes. Run each check on the base as well as on the change.

- **Random sequences.** Run the same random statements from two sessions on a heap table and a columnar table, and compare every read. Include `REPEATABLE READ` and `SERIALIZABLE`. This showed #2609 in 21 of 250 sequences.
- **Write skew.** Under `SERIALIZABLE`, two conflicting transactions must not both commit. A catalog read with a snapshot that is not MVCC can skip PostgreSQL's conflict check. Try `INSERT` against `DELETE`, with and without a prepared plan. The first version of #2615 passed the sequences and failed here.
- **A full mark table.** Repeat with partitions and a small `pgcolumnar.row_lock_marks`.
- **Several versions of one record.** One transaction can have made many versions of a group's delete record. Decide which of them your snapshot may use, and test it.
- **The whole pytest set.** Run all of it, not only the suites you chose. The shell suites open a new session for each query, so they cannot catch a cache that lives too long in one session.
