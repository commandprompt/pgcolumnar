# Physical end-truncation, corruption-critical hazard: a reader holding an OLD
# snapshot must never have data it can still resolve truncated away.
#
# Permutation 1, the horizon guard (PgColumnarTrailingFreeSpaceSafe). The delete
# commits FIRST; then the reader pins its REPEATABLE READ snapshot by reading
# iso_pin, a side table, so it holds NO lock on iso. Its snapshot sees the rows
# deleted, but still sees the row group as live: the compaction that retires it
# has not happened yet. The writer then compacts (which CAN retire now, since the
# delete precedes the reader's snapshot); w_groups shows the retirement from a
# fresh snapshot (2 groups), and r_groups shows the reader's snapshot still
# resolving the retired group (3), so the retirement postdates that snapshot.
# Truncate gets its AccessExclusiveLock, as nothing holds a lock on iso, so only
# the horizon guard can make it a no-op (reclaimed = f): the oldest-xmin horizon
# has not passed the retirement. The reader's first read of iso then sees the
# 2000 rows a heap table would, read from the group the guard kept. Only after
# the reader commits does truncate reclaim the space (reclaimed = t). Before
# #2458 the reader's first read was of iso itself, so its AccessShareLock made
# the conditional AccessExclusiveLock give up first, and the spec passed with the
# guard removed.
#
# Permutation 2, the conditional lock. The retirement is behind the horizon
# (q_wait after the compaction), and the reader, in a READ COMMITTED block with
# no snapshot held, only holds AccessShareLock on iso. Truncate must give up on
# its AccessExclusiveLock without waiting (reclaimed = f), and reclaim (t) once
# the lock is released.

setup
{
	/* Self-contained: pg_isolation_regress under "make installcheck"
	 * creates a fresh database without the extension, whereas
	 * test/isolation.sh runs --use-existing against one that has it. */
	SET client_min_messages = warning;
	CREATE EXTENSION IF NOT EXISTS pgcolumnar;
	CREATE TABLE iso (id int, v text) USING pgcolumnar;
	SELECT pgcolumnar.set_options('iso', stripe_row_limit => 1000, chunk_group_row_limit => 1000);
	INSERT INTO iso SELECT g, md5(g::text) FROM generate_series(1, 3000) g;
	CREATE TABLE iso_pin (x int);
	INSERT INTO iso_pin VALUES (1);

	/* The rewrite steps below must retire a group or reclaim space, and
	 * that needs the oldest snapshot in this DATABASE past the commit
	 * that freed it. Any other backend here holding an older snapshot --
	 * an autovacuum ANALYZE of pgcolumnar's catalogs or of pg_class, say
	 * -- holds the group back, and compact returns 0 (#2455). q_wait
	 * waits, bounded, until no other backend here holds a snapshot or an
	 * xid. It runs only where every session of this spec is idle, and it
	 * skips the tester's control connection, whose lock-wait polls take
	 * fresh snapshots while q_wait itself runs. */
	CREATE OR REPLACE PROCEDURE iso_wait_quiet() LANGUAGE plpgsql AS $$
	DECLARE
		me text := current_setting('application_name');
		control text := left(me, length(me) - length('quiet')) || 'control connection';
		deadline timestamptz := clock_timestamp() + interval '30 seconds';
		busy text;
	BEGIN
		LOOP
			PERFORM pg_stat_clear_snapshot();
			SELECT string_agg(format('pid %s (%s) xmin %s xid %s', pid,
					coalesce(nullif(application_name, ''), backend_type),
					backend_xmin, backend_xid), ', ')
			  INTO busy
			  FROM pg_stat_activity
			 WHERE datname = current_database()
			   AND pid <> pg_backend_pid()
			   AND application_name IS DISTINCT FROM control
			   AND (backend_xmin IS NOT NULL OR backend_xid IS NOT NULL);
			EXIT WHEN busy IS NULL;
			IF clock_timestamp() > deadline THEN
				RAISE EXCEPTION 'database % not quiet after 30 s: %', current_database(), busy;
			END IF;
			PERFORM pg_sleep(0.05);
		END LOOP;
	END
	$$;
}

teardown { DROP TABLE iso, iso_pin; DROP PROCEDURE iso_wait_quiet(); }

session writer
step w_delete { SET pgcolumnar.enable_end_truncation = on; DELETE FROM iso WHERE id > 2000; }
step w_compact { SELECT pgcolumnar.compact('iso'); }
step w_groups { SELECT count(*) AS groups FROM pgcolumnar.row_group g JOIN pgcolumnar.storage s USING (storage_id) WHERE s.relation_oid = 'iso'::regclass; }
step w_trunc_held { SELECT (pgcolumnar.truncate('iso') > 0) AS reclaimed; }
step w_trunc_free { SELECT (pgcolumnar.truncate('iso') > 0) AS reclaimed; }

session reader
step r_begin  { BEGIN ISOLATION LEVEL REPEATABLE READ; }
step r_pin    { SELECT x AS pinned FROM iso_pin; }
step r_groups { SELECT count(*) AS groups FROM pgcolumnar.row_group g JOIN pgcolumnar.storage s USING (storage_id) WHERE s.relation_oid = 'iso'::regclass; }
step r_read   { SELECT count(*), sum(id), bool_and(v = md5(id::text)) AS intact FROM iso; }
step r_lock_begin { BEGIN ISOLATION LEVEL READ COMMITTED; LOCK TABLE iso IN ACCESS SHARE MODE; }
step r_commit { COMMIT; }

session quiet
step q_wait { CALL iso_wait_quiet(); }

permutation w_delete q_wait r_begin r_pin w_compact w_groups w_trunc_held r_groups r_read r_commit q_wait w_trunc_free
permutation w_delete q_wait w_compact q_wait r_lock_begin w_trunc_held r_commit q_wait w_trunc_free
