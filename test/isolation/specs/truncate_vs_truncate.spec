# Two concurrent end-truncations must serialize, not corrupt. Both take
# ShareUpdateExclusiveLock (like the other lazy maintenance ops) for the duration
# of their transaction, so the second blocks until the first commits. The trailing
# group is freed first (o_prep compacts it, in its own transaction). The first
# truncation reclaims it (reclaimed = t); the second, once unblocked, finds nothing
# left to do (reclaimed = f). No overlap, no double-free.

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
	DELETE FROM iso WHERE id > 2000;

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

teardown { DROP TABLE iso; DROP PROCEDURE iso_wait_quiet(); }

session one
step o_prep   { SET pgcolumnar.enable_end_truncation = on; SELECT pgcolumnar.compact('iso'); }
step o_begin  { BEGIN; }
step o_trunc  { SELECT (pgcolumnar.truncate('iso') > 0) AS reclaimed; }
step o_commit { COMMIT; }

session two
step t_trunc  { SET pgcolumnar.enable_end_truncation = on; SELECT (pgcolumnar.truncate('iso') > 0) AS reclaimed; }

session quiet
step q_wait { CALL iso_wait_quiet(); }

permutation q_wait o_prep o_begin o_trunc t_trunc o_commit
