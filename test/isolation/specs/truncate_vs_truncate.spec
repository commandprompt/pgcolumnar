# Two concurrent end-truncations must serialize, not corrupt. The trailing
# group is freed first (o_prep compacts it, in its own transaction). Both
# truncations then run at once: session lock holds ShareUpdateExclusiveLock,
# which truncate takes for its whole transaction (like the other lazy
# maintenance ops), so o_trunc and then t_trunc queue behind it. When lock
# commits, the two run one after the other, never together. Exactly one of them
# reclaims the trailing space; the other finds nothing to do or yields. No
# overlap, no double free.
#
# Which of the two reclaims depends on the server's lock manager. truncate()'s
# AccessExclusiveLock is conditional, and when o_trunc asks for it, t_trunc is
# queued for ShareUpdateExclusiveLock.
#   - PostgreSQL 17 and later let a lock holder jump ahead of a waiter that is
#     waiting on it, so o_trunc gets the lock and reclaims; t_trunc then finds
#     no trailing blocks.
#   - PostgreSQL 15 and 16 refuse a conditional lock that conflicts with any
#     waiter, so o_trunc yields (returns 0) and t_trunc reclaims after it.
# So the truncate steps do not print their results: each records it in
# trunc_result, and l_check asserts what holds on every major, with one
# expected file: two truncations ran and exactly one reclaimed. l_check also
# shows the table intact: every row still there, no free range overlapping a
# live group or another free range, and none past the end of the file.
#
# Each truncate step is a single statement, autocommitted, with the setting
# made in an earlier step: truncate() refuses a transaction block, and a
# multi-statement step is one implicit block. Until #2457 both truncations here
# were refused for exactly that reason, and the expected output recorded the
# refusals.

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
	CREATE TABLE trunc_result (who text, reclaimed bool);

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

teardown { DROP TABLE iso; DROP TABLE trunc_result; DROP PROCEDURE iso_wait_quiet(); }

session one
step o_prep   { SET pgcolumnar.enable_end_truncation = on; SELECT pgcolumnar.compact('iso'); }
step o_trunc  { INSERT INTO trunc_result SELECT 'o', pgcolumnar.truncate('iso') > 0; }

session two
step t_set    { SET pgcolumnar.enable_end_truncation = on; }
step t_trunc  { INSERT INTO trunc_result SELECT 't', pgcolumnar.truncate('iso') > 0; }

session lock
step l_lock   { BEGIN; LOCK TABLE iso IN SHARE UPDATE EXCLUSIVE MODE; }
step l_commit { COMMIT; }
step l_check  {
	WITH r AS (
		SELECT file_offset AS o,
			   (byte_length + bpp - 1) / bpp * bpp AS l
		  FROM pgcolumnar.row_group,
			   (SELECT current_setting('block_size')::bigint - 24 AS bpp) p
		 WHERE storage_id = pgcolumnar.get_storage_id('iso') AND byte_length > 0
		UNION ALL
		SELECT file_offset, byte_length
		  FROM pgcolumnar.free_space
		 WHERE storage_id = pgcolumnar.get_storage_id('iso')
	), w AS (
		SELECT o, l, max(o + l) OVER (ORDER BY o, l ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev_end
		  FROM r
	)
	SELECT (SELECT count(*) FROM trunc_result) AS truncations,
		   (SELECT count(*) FROM trunc_result WHERE reclaimed) AS reclaimed,
		   (SELECT count(*) FROM iso) AS rows,
		   (SELECT count(*) FROM w WHERE o < prev_end) AS overlaps,
		   (SELECT coalesce(max(o + l), 0) FROM r)
			 <= pg_relation_size('iso') / current_setting('block_size')::bigint
				* (current_setting('block_size')::bigint - 24) AS within_file;
}

session quiet
step q_wait { CALL iso_wait_quiet(); }

permutation q_wait o_prep t_set q_wait l_lock o_trunc t_trunc(o_trunc) l_commit l_check
