/* pgColumnar 1.0 - native (PGCN v1) metadata catalog and access method
 * registration.
 *
 * The catalog matches section 11 of
 * design/NATIVE_FORMAT_AND_INTERFACE_SPEC.md. Column order and index
 * definitions are part of the on-disk format.
 *
 * The catalog holds the native storage, row_group, column_chunk, zone_map,
 * and bloom tables, the shared delete_vector and options tables, the storageid_seq
 * sequence, the columnar_handler function, and the columnar access method.
 */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION pgcolumnar" to load this file. \quit

/* ---------------------------------------------------------------------------
 * Sequences (spec 7.6)
 * ------------------------------------------------------------------------- */

CREATE SEQUENCE pgcolumnar.storageid_seq
	MINVALUE 10000000000
	NO CYCLE;

/* ---------------------------------------------------------------------------
 * pgcolumnar.delete_vector (spec 7.5)
 *
 * Tracks deleted rows for updates and deletes without rewriting stripes. One
 * row per chunk group, keyed by group_number; a set bit in "bitmap" marks a
 * deleted row (bit i is the group's i-th row, row_group.first_row_number + i,
 * LSB-first in byte i/8). deleted_count is the number of set bits.
 * ------------------------------------------------------------------------- */

CREATE TABLE pgcolumnar.delete_vector (
	storage_id bigint NOT NULL,
	group_number bigint NOT NULL,
	bitmap bytea,
	deleted_count integer NOT NULL,
	-- aligned with bitmap: a row set here was deleted by an UPDATE, or moved
	-- to another partition; set in neither, by a DELETE (#2095)
	updated bytea,
	moved bytea,
	-- aligned with bitmap: the UPDATEs that changed a key column (#2095, K2)
	key_updated bytea
);

CREATE UNIQUE INDEX delete_vector_pkey
	ON pgcolumnar.delete_vector USING btree (storage_id, group_number);
ALTER TABLE pgcolumnar.delete_vector REPLICA IDENTITY USING INDEX delete_vector_pkey;

-- The carried record (#2095, section 6): the KeyShare holders of an old row
-- that a non-key UPDATE carried to the new version, row_number. A DELETE or key
-- UPDATE of that row waits for those still in progress. A row has a record only
-- when the UPDATE found a holder.
CREATE TABLE pgcolumnar.row_lock_record (
	storage_id bigint NOT NULL,
	row_number bigint NOT NULL,
	holders xid8[] NOT NULL
);
CREATE UNIQUE INDEX row_lock_record_pkey
	ON pgcolumnar.row_lock_record USING btree (storage_id, row_number);
ALTER TABLE pgcolumnar.row_lock_record REPLICA IDENTITY USING INDEX row_lock_record_pkey;

-- The forward pointer (#2095, section 6): for each row an UPDATE deleted, its
-- offset in the group and the new version's row number. One row per group per
-- flush; a flush only appends. An online rewrite (compact_rewrite, recluster,
-- merge_small_groups) adds one row per group it retires, its map (#2425 M1):
-- map_row_count is the old group's row count, and run i covers the offsets from
-- offsets[i] up to the next run's. rows[i] > 0 is the new row number of the run's
-- first row, the rest following in order; rows[i] <= 0 says the run's rows did
-- not move, and -rows[i] is the kind of the mark that removed them. A user's
-- pointers leave map_row_count NULL. Rows are found by first_row, the group's
-- first row number, so they outlive the group; lazy VACUUM prunes them.
CREATE TABLE pgcolumnar.row_forward (
	storage_id bigint NOT NULL,
	group_number bigint NOT NULL,
	first_row bigint NOT NULL,
	offsets integer[] NOT NULL,
	rows bigint[] NOT NULL,
	map_row_count bigint
);
CREATE INDEX row_forward_idx
	ON pgcolumnar.row_forward USING btree (storage_id, first_row);
-- A rewrite's map of a reclustered group is one run per row, megabytes of
-- arrays that compress poorly: stored out of line uncompressed, as pglz cost
-- recluster about 350 ms per million rows (#2524).
ALTER TABLE pgcolumnar.row_forward
	ALTER COLUMN offsets SET STORAGE EXTERNAL,
	ALTER COLUMN rows SET STORAGE EXTERNAL;

/* ---------------------------------------------------------------------------
 * pgcolumnar.options (spec 7.4)
 *
 * Per-table overrides of the instance-wide compression, compression level,
 * chunk-group row limit, and stripe row limit. A NULL column means the table
 * uses the instance default (the GUC) for that option. Keyed by regclass.
 * ------------------------------------------------------------------------- */

CREATE TABLE pgcolumnar.options (
	regclass regclass NOT NULL,
	chunk_group_row_limit integer,
	stripe_row_limit integer,
	compression_level integer,
	compression name,
	encode_effort name,
	sort_by name[],                    -- declared physical sort key (#288)
	-- Declared retention (#403 item 5a), read only by pgcolumnar.expire.
	-- Nothing drops rows on its own: expire is called by name, or by the
	-- daemon when pgcolumnar.autovacuum_expire is on (off by default, #1290).
	ttl_column name,
	ttl_interval interval,
	-- Per-row-group distinct-count sketches (#1309), column NAMES as sort_by's are.
	sketch_columns name[]
);

/*
 * sort_by holds COLUMN NAMES, not attnums, on purpose. pgcolumnar.options is
 * the one catalog carried through pg_dump (pg_extension_config_dump below); a
 * plain (non-binary-upgrade) pg_dump does not re-emit dropped columns, so live
 * attnums renumber densely on restore while names do not. The governing rule:
 * store NAMES in the dumped catalog (regclass, sort_by); store ATTNUMS only in
 * the storage_id-keyed catalogs that are NOT dumped (projection.sort_key,
 * row_group.sort_key), which are regenerated on restore anyway. See the
 * regclass rationale below. NULL means no declared sort key; the apply path
 * (vacuum_sorted with no explicit columns) resolves the names to attnums each
 * time and re-validates them, so a later DROP/RENAME of a named column is
 * caught then rather than corrupting anything.
 */

CREATE UNIQUE INDEX options_pkey
	ON pgcolumnar.options USING btree (regclass);
/*
 * A replica identity on every catalog with a unique index (#2563). A FOR ALL
 * TABLES publication covers these tables too, and core refuses an UPDATE or
 * DELETE statement on a published table that has none. set_options,
 * reset_options, ALTER TABLE ... SET and RESET, CREATE TABLE ... WITH and a
 * partition of a parent with options all write this table with an SQL UPDATE
 * or INSERT ... ON CONFLICT DO UPDATE, and failed once such a publication
 * existed. The other catalogs are written by the C code, which core does not
 * check, but they take their unique index too, so no later SQL write can fail
 * this way. row_forward, column_extent and load_fingerprint have no unique
 * index and keep the default: REPLICA IDENTITY FULL would make every delete from
 * them write the whole old row to the WAL under wal_level = logical, and no SQL
 * statement updates or deletes from them. publication_all_tables.sh holds both.
 */
ALTER TABLE pgcolumnar.options REPLICA IDENTITY USING INDEX options_pkey;

/*
 * Carry the per-table options through pg_dump (#248).
 *
 * Rows in an extension's own tables are not dumped unless the extension says so.
 * Without this, pg_dump emitted the table definition and its data but never the
 * options row, so a restored columnar table silently reverted to default
 * stripe/chunk limits, compression and encode_effort. Silent, because nothing
 * fails: the data is all there and only the settings are gone.
 *
 * This table and ONLY this table. Every other pgcolumnar catalog table is keyed
 * by storage_id, which is assigned when the relation is created, so a restore
 * generates new ones -- dumping those rows would restore metadata pointing at
 * storage that no longer exists, which is worse than losing it. options is keyed
 * by regclass, a name that survives dump and restore, and it holds user intent
 * rather than physical layout, which is the same reason it is the only one worth
 * carrying.
 *
 * Projections are user intent too and are still lost across a dump, for the
 * storage_id reason above; re-emitting pgcolumnar.add_projection() calls is a
 * different mechanism and its own problem.
 */
SELECT pg_catalog.pg_extension_config_dump('pgcolumnar.options', '');

/*
 * The declared intent behind each projection, as opposed to pgcolumnar.projection
 * which records the materialized result (#266).
 *
 * pgcolumnar.projection is keyed by storage_id and stores attnums, so pg_dump
 * cannot carry it: a restore assigns new storage ids, and rows pointing at
 * storage that does not exist would be worse than losing them. This table is
 * keyed by regclass and stores column NAMES, for the same reason
 * pgcolumnar.options is keyed by regclass and the sort_by key stores names: a
 * name survives a dump and a restore, and a restore renumbers an attnum.
 *
 * So a dump carries the declaration and not the data. After a restore the
 * declarations are present and the projection storage is not, and
 * pgcolumnar.rebuild_projections() materializes them. Readers never consult this
 * table. They read pgcolumnar.projection, where a row appears only after its
 * storage exists.
 */
CREATE TABLE pgcolumnar.projection_declaration (
	rel regclass NOT NULL,
	name name NOT NULL,
	columns text[] NOT NULL,
	sort_key text[] NOT NULL
);

CREATE UNIQUE INDEX projection_declaration_pkey
	ON pgcolumnar.projection_declaration USING btree (rel, name);
ALTER TABLE pgcolumnar.projection_declaration REPLICA IDENTITY USING INDEX projection_declaration_pkey;

SELECT pg_catalog.pg_extension_config_dump('pgcolumnar.projection_declaration', '');

/* ---------------------------------------------------------------------------
 * pgcolumnar.projection (gap 26)
 *
 * Multiple physical projections per table (C-Store). Each projection is a named,
 * ordered subset of the table's columns stored as its own columnar storage
 * (proj_storage_id) sorted on sort_key, sharing the row-number identity space.
 * projection_id 0 is the implicit base projection (all columns, insert order);
 * a table with no rows here has a single implicit base projection, so a table
 * with no declared projections behaves as one with only its base.
 * ------------------------------------------------------------------------- */

CREATE TABLE pgcolumnar.projection (
	storage_id bigint NOT NULL,       -- the table's base storage id
	projection_id integer NOT NULL,   -- 0 = base, 1..N additional
	name name NOT NULL,
	proj_storage_id bigint NOT NULL,  -- this projection's own storage id
	sort_key smallint[] NOT NULL,     -- attnums in sort order ({} = insert order)
	columns smallint[] NOT NULL       -- attnums stored (base = all live columns)
);

CREATE UNIQUE INDEX projection_pkey
	ON pgcolumnar.projection USING btree (storage_id, projection_id);
ALTER TABLE pgcolumnar.projection REPLICA IDENTITY USING INDEX projection_pkey;

CREATE UNIQUE INDEX projection_name_idx
	ON pgcolumnar.projection USING btree (storage_id, name);

CREATE UNIQUE INDEX projection_storage_idx
	ON pgcolumnar.projection USING btree (proj_storage_id);

/* ---------------------------------------------------------------------------
 * Native format catalog (format PGCN v1).
 *
 * The native on-disk format (design/NATIVE_FORMAT_AND_INTERFACE_SPEC.md
 * section 11). Dropped with the extension; per-table row cleanup is wired
 * into ColumnarDeleteMetadata.
 * ------------------------------------------------------------------------- */

CREATE TABLE pgcolumnar.storage (
	storage_id bigint NOT NULL,       -- native relation storage id
	relation_oid oid NOT NULL,
	format_version integer NOT NULL,  -- native format major version (1)
	vector_length integer NOT NULL,   -- values per vector (1024)
	row_group_limit integer NOT NULL, -- max rows per row group
	-- The row group number the last ordering rewrite ended at (#301). NULL means
	-- the storage was never ordered.
	--
	-- pgcolumnar.vacuum_sorted, pgcolumnar.cluster and pgcolumnar.recluster order
	-- every live row, so every group up to and including this number is part of
	-- one ordered run. Groups numbered above it were written later, in insert
	-- order, and are the unsorted tail. That is what makes a sorted layout decay,
	-- and pgcolumnar.sort_status reports the size of each part.
	--
	-- It is a boundary rather than a count because the online maintenance paths
	-- retire groups and write replacements with fresh, higher numbers. A count
	-- would silently re-point at those replacements as the run shrank; a boundary
	-- leaves them above the mark, where they belong.
	--
	-- It lives here rather than in pgcolumnar.options because a storage row has
	-- exactly the right lifetime. Any rewrite creates a new storage id, so an
	-- unsorted vacuum leaves this NULL and correctly reports the table as
	-- unsorted, with no invalidation step. A value in an options row, which is
	-- keyed by relation, would outlive the layout it describes.
	sorted_through bigint,
	-- Lower end of the ordered run (#342). The run is [sorted_from,
	-- sorted_through]; a bare upper bound cannot exclude a concurrently written
	-- group whose id was drawn below the rewrite's own first id, which is how a
	-- foreign group came to be counted as ordered.
	sorted_from bigint,
	-- What the ordered run is clustered BY and HOW (#415). sorted_by is the
	-- clustering columns; sorted_kind is 'zorder' (recluster/cluster) or
	-- 'lexicographic' (vacuum_sorted). Both NULL on an unordered storage, or on
	-- one ordered before this column existed -- treated as "unknown key", which
	-- the self-gating recluster never skips. They let recluster tell "already
	-- clustered by these columns this way" from "clustered by something else",
	-- so it returns without a full rewrite when nothing decayed.
	sorted_by name[],
	sorted_kind text
);
CREATE UNIQUE INDEX storage_pkey
	ON pgcolumnar.storage USING btree (storage_id);
ALTER TABLE pgcolumnar.storage REPLICA IDENTITY USING INDEX storage_pkey;

CREATE TABLE pgcolumnar.row_group (
	storage_id bigint NOT NULL,
	-- ONE-BASED. group_number is the stripe id reserved from the metapage when
	-- the group began buffering, and PgColumnarInitMetapage starts
	-- reservedStripeId at 1, so there is no group 0 on any storage. The same
	-- numbering is used by column_chunk, zone_map, bloom and delete_vector.
	--
	-- This said "0-based row group ordinal" until #817. Nothing read the comment
	-- at runtime, but a reader did: the planner's zone-map sample walked
	-- [0, ngroups), so it spent its first probe on a number that cannot exist and
	-- never probed the highest group at all, which priced a predicate differently
	-- according to where in the table its groups sat.
	group_number bigint NOT NULL,
	file_offset bigint NOT NULL,      -- logical byte offset of the group
	row_count bigint NOT NULL,
	byte_length bigint NOT NULL,
	first_row_number bigint NOT NULL, -- row number of the group's first row
	sort_key smallint[] NOT NULL DEFAULT '{}',  -- attnums the group is sorted on
	-- #2166: set on a group an online rewrite (compact_rewrite, recluster) wrote:
	-- the newest xmin among the rows it copied there. NULL for any other group.
	source_xmin xid8
);
CREATE UNIQUE INDEX row_group_pkey
	ON pgcolumnar.row_group USING btree (storage_id, group_number);
ALTER TABLE pgcolumnar.row_group REPLICA IDENTITY USING INDEX row_group_pkey;

CREATE TABLE pgcolumnar.column_chunk (
	storage_id bigint NOT NULL,
	group_number bigint NOT NULL,
	column_index smallint NOT NULL,   -- 0-based attribute position
	value_count bigint NOT NULL,
	encoding_descriptor bytea NOT NULL, -- the chosen cascade (Phase D4)
	block_codec smallint NOT NULL,    -- optional final block codec (0 = none)
	page_offset bigint NOT NULL,      -- logical byte offset of the chunk's page
	page_length bigint NOT NULL
);
CREATE UNIQUE INDEX column_chunk_pkey
	ON pgcolumnar.column_chunk USING btree (storage_id, group_number, column_index);
ALTER TABLE pgcolumnar.column_chunk REPLICA IDENTITY USING INDEX column_chunk_pkey;

CREATE TABLE pgcolumnar.zone_map (
	storage_id bigint NOT NULL,
	group_number bigint NOT NULL,
	column_index smallint NOT NULL,
	vector_index integer NOT NULL,    -- -1 for the whole-chunk aggregate
	minimum bytea,                    -- encoded per the column type
	maximum bytea,
	sum numeric,                      -- NULL when the type has no sum
	value_count bigint NOT NULL,
	null_count bigint NOT NULL,
	max_upper bytea                   -- range columns only (#1144)
);
CREATE UNIQUE INDEX zone_map_pkey
	ON pgcolumnar.zone_map USING btree (storage_id, group_number, column_index, vector_index);
ALTER TABLE pgcolumnar.zone_map REPLICA IDENTITY USING INDEX zone_map_pkey;

-- Per-column-chunk bloom filter for equality skipping on hashable columns
-- (native spec 7.2). One row per (storage_id, group_number, column_index).
CREATE TABLE pgcolumnar.bloom (
	storage_id bigint NOT NULL,
	group_number bigint NOT NULL,
	column_index smallint NOT NULL,
	filter bytea NOT NULL
);
CREATE UNIQUE INDEX bloom_pkey
	ON pgcolumnar.bloom USING btree (storage_id, group_number, column_index);
ALTER TABLE pgcolumnar.bloom REPLICA IDENTITY USING INDEX bloom_pkey;

/* ---------------------------------------------------------------------------
 * pgcolumnar.sketch (#1309)
 *
 * One HyperLogLog sketch per row group for each column the table's options name
 * in sketch_columns: 2048 one-byte registers, from the type's extended hash
 * (seed 0) of each non-NULL value. Keyed like bloom, and like bloom NOT dumped:
 * a restore rewrites the rows, and the writer rewrites the sketches with them.
 * ------------------------------------------------------------------------- */
CREATE TABLE pgcolumnar.sketch (
	storage_id bigint NOT NULL,
	group_number bigint NOT NULL,
	column_index smallint NOT NULL,
	registers bytea NOT NULL
);
CREATE UNIQUE INDEX sketch_pkey
	ON pgcolumnar.sketch USING btree (storage_id, group_number, column_index);
ALTER TABLE pgcolumnar.sketch REPLICA IDENTITY USING INDEX sketch_pkey;

-- Loads pgcolumnar.parallel_copy has already performed, for its opt-in dedup
-- (#403 item 7). One row per (table, file fingerprint) that committed.
--
-- The fingerprint is the SHA-256 of the loaded file's bytes, so a file that
-- changed at the same path is a different load. Path, size and mtime would all
-- call that the same file.
--
-- The row is written AFTER the data commits, never before. A crash between the
-- two leaves data with no fingerprint, so a retry loads again, which is the
-- behaviour without this feature and is the safe direction. The reverse order
-- would leave a fingerprint with no data and refuse rows that were never stored.
CREATE TABLE pgcolumnar.load_fingerprint (
	relation_oid oid NOT NULL,
	fingerprint bytea NOT NULL,       -- SHA-256 of the file's bytes
	rows bigint NOT NULL,
	loaded_at timestamptz NOT NULL DEFAULT now()
);
-- NOT unique, deliberately. The lookup is an existence test, and a unique
-- index would turn the one case that can produce a second row into an ERROR
-- raised AFTER the data committed: two concurrent loads of the same file both
-- check before either records, both commit, and the loser's record insert would
-- fail, reporting failure for a load that succeeded. A duplicate record is
-- harmless; a false failure is not.
CREATE INDEX load_fingerprint_idx
	ON pgcolumnar.load_fingerprint USING btree (relation_oid, fingerprint);

/* ---------------------------------------------------------------------------
 * pgcolumnar.free_space (Phase F physical reclaim)
 *
 * Freed logical byte ranges from retired row groups, available for reuse by a
 * later stripe reservation once no snapshot can still read them. file_offset is
 * page-aligned; freed_xid is the retiring transaction's FULL 64-bit xid (epoch
 * and xid, as xid8 prints it), and the range is reusable only once the horizon
 * has passed it. A full xid never wraps, so a range freed any number of
 * transactions ago stays reusable without VACUUM ever visiting the table (#2445).
 * 0, 1 and 2 read as frozen. Reuse makes online compaction space-neutral instead
 * of forever advancing the file highwater.
 * ------------------------------------------------------------------------- */

CREATE TABLE pgcolumnar.free_space (
	storage_id bigint NOT NULL,
	file_offset bigint NOT NULL,
	byte_length bigint NOT NULL,
	freed_xid bigint NOT NULL
);
CREATE UNIQUE INDEX free_space_pkey
	ON pgcolumnar.free_space USING btree (storage_id, file_offset);
ALTER TABLE pgcolumnar.free_space REPLICA IDENTITY USING INDEX free_space_pkey;
CREATE INDEX free_space_fit
	ON pgcolumnar.free_space USING btree (storage_id, byte_length);

/* ---------------------------------------------------------------------------
 * pgcolumnar.retired_group (#1294)
 *
 * The row groups pgcolumnar.expire retired for retention, one row each, written
 * in expire's own transaction. An incremental rollup keeps its buckets when
 * retention drops their raw rows (the owner's decision on #1294), so its
 * refresh must tell a group retired by retention from one deleted or
 * rewritten; this is where it looks. Nothing but expire writes here: a
 * compaction's retired groups are a change to the data, not retention.
 * deleted_count is the group's deleted count when expire retired it: rows
 * deleted after a rollup's last refresh cannot be recomputed once the group is
 * gone, and this is how the refresh sees that (found on #1328).
 * Deleted with the storage's other metadata.
 * ------------------------------------------------------------------------- */

CREATE TABLE pgcolumnar.retired_group (
	storage_id bigint NOT NULL,
	group_number bigint NOT NULL,
	retired_at timestamptz NOT NULL,
	deleted_count bigint NOT NULL
);
CREATE UNIQUE INDEX retired_group_pkey
	ON pgcolumnar.retired_group USING btree (storage_id, group_number);
ALTER TABLE pgcolumnar.retired_group REPLICA IDENTITY USING INDEX retired_group_pkey;

/* ---------------------------------------------------------------------------
 * pgcolumnar.column_extent (#1304 option 5)
 *
 * A bound on every value of a column, for the planner's bucket estimate: one
 * index lookup instead of every row group's zone map. Rows are inserted and
 * deleted, never updated: each committing writer adds one row (complete =
 * false) for what it flushed, and a recompute over every visible zone map
 * replaces the rows it saw with one complete row. The planner trusts the rows
 * only when a complete one is visible; then their fold is a true bound.
 * minimum and maximum are encoded as the zone maps encode them; NULL when the
 * row saw no value. No GRANT: the values are column data, like zone_map's.
 * ------------------------------------------------------------------------- */
CREATE TABLE pgcolumnar.column_extent (
	storage_id bigint NOT NULL,
	column_index smallint NOT NULL,
	complete bool NOT NULL,
	minimum bytea,
	maximum bytea
);
CREATE INDEX column_extent_pkey
	ON pgcolumnar.column_extent USING btree (storage_id, column_index);

CREATE FUNCTION pgcolumnar.column_extent(rel regclass, col name)
	RETURNS TABLE (complete bool, minimum text, maximum text)
	LANGUAGE C STRICT STABLE
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_column_extent';

COMMENT ON FUNCTION pgcolumnar.column_extent(regclass, name)
	IS 'the bound on a column the planner reads from pgcolumnar.column_extent, printed by the column type; no row when it would read the zone maps instead (#1304); requires SELECT on the table';

/* ---------------------------------------------------------------------------
 * Access method (spec 8.1)
 * ------------------------------------------------------------------------- */

CREATE FUNCTION pgcolumnar.columnar_handler(internal)
	RETURNS table_am_handler
	LANGUAGE C
	AS 'MODULE_PATHNAME', 'pgcolumnar_handler';

CREATE ACCESS METHOD pgcolumnar
	TYPE TABLE
	HANDLER pgcolumnar.columnar_handler;

COMMENT ON ACCESS METHOD pgcolumnar IS 'pgColumnar column-oriented storage';

/* ---------------------------------------------------------------------------
 * Conversion between heap and columnar (spec 8.2)
 *
 * alter_table_set_access_method converts a table between heap and columnar by
 * driving PostgreSQL's own ALTER TABLE ... SET ACCESS METHOD, which rewrites
 * the table through the target access method (columnar's insert path when
 * converting to columnar, its scan path when converting away). Row counts and
 * values round-trip. "t" is the table (a name, optionally schema-qualified);
 * "method" is "pgcolumnar" or "heap" (or any other table access method).
 *
 * "t" is regclass, not text, so that the name is resolved through the
 * CALLER'S search_path, at the call, before the function's own pinned
 * search_path applies. A text argument would be resolved inside the body, under
 * pg_catalog alone, and an unqualified name would not be found. Every existing
 * call still resolves: a literal is read as regclass directly, and text has an
 * implicit cast to regclass.
 * ------------------------------------------------------------------------- */

CREATE FUNCTION pgcolumnar.alter_table_set_access_method(t regclass, method text)
	RETURNS void
	LANGUAGE plpgsql
	SET search_path = pg_catalog, pg_temp
	AS $alter_table_set_access_method$
DECLARE
	rel regclass := t;
	nsp text;
	tbl text;
	tmp text;
BEGIN
	/*
	 * PostgreSQL 15 introduced ALTER TABLE ... SET ACCESS METHOD, which
	 * rewrites the table in place through the target access method and
	 * preserves the relation's identity and dependents. Use it when available.
	 */
	IF current_setting('server_version_num')::int >= 150000 THEN
		EXECUTE format('ALTER TABLE %s SET ACCESS METHOD %I', rel::text, method);
		RETURN;
	END IF;

	/*
	 * PostgreSQL 13 and 14 have no ALTER TABLE ... SET ACCESS METHOD. Convert
	 * by building a sibling table that uses the target access method, copying
	 * every row through it, and swapping names. Column definitions, defaults,
	 * NOT NULL and CHECK constraints, and indexes are carried over
	 * (LIKE ... INCLUDING ALL). This does not preserve the original table's OID
	 * or objects that depend on it (views, foreign keys); on those majors that
	 * is a documented limitation of the conversion helper.
	 */
	SELECT n.nspname, c.relname INTO nsp, tbl
	  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
	 WHERE c.oid = rel;
	tmp := tbl || '_pgcolumnar_conv';

	EXECUTE format('CREATE TABLE %I.%I (LIKE %I.%I INCLUDING ALL) USING %I',
				   nsp, tmp, nsp, tbl, method);
	EXECUTE format('INSERT INTO %I.%I SELECT * FROM %I.%I',
				   nsp, tmp, nsp, tbl);
	EXECUTE format('DROP TABLE %I.%I', nsp, tbl);
	EXECUTE format('ALTER TABLE %I.%I RENAME TO %I', nsp, tmp, tbl);
END;
$alter_table_set_access_method$;

COMMENT ON FUNCTION pgcolumnar.alter_table_set_access_method(regclass, text)
	IS 'convert a table between heap and columnar storage';

/* ---------------------------------------------------------------------------
 * Per-table option set and reset (spec 8.2)
 *
 * set_options stores per-table option overrides; a NULL argument
 * leaves that option unchanged. reset_options clears an option
 * back to the instance default when its boolean argument is true. Options take
 * effect for writes that begin after they are set.
 * ------------------------------------------------------------------------- */

-- The owner check set_options and reset_options make first (#2477). Both are
-- SECURITY DEFINER, so that a table's owner may write pgcolumnar.options, which
-- carries no GRANT; this is then what refuses a role that does not own the table.
-- It judges the calling role before and after taking the table's lock.
CREATE FUNCTION pgcolumnar.require_options_owner(rel regclass) RETURNS void
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_require_options_owner';

REVOKE ALL ON FUNCTION pgcolumnar.require_options_owner(regclass) FROM PUBLIC;

COMMENT ON FUNCTION pgcolumnar.require_options_owner(regclass)
	IS 'raise 42501 unless the calling role owns the relation, judged before and after taking its lock; for set_options and reset_options (#2477)';

CREATE FUNCTION pgcolumnar.set_options(
	table_name regclass,
	chunk_group_row_limit int DEFAULT NULL,
	stripe_row_limit int DEFAULT NULL,
	compression name DEFAULT NULL,
	compression_level int DEFAULT NULL,
	encode_effort name DEFAULT NULL,
	sort_by name[] DEFAULT NULL,
	ttl_column name DEFAULT NULL,
	ttl_interval interval DEFAULT NULL,
	sketch_columns name[] DEFAULT NULL)
	RETURNS void
	LANGUAGE plpgsql SECURITY DEFINER
	SET search_path = pg_catalog, pg_temp
	AS $set_options$
DECLARE
	col name;
BEGIN
	/*
	 * THE OWNER FIRST (#2477). This function is SECURITY DEFINER, so that a
	 * table's owner may write pgcolumnar.options, which carries no GRANT, and
	 * nothing else refuses anyone. require_options_owner judges the calling
	 * role, then takes the lock ALTER TABLE ... SET takes and judges it again,
	 * so an ownership change that commits while this call waits refuses the
	 * former owner, as core does.
	 */
	PERFORM pgcolumnar.require_options_owner(table_name);

	/*
	 * The options are per-relation and are read by the columnar writer, so a row
	 * recorded for a relation that is not columnar can never be used. Storing one
	 * is not merely useless: the drop hook that clears pgcolumnar.options fires
	 * only for columnar relations, so the row outlives the table and is left
	 * keyed to a dangling oid that a later relation reusing that oid inherits.
	 * Measured before this guard, on the same cluster: set_options on a heap
	 * table stored a row, DROP TABLE left it behind, and regclass then rendered
	 * as the bare oid; the identical sequence on a columnar table cleaned up.
	 *
	 * Rejecting is safe for the one workflow that could want the other order:
	 * ALTER TABLE ... SET ACCESS METHOD pgcolumnar keeps the relation's oid
	 * (measured), so options set after the conversion apply to the same relation
	 * a caller would have been trying to name before it.
	 *
	 * The ERRCODE is explicit. plpgsql's RAISE EXCEPTION defaults to P0001, and
	 * the C paths raise this same sentence with ERRCODE_WRONG_OBJECT_TYPE
	 * (42809). Without it the identical message carried two different SQLSTATEs
	 * depending on which path refused the caller, in a tree whose own privilege
	 * suites deliberately assert SQLSTATE rather than message text.
	 *
	 * relkind is part of the test, and it is what makes the guard match the
	 * cleanup rather than merely look strict. The drop hook returns before it
	 * examines the access method for anything that is not an ordinary table
	 * (columnar_tableam.c: `if (get_rel_relkind(objectId) != RELKIND_RELATION)
	 * return;`), so 'r' is exactly the set of relations whose options row can
	 * ever be cleaned up. From PG17 a PARTITIONED table may carry an access
	 * method, so `relam = pgcolumnar` alone admits a parent that has no storage,
	 * that the writer never writes, and whose row the hook will never clear.
	 * Measured on 17.6 with the amname-only test: accepted, one row recorded,
	 * and the row still there after DROP TABLE keyed to the dropped oid, while
	 * an ordinary columnar table in the same run cleaned up. PG16 and earlier
	 * cannot reach it -- they refuse `PARTITION BY ... USING pgcolumnar`
	 * outright, checked on 16.14 -- so this is PG17, 18 and 19.
	 *
	 * #2115 ADMITS THAT PARENT ON PURPOSE, with the cleanup that makes it safe.
	 * A pgcolumnar partitioned parent's row is the DEFAULTS its new partitions
	 * take: CREATE TABLE ... PARTITION OF and ATTACH PARTITION copy it into
	 * each columnar partition (columnar_reloptions.c), and the drop hook now
	 * clears a partitioned table's row too. A partitioned table WITHOUT the
	 * pgcolumnar access method is still refused: no pg_am row joins it.
	 */
	IF NOT EXISTS (SELECT 1 FROM pg_class c
					 JOIN pg_am a ON a.oid = c.relam
					WHERE c.oid = table_name
					  AND a.amname = 'pgcolumnar'
					  AND c.relkind IN ('r', 'm', 'p')) THEN
		RAISE EXCEPTION 'relation "%" is not a columnar table', table_name
			USING ERRCODE = 'wrong_object_type',
				HINT = 'Per-table options are read by the columnar writer and '
				'apply only to an ordinary table, materialized view or '
				'partitioned table using the pgcolumnar access method; a '
				'partitioned table''s options are defaults for its new '
				'partitions. Otherwise convert the table first with ALTER TABLE '
				'... SET ACCESS METHOD pgcolumnar, then set the options.';
	END IF;

	IF encode_effort IS NOT NULL AND
	   encode_effort NOT IN ('full', 'fast') THEN
		RAISE EXCEPTION 'unknown columnar encode_effort "%"', encode_effort
			USING ERRCODE = 'invalid_parameter_value',
				HINT = 'Valid values are "full" and "fast".';
	END IF;

	IF compression IS NOT NULL AND
	   compression NOT IN ('none', 'pglz', 'lz4', 'zstd') THEN
		RAISE EXCEPTION 'unknown columnar compression "%"', compression
			USING ERRCODE = 'invalid_parameter_value';
	END IF;

	/*
	 * Bound the integer limits to the same valid ranges as the instance-wide
	 * GUCs (pgcolumnar.chunk_group_row_limit, pgcolumnar.stripe_row_limit,
	 * pgcolumnar.compression_level). A per-table value outside these ranges is
	 * rejected here rather than stored: a limit of zero or below would produce
	 * a stripe whose recorded chunk_row_count is zero and make the row-number
	 * arithmetic (chunk id = offset / chunk_row_count) divide by zero on
	 * delete, update, and index fetch.
	 *
	 * These four refusals and the two above carry 22023, as core's own
	 * reloption checks do. They had none, so plpgsql raised P0001, and since
	 * #2115 the same values also arrive from CREATE TABLE ... WITH and ALTER
	 * TABLE ... SET, where a caller expects a reloption's SQLSTATE.
	 */
	IF chunk_group_row_limit IS NOT NULL AND chunk_group_row_limit < 100 THEN
		RAISE EXCEPTION 'chunk_group_row_limit must be at least 100'
			USING ERRCODE = 'invalid_parameter_value';
	END IF;
	IF stripe_row_limit IS NOT NULL AND stripe_row_limit < 1000 THEN
		RAISE EXCEPTION 'stripe_row_limit must be at least 1000'
			USING ERRCODE = 'invalid_parameter_value';
	END IF;
	IF compression_level IS NOT NULL AND
	   (compression_level < 1 OR compression_level > 22) THEN
		RAISE EXCEPTION 'compression_level must be between 1 and 22'
			USING ERRCODE = 'invalid_parameter_value';
	END IF;

	/*
	 * A negative retention puts the cutoff in the FUTURE, so expire finds
	 * `maximum < cutoff` true for groups that are entirely inside their
	 * retention and retires them. That drops live rows, which is the failure
	 * this option exists to prevent. Every other option here is range-checked
	 * and this one was not.
	 *
	 * Zero is refused too. It is not a data-loss shape -- the cutoff is now, so
	 * only groups already wholly in the past go -- but "expire everything older
	 * than nothing" has no reading a caller means on purpose, and accepting it
	 * silently makes a typo indistinguishable from an instruction.
	 *
	 * ERRCODE is explicit for the reason the relkind guard above gives: this
	 * tree's suites assert SQLSTATE rather than message text, and plpgsql would
	 * otherwise default to P0001.
	 */
	IF ttl_interval IS NOT NULL AND ttl_interval <= interval '0' THEN
		RAISE EXCEPTION 'ttl_interval must be a positive interval, not %', ttl_interval
			USING ERRCODE = 'invalid_parameter_value',
				HINT = 'A negative retention puts the cutoff in the future, '
				'so pgcolumnar.expire() would retire groups whose rows are '
				'still within their retention.';
	END IF;

	/*
	 * A VIRTUAL generated column ('v', PG18+) has no stored chunk and no zone
	 * map, so expire() could never evaluate retention on it and would silently
	 * return 0 forever (#2531). Nonexistent columns and non-time types are
	 * still left to expire() (42703 / 42804), as test/ttl_expire.sh pins.
	 * attgenerated is '' or 's' before PG18, so "= 'v'" is inert on older
	 * majors. Stored generated columns are fine.
	 */
	IF ttl_column IS NOT NULL AND
	   EXISTS (SELECT 1 FROM pg_attribute a
			   WHERE a.attrelid = table_name
				 AND a.attname = ttl_column
				 AND a.attnum > 0
				 AND NOT a.attisdropped
				 AND a.attgenerated = 'v') THEN
		RAISE EXCEPTION 'column "%" is a virtual generated column and cannot be used as ttl_column for table %',
			ttl_column, table_name
			USING ERRCODE = 'invalid_parameter_value',
				HINT = 'Virtual generated columns are not stored and have no zone maps, '
				'so pgcolumnar.expire() cannot evaluate retention on them.';
	END IF;

	/*
	 * sort_by declares the physical sort key applied by vacuum_sorted() with no
	 * explicit columns (#288). This is a cheap early check only: each named
	 * column must exist, not be dropped, and not be a VIRTUAL generated column
	 * (its value is not stored, so it cannot be sorted on). Orderability
	 * (a default btree ordering operator) is NOT checked here -- the C apply
	 * path is authoritative and re-resolves and re-validates the names every
	 * run, because a column can be dropped or altered after it is declared.
	 * attgenerated is '' or 's' before PG18; 'v' only exists from PG18, so the
	 * "<> 'v'" test is correct and inert on older majors.
	 */
	IF sort_by IS NOT NULL THEN
		FOREACH col IN ARRAY sort_by LOOP
			IF NOT EXISTS (SELECT 1 FROM pg_attribute a
						   WHERE a.attrelid = table_name
							 AND a.attname = col
							 AND a.attnum > 0
							 AND NOT a.attisdropped
							 AND a.attgenerated <> 'v') THEN
				RAISE EXCEPTION 'column "%" cannot be used in sort_by for table %',
					col, table_name
					USING HINT = 'The column must exist, must not be dropped, '
						'and must not be a VIRTUAL generated column.';
			END IF;
		END LOOP;
	END IF;

	/*
	 * sketch_columns (#1309): each named column must exist, and must be one the
	 * writer can sketch. pgcolumnar.check_sketch_column applies the writer's own
	 * predicate, so set_options cannot accept a column the writer would skip.
	 */
	IF sketch_columns IS NOT NULL THEN
		FOREACH col IN ARRAY sketch_columns LOOP
			IF NOT EXISTS (SELECT 1 FROM pg_attribute a
						   WHERE a.attrelid = table_name
							 AND a.attname = col
							 AND a.attnum > 0
							 AND NOT a.attisdropped
							 AND a.attgenerated <> 'v') THEN
				RAISE EXCEPTION 'column "%" cannot be used in sketch_columns for table %',
					col, table_name
					USING ERRCODE = 'undefined_column',
						HINT = 'The column must exist, must not be dropped, '
						'and must not be a VIRTUAL generated column.';
			END IF;
			PERFORM pgcolumnar.check_sketch_column(table_name, col);
		END LOOP;
	END IF;

	INSERT INTO pgcolumnar.options AS o
		(regclass, chunk_group_row_limit, stripe_row_limit,
		 compression, compression_level, encode_effort, sort_by,
		 ttl_column, ttl_interval, sketch_columns)
	VALUES (table_name, chunk_group_row_limit, stripe_row_limit,
			compression, compression_level, encode_effort, sort_by,
			ttl_column, ttl_interval, sketch_columns)
	ON CONFLICT (regclass) DO UPDATE SET
		chunk_group_row_limit =
			COALESCE(EXCLUDED.chunk_group_row_limit, o.chunk_group_row_limit),
		stripe_row_limit =
			COALESCE(EXCLUDED.stripe_row_limit, o.stripe_row_limit),
		compression =
			COALESCE(EXCLUDED.compression, o.compression),
		compression_level =
			COALESCE(EXCLUDED.compression_level, o.compression_level),
		encode_effort =
			COALESCE(EXCLUDED.encode_effort, o.encode_effort),
		sort_by =
			COALESCE(EXCLUDED.sort_by, o.sort_by),
		ttl_column =
			COALESCE(EXCLUDED.ttl_column, o.ttl_column),
		ttl_interval =
			COALESCE(EXCLUDED.ttl_interval, o.ttl_interval),
		sketch_columns =
			COALESCE(EXCLUDED.sketch_columns, o.sketch_columns);
END;
$set_options$;

COMMENT ON FUNCTION pgcolumnar.set_options(regclass, int, int, name, int, name, name[], name, interval, name[])
	IS 'set per-table columnar options; NULL leaves a value unchanged. sort_by declares the physical sort key applied by vacuum_sorted() with no explicit columns (#288); it is NOT auto-maintained -- rows inserted after a sort append in insert order, so re-run vacuum_sorted() to re-establish it, like PostgreSQL CLUSTER';

CREATE FUNCTION pgcolumnar.reset_options(
	table_name regclass,
	chunk_group_row_limit bool DEFAULT false,
	stripe_row_limit bool DEFAULT false,
	compression bool DEFAULT false,
	compression_level bool DEFAULT false,
	encode_effort bool DEFAULT false,
	sort_by bool DEFAULT false,
	sketch_columns bool DEFAULT false)
	RETURNS void
	LANGUAGE plpgsql SECURITY DEFINER
	SET search_path = pg_catalog, pg_temp
	AS $reset_options$
BEGIN
	/*
	 * THE OWNER FIRST (#2477). This function is SECURITY DEFINER, so that a
	 * table's owner may write pgcolumnar.options, which carries no GRANT, and
	 * nothing else refuses anyone. require_options_owner judges the calling
	 * role, then takes the lock ALTER TABLE ... SET takes and judges it again,
	 * so an ownership change that commits while this call waits refuses the
	 * former owner, as core does.
	 */
	PERFORM pgcolumnar.require_options_owner(table_name);

	/*
	 * THE SAME PREDICATE set_options USES, and the pair must stay that way
	 * (#1265). This function had no guard at all -- no relam test, no relkind
	 * test, just the UPDATE -- so it reported SUCCESS for a heap table, a
	 * partitioned parent and a plain view, while set_options refused the
	 * identical relation. Nothing was corrupted: it reported success for
	 * something that could not have applied, which is the harder half to
	 * notice.
	 *
	 * DELIBERATELY NOT WIDENED HERE. Whether a columnar MATERIALIZED VIEW
	 * should hold options is open: set_options refuses one while compact,
	 * vacuum_sorted and stats accept it, and widening it is coupled to the
	 * drop hook, whose `!= RELKIND_RELATION` return means an options row on a
	 * matview would be ORPHANED on a dead oid when it is dropped. That pair
	 * moves together or not at all. Copying set_options' predicate exactly is
	 * what makes this change neutral on that question.
	 *
	 * The copy is what lets two predicates drift, so phase5 drives both
	 * entry points over the same relations and asserts they reach the SAME
	 * verdict -- parity rather than a relkind list, so the arm survives the
	 * matview question being settled either way.
	 */
	IF NOT EXISTS (SELECT 1 FROM pg_class c
					 JOIN pg_am a ON a.oid = c.relam
					WHERE c.oid = table_name
					  AND a.amname = 'pgcolumnar'
					  AND c.relkind IN ('r', 'm', 'p')) THEN
		RAISE EXCEPTION 'relation "%" is not a columnar table', table_name
			USING ERRCODE = 'wrong_object_type',
				HINT = 'Per-table options are read by the columnar writer and '
				'apply only to an ordinary table, materialized view or '
				'partitioned table using the pgcolumnar access method; a '
				'partitioned table''s options are defaults for its new '
				'partitions.';
	END IF;

	UPDATE pgcolumnar.options o SET
		chunk_group_row_limit = CASE
			WHEN reset_options.chunk_group_row_limit
			THEN NULL ELSE o.chunk_group_row_limit END,
		stripe_row_limit = CASE
			WHEN reset_options.stripe_row_limit
			THEN NULL ELSE o.stripe_row_limit END,
		compression = CASE
			WHEN reset_options.compression
			THEN NULL ELSE o.compression END,
		compression_level = CASE
			WHEN reset_options.compression_level
			THEN NULL ELSE o.compression_level END,
		encode_effort = CASE
			WHEN reset_options.encode_effort
			THEN NULL ELSE o.encode_effort END,
		sort_by = CASE
			WHEN reset_options.sort_by
			THEN NULL ELSE o.sort_by END,
		sketch_columns = CASE
			WHEN reset_options.sketch_columns
			THEN NULL ELSE o.sketch_columns END
	WHERE o.regclass = table_name;
END;
$reset_options$;

COMMENT ON FUNCTION pgcolumnar.reset_options(regclass, bool, bool, bool, bool, bool, bool, bool)
	IS 'reset per-table columnar options to the instance defaults';

CREATE FUNCTION pgcolumnar.check_sketch_column(table_name regclass, col name)
	RETURNS void
	LANGUAGE C STABLE STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_check_sketch_column';

COMMENT ON FUNCTION pgcolumnar.check_sketch_column(regclass, name)
	IS 'raise 0A000 unless the column can carry a distinct-count sketch (#1309): an extended hash, and a deterministic collation';

/* ---------------------------------------------------------------------------
 * pgcolumnar.approx_count_distinct (#1309 phase 2)
 *
 * A HyperLogLog distinct count over the type's extended hash, with the same
 * 2048 registers and register rule as pgcolumnar.sketch. Its state is the
 * registers, serialized as bytea between parallel workers and combined by a
 * register-wise max. NULLs are not counted, as with count(DISTINCT).
 * ------------------------------------------------------------------------- */
CREATE FUNCTION pgcolumnar.approx_count_distinct_transfn(internal, anyelement)
	RETURNS internal
	LANGUAGE C PARALLEL SAFE
	AS 'MODULE_PATHNAME', 'pgcolumnar_acd_transfn';

CREATE FUNCTION pgcolumnar.approx_count_distinct_combinefn(internal, internal)
	RETURNS internal
	LANGUAGE C PARALLEL SAFE
	AS 'MODULE_PATHNAME', 'pgcolumnar_acd_combinefn';

CREATE FUNCTION pgcolumnar.approx_count_distinct_serialfn(internal)
	RETURNS bytea
	LANGUAGE C STRICT PARALLEL SAFE
	AS 'MODULE_PATHNAME', 'pgcolumnar_acd_serialfn';

CREATE FUNCTION pgcolumnar.approx_count_distinct_deserialfn(bytea, internal)
	RETURNS internal
	LANGUAGE C STRICT PARALLEL SAFE
	AS 'MODULE_PATHNAME', 'pgcolumnar_acd_deserialfn';

CREATE FUNCTION pgcolumnar.approx_count_distinct_finalfn(internal)
	RETURNS bigint
	LANGUAGE C PARALLEL SAFE
	AS 'MODULE_PATHNAME', 'pgcolumnar_acd_finalfn';

CREATE AGGREGATE pgcolumnar.approx_count_distinct(anyelement) (
	SFUNC = pgcolumnar.approx_count_distinct_transfn,
	STYPE = internal,
	FINALFUNC = pgcolumnar.approx_count_distinct_finalfn,
	COMBINEFUNC = pgcolumnar.approx_count_distinct_combinefn,
	SERIALFUNC = pgcolumnar.approx_count_distinct_serialfn,
	DESERIALFUNC = pgcolumnar.approx_count_distinct_deserialfn,
	PARALLEL = SAFE
);

COMMENT ON AGGREGATE pgcolumnar.approx_count_distinct(anyelement)
	IS 'approximate count of distinct non-NULL values: HyperLogLog, 2048 registers, standard error about 2.3% (#1309)';

/* ---------------------------------------------------------------------------
 * Storage-id lookup, statistics, and vacuum (spec 8.2)
 * ------------------------------------------------------------------------- */

CREATE FUNCTION pgcolumnar.get_storage_id(rel regclass)
	RETURNS bigint
	LANGUAGE C STABLE STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_relation_storageid';

COMMENT ON FUNCTION pgcolumnar.get_storage_id(regclass)
	IS 'storage id linking a columnar table to its metadata rows';

CREATE FUNCTION pgcolumnar.add_projection(
	rel regclass,
	name text,
	columns text[],
	sort_key text[] DEFAULT '{}')
	RETURNS void
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_add_projection';

COMMENT ON FUNCTION pgcolumnar.add_projection(regclass, text, text[], text[])
	IS 'declare a physical projection: a named column subset sorted on sort_key (gap 26)';

CREATE FUNCTION pgcolumnar.drop_projection(rel regclass, name text)
	RETURNS void
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_drop_projection';

COMMENT ON FUNCTION pgcolumnar.drop_projection(regclass, text)
	IS 'drop a declared projection and free its storage (gap 26)';

/*
 * The catalog reads of analyze and rebuild_projections, for a table's owner (#2561).
 *
 * Both functions run with the caller's rights, and the catalogs they read carry no
 * GRANT, so a table's owner who was not a superuser got 42501 on their own table.
 * The two functions stay at the caller's rights: what they do to the table itself,
 * analyze's read of each column and add_projection's build, is checked by core and
 * by add_projection against the caller. Only the catalog reads move into the two
 * SECURITY DEFINER helpers below. Each returns the rows of tables the calling role
 * owns, and nothing of any other table.
 *
 * SECURITY DEFINER on analyze itself would be a hole, not a fix. analyze reads each
 * column with a SELECT on the table, and that SELECT includes the table's
 * inheritance children. An owner may attach a foreign table as a child, on a
 * pgcolumnar_parquet server, naming a server file they may not read. Run as the
 * function's owner, that read reached the file, and its values landed in pg_stats.
 */

-- Whether the calling role owns the relation, judged before and, with take_lock,
-- again after ShareUpdateExclusiveLock. For the two helpers only.
CREATE FUNCTION pgcolumnar.caller_owns_table(rel regclass, take_lock boolean) RETURNS boolean
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_caller_owns_table';

REVOKE ALL ON FUNCTION pgcolumnar.caller_owns_table(regclass, boolean) FROM PUBLIC;

COMMENT ON FUNCTION pgcolumnar.caller_owns_table(regclass, boolean)
	IS 'whether the calling role owns the relation, judged before and, with take_lock, after its ShareUpdateExclusiveLock; for analyze_catalog and unbuilt_projections (#2561)';

/*
 * The declarations rebuild_projections builds: those with no projection behind
 * them, of the given table, or with no argument of every table the calling role
 * owns (#2561). Another role's table is left out without a message, so the caller
 * learns nothing of it, as core's database-wide ANALYZE leaves out a table the
 * caller may not analyze. A named table the caller does not own is refused.
 */
CREATE FUNCTION pgcolumnar.unbuilt_projections(rel regclass DEFAULT NULL)
	RETURNS TABLE (relation regclass, projection name, columns text[], sort_key text[])
	LANGUAGE plpgsql SECURITY DEFINER
	SET search_path = pg_catalog, pg_temp
	AS $$
BEGIN
	IF unbuilt_projections.rel IS NOT NULL
	   AND NOT pgcolumnar.caller_owns_table(unbuilt_projections.rel, false) THEN
		RAISE EXCEPTION USING
			ERRCODE = 'insufficient_privilege',
			MESSAGE = pg_catalog.format('must be owner of table %s', unbuilt_projections.rel);
	END IF;

	/*
	 * Forget a declaration whose relation is gone (#304). The drop hook removes
	 * these, so a current build does not make them. A database created by a
	 * build that did not clean up on drop still holds them, and one such row
	 * used to abort rebuild_projections for every other table in the database:
	 * the guard below resolves pd.rel, and resolving a dropped relation raises.
	 * Deleting them here makes an affected database repair itself, whoever calls.
	 */
	DELETE FROM pgcolumnar.projection_declaration pd
	 WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class c WHERE c.oid = pd.rel);

	/*
	 * The caller's own declarations first, MATERIALIZED, so get_storage_id, which
	 * takes a lock, never runs for a table the caller does not own (#568).
	 */
	RETURN QUERY
	WITH mine AS MATERIALIZED (
		SELECT pd.rel, pd.name, pd.columns, pd.sort_key
		  FROM pgcolumnar.projection_declaration pd
		 WHERE (unbuilt_projections.rel IS NULL OR pd.rel = unbuilt_projections.rel)
		   AND pgcolumnar.caller_owns_table(pd.rel, false))
	SELECT m.rel, m.name, m.columns, m.sort_key
	  FROM mine m
	 WHERE NOT EXISTS (
		   SELECT 1
			 FROM pgcolumnar.projection p
			WHERE p.storage_id = pgcolumnar.get_storage_id(m.rel)
			  AND p.name = m.name
			  AND p.projection_id > 0)
	 ORDER BY m.rel::text, m.name;
END;
$$;

COMMENT ON FUNCTION pgcolumnar.unbuilt_projections(regclass)
	IS 'the declared projections with no storage, of the given table or of every table the calling role owns; for rebuild_projections (#2561)';

/*
 * Materialize every declaration that has no projection behind it (#266).
 *
 * The case this exists for is a logical restore. pg_dump carries
 * pgcolumnar.projection_declaration and cannot carry the projection storage, so
 * a restored table has the declarations and none of the projections. This builds
 * them, and returns the number that it built.
 *
 * You can run it at any time. It does not act on a declaration that is already
 * materialized, so a second run builds nothing.
 */
CREATE FUNCTION pgcolumnar.rebuild_projections(rel regclass DEFAULT NULL)
	RETURNS integer
	LANGUAGE plpgsql
	SET search_path = pg_catalog, pg_temp
	AS $$
DECLARE
	d          record;
	rebuilt    integer := 0;
	virt       name;
BEGIN
	/*
	 * AT THE CALLER'S RIGHTS (#2561). unbuilt_projections reads the catalog as
	 * its owner and returns only the declarations of tables the caller owns: of
	 * rel, refusing a caller who does not own it, or with no argument of every
	 * such table. It also forgets a declaration whose relation is gone (#304).
	 * add_projection then judges the caller again, before and after its lock.
	 * Never make this SECURITY DEFINER: add_projection would judge the
	 * function's owner, a superuser, instead of the caller.
	 */
	FOR d IN
		SELECT u.relation AS rel, u.projection AS name, u.columns, u.sort_key
		  FROM pgcolumnar.unbuilt_projections(rebuild_projections.rel) u
	LOOP
		/*
		 * Skip a declaration naming a virtual generated column (#2494), with a
		 * WARNING, and go on to the rest. add_projection refuses one with 0A000,
		 * and a build before that recorded such declarations, which a dump then
		 * carries: raising here rebuilt nothing for any table after the restore.
		 * Asked of pg_attribute first rather than caught as 0A000, so no other
		 * feature_not_supported error is swallowed. On PostgreSQL 15 to 17 no
		 * column has attgenerated 'v', so this never matches there.
		 */
		SELECT a.attname INTO virt
		  FROM pg_catalog.pg_attribute a
		 WHERE a.attrelid = d.rel
		   AND a.attnum > 0
		   AND NOT a.attisdropped
		   AND a.attgenerated = 'v'
		   AND a.attname::text = ANY (d.columns || d.sort_key)
		 ORDER BY a.attnum
		 LIMIT 1;
		IF FOUND THEN
			RAISE WARNING USING
				ERRCODE = 'feature_not_supported',
				MESSAGE = pg_catalog.format(
					'could not rebuild projection "%s" on %s: column "%s" is a virtual generated column',
					d.name, d.rel, virt),
				DETAIL = 'pgcolumnar stores no data for a virtual generated column, so add_projection refuses one.',
				HINT = pg_catalog.format('Drop it with pgcolumnar.drop_projection(%L, %L).',
										 d.rel::text, d.name);
			CONTINUE;
		END IF;
		PERFORM pgcolumnar.add_projection(d.rel, d.name::text, d.columns, d.sort_key);
		rebuilt := rebuilt + 1;
	END LOOP;
	RETURN rebuilt;
END;
$$;

COMMENT ON FUNCTION pgcolumnar.rebuild_projections(regclass)
	IS 'materialize declared projections that have no storage, after a logical restore (#266)';

CREATE FUNCTION pgcolumnar.read_projection(rel regclass, name text)
	RETURNS SETOF text
	LANGUAGE C STABLE
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_read_projection';

COMMENT ON FUNCTION pgcolumnar.read_projection(regclass, text)
	IS 'read a projection''s stored columns (live rows), joined by | -- verification/debug (gap 26)';

CREATE FUNCTION pgcolumnar.reconstruct_via_projection(rel regclass, name text)
	RETURNS SETOF text
	LANGUAGE C STABLE
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_reconstruct_via_projection';

COMMENT ON FUNCTION pgcolumnar.reconstruct_via_projection(regclass, text)
	IS 'read all live rows via a projection, reconstructing non-covered columns from the base by row number (gap 26)';

-- #562: EXECUTE is granted to PUBLIC by CREATE FUNCTION, so without these the
-- C check below is the only boundary. Two layers on purpose: the C check is
-- what makes the functions safe, and this is what keeps an unprivileged role
-- from reaching them at all.
REVOKE ALL ON FUNCTION pgcolumnar.read_projection(regclass, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION pgcolumnar.reconstruct_via_projection(regclass, text) FROM PUBLIC;

CREATE FUNCTION pgcolumnar.require_caller_select(rel regclass) RETURNS void
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_require_caller_select';

REVOKE ALL ON FUNCTION pgcolumnar.require_caller_select(regclass) FROM PUBLIC;

COMMENT ON FUNCTION pgcolumnar.require_caller_select(regclass)
	IS 'raise unless the calling role may SELECT the relation; for SECURITY DEFINER callers (#560)';

-- SECURITY DEFINER, because this reads pgcolumnar's catalog tables and those
-- carry no GRANT, so a columnar table's own owner could not read the statistics
-- of the table they own. Granting SELECT on the catalog instead would publish
-- pgcolumnar.zone_map, which holds per-column minimum, maximum and sum for every
-- columnar table. That is actual column data and a far larger disclosure than
-- the usability defect it would fix.
--
-- Definer rights mean nothing else will refuse anyone, so the privilege check is
-- explicit and is the first statement. search_path is pinned because a definer
-- function must not resolve names through a caller-controlled path.
CREATE FUNCTION pgcolumnar.stats(
	rel regclass,
	OUT stripeid bigint,
	OUT fileoffset bigint,
	OUT rowcount bigint,
	OUT deletedrows bigint,
	OUT chunkcount integer,
	OUT datalength bigint)
	RETURNS SETOF record
	LANGUAGE plpgsql STABLE SECURITY DEFINER
	SET search_path = pg_catalog, pg_temp
	AS $stats$
DECLARE
	-- once, not per catalog row: in the filter of a sequential scan of the
	-- catalog the call runs for every row, and each call reads the table's
	-- first page (#1637)
	sid bigint;
BEGIN
	PERFORM pgcolumnar.require_caller_select(rel);
	sid := pgcolumnar.get_storage_id(rel);
	RETURN QUERY
	-- Native (PGCN v1) tables report one row per row group from the native
	-- catalog.
	SELECT rg.group_number,
		   rg.file_offset,
		   rg.row_count,
		   COALESCE((SELECT sum(rm.deleted_count)::bigint
					 FROM pgcolumnar.delete_vector rm
					 WHERE rm.storage_id = rg.storage_id
					   AND rm.group_number = rg.group_number), 0::bigint),
		   (SELECT count(DISTINCT zm.vector_index)::int
			FROM pgcolumnar.zone_map zm
			WHERE zm.storage_id = rg.storage_id
			  AND zm.group_number = rg.group_number
			  AND zm.vector_index >= 0),
		   rg.byte_length
	FROM pgcolumnar.row_group rg
	WHERE rg.storage_id = sid
	ORDER BY 1;
END;
$stats$;

COMMENT ON FUNCTION pgcolumnar.stats(regclass)
	IS 'per-row-group statistics for a columnar table';

/*
 * How much of an ordered layout is still ordered (#301).
 *
 * pgcolumnar.vacuum_sorted and pgcolumnar.cluster order the whole relation once.
 * They do not keep it ordered: rows inserted later append in insert order, so
 * the ordered run stays at the front and an unsorted tail grows behind it. This
 * reports the size of each part, so a DBA can decide when a re-sort is worth its
 * cost instead of guessing.
 *
 * The ordered run is every row group numbered within the range the rewrite left
 * in pgcolumnar.storage: from sorted_from to sorted_through inclusive. Groups
 * above it were written later. Groups below it belong to a writer that started
 * before the rewrite did and so were never ordered by it (#342); recording only
 * an upper bound counted those as ordered.
 *
 * The row counts are stored rows. Rows deleted but not yet reclaimed are still
 * stored, so they are still counted. pgcolumnar.stats reports the deleted count
 * per group for callers that need to subtract it.
 *
 * Limits to read before acting on the numbers:
 *
 * 1. The online pgcolumnar.recluster sets the mark only for the part of its
 *    output it can prove is one contiguous ordered run. It reorders under a lock
 *    that permits concurrent inserts, and a boundary can only mean "everything
 *    at or below this is ordered" if no other session's group is numbered below
 *    it. With no concurrent writer it records the whole relation. With one, it
 *    records the run up to the point the other session interrupted, which can be
 *    a small part of what it ordered, and reports the rest as decay. It errs
 *    toward reporting too much decay, never too little.
 *
 * 2. The mark says where an ordered run ended, not that the rows in it are still
 *    in that order. Nothing in the design can move a stored row, so the run
 *    holds its order; but an UPDATE writes the new row version at the end, which
 *    counts as appended, and the old version stays in the run until it is
 *    reclaimed.
 *
 * A relation that was never ordered reports no sorted groups, because a rewrite
 * always creates a new storage row and only an ordering rewrite sets the mark on
 * it. A relation with nothing written reports zeros.
 */
CREATE FUNCTION pgcolumnar.sort_status(
	rel regclass,
	OUT sort_key name[],
	OUT sorted_kind text,
	OUT total_groups bigint,
	OUT sorted_groups bigint,
	OUT appended_groups bigint,
	OUT sorted_rows bigint,
	OUT appended_rows bigint)
	RETURNS record
	-- SECURITY DEFINER, like stats() (#560): the body reads pgcolumnar's internal
	-- catalogs (storage, row_group, options), which carry no GRANT, so an
	-- invoker-rights function false-denied a table's own owner on their own table
	-- (#608). require_caller_select gates the REAL caller via GetOuterUserId(), so
	-- definer rights do not widen who may read a table's sort status. search_path
	-- is pinned as a definer function must.
	LANGUAGE plpgsql STABLE SECURITY DEFINER
	SET search_path = pg_catalog, pg_temp
	AS $sort_status$
DECLARE
	-- once, not per catalog row: in the filter of a sequential scan of the
	-- catalog the call runs for every row, and each call reads the table's
	-- first page (#1637)
	sid bigint;
BEGIN
	PERFORM pgcolumnar.require_caller_select(rel);
	sid := pgcolumnar.get_storage_id(rel);
	WITH s AS (
		SELECT st.storage_id, st.sorted_through, st.sorted_from
		FROM pgcolumnar.storage st
		WHERE st.storage_id = sid
	),
	g AS (
		-- A NULL mark means the storage was never ordered, so no group is in the
		-- run. Comparing against NULL would make every count NULL instead.
		--
		-- The run is a range, not everything below a boundary (#342). A group
		-- numbered below sorted_from was not written by the rewrite that set the
		-- mark: its stripe id was drawn before the rewrite's first, so it is a
		-- concurrent writer's group and is not ordered. sorted_from is NULL only
		-- for a mark written before this column existed, where the old
		-- everything-below reading is kept.
		SELECT rg.row_count,
			   (s.sorted_through IS NOT NULL
				AND rg.group_number <= s.sorted_through
				AND (s.sorted_from IS NULL
					 OR rg.group_number >= s.sorted_from)) AS in_run
		FROM pgcolumnar.row_group rg
		JOIN s ON rg.storage_id = s.storage_id
	)
	-- sort_key reports the ACTUAL clustering recorded by the last recluster
	-- (#415, storage.sorted_by), falling back to the declared options.sort_by
	-- when nothing has been reclustered yet. Before #415 this read only the
	-- declared key, so it was NULL on a table clustered but never declared.
	SELECT COALESCE(
			(SELECT st.sorted_by FROM pgcolumnar.storage st
			 WHERE st.storage_id = sid),
			(SELECT o.sort_by FROM pgcolumnar.options o WHERE o.regclass = rel)),
		   -- HOW that key is applied (#761). sort_key names the columns and says
		   -- nothing about whether they are sorted or laid on a Z-order curve,
		   -- and a Z-order over two or more columns is not a sort on any one of
		   -- them. The catalog has carried this since #758; pgcolumnar.storage
		   -- has no GRANT and is superuser-only, so a table's own owner could
		   -- read it nowhere. NULL when the storage was never ordered, or was
		   -- ordered before the column existed.
		   (SELECT st.sorted_kind FROM pgcolumnar.storage st
			WHERE st.storage_id = sid),
		   (SELECT count(*)::bigint FROM g),
		   (SELECT count(*)::bigint FROM g WHERE g.in_run),
		   (SELECT count(*)::bigint FROM g WHERE NOT g.in_run),
		   COALESCE((SELECT sum(g.row_count)::bigint FROM g WHERE g.in_run), 0::bigint),
		   COALESCE((SELECT sum(g.row_count)::bigint FROM g WHERE NOT g.in_run), 0::bigint)
	INTO sort_key, sorted_kind, total_groups, sorted_groups, appended_groups,
		 sorted_rows, appended_rows;
END;
$sort_status$;

COMMENT ON FUNCTION pgcolumnar.sort_status(regclass)
	IS 'how much of an ordered columnar table is still in its ordered run, and by what kind of ordering (#301, #761)';

CREATE FUNCTION pgcolumnar.expire(tablename regclass)
	RETURNS bigint
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_expire';

COMMENT ON FUNCTION pgcolumnar.expire(regclass)
	IS 'drop row groups whose rows are all older than the retention declared by set_options(ttl_column, ttl_interval), without rewriting them (#403)';

CREATE FUNCTION pgcolumnar.vacuum(tablename regclass, stripe_count int DEFAULT 0)
	RETURNS void
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_vacuum';

COMMENT ON FUNCTION pgcolumnar.vacuum(regclass, int)
	IS 'compact a columnar table by combining stripes and reclaiming deleted rows';

CREATE FUNCTION pgcolumnar.vacuum_sorted(
	tablename regclass,
	VARIADIC sort_columns name[])
	RETURNS void
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_vacuum_sorted';

COMMENT ON FUNCTION pgcolumnar.vacuum_sorted(regclass, name[])
	IS 'compact a columnar table, storing rows sorted ascending (NULLS LAST) on the given columns. With no columns, applies the table''s declared sort_by key from set_options (#288), like a bare CLUSTER re-applying a remembered index; errors if none is declared. Supports any btree-orderable column including text and numeric, unlike Z-order cluster(), which takes integer, date/time, boolean and floating-point columns only. One-shot: not auto-maintained.';

/*
 * One-argument form: apply the declared sort_by key (#288). A VARIADIC function
 * cannot be called cleanly with zero variadic arguments from an unknown literal
 * (vacuum_sorted('t') would not resolve), so this explicit overload gives a
 * clean bare-table call. It shares the C entry point, which uses PG_NARGS() to
 * detect the missing column list and fall back to the persisted key.
 */
CREATE FUNCTION pgcolumnar.vacuum_sorted(tablename regclass)
	RETURNS void
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_vacuum_sorted';

COMMENT ON FUNCTION pgcolumnar.vacuum_sorted(regclass)
	IS 'apply the table''s declared sort_by key from set_options (#288); errors if none is declared. Equivalent to a bare CLUSTER re-applying a remembered index.';

CREATE FUNCTION pgcolumnar.cluster(
	tablename regclass,
	VARIADIC columns name[])
	RETURNS void
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_cluster';

COMMENT ON FUNCTION pgcolumnar.cluster(regclass, name[])
	IS 'eager reorg: rewrite a columnar table with rows ordered by the Z-order space-filling curve over the given columns. Holds AccessExclusiveLock like CLUSTER/VACUUM FULL; the online incremental path is Phase F3';

CREATE FUNCTION pgcolumnar.cluster_hilbert(
	tablename regclass,
	VARIADIC columns name[])
	RETURNS void
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_cluster_hilbert';

COMMENT ON FUNCTION pgcolumnar.cluster_hilbert(regclass, name[])
	IS 'eager reorg on the Hilbert curve: as cluster(), but the rows are ordered by the Hilbert index over the given columns, which keeps neighbouring keys neighbouring in storage more tightly than Z-order does. Holds AccessExclusiveLock like CLUSTER/VACUUM FULL; the online counterpart is recluster_hilbert() (#889)';

CREATE FUNCTION pgcolumnar.compact(tablename regclass)
	RETURNS bigint
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_compact';

COMMENT ON FUNCTION pgcolumnar.compact(regclass)
	IS 'lazy online compaction: retire row groups that are fully deleted, dropping their metadata so scans skip them. Holds only ShareUpdateExclusiveLock (concurrent reads and writes). Returns the number of groups retired (Phase F3a)';

CREATE FUNCTION pgcolumnar.truncate(tablename regclass)
	RETURNS bigint
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_truncate';

COMMENT ON FUNCTION pgcolumnar.truncate(regclass)
	IS 'physical end-truncation: return trailing reclaimed blocks to the OS. Best-effort -- takes AccessExclusiveLock conditionally for the brief physical step and returns 0 without waiting if the table is busy. Only removes space freed before the oldest-xmin horizon. Gated by pgcolumnar.enable_end_truncation. Returns the number of blocks truncated (Phase F)';

CREATE FUNCTION pgcolumnar.compact_rewrite(
	tablename regclass,
	min_deleted_fraction float8 DEFAULT 0.2,
	max_groups int DEFAULT 0)
	RETURNS bigint
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_compact_rewrite';

COMMENT ON FUNCTION pgcolumnar.compact_rewrite(regclass, float8, int)
	IS 'lazy online space reclaim: rewrite partially-deleted row groups (deleted fraction >= min_deleted_fraction) to drop their dead rows, under ShareUpdateExclusiveLock (concurrent reads and writes). Returns the number of groups rewritten (Phase F3b)';

CREATE FUNCTION pgcolumnar.recluster(
	tablename regclass,
	VARIADIC columns name[])
	RETURNS bigint
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_recluster';

COMMENT ON FUNCTION pgcolumnar.recluster(regclass, name[])
	IS 'lazy online reclustering: re-establish global Z-order clustering over the given columns under ShareUpdateExclusiveLock (concurrent reads and writes), unlike the eager cluster() which holds AccessExclusiveLock. Returns the number of groups reclustered (Phase F3c)';

CREATE FUNCTION pgcolumnar.recluster_hilbert(
	tablename regclass,
	VARIADIC columns name[])
	RETURNS bigint
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_recluster_hilbert';

COMMENT ON FUNCTION pgcolumnar.recluster_hilbert(regclass, name[])
	IS 'lazy online reclustering on the Hilbert curve: as recluster(), but re-establishes Hilbert clustering over the given columns under ShareUpdateExclusiveLock (concurrent reads and writes). The curve is sticky -- plain recluster() maintains a Hilbert table rather than converting it, and naming this verb is how a Z-ordered table is switched (#889)';

CREATE FUNCTION pgcolumnar.export_arrow(rel regclass, path text,
										format text DEFAULT 'stream')
	RETURNS bigint
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_export_arrow';

COMMENT ON FUNCTION pgcolumnar.export_arrow(regclass, text, text)
	IS 'export a columnar table to an Arrow IPC stream file, or with format ''file'' to an Arrow IPC file (Feather v2); returns rows written (#2121)';

-- #1795 and #2116: one definition for the local and the server form. A server
-- writes a remote path with that pgcolumnar_parquet server's endpoint and region
-- and the caller's user mapping, as a foreign table of that server reads;
-- tier_partition writes through it. The server defaults to '' (none) and not to
-- NULL, so an explicit NULL server is still refused, and a positional third
-- argument still names a server: with a text parameter third, an unknown literal
-- would bind to it first. compression is none, snappy, gzip, zstd or lz4_raw;
-- compression_level applies to gzip (1 to 9) and zstd (1 to 22); dictionary lets
-- a column chunk be dictionary-encoded where that is smaller.
CREATE FUNCTION pgcolumnar.export_parquet(rel regclass, path text,
										  server name DEFAULT '',
										  compression text DEFAULT 'snappy',
										  compression_level integer DEFAULT NULL,
										  dictionary boolean DEFAULT true)
	RETURNS bigint
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_export_parquet';

COMMENT ON FUNCTION pgcolumnar.export_parquet(regclass, text, name, text, integer, boolean)
	IS 'export a columnar table to a Parquet file, compressed with the named codec (snappy by default) and dictionary-encoded where smaller (#2116), writing a remote path with the named pgcolumnar_parquet server and the caller''s user mapping when a server is given (#1795); returns rows written';

CREATE FUNCTION pgcolumnar.parallel_export_parquet(target regclass, path text,
												   workers int DEFAULT NULL,
												   compression text DEFAULT 'snappy',
												   compression_level integer DEFAULT NULL,
												   dictionary boolean DEFAULT true)
	RETURNS bigint
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_parallel_export_parquet';

COMMENT ON FUNCTION pgcolumnar.parallel_export_parquet(regclass, text, int, text, integer, boolean)
	IS 'parallel Parquet export using read-only background workers into a directory readable by pgcolumnar.read_parquet: a single columnar table split by row-group ranges, or a partitioned columnar table one file per partition, each part compressed and encoded as export_parquet does (#2116); returns rows written (#300)';

-- No SET search_path, like parallel_copy and import_parquet: it stores rows as
-- COPY FROM does, firing the target's triggers, and a trigger body resolves its
-- names through the caller's search_path, as it would under COPY.
CREATE FUNCTION pgcolumnar.import_arrow(rel regclass, path text)
	RETURNS bigint
	LANGUAGE C
	AS 'MODULE_PATHNAME', 'pgcolumnar_import_arrow';

COMMENT ON FUNCTION pgcolumnar.import_arrow(regclass, text)
	IS 'insert rows from an Arrow IPC stream or file, a local path or an object-store URL, into a columnar table; returns rows inserted (#2121)';

CREATE FUNCTION pgcolumnar.read_arrow(path text)
	RETURNS SETOF record
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_read_arrow';

COMMENT ON FUNCTION pgcolumnar.read_arrow(text)
	IS 'read an Arrow IPC stream or file, a local path or an object-store URL, in place as a set of rows; requires a column definition list bound to the file''s columns by position, e.g. SELECT * FROM pgcolumnar.read_arrow(path) AS t(id int, name text) (#2121)';

-- No SET search_path, like parallel_copy and import_arrow: it stores rows as
-- COPY FROM does, firing the target's triggers, and a trigger body resolves its
-- names through the caller's search_path, as it would under COPY.
CREATE FUNCTION pgcolumnar.import_parquet(rel regclass, path text)
	RETURNS bigint
	LANGUAGE C STRICT
	AS 'MODULE_PATHNAME', 'pgcolumnar_import_parquet';

COMMENT ON FUNCTION pgcolumnar.import_parquet(regclass, text)
	IS 'insert rows from a Parquet file, directory, or glob into a table; returns rows inserted (gap 27)';

CREATE FUNCTION pgcolumnar.parquet_schema(path text)
	RETURNS TABLE(column_name text, data_type text, nullable boolean, field_id integer)
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_parquet_schema';

COMMENT ON FUNCTION pgcolumnar.parquet_schema(text)
	IS 'report the columns of a Parquet file, one row per column read_parquet declares, and the PostgreSQL type each maps to: a list or struct under its own name, other nesting one row per leaf (#1893); for a directory or glob, of its first file; field_id is the SchemaElement field id Iceberg projects by, NULL when the writer emitted none (Phase G scan core, #388)';

CREATE FUNCTION pgcolumnar.read_parquet(path text)
	RETURNS SETOF record
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_read_parquet';

COMMENT ON FUNCTION pgcolumnar.read_parquet(text)
	IS 'read a Parquet file, directory, or glob in place as a set of rows; each column of the column definition list binds the file column of the same name, so any subset in any order, e.g. SELECT * FROM pgcolumnar.read_parquet(path) AS t(name text, id int) (Phase G, #2109)';

CREATE FUNCTION pgcolumnar.read_parquet(path text, field_ids integer[])
	RETURNS SETOF record
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_read_parquet';

COMMENT ON FUNCTION pgcolumnar.read_parquet(text, integer[])
	IS 'read a Parquet file by field id: output column i is bound to the file column whose Parquet field id equals field_ids[i], reading only those columns in that order, e.g. SELECT * FROM pgcolumnar.read_parquet(path, ARRAY[12,7]) AS t(c int, a int) (#388)';

CREATE FUNCTION pgcolumnar.read_parquet(path text, match_by text)
	RETURNS SETOF record
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_read_parquet_match';

COMMENT ON FUNCTION pgcolumnar.read_parquet(text, text)
	IS 'read a Parquet file, directory, or glob, binding the column definition list by match_by: name (the default), name_ci (ASCII letters without case) or position (every leaf column, in file order), e.g. SELECT * FROM pgcolumnar.read_parquet(path, match_by => ''position'') AS t(a int, b text) (#2109)';

CREATE FUNCTION pgcolumnar.read_parquet(path text, hive_partitioning boolean)
	RETURNS SETOF record
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_read_parquet';

COMMENT ON FUNCTION pgcolumnar.read_parquet(text, boolean)
	IS 'read a Parquet file, directory, or glob in place as a set of rows; with hive_partitioning true, a declared column whose name is a key=value directory below the path reads its value from the path (percent-decoded, __HIVE_DEFAULT_PARTITION__ as NULL), and the other columns bind by name, e.g. SELECT * FROM pgcolumnar.read_parquet(''/data/t/*/*.parquet'', hive_partitioning => true) AS t(id int, year int) (#2107)';

CREATE FUNCTION pgcolumnar.read_parquet(path text, match_by text, hive_partitioning boolean)
	RETURNS SETOF record
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_read_parquet_match';

COMMENT ON FUNCTION pgcolumnar.read_parquet(text, text, boolean)
	IS 'read a Parquet file, directory, or glob with both a match_by binding and hive_partitioning: the partition columns read from the path and the others bind as match_by says, e.g. SELECT * FROM pgcolumnar.read_parquet(''/data/t/*/*.parquet'', match_by => ''name_ci'', hive_partitioning => true) AS t(id int, year int) (#2107, #2109)';

CREATE FUNCTION pgcolumnar.read_avro_manifest(path text)
	RETURNS TABLE(status integer, content integer, file_path text,
				  file_format text, record_count bigint,
				  file_size_in_bytes bigint, partition text,
				  sequence_number bigint)
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_read_avro_manifest';

COMMENT ON FUNCTION pgcolumnar.read_avro_manifest(text)
	IS 'decode an Apache Iceberg Avro manifest file and report its data-file entries; the first step of Iceberg read support (#388)';

CREATE FUNCTION pgcolumnar.read_manifest_list(path text)
	RETURNS TABLE(manifest_path text, manifest_length bigint, content integer,
				  partition_spec_id integer, added_files_count integer,
				  existing_files_count integer, deleted_files_count integer,
				  added_rows_count bigint, existing_rows_count bigint,
				  deleted_rows_count bigint, sequence_number bigint,
				  min_sequence_number bigint, added_snapshot_id bigint)
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_read_manifest_list';

COMMENT ON FUNCTION pgcolumnar.read_manifest_list(text)
	IS 'decode an Apache Iceberg snapshot manifest-list Avro file and report the manifest files it points at (#388)';

CREATE FUNCTION pgcolumnar.iceberg_current_snapshot(metadata_path text)
	RETURNS TABLE(snapshot_id bigint, parent_snapshot_id bigint,
				  sequence_number bigint, timestamp_ms bigint, operation text,
				  manifest_list text, schema_id integer)
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_current_snapshot';

COMMENT ON FUNCTION pgcolumnar.iceberg_current_snapshot(text)
	IS 'read an Apache Iceberg table metadata.json and report its current snapshot (#388)';

CREATE FUNCTION pgcolumnar.iceberg_data_files(metadata_path text)
	RETURNS TABLE(file_path text, file_format text, record_count bigint,
				  partition text)
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_data_files';

COMMENT ON FUNCTION pgcolumnar.iceberg_data_files(text)
	IS 'list the live data files of an Apache Iceberg table current snapshot; refuses tables with delete files (#388)';

CREATE FUNCTION pgcolumnar.iceberg_scan(metadata_path text)
	RETURNS SETOF record
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_scan';

COMMENT ON FUNCTION pgcolumnar.iceberg_scan(text)
	IS 'read an Apache Iceberg table at its current snapshot; supply a column definition list, whose names resolve to the table schema field ids, e.g. SELECT * FROM pgcolumnar.iceberg_scan(path) AS t(id bigint, region text); applies position, equality, and deletion-vector deletes (#388)';

CREATE FUNCTION pgcolumnar.iceberg_rest_table_location(catalog_uri text,
													   namespace text,
													   table_name text)
	RETURNS text
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_rest_table_location';

COMMENT ON FUNCTION pgcolumnar.iceberg_rest_table_location(text, text, text)
	IS 'resolve the current metadata-location of a table named by an Iceberg REST catalog (catalog URI + namespace + table); the bearer token is read from the server environment variable PGCOLUMNAR_ICEBERG_REST_TOKEN, never a SQL argument (#388)';

CREATE FUNCTION pgcolumnar.iceberg_rest_scan(catalog_uri text,
											 namespace text,
											 table_name text)
	RETURNS SETOF record
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_rest_scan';

COMMENT ON FUNCTION pgcolumnar.iceberg_rest_scan(text, text, text)
	IS 'read a table named by an Iceberg REST catalog at its current snapshot; supply a column definition list, as for iceberg_scan; the metadata location is resolved through the catalog and read like any other Iceberg table (#388)';

CREATE FUNCTION pgcolumnar.iceberg_rest_namespaces(catalog_uri text)
	RETURNS SETOF text
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_rest_namespaces';

COMMENT ON FUNCTION pgcolumnar.iceberg_rest_namespaces(text)
	IS 'list the namespaces of an Iceberg REST catalog, one per row, multi-level namespaces dot-joined (#388)';

CREATE FUNCTION pgcolumnar.iceberg_rest_tables(catalog_uri text, namespace text)
	RETURNS SETOF text
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_rest_tables';

COMMENT ON FUNCTION pgcolumnar.iceberg_rest_tables(text, text)
	IS 'list the table names in a namespace of an Iceberg REST catalog, one per row (#388)';

-- #1865: the namespace as a text[] of levels, so a level may hold a dot. The
-- text forms above split their namespace on every dot.
CREATE FUNCTION pgcolumnar.iceberg_rest_table_location(catalog_uri text,
													   namespace text[],
													   table_name text)
	RETURNS text
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_rest_table_location_levels';

COMMENT ON FUNCTION pgcolumnar.iceberg_rest_table_location(text, text[], text)
	IS 'resolve the current metadata-location of a table named by an Iceberg REST catalog; the namespace is a text[] of levels, so a level may hold a dot (#1865)';

CREATE FUNCTION pgcolumnar.iceberg_rest_scan(catalog_uri text,
											 namespace text[],
											 table_name text)
	RETURNS SETOF record
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_rest_scan_levels';

COMMENT ON FUNCTION pgcolumnar.iceberg_rest_scan(text, text[], text)
	IS 'read a table named by an Iceberg REST catalog at its current snapshot; the namespace is a text[] of levels, so a level may hold a dot; supply a column definition list (#1865)';

-- #2113: Iceberg time travel. Each read function gains three typed overloads
-- whose last argument selects the snapshot: snapshot_id bigint, as_of
-- timestamptz (the snapshot-log entry current at that time) or ref text (a
-- branch or tag). Overloads rather than one defaulted form, so the existing
-- forms are untouched and no call to them becomes ambiguous. Not STRICT: a NULL
-- path returns zero rows, as the STRICT forms do, and a NULL selector is
-- refused with 22004. iceberg_snapshots and iceberg_refs list what a selector
-- can name.
CREATE FUNCTION pgcolumnar.iceberg_scan(metadata_path text, snapshot_id bigint)
	RETURNS SETOF record
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_scan_snapshot_id';

COMMENT ON FUNCTION pgcolumnar.iceberg_scan(text, bigint)
	IS 'read an Apache Iceberg table at the snapshot with this id, binding columns through that snapshot''s schema; supply a column definition list (#2113)';

CREATE FUNCTION pgcolumnar.iceberg_scan(metadata_path text, as_of timestamptz)
	RETURNS SETOF record
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_scan_as_of';

COMMENT ON FUNCTION pgcolumnar.iceberg_scan(text, timestamptz)
	IS 'read an Apache Iceberg table as it was at a point in time: the snapshot-log entry with the greatest timestamp at or before as_of, through that snapshot''s schema; supply a column definition list (#2113)';

CREATE FUNCTION pgcolumnar.iceberg_scan(metadata_path text, ref text)
	RETURNS SETOF record
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_scan_ref';

COMMENT ON FUNCTION pgcolumnar.iceberg_scan(text, text)
	IS 'read an Apache Iceberg table at a branch or tag: a tag reads through its snapshot''s schema, a branch (main included) through the current schema; supply a column definition list (#2113)';

CREATE FUNCTION pgcolumnar.iceberg_data_files(metadata_path text, snapshot_id bigint)
	RETURNS TABLE (file_path text, file_format text, record_count bigint, partition text)
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_data_files_snapshot_id';

COMMENT ON FUNCTION pgcolumnar.iceberg_data_files(text, bigint)
	IS 'list the live data files of the Apache Iceberg snapshot with this id; refuses a snapshot with delete files (#2113)';

CREATE FUNCTION pgcolumnar.iceberg_data_files(metadata_path text, as_of timestamptz)
	RETURNS TABLE (file_path text, file_format text, record_count bigint, partition text)
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_data_files_as_of';

COMMENT ON FUNCTION pgcolumnar.iceberg_data_files(text, timestamptz)
	IS 'list the live data files of the Apache Iceberg snapshot current at as_of; refuses a snapshot with delete files (#2113)';

CREATE FUNCTION pgcolumnar.iceberg_data_files(metadata_path text, ref text)
	RETURNS TABLE (file_path text, file_format text, record_count bigint, partition text)
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_data_files_ref';

COMMENT ON FUNCTION pgcolumnar.iceberg_data_files(text, text)
	IS 'list the live data files of the Apache Iceberg snapshot a branch or tag points at; refuses a snapshot with delete files (#2113)';

CREATE FUNCTION pgcolumnar.iceberg_rest_scan(catalog_uri text, namespace text,
											 table_name text, snapshot_id bigint)
	RETURNS SETOF record
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_rest_scan_snapshot_id';

COMMENT ON FUNCTION pgcolumnar.iceberg_rest_scan(text, text, text, bigint)
	IS 'read a table named by an Iceberg REST catalog at the snapshot with this id; supply a column definition list (#2113)';

CREATE FUNCTION pgcolumnar.iceberg_rest_scan(catalog_uri text, namespace text,
											 table_name text, as_of timestamptz)
	RETURNS SETOF record
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_rest_scan_as_of';

COMMENT ON FUNCTION pgcolumnar.iceberg_rest_scan(text, text, text, timestamptz)
	IS 'read a table named by an Iceberg REST catalog as it was at a point in time; supply a column definition list (#2113)';

CREATE FUNCTION pgcolumnar.iceberg_rest_scan(catalog_uri text, namespace text,
											 table_name text, ref text)
	RETURNS SETOF record
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_rest_scan_ref';

COMMENT ON FUNCTION pgcolumnar.iceberg_rest_scan(text, text, text, text)
	IS 'read a table named by an Iceberg REST catalog at a branch or tag; supply a column definition list (#2113)';

CREATE FUNCTION pgcolumnar.iceberg_rest_scan(catalog_uri text, namespace text[],
											 table_name text, snapshot_id bigint)
	RETURNS SETOF record
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_rest_scan_levels_snapshot_id';

COMMENT ON FUNCTION pgcolumnar.iceberg_rest_scan(text, text[], text, bigint)
	IS 'read a table named by an Iceberg REST catalog at the snapshot with this id; the namespace is a text[] of levels; supply a column definition list (#2113)';

CREATE FUNCTION pgcolumnar.iceberg_rest_scan(catalog_uri text, namespace text[],
											 table_name text, as_of timestamptz)
	RETURNS SETOF record
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_rest_scan_levels_as_of';

COMMENT ON FUNCTION pgcolumnar.iceberg_rest_scan(text, text[], text, timestamptz)
	IS 'read a table named by an Iceberg REST catalog as it was at a point in time; the namespace is a text[] of levels; supply a column definition list (#2113)';

CREATE FUNCTION pgcolumnar.iceberg_rest_scan(catalog_uri text, namespace text[],
											 table_name text, ref text)
	RETURNS SETOF record
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_rest_scan_levels_ref';

COMMENT ON FUNCTION pgcolumnar.iceberg_rest_scan(text, text[], text, text)
	IS 'read a table named by an Iceberg REST catalog at a branch or tag; the namespace is a text[] of levels; supply a column definition list (#2113)';

CREATE FUNCTION pgcolumnar.iceberg_snapshots(metadata_path text)
	RETURNS TABLE (snapshot_id bigint, parent_snapshot_id bigint,
				   sequence_number bigint, timestamp_ms bigint, operation text,
				   manifest_list text, schema_id integer, is_current boolean,
				   in_snapshot_log boolean)
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_snapshots';

COMMENT ON FUNCTION pgcolumnar.iceberg_snapshots(text)
	IS 'list every snapshot of an Apache Iceberg table, with whether it is current and whether snapshot-log names it (an as_of read only reaches a snapshot in the log) (#2113)';

CREATE FUNCTION pgcolumnar.iceberg_refs(metadata_path text)
	RETURNS TABLE (name text, type text, snapshot_id bigint,
				   max_ref_age_ms bigint, min_snapshots_to_keep integer,
				   max_snapshot_age_ms bigint)
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_refs';

COMMENT ON FUNCTION pgcolumnar.iceberg_refs(text)
	IS 'list the branches and tags of an Apache Iceberg table; main is synthesized from current-snapshot-id when the metadata has no main ref (#2113)';

CREATE FUNCTION pgcolumnar.iceberg_rest_namespace_levels(catalog_uri text)
	RETURNS SETOF text[]
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_rest_namespace_levels';

COMMENT ON FUNCTION pgcolumnar.iceberg_rest_namespace_levels(text)
	IS 'list the namespaces of an Iceberg REST catalog, one per row, each as a text[] of its levels; a row passes back as the namespace argument of the other iceberg_rest_* functions, except a row with a level that holds the catalog''s namespace separator, which they refuse with 22023 (#1865)';

CREATE FUNCTION pgcolumnar.iceberg_rest_tables(catalog_uri text, namespace text[])
	RETURNS SETOF text
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_rest_tables_levels';

COMMENT ON FUNCTION pgcolumnar.iceberg_rest_tables(text, text[])
	IS 'list the table names in a namespace of an Iceberg REST catalog, one per row; the namespace is a text[] of levels, so a level may hold a dot (#1865)';

/* ---------------------------------------------------------------------------
 * Parquet foreign-data wrapper (Phase G)
 *
 * A foreign table over a Parquet file, a directory of *.parquet files, or a glob
 * pattern, read as one relation; its column definitions are bound against every
 * file by position, like read_parquet's column list. Usage:
 *   CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet;
 *   CREATE FOREIGN TABLE ft (id int, name text) SERVER pq
 *       OPTIONS (path '/data/f.parquet');
 * ------------------------------------------------------------------------- */

CREATE FUNCTION pgcolumnar.parquet_fdw_handler()
	RETURNS fdw_handler
	LANGUAGE C
	AS 'MODULE_PATHNAME', 'pgcolumnar_parquet_fdw_handler';

CREATE FUNCTION pgcolumnar.parquet_fdw_validator(text[], oid)
	RETURNS void
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_parquet_fdw_validator';

CREATE FOREIGN DATA WRAPPER pgcolumnar_parquet
	HANDLER pgcolumnar.parquet_fdw_handler
	VALIDATOR pgcolumnar.parquet_fdw_validator;

COMMENT ON FOREIGN DATA WRAPPER pgcolumnar_parquet
	IS 'read a Parquet file, directory, or glob as a foreign table; table option: path (Phase G)';

CREATE FUNCTION pgcolumnar.iceberg_fdw_handler()
	RETURNS fdw_handler
	LANGUAGE C
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_fdw_handler';

CREATE FUNCTION pgcolumnar.iceberg_fdw_validator(text[], oid)
	RETURNS void
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_fdw_validator';

CREATE FOREIGN DATA WRAPPER pgcolumnar_iceberg
	HANDLER pgcolumnar.iceberg_fdw_handler
	VALIDATOR pgcolumnar.iceberg_fdw_validator;

COMMENT ON FOREIGN DATA WRAPPER pgcolumnar_iceberg
	IS 'read an Apache Iceberg table as a foreign table, pruning data files by a predicate on an identity-partition column; table option: metadata_path (#388)';

CREATE FUNCTION pgcolumnar.iceberg_catalog_fdw_validator(text[], oid)
	RETURNS void
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_iceberg_catalog_validator';

-- Validator-only wrapper (no HANDLER): a REST catalog creates no foreign tables.
-- A SERVER under it holds catalog_uri; a USER MAPPING holds the per-role token.
CREATE FOREIGN DATA WRAPPER pgcolumnar_iceberg_catalog
	VALIDATOR pgcolumnar.iceberg_catalog_fdw_validator;

COMMENT ON FOREIGN DATA WRAPPER pgcolumnar_iceberg_catalog
	IS 'name an Iceberg REST catalog: a SERVER holds catalog_uri, a USER MAPPING holds the bearer token; the iceberg_rest_* functions accept a server name in place of a catalog URI (#656)';

CREATE FUNCTION pgcolumnar.vm_selftest(rel regclass, blk int)
	RETURNS boolean
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_vm_selftest';

COMMENT ON FUNCTION pgcolumnar.vm_selftest(regclass, int)
	IS 'gap 28 phase-1 self-test: set a VM-fork all-visible bit and read it back';

CREATE FUNCTION pgcolumnar.vm_is_visible(rel regclass, blk int)
	RETURNS boolean
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_vm_is_visible';

COMMENT ON FUNCTION pgcolumnar.vm_is_visible(regclass, int)
	IS 'gap 28: is the synthetic block marked all-visible in the VM fork?';

-- These two are phase-1 self-test helpers, not user API. CREATE FUNCTION grants
-- EXECUTE to PUBLIC, which put a visibility-map write behind nothing but USAGE on
-- this schema -- and the documented maintenance API lives in the same schema, so
-- any deployment exposing that also exposed these (#558). The C code checks
-- ownership as well; this REVOKE is the second layer, not the only one.
REVOKE ALL ON FUNCTION pgcolumnar.vm_selftest(regclass, int) FROM PUBLIC;
REVOKE ALL ON FUNCTION pgcolumnar.vm_is_visible(regclass, int) FROM PUBLIC;

CREATE FUNCTION pgcolumnar.vacuum_full(
	schema name DEFAULT 'public',
	sleep_time real DEFAULT 0.0,
	stripe_count int DEFAULT 0)
	RETURNS void
	LANGUAGE plpgsql
	SET search_path = pg_catalog, pg_temp
	AS $vacuum_full$
DECLARE
	r record;
BEGIN
	FOR r IN
		SELECT c.oid AS reloid
		FROM pg_class c
		JOIN pg_am a ON a.oid = c.relam
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE a.amname = 'pgcolumnar'
		  AND c.relkind = 'r'
		  AND n.nspname = vacuum_full.schema
	LOOP
		PERFORM pgcolumnar.vacuum(r.reloid::regclass, stripe_count);
		IF sleep_time > 0 THEN
			PERFORM pg_sleep(sleep_time);
		END IF;
	END LOOP;
END;
$vacuum_full$;

COMMENT ON FUNCTION pgcolumnar.vacuum_full(name, real, int)
	IS 'compact every columnar table in a schema';

-- ---------------------------------------------------------------------------
-- Parallel bulk ingest (#300). Phase 1: the file range splitter. Given a
-- server-side file and a worker count, return workers+1 ascending byte offsets
-- that partition the file into that many line-aligned ranges, so a parallel load
-- can hand range [off[i], off[i+1]) to worker i. The ranges are record-aligned
-- for COPY *text* format only (a raw newline always ends a text record); they are
-- NOT safe for CSV, whose quoted fields may contain literal newlines. `workers` is
-- capped internally so a huge value cannot allocate unbounded memory.
-- ---------------------------------------------------------------------------
CREATE FUNCTION pgcolumnar.file_split_offsets(path text, workers int)
	RETURNS bigint[]
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_file_split_offsets';

COMMENT ON FUNCTION pgcolumnar.file_split_offsets(text, int)
	IS 'byte offsets that split a COPY text-format file into N record-aligned ranges (#300)';

-- Parallel bulk ingest: atomically load a server-side COPY text-format file into a
-- RANGE-partitioned columnar table across N background workers. Each worker loads a
-- DISTINCT set of partitions (distinct storage), the only shape pgColumnar allows a
-- parallel AND atomic bulk load: concurrent writers to one non-partitioned table
-- serialize on the per-storage write lock and, under two-phase commit, deadlock
-- (single-table parallel load is a planned columnar-core enhancement). Loaders
-- PREPARE; a coordinator background worker COMMIT PREPAREDs them all, or ROLLBACK
-- PREPAREDs on any failure. Returns rows loaded. The target is either a single
-- columnar table (workers write its one storage concurrently) or a RANGE-partitioned
-- table (each worker loads a distinct partition; requires a single-column
-- numeric/date-time key, no DEFAULT partition, and the file sorted ascending by that
-- key). max_prepared_transactions >= workers. workers => NULL derives a default from
-- max_parallel_workers.
--
-- The COPY options (#2110) mirror COPY FROM's: format ('text' or 'csv'), header
-- (true, false, 'match', or on PG 19 a line count), delimiter, quote, escape,
-- null_string (COPY's NULL), force_not_null, force_null and encoding. NULL means
-- COPY's default. Each worker runs core COPY with them; only the first worker's
-- range holds the header, and only it skips it. In CSV the file is split at record
-- boundaries found by one pass that follows quotes as COPY does, so a quoted field
-- holding newlines is never cut. A partitioned target takes text format with the
-- default delimiter and NULL string and no header only.
--
-- Two behaviors to know: (1) the load commits in background workers, INDEPENDENTLY
-- of the calling transaction, so its rows survive a subsequent ROLLBACK of the
-- caller -- treat the call like a COMMIT. (2) Do not call it while the calling
-- transaction holds a lock on the target (e.g. after LOCK TABLE or a write to it):
-- the loaders would block on that lock and the wait is invisible to the deadlock
-- detector. See design/PARALLEL_COPY_PLAN.md.
-- No SET search_path, like import_arrow and import_parquet: it stores rows as
-- COPY FROM does, firing the target's triggers, and a trigger body resolves its
-- names through the caller's search_path, as it would under COPY.
CREATE FUNCTION pgcolumnar.parallel_copy(target regclass, filename text,
										 workers int DEFAULT NULL,
										 dedup boolean DEFAULT false,
										 format text DEFAULT NULL,
										 header "any" DEFAULT NULL,
										 delimiter text DEFAULT NULL,
										 quote text DEFAULT NULL,
										 escape text DEFAULT NULL,
										 null_string text DEFAULT NULL,
										 force_not_null text[] DEFAULT NULL,
										 force_null text[] DEFAULT NULL,
										 encoding text DEFAULT NULL)
	RETURNS bigint
	LANGUAGE C
	AS 'MODULE_PATHNAME', 'pgcolumnar_parallel_copy';

COMMENT ON FUNCTION pgcolumnar.parallel_copy(regclass, text, int, boolean, text, "any", text, text, text, text, text[], text[], text)
	IS 'atomic parallel bulk load of a COPY text or CSV file, with COPY''s options (#2110), into a columnar table using background workers: a single columnar table (any row order), or a RANGE-partitioned columnar table sorted by the partition key with one distinct partition set per worker (#300). With dedup, a file already loaded into this table is refused rather than loaded twice (#403)';

/*
 * analyze's catalog reads, for the table's owner (#2561): the table's storage id,
 * NULL when it has none, and the columns that have zone maps, that is, that have
 * been written. SECURITY DEFINER so that the owner may read pgcolumnar.storage and
 * pgcolumnar.zone_map, which carry no GRANT; analyze itself stays at the caller's
 * rights (see unbuilt_projections). The caller is judged before and after the
 * table's ShareUpdateExclusiveLock, the lock ANALYZE takes.
 */
CREATE FUNCTION pgcolumnar.analyze_catalog(rel regclass, OUT storage_id bigint, OUT written_columns smallint[])
	LANGUAGE plpgsql SECURITY DEFINER
	SET search_path = pg_catalog, pg_temp
	AS $$
BEGIN
	IF NOT pgcolumnar.caller_owns_table(analyze_catalog.rel, true) THEN
		RAISE EXCEPTION USING
			ERRCODE = 'insufficient_privilege',
			MESSAGE = pg_catalog.format('must be owner of table %s', analyze_catalog.rel);
	END IF;

	/*
	 * THROUGH THE METAPAGE, NOT relation_oid (#1276). relation_oid is not unique
	 * in pgcolumnar.storage: a covering projection gets its own row carrying the
	 * base table's relation_oid, and a projection narrower than its base then
	 * failed the zone-map test below for the columns it does not carry.
	 * get_storage_id also refuses a partitioned table and one that is not
	 * columnar, and its SELECT check judges this function's owner: the owner
	 * test above is what judges the caller.
	 */
	SELECT s.storage_id INTO analyze_catalog.storage_id
	  FROM pgcolumnar.storage s
	 WHERE s.storage_id = pgcolumnar.get_storage_id(analyze_catalog.rel);

	IF analyze_catalog.storage_id IS NULL THEN
		RETURN;
	END IF;

	/*
	 * column_index is the 0-based attribute position. attnum is stable across a
	 * dropped column, so attnum - 1 keeps pointing at the same column after a
	 * DROP COLUMN. An empty array, never NULL, when no live column has a zone
	 * map: a table whose only written column was dropped has none.
	 */
	SELECT coalesce(pg_catalog.array_agg(a.attnum ORDER BY a.attnum), '{}') INTO analyze_catalog.written_columns
	  FROM pg_catalog.pg_attribute a
	 WHERE a.attrelid = analyze_catalog.rel AND a.attnum > 0 AND NOT a.attisdropped
	   AND EXISTS (SELECT 1
					 FROM pgcolumnar.zone_map z
					WHERE z.storage_id = analyze_catalog.storage_id
					  AND z.column_index = a.attnum - 1
					  AND z.vector_index = -1);
END;
$$;

COMMENT ON FUNCTION pgcolumnar.analyze_catalog(regclass)
	IS 'the table''s storage id and the columns that have zone maps, for the table''s owner; for analyze (#2561)';

/*
 * Per-column statistics without reading the whole table (#414).
 *
 * Core ANALYZE decodes essentially the entire table. It samples a fixed 30,000
 * rows, and on a table of any size those rows fall in every row group, so every
 * group is decoded for every column. Measured on 3M rows x 20 columns, 1237 MB,
 * serial: ANALYZE costs 6,302 ms against 7,680 ms to decode all nineteen text
 * columns outright, while decoding just one column costs 268 ms.
 *
 * That cannot be recovered inside the table-AM callbacks, which is why this is a
 * function. acquire_sample_rows copies whole tuples (ExecCopySlotHeapTuple), so
 * the AM cannot decline to produce columns core is about to copy: ANALYZE of one
 * named column costs 6,073 ms against 6,302 ms for all twenty, a 6% saving. Nor
 * is there slack in which groups the sample touches -- at a tenth the
 * chunk_group_row_limit the cost was unchanged, because a fixed-size sample
 * touches proportionally more groups when they are smaller.
 *
 * Core ANALYZE remains the correctness path and is what autovacuum runs. This is
 * an opt-in accelerator for wide tables and, like pgcolumnar.vacuum(), nothing
 * schedules it: see #415.
 *
 * Collected so far, all of it exact rather than sampled, and all of it from ONE
 * read of the column: null_frac, n_distinct, the most-common values with their
 * frequencies, and a histogram of what remains once those are excluded.
 *
 * One read is the property that matters, not merely the source of each number.
 * null_frac came from the zone maps until #485, which was cheaper and was wrong
 * after a DELETE, because those counts describe what was written. Taking it from
 * the same read as the rest is what makes every statistic here describe one
 * population, which is the identity the planner's selectivity arithmetic needs.
 *
 * "Exact" is the whole difference and it is not a refinement of core's numbers.
 * Core samples 30,000 rows, so a value held by one row in 500,000 is missed
 * entirely and every range estimate above the sampled maximum collapses; a
 * frequency is right to about three digits rather than exactly. Reading the
 * column removes the sampling error rather than reducing it -- which is also why
 * core's own significance filter for the most-common list does not apply here,
 * as analyze_mcv_list() says itself at analyze.c:2995.
 */
CREATE FUNCTION pgcolumnar.analyze(rel regclass, columns text[] DEFAULT NULL)
	RETURNS void
	LANGUAGE plpgsql
	SET search_path = pg_catalog, pg_temp
	SET row_security = off
	AS $$
DECLARE
	sid        bigint;
	written    smallint[];	/* the columns with zone maps, from analyze_catalog */
	att        record;
	nullfrac   double precision;
	ndistinct  bigint;
	totalrows  bigint;
	ndstat     double precision;
	hist       text;
	mcvvals    text;
	mcvfreqs   real[];
	orderable  boolean;
	nmcv       integer;
	nremaining bigint;
	nullcount  bigint;	/* live rows with no value, from the same read */
	nonnull    bigint;	/* rows with a value, from the aggregation below */
	mcvrows    bigint;	/* of those, the rows the MCV list holds */
	nv         bigint;	/* the population the histogram is placed over */
	nfrac      integer;
	-- The per-column target, resolved inside the loop. attstattarget is NULL when
	-- the column has never been given one, and core reads that as "use the global
	-- default" (analyze.c:1065 with :1897). A zero means do not collect at all.
	deftarget  integer := current_setting('default_statistics_target')::integer;
	nbuckets   integer;
	seen       integer := 0;
	disabled   integer := 0;
	unknown    text;
	schname    text;
	relnm      text;
BEGIN
	/*
	 * Writing statistics uses pg_restore_attribute_stats, which core added in
	 * 18. On 15 to 17 this would mean writing pg_statistic directly, and the
	 * risk there is in the values rather than the insert: stavalues is anyarray
	 * and must carry the column's element type, typmod and collation; staop must
	 * be the right operator for the stakind; stadistinct has a sign convention
	 * that is easy to invert. Each of those produces plausible wrong estimates
	 * rather than an error. Refuse clearly instead of failing obscurely inside
	 * the call below.
	 */
	IF current_setting('server_version_num')::int < 180000 THEN
		RAISE EXCEPTION 'pgcolumnar.analyze() requires PostgreSQL 18 or later'
			USING DETAIL = 'it writes statistics through pg_restore_attribute_stats, which older majors do not have',
				  HINT = 'use ANALYZE on this server';
	END IF;

	/*
	 * pg_restore_attribute_stats identifies the column by schema and relation
	 * NAME, not by regclass, and rejects a null schemaname. Resolve both from the
	 * oid once rather than per column.
	 */
	SELECT n.nspname, c.relname INTO schname, relnm
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.oid = rel;

	/*
	 * AT THE CALLER'S RIGHTS, AND IT MUST STAY SO (#2561). The catalog reads are
	 * analyze_catalog's, a SECURITY DEFINER helper that refuses a caller who does
	 * not own rel and returns only rel's storage id and written columns. The
	 * reads of the table below are the caller's, and so is the statistics write.
	 * Those reads include the table's inheritance children, and an owner may
	 * attach a foreign table as a child, naming a server file on a
	 * pgcolumnar_parquet server. As the caller, reading it needs what a direct
	 * SELECT needs. As the function's owner, a superuser, it reached the file and
	 * put its values in pg_stats: SECURITY DEFINER here would be that hole.
	 *
	 * ROW SECURITY OFF, so a policy never filters the read (#2565 review B1).
	 * Statistics describe the whole table, and the planner uses them for every
	 * role. Under FORCE ROW LEVEL SECURITY the owner's read went through the
	 * policy, and analyze stored statistics of the rows the policy showed, with
	 * no message. With row_security off core refuses that read with 42501
	 * instead. A superuser, and an owner whose policy is not forced, bypass the
	 * policy and read every row, as core ANALYZE does.
	 */
	SELECT c.storage_id, c.written_columns INTO sid, written
		FROM pgcolumnar.analyze_catalog(rel) c;

	IF sid IS NULL THEN
		RAISE EXCEPTION 'pgcolumnar.analyze(): % has no columnar storage', rel::text
			USING HINT = 'this function only applies to pgcolumnar tables that have been written to';
	END IF;

	/*
	 * A named column that does not exist is a caller error, not a no-op. Silently
	 * collecting nothing is the failure mode that looks exactly like success.
	 */
	IF columns IS NOT NULL THEN
		SELECT c INTO unknown
			FROM unnest(columns) AS c
			WHERE NOT EXISTS (
				SELECT 1 FROM pg_attribute a
					WHERE a.attrelid = rel AND a.attname = c
					  AND a.attnum > 0 AND NOT a.attisdropped)
			LIMIT 1;
		IF unknown IS NOT NULL THEN
			RAISE EXCEPTION 'pgcolumnar.analyze(): column "%" does not exist in %',
				unknown, rel::text;
		END IF;
	END IF;

	FOR att IN
		SELECT a.attname, a.attnum, a.atttypid, a.attstattarget
			FROM pg_attribute a
			WHERE a.attrelid = rel AND a.attnum > 0 AND NOT a.attisdropped
			  AND (columns IS NULL OR a.attname = ANY (columns))
			ORDER BY a.attnum
	LOOP
		/*
		 * The per-column statistics target, which is core's rule and not the
		 * global setting:
		 *
		 *     attstattarget = isnull ? -1 : DatumGetInt16(dat);   analyze.c:1065
		 *     if (attstattarget == 0) return NULL;                        :1070
		 *     if (stats->attstattarget < 0)                               :1897
		 *         stats->attstattarget = default_statistics_target;
		 *
		 * Zero means the DBA turned this column off, and honouring it is not
		 * optional: writing statistics for such a column overrides an explicit
		 * instruction and hands the planner numbers somebody disabled. Reading
		 * the global default for every column, as this function did, ignored
		 * ALTER TABLE ... SET STATISTICS entirely.
		 */
		IF att.attstattarget = 0 THEN
			disabled := disabled + 1;
			CONTINUE;
		END IF;
		nbuckets := coalesce(att.attstattarget, deftarget);
		/*
		 * Has this column been written yet? The zone maps answer that and
		 * nothing else here.
		 *
		 * They used to answer null_frac as well --
		 * sum(null_count) / sum(value_count + null_count) -- and that was wrong
		 * after a DELETE. Those counts describe what was WRITTEN; deleting a row
		 * marks it dead without rewriting them, so the denominator keeps counting
		 * rows the table no longer holds. On 1,000 rows with 100 nulls, deleting
		 * the 301 rows holding one value leaves a true null_frac of 0.1431 and a
		 * zone-map null_frac of 0.1000, a 30% understatement that VACUUM does not
		 * heal. Worse than the size of the error: null_frac came from the zone
		 * maps while the most-common-value frequencies came from count(*), so the
		 * two were normalised against different populations and
		 * null_frac + sum(mcv_freqs) + rest = 1 -- the identity the planner's
		 * selectivity arithmetic rests on -- silently stopped holding.
		 *
		 * So the fraction is taken from the same read as everything else below,
		 * and the zone maps keep only the job they can still do exactly: telling
		 * us whether there are any row groups at all.
		 *
		 * column_index is the 0-based attribute position. attnum is stable
		 * across a dropped column, so attnum - 1 keeps pointing at the same
		 * column after a DROP COLUMN.
		 */
		CONTINUE WHEN NOT coalesce(att.attnum = ANY (written), false);	/* no zone map rows: nothing exact to say */

		/*
		 * n_distinct, the row count and the null count, by reading this column
		 * and nothing else. This is the whole point of the function: on the
		 * 3M x 20 fixture a projected single-column read costs 268 ms where
		 * core's whole-table sample costs 6,302 ms, because core's fixed
		 * 30,000-row sample lands in every row group and so decodes every column
		 * of the table.
		 *
		 * count(DISTINCT) ignores NULLs, which is what n_distinct means. The
		 * null count comes from the same scan so that it cannot disagree with the
		 * denominator the frequencies below are divided by.
		 */
		EXECUTE format('SELECT count(DISTINCT %I)::bigint, count(*)::bigint,'
					   '       count(*) FILTER (WHERE %I IS NULL)::bigint'
					   '  FROM %I.%I',
					   att.attname, att.attname, schname, relnm)
			INTO ndistinct, totalrows, nullcount;

		nullfrac := CASE WHEN totalrows > 0
						 THEN nullcount::double precision / totalrows::double precision
						 ELSE 0 END;

		/*
		 * Core's own convention, and the sign is load-bearing: positive is an
		 * absolute count, negative is the negated fraction of rows. analyze.c
		 * switches to the fraction once the distinct count passes 10% of the
		 * rows, on the grounds that such a column's cardinality tracks the table
		 * size rather than sitting at a fixed value. Mirror it rather than always
		 * writing the absolute count, or a column that is unique today reads as
		 * having a fixed cardinality once the table grows.
		 *
		 * Getting this backwards does not raise -- it produces plausible wrong
		 * estimates -- so it is asserted in test/analyze_function.sh against a
		 * fixture pinned to the absolute-count side of the rule.
		 */
		IF totalrows > 0 THEN
			IF ndistinct::double precision > 0.1 * totalrows::double precision THEN
				ndstat := -(ndistinct::double precision / totalrows::double precision);
			ELSE
				ndstat := ndistinct::double precision;
			END IF;
		ELSE
			ndstat := 0;
		END IF;

		/*
		 * Whether this type can be ordered at all. Hoisted out of the histogram
		 * test below because the most-common-value list needs the same answer:
		 * both order by the column, and a type with no btree opclass has no
		 * histogram in core either.
		 */
		orderable := EXISTS (SELECT 1 FROM pg_catalog.pg_type t
							 JOIN pg_catalog.pg_opclass oc ON oc.opcintype = t.oid
							 JOIN pg_catalog.pg_am am ON am.oid = oc.opcmethod
							 WHERE t.oid = att.atttypid AND am.amname = 'btree');

		/*
		 * most_common_vals and most_common_freqs (#414 slice 3b).
		 *
		 * The selection rule is core's, and reading a complete column removes
		 * most of it. analyze_mcv_list() opens with
		 *
		 *     if (samplerows == totalrows || totalrows <= 1.0)
		 *         return num_mcv;                        -- analyze.c:2995
		 *
		 * so the entire significance filter -- a continuity-corrected Wald
		 * interval over a hypergeometric variance -- is skipped when the whole
		 * table was read. That machinery exists to judge whether a SAMPLE
		 * frequency can be trusted; we do not sample, so the question does not
		 * arise and core's own answer is to keep the list. What remains:
		 *
		 *   only values appearing more than once are eligible  analyze.c:2549
		 *   the top default_statistics_target of those, by count analyze.c:2552
		 *   frequency = count / TOTAL rows, nulls included     analyze.c:2720
		 *
		 * That last one is the one that fails quietly. Dividing by the non-null
		 * count instead scales every frequency by 1/(1-null_frac): still ordered,
		 * still summing to less than one, still plausible, and wrong everywhere
		 * the column has nulls. test/analyze_function.sh pins it with a fixture
		 * that is one-tenth null, so the two denominators cannot agree.
		 *
		 * HAVING count(*) > 1 also reproduces core's unique-column case without a
		 * branch: when nothing repeats the aggregate is empty, array_agg returns
		 * NULL, and no MCV list is written -- which is what core does at
		 * analyze.c:2588 when nmultiple is zero.
		 *
		 * array_agg(...)::text rather than string_agg builds the array literal
		 * through the type's own output function, so quoting, embedded commas and
		 * braces are correct for text columns instead of being hand-assembled.
		 */
		mcvvals := NULL;
		mcvfreqs := NULL;
		nonnull  := 0;
		mcvrows  := 0;
		IF orderable THEN
			/*
			 * The same aggregation, split into the full group and the most-common
			 * slice of it, so it can also report how many ROWS each covers. The
			 * histogram below is built over the non-null rows the MCV list does
			 * NOT hold, and it has to know how many those are to place a bound at
			 * a position rather than at a fraction.
			 *
			 * Both counts come from this one aggregation rather than from the zone
			 * maps or a second scan, so the population the histogram is placed
			 * over is by construction the population the MCV list was taken from.
			 */
			EXECUTE format(
				'WITH g AS MATERIALIZED ('
				'       SELECT %I AS v, count(*)::bigint AS c'
				'         FROM %I.%I WHERE %I IS NOT NULL GROUP BY 1),'
				'     m AS MATERIALIZED ('
				'       SELECT v, c FROM g WHERE c > 1 ORDER BY c DESC, v LIMIT %s)'
				'SELECT (SELECT array_agg(v ORDER BY c DESC, v)::text FROM m),'
				'       (SELECT array_agg((c::double precision / %s::double precision)::real'
				'                         ORDER BY c DESC, v) FROM m),'
				'       (SELECT coalesce(sum(c), 0)::bigint FROM g),'
				'       (SELECT coalesce(sum(c), 0)::bigint FROM m)',
				att.attname, schname, relnm, att.attname, nbuckets, totalrows)
				INTO mcvvals, mcvfreqs, nonnull, mcvrows;
		END IF;

		/*
		 * histogram_bounds, whose ends are exact because the read is complete
		 * (#414 slice 3).
		 *
		 * percentile_disc over an array of fractions returns ACTUAL column
		 * values, one per fraction, in a single ordered pass. Fraction 1.0 is
		 * therefore the true maximum and 0.0 the true minimum, which is the
		 * whole gain: core samples, so a value held by one row in 500,000 is
		 * missed and every range estimate above the sampled maximum collapses.
		 * percentile_cont would interpolate and invent values the column does
		 * not contain, which is wrong for a histogram of stored data and wrong
		 * for any non-numeric type.
		 *
		 * Only for types that can be ordered. A column with no btree ordering
		 * has no histogram in core either, and ORDER BY would simply fail.
		 *
		 * The most-common values are EXCLUDED, which core does at analyze.c:2744
		 * and :2768-2799 by collapsing them out of the sorted array before
		 * building buckets. Keeping them in counts them twice in selectivity:
		 * eqsel takes the value's frequency from the MCV list, and the range
		 * estimators count it again inside whichever bucket holds it. Nothing
		 * raises -- the estimates are simply inflated for the values a skewed
		 * column repeats most, which is where estimates matter.
		 *
		 * The population and the bucket count therefore both shrink, and both
		 * have to. Core sizes the histogram from what is LEFT:
		 *
		 *     num_hist = ndistinct - num_mcv;
		 *     if (num_hist > num_bins) num_hist = num_bins + 1;
		 *     if (num_hist >= 2) { ... }              -- analyze.c:2744-2747
		 *
		 * so it emits between 2 and num_bins+1 bounds and none at all below two.
		 * Asking percentile_disc for a fixed default_statistics_target+1
		 * fractions regardless would repeat values once the remaining population
		 * is smaller than that -- a 150-distinct column with 100 most-common
		 * values has 50 left and would get 101 bounds, most of them duplicates.
		 * A histogram with repeated bounds describes buckets holding no rows,
		 * which is a shape core never emits.
		 */
		nmcv := coalesce(array_length(mcvfreqs, 1), 0);
		nremaining := ndistinct - nmcv;

		nv := nonnull - mcvrows;

		hist := NULL;
		IF att.attnum > 0
		   AND orderable
		   AND nremaining >= 2
		   AND nv > 1
		THEN
			/*
			 * least(nbuckets, nremaining - 1) fractions, so the bound count is
			 * least(nbuckets + 1, nremaining): core's cap, reached from below.
			 */
			nfrac := least(nbuckets, nremaining - 1);

			/*
			 * A bound is a POSITION, not a quantile, and the difference is not
			 * academic. core's compute_scalar_stats places bound i at
			 *
			 *     values[floor(i * (nvals - 1) / (num_hist - 1))]
			 *
			 * among the rows left after the most-common values are removed.
			 * percentile_disc resolves fraction p to index ceil(p * nv) - 1, which
			 * is a different index whenever frac(i*nv/nfrac) is small, and a
			 * different VALUE whenever that shift crosses a value boundary. On a
			 * column with many rows per distinct value the two agree and the
			 * distinction is invisible; on eleven distinct rows at a statistics
			 * target of 3 they disagree at the third bound, 8 against 7.
			 *
			 * So ask percentile_disc for the fractions that resolve to core's
			 * positions instead of for evenly spaced quantiles:
			 *
			 *     p_i = (floor(i * (nv - 1) / nfrac) + 0.5) / nv
			 *
			 * The half is load-bearing rather than decorative. The exact boundary
			 * (T + 1)/nv is a double, and nv up to a few million leaves roughly
			 * 1e-9 of slack in p*nv; landing a hair above T+1 makes ceil() return
			 * T+2 and takes the NEXT value. Half a row of margin cannot be crossed
			 * by that error, and any p in (T/nv, (T+1)/nv] resolves to T.
			 *
			 * nv is the count from the aggregation above, not a derived figure:
			 * deriving it as totalrows minus a null_frac read off the zone maps
			 * would put a rounded float in a position index.
			 */

			/*
			 * The exclusion is a literal list rather than a re-aggregation. The
			 * alternative -- recomputing the most-common set in a subquery -- is
			 * a third full pass over a column this function exists to read once,
			 * and it can disagree with the list actually written if the tie-break
			 * ever differs. format_type gives the element type without a typmod,
			 * which is what the array literal must be parsed against.
			 *
			 * array_position rather than `<> ALL`: this function's search_path
			 * is pg_catalog, so an operator is found only there, and the `<>`
			 * of a type created in another schema would not be. array_position
			 * compares with the type's default equality, from the type cache.
			 * The values are not null on both sides, so "not in the list" is
			 * exactly "no position".
			 */
			EXECUTE format(
				'SELECT percentile_disc(
						 (SELECT array_agg(((floor(i::numeric * (%s - 1) / %s) + 0.5)
											/ %s)::double precision ORDER BY i)
							FROM generate_series(0, %s) i))
					   WITHIN GROUP (ORDER BY %I)::text
				   FROM %I.%I WHERE %I IS NOT NULL %s',
				nv, nfrac, nv, nfrac, att.attname, schname, relnm, att.attname,
				CASE WHEN mcvvals IS NULL THEN ''
					 ELSE format('AND pg_catalog.array_position(%L::%s[], %I) IS NULL',
								 mcvvals, format_type(att.atttypid, NULL), att.attname)
				END)
				INTO hist;
		END IF;

		/*
		 * The casts are load-bearing. pg_restore_attribute_stats takes VARIADIC
		 * "any", so a mistyped argument is a WARNING and the value is dropped,
		 * not an error: attname must be text (attname is `name`) and null_frac
		 * must be real (the division yields double precision). Without these the
		 * call "succeeds" having stored nothing.
		 *
		 * histogram_bounds and most_common_vals are passed as text, which is what
		 * the function takes (attribute_stats.c:70,72): it parses each array
		 * literal against the column's own type. most_common_freqs is real[]
		 * (:71) -- a float8[] there is dropped with a WARNING, not an error.
		 *
		 * One call with typed NULLs rather than a branch per combination. A NULL
		 * argument is not written: each statistic is gated on PG_ARGISNULL
		 * (:162-163 for the MCV pair), so a typed NULL and an omitted argument
		 * mean the same thing. Four optional statistics would otherwise be
		 * sixteen call sites. The NULLs must still be TYPED -- an untyped NULL
		 * reaches VARIADIC "any" as `unknown` and is the mistyped-argument case
		 * these casts exist to avoid.
		 *
		 * most_common_vals and most_common_freqs are a pair: supplying one
		 * without the other is a WARNING and drops both (stats_check_arg_pair,
		 * :265). They are computed together above, so they are null together.
		 */
		PERFORM pg_catalog.pg_restore_attribute_stats(
			'schemaname', schname,
			'relname', relnm,
			'attname', att.attname::text,
			'inherited', false,
			'null_frac', nullfrac::real,
			'n_distinct', ndstat::real,
			'most_common_vals', mcvvals::text,
			'most_common_freqs', mcvfreqs::real[],
			'histogram_bounds', hist::text);

		seen := seen + 1;
	END LOOP;

	/*
	 * Collecting nothing is an error only when nothing ASKED us not to. A column
	 * at SET STATISTICS 0 is an instruction, and core does not raise for
	 * `ANALYZE t (col)` when col is disabled -- it collects nothing and returns.
	 * Without the second term this guard turned that instruction into an error
	 * whose hint blamed missing row groups, which is a different fault entirely
	 * and would send somebody looking at the storage.
	 */
	IF seen = 0 AND disabled = 0 THEN
		RAISE EXCEPTION 'pgcolumnar.analyze(): collected statistics for no columns of %', rel::text
			USING HINT = 'the table may have no written row groups yet';
	END IF;
END;
$$;

COMMENT ON FUNCTION pgcolumnar.analyze(regclass, text[])
	IS 'collect per-column statistics by reading one column at a time rather than sampling every column (#414); null_frac, n_distinct and the most-common frequencies all come from that read, so they describe one population (#485); core ANALYZE remains the correctness path and nothing schedules this, see #415';

-- pgcolumnar.maintenance_due (#415): report whether an online maintenance verb
-- is worth running on a columnar table, from table statistics alone. A pure
-- report -- it takes no lock and rewrites nothing. A cron job or an operator
-- consults it; a background worker, if one is ever built, is a thin consumer of
-- the same verdict (see #415).
--
-- Thresholds are PARAMETERS, not GUCs: the pgcolumnar GUC prefix is reserved
-- (MarkGUCPrefixReserved), so an unregistered pgcolumnar.* GUC is rejected, and
-- a report is better configured at the call site than globally. The defaults are
-- measured on #415 -- compact_rewrite's overhead reaches ~10% of a query at a
-- deleted fraction of 0.2 (the knee), and clustering decay is already costly at
-- the smallest fraction measured, so recluster gates low at 0.05.
--
-- recluster_due gates on the sort key EXISTING. sort_status() reports a
-- never-ordered table as entirely appended, because it has no sorted run; that
-- is not decay and there is no ordering to restore, so the sort-key guard
-- suppresses the recommendation there.
CREATE FUNCTION pgcolumnar.maintenance_due(
	rel regclass,
	compact_due_fraction float8 DEFAULT 0.2,
	recluster_due_fraction float8 DEFAULT 0.05,
	OUT total_rows bigint,
	OUT deleted_rows bigint,
	OUT deleted_fraction float8,
	OUT sort_key name[],
	OUT appended_groups bigint,
	OUT appended_rows bigint,
	OUT appended_fraction float8,
	OUT compact_rewrite_due boolean,
	OUT recluster_due boolean,
	OUT recommendation text)
	RETURNS record
	-- SECURITY DEFINER, mirroring stats(): the report reads pgcolumnar's internal
	-- catalogs through sort_status(), which ordinary roles cannot SELECT, so an
	-- invoker-rights function false-denied every non-superuser caller -- the
	-- cron/monitoring role this report is for. require_caller_select (inside
	-- stats()) still gates the REAL caller via GetOuterUserId(), so definer rights
	-- do not widen who may read a table's statistics. search_path is pinned as a
	-- definer function must.
	LANGUAGE plpgsql STABLE SECURITY DEFINER
	SET search_path = pg_catalog, pg_temp
	AS $maintenance_due$
DECLARE
	st_rows bigint;
	st_del  bigint;
	ss      record;
BEGIN
	-- Validate both thresholds before reading anything (#860). Neither one was
	-- checked, and this is the gate the autovacuum daemon consults BEFORE it ever
	-- calls compact_rewrite, which does check its own. Four ways an unchecked
	-- threshold goes wrong, none of which raises anything:
	--   NaN   -- `fraction >= NaN` is false in IEEE, so nothing is ever due and
	--            the work is suppressed silently and permanently.
	--   > 1   -- the same outcome for any fraction: never due.
	--   < 0   -- `fraction >= -1` is true for EVERY table, so the daemon believes
	--            compaction is always due and rewrites every columnar table on
	--            every pass. This is the dangerous direction: not a suppressed
	--            report but a permanent, self-renewing rewrite.
	--   NULL  -- the verdict is NULL, and the daemon reads a NULL verdict as
	--            "not due" (SPI_getbinval isnull), so it is the NaN case again.
	-- 0.0 and 1.0 are LEGAL and stay legal: 0.0 means "any decay at all is worth
	-- acting on", 1.0 means "only a fully dead table". The bounds are inclusive,
	-- matching pgcolumnar.compact_rewrite's own guard, and test/native_reclaim.sh
	-- pins both endpoints as ACCEPTED so this guard cannot quietly become
	-- over-broad, which is how a bounds check usually breaks.
	--
	-- The explicit NaN test is redundant with `> 1.0` today, because PostgreSQL
	-- float8 ordering is not IEEE ordering: it sorts NaN above every other value.
	-- It is written out anyway so the intent survives an edit to the bounds.
	IF compact_due_fraction IS NULL
	   OR compact_due_fraction = 'NaN'::float8
	   OR compact_due_fraction < 0.0
	   OR compact_due_fraction > 1.0 THEN
		RAISE EXCEPTION 'compact_due_fraction must be a number between 0 and 1'
			USING ERRCODE = 'invalid_parameter_value';
	END IF;
	IF recluster_due_fraction IS NULL
	   OR recluster_due_fraction = 'NaN'::float8
	   OR recluster_due_fraction < 0.0
	   OR recluster_due_fraction > 1.0 THEN
		RAISE EXCEPTION 'recluster_due_fraction must be a number between 0 and 1'
			USING ERRCODE = 'invalid_parameter_value';
	END IF;

	-- stats() enforces require_caller_select(rel) before it returns a row, so a
	-- caller without SELECT on rel is refused here rather than reported to.
	SELECT COALESCE(sum(s.rowcount), 0), COALESCE(sum(s.deletedrows), 0)
	  INTO st_rows, st_del
	  FROM pgcolumnar.stats(rel) s;

	SELECT * INTO ss FROM pgcolumnar.sort_status(rel);

	total_rows   := st_rows;
	deleted_rows := st_del;
	deleted_fraction := CASE WHEN st_rows > 0
							 THEN st_del::float8 / st_rows ELSE 0 END;

	sort_key        := ss.sort_key;
	appended_groups := ss.appended_groups;
	appended_rows   := ss.appended_rows;
	appended_fraction := CASE WHEN (ss.sorted_rows + ss.appended_rows) > 0
							  THEN ss.appended_rows::float8
								   / (ss.sorted_rows + ss.appended_rows)
							  ELSE 0 END;

	compact_rewrite_due := (deleted_fraction >= compact_due_fraction);
	-- A sorted RUN must exist for recluster to mean anything. sort_status()
	-- reports a never-ordered table as entirely appended (no run), and
	-- vacuum_sorted() establishes a run without setting options.sort_by, so the
	-- run -- sorted_groups > 0 -- is the signal, not the sort_by label (sort_key
	-- is reported for information and may be NULL on an ordered table).
	recluster_due := (ss.sorted_groups > 0
					  AND ss.appended_groups > 0
					  AND appended_fraction >= recluster_due_fraction);

	recommendation := NULLIF(
		concat_ws(', ',
			CASE WHEN compact_rewrite_due THEN 'compact_rewrite' END,
			CASE WHEN recluster_due THEN 'recluster' END),
		'');
	RETURN;
END;
$maintenance_due$;

COMMENT ON FUNCTION pgcolumnar.maintenance_due(regclass, float8, float8)
	IS 'report whether an online maintenance verb (compact_rewrite, recluster) is worth running, from table statistics alone; thresholds are parameters with defaults measured on #415, each required to be a number between 0 and 1 inclusive (#860); pure report, takes no lock and rewrites nothing (#415)';

/*
 * pgcolumnar.partition_create_ahead (#1297)
 *
 * Make sure a RANGE-partitioned parent's partitions reach now() + ahead * width,
 * each `width` wide and contiguous with the highest existing upper bound (or,
 * with none, starting at now() aligned to the width), every one columnar.
 * Returns how many it created; a second call creates nothing.
 *
 * NEVER AN EXCLUSIVE LOCK ON THE PARENT. CREATE TABLE ... PARTITION OF takes
 * ACCESS EXCLUSIVE on the parent; a standalone CREATE followed by ATTACH takes
 * SHARE UPDATE EXCLUSIVE, which readers and writers pass. Measured on PG 15..19
 * (#1297 note 1).
 *
 * A DEFAULT partition is refused (55000): it rules out DETACH CONCURRENTLY for
 * the drop half, and a parent managed half-way is worse than one refused.
 */
CREATE FUNCTION pgcolumnar.partition_create_ahead(parent regclass, width interval, ahead int)
	RETURNS int
	LANGUAGE plpgsql
	SET search_path = pg_catalog, pg_temp
	AS $create_ahead$
DECLARE
	strat     "char";
	natts     int;
	defid     oid;
	keytype   regtype;
	nsp       name;
	rel       name;
	lo        timestamptz;
	hi        timestamptz;
	target    timestamptz;
	ts_lo     timestamp;
	ts_hi     timestamp;
	ts_target timestamp;
	child     text;
	prefix    text;
	n         int := 0;
	probe_ts  timestamp;
	probe_tz  timestamptz;
	made      int := 0;
BEGIN
	IF width IS NULL OR width <= interval '0' OR ahead IS NULL OR ahead < 0 THEN
		RAISE EXCEPTION 'width must be positive and ahead not negative'
			USING ERRCODE = '22023';
	END IF;
	SELECT pt.partstrat, pt.partnatts, pt.partdefid, a.atttypid::regtype
	  INTO strat, natts, defid, keytype
	  FROM pg_partitioned_table pt
	  JOIN pg_attribute a ON a.attrelid = pt.partrelid AND a.attnum = pt.partattrs[0]
	 WHERE pt.partrelid = parent;
	IF NOT FOUND OR strat <> 'r' OR natts <> 1 THEN
		RAISE EXCEPTION '% is not RANGE-partitioned on one column', parent
			USING ERRCODE = '55000';
	END IF;
	IF keytype NOT IN ('timestamptz'::regtype, 'timestamp'::regtype) THEN
		RAISE EXCEPTION '% is partitioned on %, not on a timestamp', parent, keytype
			USING ERRCODE = '55000';
	END IF;
	IF defid <> 0 THEN
		RAISE EXCEPTION '% has a DEFAULT partition', parent
			USING ERRCODE = '55000',
			      HINT = 'A DEFAULT partition rules out DETACH CONCURRENTLY, so the partition lifecycle refuses to manage this table.';
	END IF;
	-- An upper bound of MAXVALUE leaves no room ahead, and the bound reader below
	-- would not see it: the first new partition would overlap it (#1308 review).
	IF EXISTS (SELECT 1 FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
			   WHERE i.inhparent = parent
				 AND pg_get_expr(c.relpartbound, c.oid) ~ 'TO \(MAXVALUE\)') THEN
		RAISE EXCEPTION '% has a partition bounded by MAXVALUE', parent
			USING ERRCODE = '55000',
			      HINT = 'Nothing can be created after a partition that reaches MAXVALUE.';
	END IF;

	SELECT n.nspname, c.relname INTO nsp, rel
	  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = parent;
	-- Names are the parent's name and a 16-byte date suffix, and must fit in 63
	-- bytes: the prefix is shortened, by characters, until they do, so the date
	-- always survives (#1308 review: a 63-character parent's second partition
	-- truncated onto its first).
	prefix := rel;
	WHILE octet_length(prefix) + 16 > 63 LOOP
		prefix := left(prefix, -1);
	END LOOP;

	/*
	 * A `timestamp` key holds wall-clock time with no zone, so it is reasoned
	 * about in its own type: its bounds are read as timestamp, "now" is the
	 * session's localtimestamp, and the bounds written are never converted.
	 * Reading them as timestamptz in one zone and writing them in another left
	 * a gap of the zone's offset between partitions (America/New_York: four
	 * hours), and aligned "daily" partitions to UTC's midnight, not the key's.
	 */
	IF keytype = 'timestamp'::regtype THEN
		SELECT max((regexp_match(pg_get_expr(c.relpartbound, c.oid),
		                         'TO \(''([^'']+)''\)'))[1]::timestamp)
		  INTO ts_lo
		  FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
		 WHERE i.inhparent = parent;
		IF ts_lo IS NULL THEN
			IF extract(month FROM width) <> 0 OR extract(year FROM width) <> 0 THEN
				ts_lo := date_trunc('month', localtimestamp);
			ELSE
				ts_lo := date_bin(width, localtimestamp, timestamp '2001-01-01');
			END IF;
		END IF;
		ts_target := localtimestamp + ahead * width;
		probe_ts := ts_lo;
		WHILE probe_ts <= ts_target AND n <= 1000 LOOP
			n := n + 1;
			probe_ts := probe_ts + width;
		END LOOP;
		-- Counted before any DDL: one call creating thousands of partitions holds
		-- their locks to the end and can fail on the lock table with nothing made
		-- (#1308 review: '1 second' x 20000 ran 6 minutes, then out of shared memory).
		IF n > 1000 THEN
			RAISE EXCEPTION 'partition_create_ahead would create more than 1000 partitions of %', parent
				USING ERRCODE = '22023',
				      HINT = 'Use a wider width, a shorter lead, or several calls.';
		END IF;
		WHILE ts_lo <= ts_target LOOP
			ts_hi := ts_lo + width;
			child := prefix || '_' || to_char(ts_lo, 'YYYYMMDD"T"HH24MISS');
			EXECUTE format('CREATE TABLE %I.%I (LIKE %s INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING GENERATED) USING pgcolumnar',
			               nsp, child, parent);
			EXECUTE format('ALTER TABLE %s ATTACH PARTITION %I.%I FOR VALUES FROM (%L) TO (%L)',
			               parent, nsp, child, ts_lo::text, ts_hi::text);
			made := made + 1;
			ts_lo := ts_hi;
		END LOOP;
		RETURN made;
	END IF;

	SELECT max((regexp_match(pg_get_expr(c.relpartbound, c.oid),
	                         'TO \(''([^'']+)''\)'))[1]::timestamptz)
	  INTO lo
	  FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
	 WHERE i.inhparent = parent;
	IF lo IS NULL THEN
		IF extract(month FROM width) <> 0 OR extract(year FROM width) <> 0 THEN
			lo := date_trunc('month', now());
		ELSE
			lo := date_bin(width, now(), timestamptz '2001-01-01');
		END IF;
	END IF;
	target := now() + ahead * width;
	probe_tz := lo;
	WHILE probe_tz <= target AND n <= 1000 LOOP
		n := n + 1;
		probe_tz := probe_tz + width;
	END LOOP;
	-- Counted before any DDL: one call creating thousands of partitions holds
	-- their locks to the end and can fail on the lock table with nothing made
	-- (#1308 review: '1 second' x 20000 ran 6 minutes, then out of shared memory).
	IF n > 1000 THEN
		RAISE EXCEPTION 'partition_create_ahead would create more than 1000 partitions of %', parent
			USING ERRCODE = '22023',
			      HINT = 'Use a wider width, a shorter lead, or several calls.';
	END IF;
	WHILE lo <= target LOOP
		hi := lo + width;
		child := prefix || '_' || to_char(lo AT TIME ZONE 'UTC', 'YYYYMMDD"T"HH24MISS');
		EXECUTE format('CREATE TABLE %I.%I (LIKE %s INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING GENERATED) USING pgcolumnar',
		               nsp, child, parent);
		EXECUTE format('ALTER TABLE %s ATTACH PARTITION %I.%I FOR VALUES FROM (%L) TO (%L)',
		               parent, nsp, child, lo::text, hi::text);
		made := made + 1;
		lo := hi;
	END LOOP;
	RETURN made;
END;
$create_ahead$;

/*
 * pgcolumnar.partition_drop_plan (#1297)
 *
 * The statements that retire every partition of a RANGE-partitioned parent
 * whose whole range is older than cutoff (its upper bound at or before it), in
 * range order: ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY, then DROP
 * TABLE (DROP FOREIGN TABLE for one tier_partition moved to Parquet, whose file
 * stays). A partition a concurrent detach left pending gets DETACH ... FINALIZE
 * instead. A partition reaching MAXVALUE is never old; one from MINVALUE is, once
 * its upper bound is past. A partition that is itself partitioned is listed whole.
 *
 * RETURNED, NOT RUN. DETACH ... CONCURRENTLY is refused inside any function, DO
 * block or procedure, on every major (#1297 note 1), and a plain DETACH or a
 * DROP of an attached partition takes ACCESS EXCLUSIVE on the parent, which
 * blocks every query on the table. The caller runs each statement at top level:
 *
 *     SELECT * FROM pgcolumnar.partition_drop_plan('metrics', now() - interval '90 days') \gexec
 *
 * THE CUTOFF'S TYPE IS THE KEY'S (jdatcmd, #1297). A timestamp bound compared
 * with a timestamptz cutoff converts in the session's zone, so one call could
 * plan differently from two sessions. Two overloads, each refusing the other
 * type of key (42804); an untyped literal resolves to timestamptz.
 *
 * THE DROP REFUSES WHILE THE PARTITION IS ATTACHED (jdatcmd, #1331 review). Any
 * DETACH can fail -- a lock_timeout, a cancelled concurrent wait, a permission
 * error -- and \gexec carries on unless ON_ERROR_STOP is set. A plain DROP of an
 * attached partition would then take ACCESS EXCLUSIVE on the parent. So each
 * drop is a DO block that raises 55000 while the partition is still in
 * pg_inherits, a pending one included; the next plan's FINALIZE picks that up.
 * A DROP may run inside DO; only DETACH ... CONCURRENTLY must be top-level.
 *
 * The same refusals as partition_create_ahead, with the same codes: a DEFAULT
 * partition rules out the concurrent detach, and is refused rather than dropped
 * with the exclusive one. No ownership check: this reads catalogs the caller
 * can see, and DETACH checks ownership when the statements run.
 */
CREATE FUNCTION pgcolumnar.partition_drop_candidates(parent regclass, cutoff_type regtype)
	RETURNS TABLE (part regclass, pending boolean, foreign_table boolean, upper_bound text)
	LANGUAGE plpgsql STABLE
	SET search_path = pg_catalog, pg_temp
	AS $drop_candidates$
DECLARE
	strat   "char";
	natts   int;
	defid   oid;
	keytype regtype;
BEGIN
	SELECT pt.partstrat, pt.partnatts, pt.partdefid, a.atttypid::regtype
	  INTO strat, natts, defid, keytype
	  FROM pg_partitioned_table pt
	  JOIN pg_attribute a ON a.attrelid = pt.partrelid AND a.attnum = pt.partattrs[0]
	 WHERE pt.partrelid = parent;
	IF NOT FOUND OR strat <> 'r' OR natts <> 1 THEN
		RAISE EXCEPTION '% is not RANGE-partitioned on one column', parent
			USING ERRCODE = '55000';
	END IF;
	IF keytype NOT IN ('timestamptz'::regtype, 'timestamp'::regtype) THEN
		RAISE EXCEPTION '% is partitioned on %, not on a timestamp', parent, keytype
			USING ERRCODE = '55000';
	END IF;
	IF defid <> 0 THEN
		RAISE EXCEPTION '% has a DEFAULT partition', parent
			USING ERRCODE = '55000',
			      HINT = 'A DEFAULT partition rules out DETACH CONCURRENTLY, so the partition lifecycle refuses to manage this table.';
	END IF;
	IF keytype <> cutoff_type THEN
		RAISE EXCEPTION '% is partitioned on %, so its cutoff must be a %, not a %',
			parent, keytype, keytype, cutoff_type
			USING ERRCODE = '42804',
			      HINT = CASE WHEN keytype = 'timestamp'::regtype
			                  THEN 'Pass a timestamp, for example localtimestamp - interval ''90 days''.'
			                  ELSE 'Pass a timestamptz, for example now() - interval ''90 days''.' END;
	END IF;
	-- MAXVALUE above has no upper bound to read, and is never old
	RETURN QUERY
		SELECT b.part, b.pending, b.foreign_table, b.upper_bound
		  FROM (SELECT c.oid::regclass AS part, i.inhdetachpending AS pending,
		               c.relkind = 'f' AS foreign_table,
		               (regexp_match(pg_get_expr(c.relpartbound, c.oid),
		                             'TO \(''([^'']+)''\)'))[1] AS upper_bound
		          FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
		         WHERE i.inhparent = parent) b
		 WHERE b.upper_bound IS NOT NULL;
END
$drop_candidates$;

CREATE FUNCTION pgcolumnar.partition_drop_plan(parent regclass, cutoff timestamptz)
	RETURNS SETOF text
	LANGUAGE plpgsql STABLE
	SET search_path = pg_catalog, pg_temp
	AS $drop_plan_tz$
DECLARE
	p record;
BEGIN
	IF cutoff IS NULL THEN
		RAISE EXCEPTION 'cutoff must not be NULL' USING ERRCODE = '22023';
	END IF;
	FOR p IN
		SELECT d.* FROM pgcolumnar.partition_drop_candidates(parent, 'timestamptz') d
		 WHERE d.upper_bound::timestamptz <= cutoff
		 ORDER BY d.upper_bound::timestamptz
	LOOP
		RETURN NEXT format('ALTER TABLE %s DETACH PARTITION %s %s', parent, p.part,
		                   CASE WHEN p.pending THEN 'FINALIZE' ELSE 'CONCURRENTLY' END);
		-- the body as a literal, not dollar-quoted: no name can end it (#1331 review)
		RETURN NEXT format('DO %L',
		                   format('BEGIN IF EXISTS (SELECT 1 FROM pg_catalog.pg_inherits WHERE inhrelid = %L::regclass) THEN RAISE EXCEPTION %L, %L USING ERRCODE = %L; END IF; DROP %s %s; END',
		                          p.part::text,
		                          '% is still attached to its parent; its DETACH did not finish',
		                          p.part::text, '55000',
		                          CASE WHEN p.foreign_table THEN 'FOREIGN TABLE' ELSE 'TABLE' END, p.part));
	END LOOP;
END
$drop_plan_tz$;

CREATE FUNCTION pgcolumnar.partition_drop_plan(parent regclass, cutoff timestamp)
	RETURNS SETOF text
	LANGUAGE plpgsql STABLE
	SET search_path = pg_catalog, pg_temp
	AS $drop_plan_ts$
DECLARE
	p record;
BEGIN
	IF cutoff IS NULL THEN
		RAISE EXCEPTION 'cutoff must not be NULL' USING ERRCODE = '22023';
	END IF;
	FOR p IN
		SELECT d.* FROM pgcolumnar.partition_drop_candidates(parent, 'timestamp') d
		 WHERE d.upper_bound::timestamp <= cutoff
		 ORDER BY d.upper_bound::timestamp
	LOOP
		RETURN NEXT format('ALTER TABLE %s DETACH PARTITION %s %s', parent, p.part,
		                   CASE WHEN p.pending THEN 'FINALIZE' ELSE 'CONCURRENTLY' END);
		-- the body as a literal, not dollar-quoted: no name can end it (#1331 review)
		RETURN NEXT format('DO %L',
		                   format('BEGIN IF EXISTS (SELECT 1 FROM pg_catalog.pg_inherits WHERE inhrelid = %L::regclass) THEN RAISE EXCEPTION %L, %L USING ERRCODE = %L; END IF; DROP %s %s; END',
		                          p.part::text,
		                          '% is still attached to its parent; its DETACH did not finish',
		                          p.part::text, '55000',
		                          CASE WHEN p.foreign_table THEN 'FOREIGN TABLE' ELSE 'TABLE' END, p.part));
	END LOOP;
END
$drop_plan_ts$;

/* ---------------------------------------------------------------------------
 * Incremental rollups (#1294).
 *
 * A rollup is a VIEW over a partials table. The partials table holds, per
 * (bucket, group_by...) key, the parts each aggregate combines from: count, sum,
 * min, max, and for avg a sum and a count. The view turns those into the
 * aggregates. refresh_rollup folds the rows of row groups that are new since the
 * last refresh, and recomputes the buckets of groups that were deleted from or
 * rewritten since (phase 2, dirty buckets), in ONE statement: the group list it
 * reads, the rows it folds and the groups it records all come from one snapshot
 * (#1294 point 1).
 *
 * Each recorded group carries the time range of the rows folded from it,
 * because a group that is gone has no zone maps left to ask. Retention keeps
 * history: the ranges of the groups expire retired collect in the rollup's
 * history, and a refresh that would recompute a bucket in it is refused.
 *
 * pgcolumnar.rollup and pgcolumnar.rollup_group are readable and writable by
 * anyone, row-level security limiting each role to the rollups it owns: the
 * refresh runs as its caller and writes them in that statement.
 * ------------------------------------------------------------------------- */
CREATE TABLE pgcolumnar.rollup (
	rollup regclass PRIMARY KEY,       -- the view
	partials regclass NOT NULL,        -- the table behind it
	source regclass NOT NULL,
	source_storage bigint,             -- the source's storage id when recorded; NULL for
	                                   -- a partitioned source, whose leaves each have one (#2112)
	source_oid oid NOT NULL,           -- and its OID: a dump writes it as a number (#1377)
	ts_column name NOT NULL,
	width interval NOT NULL,
	origin timestamptz NOT NULL,
	group_by name[] NOT NULL,
	agg_functions text[] NOT NULL,
	agg_columns name[] NOT NULL,
	-- the time ranges of the groups retention retired: their buckets keep rows
	-- the source no longer has, so they are never recomputed
	history tstzmultirange NOT NULL DEFAULT '{}',
	history_has_null boolean NOT NULL DEFAULT false
);

CREATE TABLE pgcolumnar.rollup_group (
	rollup regclass NOT NULL,
	group_number bigint NOT NULL,
	row_count bigint NOT NULL,
	deleted_count bigint NOT NULL,
	-- the range of ts_column over the rows folded; NULL when none had a ts
	ts_min timestamptz,
	ts_max timestamptz,
	ts_has_null boolean NOT NULL,
	-- the storage the group belongs to, and the leaf that held it: a partitioned
	-- source's leaves number their groups alike, so a group is a (storage id,
	-- group number) pair (#2112). Last, so rollup stays the first column, which
	-- PgColumnarForgetRollup keys on.
	storage_id bigint NOT NULL,
	leaf oid NOT NULL,
	PRIMARY KEY (rollup, storage_id, group_number)
);

-- Every leaf a rollup has tracked, and what became of it (#2112): kind is
-- 'columnar' while it is a columnar leaf of the source, 'retired' once it left
-- the tree (detached, dropped, or tiered), its groups' buckets kept as history,
-- and 'foreign' for a Parquet leaf accepted because it took the bound of a
-- retired leaf (tier_partition). bound is pg_get_expr(relpartbound), NULL for a
-- source that is not a partition.
CREATE TABLE pgcolumnar.rollup_leaf (
	rollup regclass NOT NULL,
	leaf oid NOT NULL,
	kind text NOT NULL CHECK (kind IN ('columnar', 'retired', 'foreign')),
	bound text,
	PRIMARY KEY (rollup, leaf)
);

ALTER TABLE pgcolumnar.rollup ENABLE ROW LEVEL SECURITY;
ALTER TABLE pgcolumnar.rollup_group ENABLE ROW LEVEL SECURITY;
ALTER TABLE pgcolumnar.rollup_leaf ENABLE ROW LEVEL SECURITY;
CREATE POLICY rollup_owner ON pgcolumnar.rollup
	USING (pg_has_role(current_user,
					   (SELECT c.relowner FROM pg_class c WHERE c.oid = rollup), 'USAGE'));
CREATE POLICY rollup_group_owner ON pgcolumnar.rollup_group
	USING (pg_has_role(current_user,
					   (SELECT c.relowner FROM pg_class c WHERE c.oid = rollup), 'USAGE'));
CREATE POLICY rollup_leaf_owner ON pgcolumnar.rollup_leaf
	USING (pg_has_role(current_user,
					   (SELECT c.relowner FROM pg_class c WHERE c.oid = rollup), 'USAGE'));
GRANT SELECT, INSERT, UPDATE, DELETE ON pgcolumnar.rollup, pgcolumnar.rollup_group,
	pgcolumnar.rollup_leaf TO PUBLIC;
/*
 * A rollup's definition is dumped (#1377); the row groups it folded are not, as
 * they name storage a restore replaces. Every column holds a regclass or names,
 * which a restore resolves, except source_oid: written as the old number, it no
 * longer matches the restored source, and refresh_rollup refuses until
 * rebase_rollup records the groups again. The storage id cannot tell them apart:
 * storageid_seq restarts with the extension, so a restored source can get the
 * one recorded, and refresh would fold its rows into the restored partials twice.
 */
SELECT pg_catalog.pg_extension_config_dump('pgcolumnar.rollup', '');

-- The view depends on its source, and the partials on the view, recorded by this
-- trigger whenever a rollup row is written, a restore included (#1376, #1377).
CREATE FUNCTION pgcolumnar.rollup_record_dependencies() RETURNS trigger
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_rollup_record_dependencies';
CREATE TRIGGER rollup_dependencies
	AFTER INSERT OR UPDATE OF rollup, partials, source ON pgcolumnar.rollup
	FOR EACH ROW EXECUTE FUNCTION pgcolumnar.rollup_record_dependencies();

/*
 * The source's row groups, with each one's deleted count. SECURITY DEFINER
 * because row_group and delete_vector carry no GRANT; the caller must be able to
 * SELECT the source. STABLE, so it reads with the calling statement's snapshot
 * and refresh_rollup keeps to one snapshot.
 */
-- The item pointer the access method gives a row number (#1319 review).
CREATE FUNCTION pgcolumnar.row_tid(row_number bigint)
	RETURNS tid
	LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_row_tid';

CREATE FUNCTION pgcolumnar.rollup_source_groups(source regclass, only_leaf regclass DEFAULT NULL)
	RETURNS TABLE (storage_id bigint, leaf regclass, group_number bigint,
				   first_row_number bigint, row_count bigint, deleted_count bigint)
	LANGUAGE plpgsql STABLE SECURITY DEFINER
	SET search_path = pg_catalog, pg_temp
AS $rsg$
BEGIN
	PERFORM pgcolumnar.require_caller_select(source);
	-- each leaf's storage id once, MATERIALIZED: in a filter on a scan of the
	-- catalog the call would run for every row, and each call reads the leaf's
	-- first page (#1614). One per leaf (#2112);
	-- only_leaf limits it to one leaf, so rebase_rollup's loop stays linear
	RETURN QUERY
		WITH l AS MATERIALIZED (
			SELECT x.leaf, pgcolumnar.get_storage_id(x.leaf) AS sid
			  FROM pgcolumnar.rollup_source_leaves(source) x
			 WHERE only_leaf IS NULL OR x.leaf = only_leaf
		)
		SELECT l.sid, l.leaf, g.group_number, g.first_row_number, g.row_count,
			   coalesce(d.deleted_count, 0)::bigint
		  FROM l
		  JOIN pgcolumnar.row_group g ON g.storage_id = l.sid
		  LEFT JOIN pgcolumnar.delete_vector d
			ON d.storage_id = g.storage_id AND d.group_number = g.group_number;
END
$rsg$;

/*
 * The source's row groups that retention retired (pgcolumnar.retired_group,
 * written only by expire, #1314). SECURITY DEFINER because that catalog carries
 * no GRANT; the caller must be able to SELECT the source.
 */
CREATE FUNCTION pgcolumnar.rollup_source_retired(source regclass)
	RETURNS TABLE (storage_id bigint, group_number bigint, deleted_count bigint)
	LANGUAGE plpgsql STABLE SECURITY DEFINER
	SET search_path = pg_catalog, pg_temp
AS $rsr$
BEGIN
	PERFORM pgcolumnar.require_caller_select(source);
	RETURN QUERY
		WITH l AS MATERIALIZED (
			SELECT pgcolumnar.get_storage_id(x.leaf) AS sid
			  FROM pgcolumnar.rollup_source_leaves(source) x
		)
		SELECT r.storage_id, r.group_number, r.deleted_count
		  FROM l JOIN pgcolumnar.retired_group r ON r.storage_id = l.sid;
END
$rsr$;

/*
 * The leaves of a rollup source whose row groups a rollup tracks (#2112): the
 * source itself when it is a columnar table, or every columnar leaf of a
 * partitioned source, at any depth (pg_partition_tree's isleaf, not its level).
 * A Parquet (foreign) leaf is left out: refresh_rollup accepts one only in
 * the place of a leaf it tracked (rollup_leaf), and create_rollup none. Any
 * other leaf, or a source that is neither, is refused here, before a rollup
 * creates anything: its rows would be in the source and never in the rollup.
 */
CREATE FUNCTION pgcolumnar.rollup_source_leaves(source regclass)
	RETURNS TABLE (leaf regclass)
	LANGUAGE plpgsql STABLE SECURITY DEFINER
	SET search_path = pg_catalog, pg_temp
AS $rsl$
DECLARE
	bad		regclass;
BEGIN
	-- the bar its siblings rollup_source_groups and rollup_source_retired carry:
	-- the list of a source's leaves is for a role that may read the source.
	-- SECURITY DEFINER only so it may call require_caller_select, which PUBLIC
	-- may not; it reads nothing the caller could not
	PERFORM pgcolumnar.require_caller_select(source);
	-- pg_partition_tree returns no rows for a table in no partition tree:
	-- such a source is its own one leaf
	SELECT t.relid INTO bad
	  FROM (SELECT p.relid, p.isleaf, p.level FROM pg_partition_tree(source) p
			UNION ALL
			SELECT source, true, 0
			 WHERE NOT EXISTS (SELECT 1 FROM pg_partition_tree(source))) t
	  JOIN pg_class c ON c.oid = t.relid
	  LEFT JOIN pg_am am ON am.oid = c.relam
	 WHERE t.isleaf AND c.relkind <> 'f'
	   AND (c.relkind <> 'r' OR am.amname IS DISTINCT FROM 'pgcolumnar')
	 ORDER BY t.level, t.relid::text
	 LIMIT 1;
	-- the caller's SELECT on the source again (#2476): pg_partition_tree above
	-- locked every leaf, held to the end of the transaction, and could wait for
	-- it, while the check above ran under the source's lock alone, so a REVOKE
	-- that committed during the wait was not seen. Core's SELECT on a
	-- partitioned table judges it after the leaf locks too
	PERFORM pgcolumnar.require_caller_select(source);
	IF bad = source THEN
		RAISE EXCEPTION '% is not a columnar table, so a rollup cannot track it', source
			USING ERRCODE = 'feature_not_supported',
				  HINT = 'A rollup folds the row groups of a columnar table, or of a partitioned table whose partitions are all columnar.';
	ELSIF bad IS NOT NULL THEN
		RAISE EXCEPTION 'partition % of % is not a columnar table, so a rollup cannot track it', bad, source
			USING ERRCODE = 'feature_not_supported',
				  HINT = 'A rollup over a partitioned table folds the row groups of its columnar partitions: every partition must be a columnar table.';
	END IF;
	RETURN QUERY
		SELECT t.relid::regclass FROM pg_partition_tree(source) t
		  JOIN pg_class c ON c.oid = t.relid
		 WHERE t.isleaf AND c.relkind <> 'f'
		UNION ALL
		SELECT source WHERE NOT EXISTS (SELECT 1 FROM pg_partition_tree(source))
		ORDER BY 1;
END
$rsl$;

CREATE FUNCTION pgcolumnar.create_rollup(rollup name, source regclass, ts_column name,
										 width interval, origin timestamptz,
										 group_by name[], agg_functions text[],
										 agg_columns name[],
										 access_method name DEFAULT 'pgcolumnar')
	RETURNS regclass
	LANGUAGE plpgsql
	SET search_path = pg_catalog, pg_temp
AS $cr$
DECLARE
	nsp		name;
	tstype	regtype;
	cols	text := '';
	vcols	text := '';
	gcols	text := '';
	i		int;
	fn		text;
	col		name;
	ctype	regtype;
	ptype	text;
	partials text;
	view_oid regclass;
	part	regclass;
BEGIN
	IF width IS NULL OR width <= interval '0' OR extract(month FROM width) <> 0
	   OR extract(year FROM width) <> 0 THEN
		RAISE EXCEPTION 'a rollup width must be positive and have no months or years'
			USING ERRCODE = 'invalid_parameter_value',
				  DETAIL = 'date_bin, which buckets the rows, takes no width in months.';
	END IF;
	IF agg_functions IS NULL OR agg_columns IS NULL
	   OR cardinality(agg_functions) = 0
	   OR cardinality(agg_functions) <> cardinality(agg_columns) THEN
		RAISE EXCEPTION 'agg_functions and agg_columns must be non-empty and of the same length'
			USING ERRCODE = 'invalid_parameter_value';
	END IF;
	-- before anything is created: a source the rollup cannot track (#2112)
	PERFORM pgcolumnar.rollup_source_leaves(source);
	-- and a partitioned source whose partition set the caller cannot lock:
	-- refresh_rollup must lock it, and SELECT alone does not allow that, so the
	-- rollup could never be refreshed (review of #2339). The locks are taken as
	-- refresh_rollup takes them, and held until commit.
	BEGIN
		FOR part IN SELECT t.relid FROM pg_partition_tree(source) t
					 WHERE NOT t.isleaf ORDER BY t.level, t.relid LOOP
			EXECUTE format('LOCK TABLE ONLY %s IN SHARE UPDATE EXCLUSIVE MODE', part);
		END LOOP;
	EXCEPTION WHEN insufficient_privilege THEN
		RAISE EXCEPTION 'permission denied to lock the partition set of %', source
			USING ERRCODE = 'insufficient_privilege',
				  DETAIL = 'refresh_rollup locks every partitioned table in the source''s tree, which takes UPDATE, DELETE, TRUNCATE or (from PostgreSQL 17) MAINTAIN on each, not SELECT.',
				  HINT = 'Create the rollup as the source''s owner, or as a role granted one of those privileges on the partitioned tables and SELECT on each partition.';
	END;
	-- and each partition it reads: a refresh reads a partition's row groups, which
	-- takes SELECT on the partition itself, not only on the parent, and not on
	-- some of its columns (OffgridwithJD, review of #2339, B9)
	SELECT l.leaf INTO part FROM pgcolumnar.rollup_source_leaves(source) l
	 WHERE NOT has_table_privilege(l.leaf, 'SELECT') ORDER BY l.leaf::oid LIMIT 1;
	IF part IS NOT NULL THEN
		RAISE EXCEPTION 'permission denied for partition % of %', part, source
			USING ERRCODE = 'insufficient_privilege',
				  DETAIL = 'refresh_rollup and rebase_rollup read the row groups of each partition, which takes SELECT on the partition.',
				  HINT = 'Grant SELECT on each partition of the source to the role, or create the rollup as a role that may SELECT every partition. A partition attached later needs the same grant before the next refresh.';
	END IF;
	SELECT t.relid INTO view_oid FROM pg_partition_tree(source) t JOIN pg_class c ON c.oid = t.relid
	 WHERE t.isleaf AND c.relkind = 'f' ORDER BY t.relid LIMIT 1;
	IF view_oid IS NOT NULL THEN
		RAISE EXCEPTION 'partition % of % is a foreign table, so a rollup cannot track it', view_oid, source
			USING ERRCODE = 'feature_not_supported',
				  HINT = 'Create the rollup while the partition is still columnar: a rollup keeps the buckets of a partition tier_partition moves to Parquet.';
	END IF;
	SELECT a.atttypid::regtype INTO tstype FROM pg_attribute a
	 WHERE a.attrelid = source AND a.attname = ts_column AND NOT a.attisdropped;
	IF tstype IS DISTINCT FROM 'timestamptz'::regtype THEN
		RAISE EXCEPTION 'column "%" of % is not a timestamptz column', ts_column, source
			USING ERRCODE = 'invalid_parameter_value';
	END IF;

	-- Each aggregate checked against the five that combine across partial
	-- results, and each column against the source: structured input, never SQL
	-- text (#1294 point 11).
	FOR i IN 1 .. cardinality(agg_functions) LOOP
		fn := agg_functions[i];
		col := agg_columns[i];
		IF fn NOT IN ('count', 'sum', 'min', 'max', 'avg') THEN
			RAISE EXCEPTION '"%" is not an aggregate a rollup can combine', fn
				USING ERRCODE = 'invalid_parameter_value',
					  HINT = 'Use count, sum, min, max or avg.';
		END IF;
		IF col = '*' THEN
			IF fn <> 'count' THEN
				RAISE EXCEPTION '* goes only with count, not %', fn
					USING ERRCODE = 'invalid_parameter_value';
			END IF;
			cols := cols || ', count bigint NOT NULL';
			vcols := vcols || ', count';
			CONTINUE;
		END IF;
		SELECT a.atttypid::regtype INTO ctype FROM pg_attribute a
		 WHERE a.attrelid = source AND a.attname = col AND a.attnum > 0 AND NOT a.attisdropped;
		IF ctype IS NULL THEN
			RAISE EXCEPTION 'column "%" does not exist in %', col, source
				USING ERRCODE = 'invalid_parameter_value';
		END IF;
		ptype := CASE WHEN ctype IN ('int2'::regtype, 'int4'::regtype, 'int8'::regtype,
									  'numeric'::regtype) THEN 'numeric'
					  WHEN ctype IN ('float4'::regtype, 'float8'::regtype) THEN 'float8'
					  ELSE NULL END;
		IF fn IN ('sum', 'avg') AND ptype IS NULL THEN
			RAISE EXCEPTION '% of a % column cannot be folded', fn, ctype
				USING ERRCODE = 'invalid_parameter_value';
		END IF;
		CASE fn
			WHEN 'count' THEN
				cols := cols || format(', %I bigint NOT NULL', 'count_' || col);
				vcols := vcols || format(', %I', 'count_' || col);
			WHEN 'sum' THEN
				cols := cols || format(', %I %s', 'sum_' || col, ptype);
				vcols := vcols || format(', %I', 'sum_' || col);
			WHEN 'min', 'max' THEN
				cols := cols || format(', %I %s', fn || '_' || col, ctype);
				vcols := vcols || format(', %I', fn || '_' || col);
			WHEN 'avg' THEN
				cols := cols || format(', %I %s, %I bigint NOT NULL', 'avg_' || col || '__sum', ptype,
									   'avg_' || col || '__n');
				vcols := vcols || format(', (%I / nullif(%I, 0))::%s AS %I', 'avg_' || col || '__sum',
										 'avg_' || col || '__n', ptype, 'avg_' || col);
		END CASE;
	END LOOP;

	IF group_by IS NOT NULL THEN
		FOREACH col IN ARRAY group_by LOOP
			SELECT a.atttypid::regtype INTO ctype FROM pg_attribute a
			 WHERE a.attrelid = source AND a.attname = col AND a.attnum > 0 AND NOT a.attisdropped;
			IF ctype IS NULL THEN
				RAISE EXCEPTION 'group_by column "%" does not exist in %', col, source
					USING ERRCODE = 'invalid_parameter_value';
			END IF;
			gcols := gcols || format(', %I %s', col, ctype);
		END LOOP;
	END IF;

	-- In the source's schema: this function's search_path is pg_catalog, so
	-- current_schema() would name the system schema, not the caller's.
	SELECT n.nspname INTO nsp FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
	 WHERE c.oid = source;
	partials := rollup || '__partials';
	EXECUTE format('CREATE TABLE %I.%I (bucket timestamptz%s%s) USING %I',
				   nsp, partials, gcols, cols, access_method);
	-- FULL, so a FOR ALL TABLES publication, which covers this table, does not
	-- refuse refresh_rollup's UPDATE and DELETE of it (#2563). No key can be
	-- the identity: the bucket and the group_by columns may be NULL.
	EXECUTE format('ALTER TABLE %I.%I REPLICA IDENTITY FULL', nsp, partials);
	EXECUTE format('CREATE VIEW %I.%I AS SELECT bucket%s%s FROM %I.%I',
				   nsp, rollup,
				   (SELECT coalesce(string_agg(format(', %I', g), ''), '') FROM unnest(group_by) g),
				   vcols, nsp, partials);
	view_oid := format('%I.%I', nsp, rollup)::regclass;
	INSERT INTO pgcolumnar.rollup VALUES
		(view_oid, format('%I.%I', nsp, partials)::regclass, source,
		 (SELECT CASE WHEN c.relkind = 'p' THEN NULL ELSE pgcolumnar.get_storage_id(source) END
			FROM pg_class c WHERE c.oid = source),
		 source::oid, ts_column, width, origin,
		 coalesce(group_by, '{}'), agg_functions, agg_columns);
	RETURN view_oid;
END
$cr$;

COMMENT ON FUNCTION pgcolumnar.create_rollup(name, regclass, name, interval, timestamptz, name[], text[], name[], name)
	IS 'create an incremental rollup: a view of date_bin(width, ts_column, origin) buckets per group_by key, with count, sum, min, max or avg per (agg_functions, agg_columns); fill it with refresh_rollup (#1294)';

/*
 * The fold, one statement for one snapshot. Built per rollup from its catalog
 * row: every identifier through %I and every value through %L.
 */
CREATE FUNCTION pgcolumnar.refresh_rollup(rollup regclass)
	RETURNS bigint
	LANGUAGE plpgsql
	SET search_path = pg_catalog, pg_temp
AS $rr$
DECLARE
	r		pgcolumnar.rollup;
	changed	text;
	keys	text := '';
	keyeq	text := '';
	rowcols	text;
	rcols	name[];
	dsel	text := '';
	icols	text := '';
	isel	text := '';
	uset	text := '';
	i		int;
	fn		text;
	col		name;
	c		text;
	g		name;
	folded	bigint;
	refused	boolean;
	arms	text;		-- one TID range read per leaf with new groups (#2112)
	arm_leaves regclass[];
	moved	regclass;
	gone	oid[] := '{}';	-- tracked leaves no longer in the tree: retired (#2112)
	part	regclass;
	held_parts oid[] := '{}';	-- the partitioned members locked so far
	wabs	interval;
	rec_rows pgcolumnar.rollup_group[];
	forget_rows pgcolumnar.rollup_group[];
	recount_rows pgcolumnar.rollup_group[];
	record_rows pgcolumnar.rollup_group[];
	new_hist tstzmultirange;
	new_hist_null boolean;
	did_retire boolean;
	prev_rls text;
BEGIN
	-- A REPEATABLE READ caller's snapshot predates the lock below, so a refresh
	-- that waited for another would fold the same groups again.
	IF current_setting('transaction_isolation') <> 'read committed' THEN
		RAISE EXCEPTION 'refresh_rollup runs only at READ COMMITTED, not %',
			upper(current_setting('transaction_isolation'))
			USING ERRCODE = 'invalid_transaction_state';
	END IF;
	SELECT * INTO r FROM pgcolumnar.rollup x WHERE x.rollup = refresh_rollup.rollup;
	IF NOT FOUND THEN
		RAISE EXCEPTION '% is not a rollup', rollup USING ERRCODE = 'undefined_object';
	END IF;
	-- Self-conflicting, so two refreshes run one after the other; readers pass.
	EXECUTE format('LOCK TABLE %s IN SHARE UPDATE EXCLUSIVE MODE', r.partials);

	IF r.source::oid <> r.source_oid THEN
		RAISE EXCEPTION 'the source of rollup % is not the table its row groups were recorded from', rollup
			USING ERRCODE = 'object_not_in_prerequisite_state',
				  DETAIL = 'The rollup was restored from a dump, which does not carry the row groups it folded.',
				  HINT = 'If the rollup is current, pgcolumnar.rebase_rollup records the source''s row groups.';
	END IF;
	-- A partitioned source: hold its partition set still until commit, so the
	-- leaves listed here are the leaves the statement reads. ATTACH, DETACH
	-- (CONCURRENTLY too), DROP and CREATE ... PARTITION OF all lock the parent
	-- before the leaf, so they wait and cannot deadlock with this (#2112, measured
	-- on PG 15 to 19). ONLY: the leaves stay open to VACUUM.
	IF r.source_storage IS NULL THEN
		-- every partitioned member of the tree, the root first and each parent
		-- before its children, as core's DDL locks them, so neither deadlocks.
		-- An ATTACH into a sub-partitioned partition, or a DETACH CONCURRENTLY
		-- out of one, locks that partition and not the root (#2112, review of
		-- #2339). Listed again until a pass finds no member it has not locked: one
		-- could be attached under a parent between its listing and its lock.
		LOOP
			FOR part IN SELECT t.relid FROM pg_partition_tree(r.source) t
						 WHERE NOT t.isleaf AND t.relid <> ALL (held_parts)
						 ORDER BY t.level, t.relid LOOP
				EXECUTE format('LOCK TABLE ONLY %s IN SHARE UPDATE EXCLUSIVE MODE', part);
				held_parts := held_parts || part::oid;
			END LOOP;
			EXIT WHEN NOT FOUND;
		END LOOP;
		SELECT l.leaf INTO moved
		  FROM pgcolumnar.rollup_source_leaves(r.source) l
		  JOIN pgcolumnar.rollup_group rg ON rg.rollup = r.rollup AND rg.leaf = l.leaf::oid
		 WHERE rg.storage_id <> pgcolumnar.get_storage_id(l.leaf)
		 LIMIT 1;
		IF moved IS NOT NULL THEN
			RAISE EXCEPTION 'partition % of the source of rollup % was rewritten since its last refresh', moved, rollup
				USING ERRCODE = 'object_not_in_prerequisite_state',
					  HINT = 'If the rollup is current, pgcolumnar.rebase_rollup records the source''s new row groups.';
		END IF;
		-- a leaf whose buckets are history, back in the tree: its rows would be
		-- counted twice, once in the history and again as new groups
		SELECT l.leaf INTO moved
		  FROM pgcolumnar.rollup_source_leaves(r.source) l
		  JOIN pgcolumnar.rollup_leaf rl ON rl.rollup = r.rollup AND rl.leaf = l.leaf::oid
		 WHERE rl.kind = 'retired'
		 LIMIT 1;
		IF moved IS NOT NULL THEN
			RAISE EXCEPTION 'partition % of the source of rollup % was detached or dropped and its buckets kept as history', moved, rollup
				USING ERRCODE = 'object_not_in_prerequisite_state',
					  DETAIL = 'Folding its rows again would count them twice.',
					  HINT = 'If the rollup is current, pgcolumnar.rebase_rollup records the source''s row groups.';
		END IF;
		-- tracked leaves that left the tree are retired: their groups join the
		-- history in the statement below, as groups expire retires do
		SELECT coalesce(array_agg(rl.leaf ORDER BY rl.leaf), '{}') INTO gone
		  FROM pgcolumnar.rollup_leaf rl
		 WHERE rl.rollup = r.rollup AND rl.kind = 'columnar'
		   AND rl.leaf NOT IN (SELECT l.leaf::oid FROM pgcolumnar.rollup_source_leaves(r.source) l);
		-- a Parquet leaf is accepted only in the place of a tracked leaf, by its
		-- bound: tier_partition's swap. Any other is refused, since its rows
		-- would be in the source and never in the rollup.
		SELECT t.relid INTO moved
		  FROM pg_partition_tree(r.source) t JOIN pg_class c ON c.oid = t.relid
		 WHERE t.isleaf AND c.relkind = 'f'
		   AND NOT EXISTS (SELECT 1 FROM pgcolumnar.rollup_leaf rl
							WHERE rl.rollup = r.rollup AND rl.leaf = t.relid AND rl.kind = 'foreign')
		   AND NOT EXISTS (SELECT 1 FROM pgcolumnar.rollup_leaf rl
							WHERE rl.rollup = r.rollup AND (rl.kind = 'retired' OR rl.leaf = ANY (gone))
							  AND rl.bound = pg_get_expr(c.relpartbound, c.oid))
		 ORDER BY t.relid LIMIT 1;
		IF moved IS NOT NULL THEN
			RAISE EXCEPTION 'partition % of the source of rollup % is a foreign table the rollup never tracked', moved, rollup
				USING ERRCODE = 'feature_not_supported',
					  DETAIL = 'A rollup keeps the buckets of a partition tier_partition moved to Parquet, but cannot fold rows it never saw as columnar.',
					  HINT = 'Recreate the rollup, or, if it already counts those rows, pgcolumnar.rebase_rollup records the source as it is.';
		END IF;
		INSERT INTO pgcolumnar.rollup_leaf
		SELECT r.rollup, t.relid, 'foreign', pg_get_expr(c.relpartbound, c.oid)
		  FROM pg_partition_tree(r.source) t JOIN pg_class c ON c.oid = t.relid
		 WHERE t.isleaf AND c.relkind = 'f'
		ON CONFLICT ON CONSTRAINT rollup_leaf_pkey DO NOTHING;
		UPDATE pgcolumnar.rollup_leaf SET kind = 'retired'
		 WHERE rollup_leaf.rollup = r.rollup AND leaf = ANY (gone);
	ELSIF pgcolumnar.get_storage_id(r.source) <> r.source_storage THEN
		RAISE EXCEPTION 'the source of rollup % was rewritten since its last refresh', rollup
			USING ERRCODE = 'object_not_in_prerequisite_state',
				  HINT = 'If the rollup is current, pgcolumnar.rebase_rollup records the source''s new row groups.';
	END IF;
	-- The width as plain seconds: a timestamptz plus '1 day' is a calendar day
	-- in the session's zone, 23 or 25 hours across a DST change, while date_bin
	-- counts a day as 24 hours.
	wabs := make_interval(secs => extract(epoch FROM r.width)::float8);

	FOREACH g IN ARRAY r.group_by LOOP
		keys := keys || format(', %I', g);
		keyeq := keyeq || format(' AND p.%I IS NOT DISTINCT FROM d.%I', g, g);
	END LOOP;
	rcols := ARRAY[r.ts_column];
	FOR i IN 1 .. cardinality(r.agg_functions) LOOP
		fn := r.agg_functions[i];
		col := r.agg_columns[i];
		IF col = '*' THEN
			dsel := dsel || ', count(*) AS count';
			icols := icols || ', count';
			isel := isel || ', d.count';
			uset := uset || ', count = p.count + d.count';
			CONTINUE;
		END IF;
		IF NOT col = ANY (rcols) THEN rcols := rcols || col; END IF;
		CASE fn
			WHEN 'count' THEN
				c := 'count_' || col;
				dsel := dsel || format(', count(%I) AS %I', col, c);
				uset := uset || format(', %I = p.%I + d.%I', c, c, c);
			WHEN 'sum' THEN
				c := 'sum_' || col;
				dsel := dsel || format(', sum(%I)::%s AS %I', col,
									   (SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a
										 WHERE a.attrelid = r.partials AND a.attname = c), c);
				uset := uset || format(', %I = CASE WHEN p.%I IS NULL THEN d.%I WHEN d.%I IS NULL THEN p.%I ELSE p.%I + d.%I END',
									   c, c, c, c, c, c, c);
			WHEN 'min', 'max' THEN
				c := fn || '_' || col;
				dsel := dsel || format(', %s(%I) AS %I', fn, col, c);
				uset := uset || format(', %I = %s(p.%I, d.%I)', c,
									   CASE fn WHEN 'min' THEN 'least' ELSE 'greatest' END, c, c);
			WHEN 'avg' THEN
				c := 'avg_' || col || '__sum';
				dsel := dsel || format(', sum(%I)::%s AS %I, count(%I) AS %I', col,
									   (SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a
										 WHERE a.attrelid = r.partials AND a.attname = c), c,
									   col, 'avg_' || col || '__n');
				uset := uset || format(', %I = CASE WHEN p.%I IS NULL THEN d.%I WHEN d.%I IS NULL THEN p.%I ELSE p.%I + d.%I END',
									   c, c, c, c, c, c, c)
							 || format(', %I = p.%I + d.%I', 'avg_' || col || '__n',
									   'avg_' || col || '__n', 'avg_' || col || '__n');
				icols := icols || format(', %I', 'avg_' || col || '__n');
				isel := isel || format(', d.%I', 'avg_' || col || '__n');
		END CASE;
		icols := icols || format(', %I', c);
		isel := isel || format(', d.%I', c);
	END LOOP;
	FOREACH g IN ARRAY r.group_by LOOP
		IF NOT g = ANY (rcols) THEN rcols := rcols || g; END IF;
	END LOOP;
	-- each source column once: sum, min and max of v all read the same v
	SELECT string_agg(format('%I', x), ', ' ORDER BY o) INTO rowcols
	  FROM unnest(rcols) WITH ORDINALITY u(x, o);

	INSERT INTO pgcolumnar.rollup_leaf
	SELECT r.rollup, l.leaf, 'columnar', pg_get_expr(c.relpartbound, c.oid)
	  FROM pgcolumnar.rollup_source_leaves(r.source) l JOIN pg_class c ON c.oid = l.leaf
	ON CONFLICT ON CONSTRAINT rollup_leaf_pkey DO NOTHING;

	-- The new rows are read one TID range per group, from the leaf that holds
	-- the group: a TID names a row only within one relation. A statement cannot
	-- take a table name from a row, so each leaf with unrecorded groups gets
	-- its own arm, and only those leaves: a source of hundreds of partitions,
	-- most of them unchanged, gets as many arms as leaves that changed (#2112).
	-- The statement folds only those leaves' new groups; a group a leaf
	-- without an arm gains meanwhile waits for the next refresh.
	SELECT coalesce(string_agg(format($a$
			UNION ALL
			SELECT ng.storage_id, ng.group_number, s.* FROM new_groups ng, held,
			LATERAL (SELECT %1$s FROM ONLY %2$s
					  WHERE ctid >= pgcolumnar.row_tid(ng.first_row_number)
						AND ctid <= pgcolumnar.row_tid(ng.first_row_number + ng.row_count - 1)
					 OFFSET 0) s
			 WHERE ng.leaf = %3$L::regclass$a$, rowcols, l.leaf, l.leaf), '' ORDER BY l.leaf::oid), ''),
		   coalesce(array_agg(l.leaf ORDER BY l.leaf::oid), '{}')
	  INTO arms, arm_leaves
	  FROM (SELECT DISTINCT c.leaf FROM pgcolumnar.rollup_source_groups(r.source) c
			 WHERE NOT EXISTS (SELECT 1 FROM pgcolumnar.rollup_group rg
								WHERE rg.rollup = r.rollup AND rg.storage_id = c.storage_id
								  AND rg.group_number = c.group_number)) l;
	-- the arm count, for the suite's scale arm (#2112 point 2)
	RAISE DEBUG 'refresh_rollup %: % leaves with new row groups', rollup, cardinality(arm_leaves);

	-- ONE statement, so one snapshot, for all of it:
	--   * the groups. A recorded group that expire retired (keep history, the
	--     owner's decision on #1294) leaves the record and its range joins the
	--     rollup's history. Any other recorded group that is gone, or whose
	--     deleted count moved, is CHANGED.
	--   * the dirty buckets: every bucket a changed group's recorded range covers,
	--     and the NULL bucket when it had rows without a ts. Their partials are
	--     deleted and recomputed from the source's live rows.
	--   * the rows of the new groups (one TID range per group, so only their row
	--     groups are read), folded into the clean buckets only: the recompute
	--     already counts their rows in the dirty ones.
	--   * the record: changed groups recounted or forgotten, new ones added with
	--     the range of their rows.
	-- A group that commits while this runs is in none of it, and the next
	-- refresh takes it. Reading retirement here, not in an earlier statement,
	-- keeps a group expire retires meanwhile from looking deleted.
	-- pgcolumnar.rollup_pause holds the statement open for that arm.
	-- Snapshot this rollup's recorded groups and history AFTER taking
	-- SHARE UPDATE EXCLUSIVE on r.partials, while row_security is on, so
	-- pgcolumnar.rollup and pgcolumnar.rollup_group keep enforcing their
	-- owner policies for non-superuser callers, a refresh that waited on
	-- another sees the history that refresh retired (#2575 review B1), and
	-- the statement below reads the source and writes partials with
	-- row_security = off (#2575).
	SELECT x.history, x.history_has_null INTO r.history, r.history_has_null
	  FROM pgcolumnar.rollup x WHERE x.rollup = r.rollup;
	SELECT coalesce(array_agg(rg), '{}') INTO rec_rows
	  FROM pgcolumnar.rollup_group rg
	 WHERE rg.rollup = r.rollup;

	prev_rls := current_setting('row_security');
	PERFORM set_config('row_security', 'off', true);
	EXECUTE format($f$
		WITH cur AS (
			SELECT * FROM pgcolumnar.rollup_source_groups(%1$L::regclass)
		), ret AS (
			SELECT * FROM pgcolumnar.rollup_source_retired(%1$L::regclass)
			UNION ALL
			-- the groups of leaves that left the tree, retired as they were
			SELECT rg.storage_id, rg.group_number, rg.deleted_count
			  FROM unnest($1) rg
			 WHERE rg.leaf = ANY (%20$L::oid[])
		), held AS (
			SELECT pg_sleep(CASE WHEN current_setting('pgcolumnar.rollup_pause', true) = 'on'
								 THEN 2 ELSE 0 END) AS slept
		), rec AS (
			SELECT * FROM unnest($1)
		), retiring AS (
			SELECT rg.* FROM rec rg
			 WHERE (rg.storage_id, rg.group_number) IN (SELECT t.storage_id, t.group_number FROM ret t)
		), changed AS (
			SELECT rg.storage_id, rg.group_number, rg.ts_min, rg.ts_max, rg.ts_has_null,
				   c.row_count AS now_rows, c.deleted_count AS now_deleted
			  FROM rec rg LEFT JOIN cur c USING (storage_id, group_number)
			 WHERE (rg.storage_id, rg.group_number) NOT IN (SELECT t.storage_id, t.group_number FROM ret t)
			   AND (c.group_number IS NULL OR c.deleted_count <> rg.deleted_count)
		), dirty AS (
			SELECT coalesce(range_agg(tstzrange(date_bin(%4$L::interval, ch.ts_min, %6$L::timestamptz),
												date_bin(%4$L::interval, ch.ts_max, %6$L::timestamptz)
												+ %17$L::interval))
								FILTER (WHERE ch.ts_min IS NOT NULL), '{}') AS b,
				   coalesce(bool_or(ch.ts_has_null), false) AS n
			  FROM changed ch
		), kept AS (
			SELECT $2 + coalesce((SELECT range_agg(tstzrange(t.ts_min, t.ts_max, '[]')) FROM retiring t
										  WHERE t.ts_min IS NOT NULL), '{}') AS m,
				   $3 OR coalesce((SELECT bool_or(t.ts_has_null) FROM retiring t), false) AS n
		), blocked AS (
			SELECT 1 FROM dirty d, kept k WHERE d.b && k.m OR (d.n AND k.n)
			UNION ALL
			-- rows deleted since the last refresh from a group expire then
			-- retired: they are gone, so their buckets cannot be recomputed
			SELECT 1 FROM retiring t JOIN ret x USING (storage_id, group_number)
			 WHERE x.deleted_count <> t.deleted_count
		), new_groups AS (
			SELECT c.* FROM cur c
			 WHERE c.leaf = ANY (%18$L::regclass[])
			   AND NOT EXISTS (SELECT 1 FROM rec rg
								WHERE rg.storage_id = c.storage_id AND rg.group_number = c.group_number)
		), rows AS MATERIALIZED (
			-- typed by an arm that reads nothing, then one arm per leaf (above).
			-- OFFSET 0 keeps each subquery from being pulled up into a join:
			-- PostgreSQL builds a TID range scan only from a relation's own
			-- restrictions, and as a join clause the range read every group.
			SELECT NULL::bigint AS pgcolumnar__storage, NULL::bigint AS pgcolumnar__group, s.*
			  FROM (SELECT %3$s FROM %1$s WHERE false OFFSET 0) s
			%19$s
		), fold AS (
			SELECT w.* FROM rows w, dirty d
			 WHERE NOT CASE WHEN w.%5$I IS NULL THEN d.n
							ELSE d.b @> date_bin(%4$L::interval, w.%5$I, %6$L::timestamptz) END
		), recomputed AS MATERIALIZED (
			-- one range predicate per span of dirty buckets, so zone maps prune
			SELECT s.* FROM dirty d, held, unnest(d.b) u(span),
			LATERAL (SELECT %3$s FROM %1$s
					  WHERE %5$I >= lower(u.span) AND %5$I < upper(u.span) OFFSET 0) s
			UNION ALL
			SELECT s.* FROM dirty d, held,
			LATERAL (SELECT %3$s FROM %1$s WHERE %5$I IS NULL OFFSET 0) s
			 WHERE d.n
		), delta AS (
			SELECT date_bin(%4$L::interval, %5$I, %6$L::timestamptz) AS bucket%7$s%8$s
			  FROM fold GROUP BY 1%9$s
		), redo AS (
			SELECT date_bin(%4$L::interval, %5$I, %6$L::timestamptz) AS bucket%7$s%8$s
			  FROM recomputed GROUP BY 1%9$s
		), cleared AS (
			DELETE FROM %10$s p USING dirty d
			 WHERE CASE WHEN p.bucket IS NULL THEN d.n ELSE d.b @> p.bucket END
		), upd AS (
			UPDATE %10$s p SET %11$s
			  FROM delta d WHERE p.bucket IS NOT DISTINCT FROM d.bucket%12$s
			RETURNING p.bucket%13$s
		), ins AS (
			INSERT INTO %10$s (bucket%7$s%14$s)
			SELECT d.bucket%15$s%16$s FROM delta d
			 WHERE NOT EXISTS (SELECT 1 FROM upd p WHERE p.bucket IS NOT DISTINCT FROM d.bucket%12$s)
		), reins AS (
			INSERT INTO %10$s (bucket%7$s%14$s)
			SELECT d.bucket%15$s%16$s FROM redo d
		)
		SELECT (SELECT count(*) FROM fold) + (SELECT count(*) FROM recomputed),
			   EXISTS (SELECT 1 FROM blocked),
			   coalesce((SELECT array_agg(ROW(%2$L::regclass, t.group_number, 0::bigint, 0::bigint,
											  NULL::timestamptz, NULL::timestamptz, false,
											  t.storage_id, 0::oid)::pgcolumnar.rollup_group)
						   FROM (SELECT t.storage_id, t.group_number FROM retiring t
								 UNION ALL
								 SELECT ch.storage_id, ch.group_number FROM changed ch
								  WHERE ch.now_rows IS NULL) t), '{}'),
			   coalesce((SELECT array_agg(ROW(%2$L::regclass, ch.group_number, ch.now_rows, ch.now_deleted,
											  NULL::timestamptz, NULL::timestamptz, false,
											  ch.storage_id, 0::oid)::pgcolumnar.rollup_group)
						   FROM changed ch WHERE ch.now_rows IS NOT NULL), '{}'),
			   coalesce((SELECT array_agg(ROW(%2$L::regclass, ng.group_number, ng.row_count, ng.deleted_count,
											  x.lo, x.hi, coalesce(x.has_null, false),
											  ng.storage_id, ng.leaf::oid)::pgcolumnar.rollup_group)
						   FROM new_groups ng
						   LEFT JOIN (SELECT w.pgcolumnar__storage, w.pgcolumnar__group, min(w.%5$I) AS lo,
											 max(w.%5$I) AS hi, bool_or(w.%5$I IS NULL) AS has_null
										FROM rows w GROUP BY 1, 2) x
							 ON x.pgcolumnar__storage = ng.storage_id AND x.pgcolumnar__group = ng.group_number), '{}'),
			   (SELECT k.m FROM kept k),
			   (SELECT k.n FROM kept k),
			   EXISTS (SELECT 1 FROM retiring)
		$f$,
		r.source, r.rollup, rowcols, r.width, r.ts_column, r.origin,
		keys, dsel,
		(SELECT coalesce(string_agg(format(', %s', n + 1), ''), '') FROM generate_series(1, cardinality(r.group_by)) n),
		r.partials, substr(uset, 3), keyeq,
		(SELECT coalesce(string_agg(format(', p.%I', x), ''), '') FROM unnest(r.group_by) x),
		icols,
		(SELECT coalesce(string_agg(format(', d.%I', x), ''), '') FROM unnest(r.group_by) x),
		isel, wabs, arm_leaves, arms, gone)
	INTO folded, refused, forget_rows, recount_rows, record_rows, new_hist, new_hist_null, did_retire
	USING rec_rows, r.history, r.history_has_null;
	PERFORM set_config('row_security', prev_rls, true);
	-- Raised after the statement, so everything it wrote rolls back with it.
	IF refused THEN
		RAISE EXCEPTION 'rollup %: a changed row group of its source reaches buckets whose raw rows retention removed', rollup
			USING ERRCODE = 'feature_not_supported',
				  DETAIL = 'Recomputing those buckets from the source would drop the history they keep, or the rows to recompute them from are gone.',
				  HINT = 'If the rollup is right as it stands, pgcolumnar.rebase_rollup records the source''s current row groups.';
	END IF;
	IF cardinality(forget_rows) > 0 THEN
		DELETE FROM pgcolumnar.rollup_group rg
		 WHERE rg.rollup = r.rollup
		   AND (rg.storage_id, rg.group_number) IN (
				   SELECT f.storage_id, f.group_number FROM unnest(forget_rows) f);
	END IF;
	IF cardinality(recount_rows) > 0 THEN
		UPDATE pgcolumnar.rollup_group rg
		   SET row_count = c.row_count, deleted_count = c.deleted_count
		  FROM unnest(recount_rows) c
		 WHERE rg.rollup = r.rollup
		   AND rg.storage_id = c.storage_id AND rg.group_number = c.group_number;
	END IF;
	IF cardinality(record_rows) > 0 THEN
		INSERT INTO pgcolumnar.rollup_group
		SELECT * FROM unnest(record_rows);
	END IF;
	IF did_retire THEN
		UPDATE pgcolumnar.rollup x SET history = new_hist, history_has_null = new_hist_null
		 WHERE x.rollup = r.rollup;
	END IF;
	RETURN folded;
END
$rr$;

COMMENT ON FUNCTION pgcolumnar.refresh_rollup(regclass)
	IS 'bring a rollup up to date in one statement: fold the rows of row groups appended to its source since the last refresh, and recompute the buckets of groups deleted from or rewritten since, except buckets that keep retained history; returns the rows folded and recomputed (#1294)';

CREATE FUNCTION pgcolumnar.rebase_rollup(rollup regclass)
	RETURNS bigint
	LANGUAGE plpgsql
	SET search_path = pg_catalog, pg_temp
AS $rb$
DECLARE
	r		pgcolumnar.rollup;
	n		bigint := 0;
	k		bigint;
	lf		regclass;
	part	regclass;
	held_parts oid[] := '{}';	-- the partitioned members locked so far
	grp_rows pgcolumnar.rollup_group[];
	prev_rls text;
BEGIN
	SELECT * INTO r FROM pgcolumnar.rollup x WHERE x.rollup = rebase_rollup.rollup;
	IF NOT FOUND THEN
		RAISE EXCEPTION '% is not a rollup', rollup USING ERRCODE = 'undefined_object';
	END IF;
	EXECUTE format('LOCK TABLE %s IN SHARE UPDATE EXCLUSIVE MODE', r.partials);
	-- the partition set held still, as refresh_rollup holds it: the leaves are
	-- listed by several statements below, and must be the same leaves in each
	IF r.source_storage IS NULL THEN
		-- every partitioned member of the tree, the root first and each parent
		-- before its children, as core's DDL locks them, so neither deadlocks.
		-- An ATTACH into a sub-partitioned partition, or a DETACH CONCURRENTLY
		-- out of one, locks that partition and not the root (#2112, review of
		-- #2339). Listed again until a pass finds no member it has not locked: one
		-- could be attached under a parent between its listing and its lock.
		LOOP
			FOR part IN SELECT t.relid FROM pg_partition_tree(r.source) t
						 WHERE NOT t.isleaf AND t.relid <> ALL (held_parts)
						 ORDER BY t.level, t.relid LOOP
				EXECUTE format('LOCK TABLE ONLY %s IN SHARE UPDATE EXCLUSIVE MODE', part);
				held_parts := held_parts || part::oid;
			END LOOP;
			EXIT WHEN NOT FOUND;
		END LOOP;
	END IF;
	-- Read the source and partials with row_security = off so a policy never
	-- narrows recorded group bounds or runs against filtered partials (#2575).
	-- Probing r.source and r.partials here also covers a partitioned parent
	-- whose leaves carry no policy of their own, and an empty source.
	prev_rls := current_setting('row_security');
	PERFORM set_config('row_security', 'off', true);
	EXECUTE format('SELECT FROM %s WHERE false', r.source);
	EXECUTE format('SELECT FROM %s WHERE false', r.partials);
	PERFORM set_config('row_security', prev_rls, true);

	-- The caller asserts the rollup is current: the source's groups are recorded
	-- as folded, and the rollup's rows are not touched (#1294 point 9).
	-- Each group's time range is read from its rows, one TID range per group,
	-- so a rebase reads the whole source. The history stays as it was.
	DELETE FROM pgcolumnar.rollup_group rg WHERE rg.rollup = r.rollup;
	-- and the leaves as they are now: every columnar leaf tracked, every
	-- Parquet leaf accepted (#2112). A retired leaf still out of the tree stays
	-- retired: the history keeps its buckets, so if it were forgotten a later
	-- re-attach would fold its rows a second time (review of #2339, B3). Any
	-- leaf in the tree now, whatever its kind, is recorded afresh below.
	DELETE FROM pgcolumnar.rollup_leaf rl
	 WHERE rl.rollup = r.rollup
	   AND (rl.kind <> 'retired'
			OR rl.leaf IN (SELECT t.relid FROM pg_partition_tree(r.source) t WHERE t.isleaf));
	INSERT INTO pgcolumnar.rollup_leaf
	SELECT r.rollup, l.leaf, 'columnar', pg_get_expr(c.relpartbound, c.oid)
	  FROM pgcolumnar.rollup_source_leaves(r.source) l JOIN pg_class c ON c.oid = l.leaf;
	INSERT INTO pgcolumnar.rollup_leaf
	SELECT r.rollup, t.relid, 'foreign', pg_get_expr(c.relpartbound, c.oid)
	  FROM pg_partition_tree(r.source) t JOIN pg_class c ON c.oid = t.relid
	 WHERE t.isleaf AND c.relkind = 'f';
	-- One leaf at a time: a TID names a row only within its own leaf (#2112).
	-- Each leaf's row read runs with row_security = off; the catalog INSERT
	-- runs afterwards with row_security restored (#2575).
	FOR lf IN SELECT l.leaf FROM pgcolumnar.rollup_source_leaves(r.source) l LOOP
		prev_rls := current_setting('row_security');
		PERFORM set_config('row_security', 'off', true);
		EXECUTE format($f$
			SELECT coalesce(array_agg(ROW(%2$L::regclass, s.group_number, s.row_count, s.deleted_count,
										  x.lo, x.hi, coalesce(x.has_null, false),
										  s.storage_id, s.leaf::oid)::pgcolumnar.rollup_group), '{}')
			  FROM pgcolumnar.rollup_source_groups(%1$L::regclass, %4$L::regclass) s,
			  LATERAL (SELECT min(%3$I) AS lo, max(%3$I) AS hi, bool_or(%3$I IS NULL) AS has_null
						 FROM ONLY %4$s
						WHERE ctid >= pgcolumnar.row_tid(s.first_row_number)
						  AND ctid <= pgcolumnar.row_tid(s.first_row_number + s.row_count - 1)) x
			$f$, r.source, r.rollup, r.ts_column, lf)
		INTO grp_rows;
		PERFORM set_config('row_security', prev_rls, true);
		IF cardinality(grp_rows) > 0 THEN
			INSERT INTO pgcolumnar.rollup_group
			SELECT * FROM unnest(grp_rows);
			GET DIAGNOSTICS k = ROW_COUNT;
			n := n + k;
		END IF;
	END LOOP;
	UPDATE pgcolumnar.rollup x
	   SET source_storage = (SELECT CASE WHEN c.relkind = 'p' THEN NULL
										 ELSE pgcolumnar.get_storage_id(r.source) END
							   FROM pg_class c WHERE c.oid = r.source),
								  source_oid = r.source::oid
	 WHERE x.rollup = r.rollup;
	RETURN n;
END
$rb$;

COMMENT ON FUNCTION pgcolumnar.rebase_rollup(regclass)
	IS 'record a rollup''s source row groups as folded without touching the rollup, after the source was rewritten; the caller asserts the rollup is current (#1294)';

-- #1795: export_parquet's server form is the server argument of the one
-- definition above (#2116). tier_partition writes through it.

-- #1957: does a foreign table whose path is `pattern` read `path`, as one of
-- the names the glob expands to? It matches with the reader's own code:
-- fnmatch for an s3:// key, glob(3) for a local path, over a tree in memory.
-- tier_partition's check calls it, so the check agrees with the reader. It
-- reads no file and takes no relation, so it needs no privilege, as row_tid.
-- It is VOLATILE: its answer follows LC_COLLATE, and glibc can answer a rare
-- range differently from one call to the next (#1964 review).
CREATE FUNCTION pgcolumnar.path_glob_matches(pattern text, path text)
	RETURNS boolean
	LANGUAGE C VOLATILE STRICT PARALLEL SAFE
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_path_glob_matches';

COMMENT ON FUNCTION pgcolumnar.path_glob_matches(text, text)
	IS 'true when a foreign table whose path is pattern expands it, as a glob, to path: the reader''s fnmatch for an s3:// key, its glob(3) for a local path; reads no file (#1957)';

-- #1295: move a cold columnar partition to Parquet in one transaction.
CREATE FUNCTION pgcolumnar.tier_partition(partition regclass, server name, path text,
										  lock_wait interval DEFAULT '10 seconds')
	RETURNS bigint
	LANGUAGE plpgsql
	SET search_path = pg_catalog, pg_temp
	-- the detail's escape pattern holds backslashes (#1946 review, #1960)
	SET standard_conforming_strings = on
AS $tier$
DECLARE
	fault	text := coalesce(current_setting('pgcolumnar.tier_fault_after', true), '');
	rel		pg_class;
	parent	regclass;
	bound	text;
	fdw		name;
	isparquet boolean;
	cols	text;
	deps	text;
	note	text;
	acl		record;
	moved	bigint;
	seen	bigint;
	cand	record;
	said	text;
	hit		boolean;
	kind	text;
	hrel	regclass;
	hpath	text;
	hice	boolean;
	lim_msg	text;
	lim_detail text;
	pass	int;
	callers_timeout text := current_setting('lock_timeout');
	dd		text;
BEGIN
	-- A REPEATABLE READ or SERIALIZABLE snapshot predates the lock taken below, so
	-- the export would miss rows committed in between, and DROP would take them
	-- (#1295, measured by @jdatcmd). Under READ COMMITTED every statement here
	-- takes a fresh snapshot, so the export sees everything the lock let finish.
	IF current_setting('transaction_isolation') <> 'read committed' THEN
		RAISE EXCEPTION 'tier_partition runs only at READ COMMITTED, not %',
			upper(current_setting('transaction_isolation'))
			USING ERRCODE = 'invalid_transaction_state',
				  DETAIL = 'An older snapshot would export fewer rows than the partition holds, and the rest would be dropped with it.';
	END IF;

	SELECT * INTO rel FROM pg_class WHERE oid = partition;
	IF NOT rel.relispartition THEN
		RAISE EXCEPTION '"%" is not a partition', partition
			USING ERRCODE = 'wrong_object_type';
	END IF;
	-- A partition that is not columnar is refused by export_parquet, before
	-- anything moves; a check of its own here was measured redundant.
	bound := pg_get_expr(rel.relpartbound, rel.oid);
	IF bound = 'DEFAULT' THEN
		RAISE EXCEPTION 'the DEFAULT partition "%" cannot be tiered', partition
			USING ERRCODE = 'feature_not_supported',
				  DETAIL = 'A foreign partition cannot take the rows no other partition accepts.';
	END IF;
	-- The server's wrapper is known by its handler, as the path check below
	-- knows the Parquet reader (#1963): a wrapper made with
	-- pgcolumnar.parquet_fdw_handler under another name is the Parquet writer
	-- and reader too, and export_parquet takes it by the same rule.
	SELECT w.fdwname, w.fdwhandler = 'pgcolumnar.parquet_fdw_handler()'::regprocedure
	  INTO fdw, isparquet
	  FROM pg_foreign_server s
		JOIN pg_foreign_data_wrapper w ON w.oid = s.srvfdw WHERE s.srvname = server;
	IF fdw IS NULL THEN
		RAISE EXCEPTION 'server "%" does not exist', server USING ERRCODE = 'undefined_object';
	ELSIF NOT isparquet THEN
		RAISE EXCEPTION 'server "%" uses the % wrapper, whose handler is not pgcolumnar.parquet_fdw_handler', server, fdw
			USING ERRCODE = 'wrong_object_type';
	END IF;

	-- The move writes the file and then reads it back through the foreign
	-- partition, as the caller, before it commits (#1795). The export needs
	-- pg_write_server_files and a foreign table reads a file only for a member of
	-- pg_read_server_files, so a caller without both is refused here, before
	-- anything is written, rather than after the export.
	IF NOT (pg_has_role(current_user, 'pg_write_server_files', 'USAGE')
			AND pg_has_role(current_user, 'pg_read_server_files', 'USAGE')) THEN
		RAISE EXCEPTION 'must be superuser or a member of both the pg_write_server_files and the pg_read_server_files roles to tier a partition'
			USING ERRCODE = 'insufficient_privilege',
				  DETAIL = 'tier_partition writes the file and reads it back through the foreign partition before it commits.';
	END IF;

	SELECT i.inhparent INTO parent FROM pg_inherits i WHERE i.inhrelid = partition;
	-- ATTACH of a foreign table is not allowed under a UNIQUE index; refused here,
	-- before the export, rather than at step 5 with an orphan file behind it.
	IF EXISTS (SELECT 1 FROM pg_index WHERE indrelid = parent AND (indisunique OR indisprimary)) THEN
		RAISE EXCEPTION '"%" has a UNIQUE index or primary key, so a foreign partition cannot be attached to it', parent
			USING ERRCODE = 'feature_not_supported';
	END IF;
	-- DROP would fail on a dependent, or remove it silently with CASCADE. Allowed:
	-- the partition's own row type, TOAST table and indexes, its own constraints
	-- other than foreign keys, its defaults, and triggers cloned from the parent,
	-- all of which the foreign partition does not need or gets again on ATTACH.
	SELECT string_agg(pg_describe_object(d.classid, d.objid, d.objsubid), ', ' ORDER BY 1)
	  INTO deps
	  FROM pg_depend d
	 WHERE d.refclassid = 'pg_class'::regclass AND d.refobjid = partition
	   AND NOT (d.classid = 'pg_type'::regclass
			 OR d.classid = 'pg_attrdef'::regclass
			 OR (d.classid = 'pg_class'::regclass AND
				 (SELECT c.relkind FROM pg_class c WHERE c.oid = d.objid) IN ('t', 'i', 'I'))
			 OR (d.classid = 'pg_constraint'::regclass AND EXISTS
				 (SELECT 1 FROM pg_constraint k WHERE k.oid = d.objid
				  AND k.conrelid = partition AND k.contype <> 'f'))
			 OR (d.classid = 'pg_trigger'::regclass AND EXISTS
				 (SELECT 1 FROM pg_trigger t WHERE t.oid = d.objid AND t.tgparentid <> 0)));
	IF deps IS NOT NULL THEN
		RAISE EXCEPTION 'other objects depend on partition "%"', partition
			USING ERRCODE = 'dependent_objects_still_exist',
				  DETAIL = format('Dropping the partition would fail on, or remove: %s.', deps);
	END IF;
	-- export_parquet overwrites an existing file without a word. A file another
	-- foreign table in this database reads is refused; one only a failed earlier
	-- attempt left behind is overwritten, so a retry can use the same path.
	-- A foreign table reads every file its path expands to, as pq_resolve_paths
	-- expands it (#1941). So the path is refused when a table's path is:
	--   - the same path;
	--   - a remote directory (it ends in '/'), or any local path, and the path
	--     lies below it at any depth. Nothing lies below a local file, so a
	--     local path that is not a directory refuses nothing more;
	--   - a glob that the path matches. pgcolumnar.path_glob_matches answers
	--     with the reader's own code: fnmatch for an s3:// key, and glob(3)
	--     for a local path, over a tree in memory that holds only the path.
	--     So the check agrees with the reader by construction (#1957, #1962).
	-- Both paths are normalised first (#1936): a remote scheme matches in any
	-- case, s3a:// and s3n:// match s3:// (#1930), and so does the host of an
	-- http(s) URL. The bucket and key keep their case.
	-- A local path is compared twice: as written, and in the lexical form the
	-- kernel gives it when no symbolic link is involved (#1965, #1959). That
	-- form folds a run of '/' into one, drops a '.' name, and drops a name with
	-- the '..' after it; a '..' at the root stays at the root. A path is refused
	-- when either comparison refuses it, so the second one only adds refusals.
	-- glob(3) and open(2) read '//' and '/./' so, and the Iceberg reader
	-- resolves its location with realpath. A symbolic link is not resolved: it
	-- needs the file system at the time of the call, and the link can change
	-- after it.
	-- A relative local path names a file under the backend's working
	-- directory, the data directory. So every comparison above also runs on
	-- each local path resolved against current_setting('data_directory'), in
	-- the form as written and in the folded form (#2004). The rule mirrors
	-- pq_local_resolve in src/columnar_parquet_reader.c, which resolves for
	-- path_glob_matches (#2001): an absolute path and '' are kept, and any
	-- other local path p becomes data_directory || '/' || p. The glob arm
	-- passes the paths as written, and path_glob_matches resolves them itself.
	-- Resolving is unsound when data_directory holds *, ?, [ or a backslash,
	-- or when it is not the working directory as getcwd(3) spells it (a
	-- symbolic link in it, say). pq_local_glob_match then answers true for any
	-- relative pattern, so path_glob_matches('?', '') is true exactly then: ''
	-- matches no pattern otherwise. That call asks the C code its own
	-- condition rather than copying it. When it is true, a table on a local
	-- path refuses a local target whenever either of the two is relative:
	-- refuse more, not less. The call is made only for such a pair.
	-- current_setting('data_directory') needs pg_read_all_settings, which a
	-- caller holding the two server-file roles need not have. For such a
	-- caller nothing is resolved, and such a pair is refused in the same way.
	-- A table on a relative glob is left out of that rule (#2013): the glob
	-- arm covers it, as path_glob_matches resolves a relative pattern itself
	-- and needs no privilege. Where resolving is unsound, the matcher refuses
	-- every such pattern anyway. The rule still holds for that table when
	-- the target lies under the table's path in the folded form, as under a
	-- directory: a directory of that literal name is read as a directory,
	-- which the glob arm does not see.
	-- An s3://, gs://, az:// or http(s) key is not folded: '//' and '.' are
	-- part of a key.
	-- A NULL path matches nothing, so it reaches the null refusal (#1937 review).
	-- Only a wrapper with pgcolumnar's Parquet handler reads path= as above.
	-- Another wrapper's path option means what that wrapper says, so it is not
	-- read (#1949). An Iceberg foreign table (pgcolumnar's Iceberg handler) has
	-- no path option: it reads data files under its table location, which is
	-- the parent of the directory holding metadata_path. The location is cut
	-- as the reader cuts it: the part before the last '/', taken twice, where
	-- a path with no '/' gives '.' and '/x' gives '/'. A path under that
	-- location is refused, as under a directory. The reader refuses any file
	-- outside the location, so this covers every file it reads (#1949). The
	-- location always ends in '/', so read as a glob it can match only a path
	-- that ends in '/', which names no file (#1955 review).
	-- path_glob_matches raises 54000 for a pattern too large to match safely.
	-- The move then fails closed, and the error names the foreign table and
	-- its path (#1974). A table that really reads the path is reported first.
	-- Only a row whose pattern holds *, ? or [ calls the matcher, each in a
	-- block of its own, so a table without a glob costs no subtransaction.
	-- A row that reads the path without a glob comes first, so it costs no
	-- call of the matcher; then the rows go in the order of their oid.
	IF pg_has_role(current_user, 'pg_read_all_settings', 'USAGE') THEN
		dd := current_setting('data_directory');
	END IF;
	FOR cand IN
		SELECT h.* FROM (
		SELECT c.relid, c.opath, c.ice, c.tp, c.fp, c.ntp, c.nfp,
			   (c.tp = c.fp
				OR (c.fp ~ '^(s3|gs|az|https?)://' AND right(c.fp, 1) = '/' AND starts_with(c.tp, c.fp))
				OR (c.fp !~ '^(s3|gs|az|https?)://' AND c.fp <> ''
					AND starts_with(c.tp, rtrim(c.fp, '/') || '/'))
				OR c.ntp = c.nfp
				OR (c.nfp !~ '^(s3|gs|az|https?)://' AND c.nfp <> ''
					AND starts_with(c.ntp, rtrim(c.nfp, '/') || '/'))
				-- each local path resolved against the data directory (#2004)
				OR c.rtp = c.rfp
				OR (c.rfp !~ '^(s3|gs|az|https?)://' AND c.rfp <> ''
					AND starts_with(c.rtp, rtrim(c.rfp, '/') || '/'))
				OR c.nrtp = c.nrfp
				OR (c.nrfp !~ '^(s3|gs|az|https?)://' AND c.nrfp <> ''
					AND starts_with(c.nrtp, rtrim(c.nrfp, '/') || '/'))
				OR CASE WHEN c.tp !~ '^(s3|gs|az|https?)://' AND c.fp !~ '^(s3|gs|az|https?)://'
							 AND c.tp <> '' AND c.fp <> ''
							 AND (left(c.tp, 1) <> '/' OR left(c.fp, 1) <> '/')
							 -- a table on a relative glob, to the glob arm (#2013)
							 AND NOT (c.fp ~ '[*?[]' AND left(c.fp, 1) <> '/'
									  AND strpos('/' || c.ntp, '/' || rtrim(c.nfp, '/') || '/') = 0)
						THEN dd IS NULL OR pgcolumnar.path_glob_matches('?', '')
						ELSE false END) AS hit
	  FROM (SELECT t.ftrelid::regclass AS relid, f.ice, f.opath,
				   v.np[1] AS tp, v.np[2] AS fp, nz.nn[1] AS ntp, nz.nn[2] AS nfp,
				   rz.rr[1] AS rtp, rz.rr[2] AS rfp, nz.nn[3] AS nrtp, nz.nn[4] AS nrfp
			  FROM pg_foreign_table t
			  JOIN pg_foreign_server fs ON fs.oid = t.ftserver
			  JOIN pg_foreign_data_wrapper w ON w.oid = fs.srvfdw,
				   unnest(t.ftoptions) AS o(opt),
				   LATERAL (SELECT w.fdwhandler = 'pgcolumnar.iceberg_fdw_handler()'::regprocedure,
								   CASE WHEN w.fdwhandler = 'pgcolumnar.iceberg_fdw_handler()'::regprocedure
										THEN (SELECT CASE WHEN right(d, 1) = '/' THEN d ELSE d || '/' END
												FROM (SELECT CASE WHEN strpos(d1, '/') = 0 THEN '.'
																  WHEN d1 ~ '^/[^/]*$' THEN '/'
																  ELSE regexp_replace(d1, '/[^/]*$', '') END
														FROM (SELECT CASE WHEN strpos(m, '/') = 0 THEN '.'
																		  WHEN m ~ '^/[^/]*$' THEN '/'
																		  ELSE regexp_replace(m, '/[^/]*$', '') END
																FROM (SELECT substr(o.opt, 15)) AS x(m)) AS y(d1)) AS z(d))
										ELSE substr(o.opt, 6) END) AS f(ice, opath),
				   LATERAL (SELECT array_agg(
							CASE WHEN p ~* '^s3[an]?://'
								 THEN 's3://' || substr(p, strpos(p, '://') + 3)
								 WHEN p ~* '^https?://'
								 THEN lower(substring(p FROM '^[^:]*://[^/]*'))
									  || substr(p, length(substring(p FROM '^[^:]*://[^/]*')) + 1)
								 WHEN p ~* '^(gs|az)://'
								 THEN lower(split_part(p, '://', 1)) || substr(p, strpos(p, '://'))
								 ELSE p END ORDER BY n)
						   FROM unnest(ARRAY[path, f.opath]) WITH ORDINALITY AS s(p, n)) AS v(np),
				   -- each local path resolved against the data directory, as
				   -- pq_local_resolve resolves it (#2004)
				   LATERAL (SELECT array_agg(
							CASE WHEN p IS NULL OR p = '' OR left(p, 1) = '/' OR p ~ '^(s3|gs|az|https?)://' THEN p
								 ELSE dd || '/' || p END ORDER BY n)
						   FROM unnest(v.np) WITH ORDINALITY AS s(p, n)) AS rz(rr),
				   -- the lexical form of each local path, as written and
				   -- resolved (#1965, #1959, #2004)
				   LATERAL (SELECT array_agg(
							CASE WHEN p IS NULL OR p = '' OR p ~ '^(s3|gs|az|https?)://' THEN p
								 ELSE (WITH RECURSIVE
										 pt(k, a) AS (SELECT row_number() OVER (ORDER BY ord), a COLLATE "C"
														FROM unnest(string_to_array(p, '/')) WITH ORDINALITY AS u(w, ord),
															 -- glob(3) unescapes a name without a glob
															 -- character, so a glob's \. is . (#1978 review)
															 LATERAL (SELECT CASE WHEN n IN (2, 4) AND p ~ '[*?[]'
																				   AND regexp_replace(w, '\\(.)', '\1', 'g') IN ('.', '..')
																				  THEN regexp_replace(w, '\\(.)', '\1', 'g')
																				  ELSE w END) AS e(a)
													   WHERE a NOT IN ('', '.')),
										 st(k, s) AS (SELECT 0::bigint, ARRAY[]::text[] COLLATE "C"
													  UNION ALL
													  SELECT st.k + 1,
															 CASE WHEN pt.a <> '..' THEN st.s || pt.a
																  WHEN cardinality(st.s) > 0 AND st.s[cardinality(st.s)] <> '..'
																  THEN st.s[1:cardinality(st.s) - 1]
																  WHEN left(p, 1) = '/' THEN st.s
																  ELSE st.s || pt.a END
														FROM st JOIN pt ON pt.k = st.k + 1)
									   SELECT r || CASE WHEN right(p, 1) = '/' AND right(r, 1) <> '/' THEN '/' ELSE '' END
										 FROM (SELECT CASE WHEN q = '' THEN '.' ELSE q END
												 FROM (SELECT CASE WHEN left(p, 1) = '/' THEN '/' ELSE '' END
															  || array_to_string(st.s, '/')
														 FROM st ORDER BY st.k DESC LIMIT 1) AS y(q)) AS z(r))
								 END ORDER BY n)
						   FROM unnest(v.np || rz.rr) WITH ORDINALITY AS s(p, n)) AS nz(nn)
			 WHERE (w.fdwhandler = 'pgcolumnar.parquet_fdw_handler()'::regprocedure AND o.opt LIKE 'path=%')
				OR (f.ice AND o.opt LIKE 'metadata_path=%')) AS c) AS h
		 WHERE h.hit OR h.fp ~ '[*?[]'
		 ORDER BY h.hit IS TRUE DESC, h.relid
	LOOP
		hit := cand.hit IS TRUE;
		-- The glob as written, then its folded form, each in a block of its
		-- own: a glob over the limit as written can be within it once folded
		-- (#1978 review).
		FOR pass IN 1 .. CASE WHEN cand.nfp <> cand.fp OR cand.ntp <> cand.tp THEN 2 ELSE 1 END LOOP
			EXIT WHEN hit;
			BEGIN
				hit := coalesce(CASE pass WHEN 1 THEN pgcolumnar.path_glob_matches(cand.fp, cand.tp)
										  ELSE pgcolumnar.path_glob_matches(cand.nfp, cand.ntp) END, false);
			EXCEPTION WHEN program_limit_exceeded THEN
				IF kind IS NULL THEN
					GET STACKED DIAGNOSTICS lim_msg = MESSAGE_TEXT, lim_detail = PG_EXCEPTION_DETAIL;
					kind := 'limit';
					hrel := cand.relid;
					hpath := cand.opath;
					hice := cand.ice;
				END IF;
				hit := false;
			END;
		END LOOP;
		IF hit THEN
			kind := 'read';
			hrel := cand.relid;
			hpath := cand.opath;
			hice := cand.ice;
			EXIT;
		END IF;
	END LOOP;
	-- The detail quotes the path by hand, not with %L, so a backslash prints as
	-- written. It doubles a ', so the path cannot close the quote (#1953
	-- review). Another role chose both the table's name and its path, so the
	-- detail prints a control character in either as \xHH, and the text
	-- cannot add a line that reads like a server HINT (#1960, #1964 review).
	-- A C1 control (U+0080 to U+009F) is found by its meaning, through
	-- UTF-8, so the euro sign, 0x80 in WIN1252, prints as written. SQL_ASCII
	-- has no meaning for such a byte, so it prints as written there. A
	-- backslash before an x prints as \x5C, so a path that holds the four
	-- characters \x0A does not print like a newline.
	-- A pattern too large to match keeps its own message and SQLSTATE; the
	-- detail adds the table and its path after the matcher's own detail.
	IF kind IS NOT NULL THEN
		said := (SELECT format(CASE WHEN hice
									THEN 'Foreign table %s reads Iceberg files under ''%s'''
									ELSE 'Foreign table %s reads path ''%s''' END, e[1], e[2])
							  FROM (SELECT array_agg(x.esc ORDER BY u.k)
									  FROM unnest(ARRAY[hrel::text,
														replace(hpath, '''', '''''')])
										   WITH ORDINALITY AS u(s, k),
										   LATERAL (SELECT coalesce(string_agg(
												CASE WHEN z.ch ~ '[\x01-\x1f\x7f]'
														  OR (z.ch = '\' AND z.nx = 'x')
														  OR CASE WHEN z.ch ~ '[\x80-\x9f]'
																   AND getdatabaseencoding() <> 'SQL_ASCII'
																  THEN convert_to(z.ch, 'UTF8')
																	   BETWEEN '\xc280'::bytea AND '\xc29f'::bytea
																  ELSE false END
													 THEN '\x' || lpad(upper(to_hex(ascii(z.ch))), 2, '0')
													 ELSE z.ch END, '' ORDER BY z.n), '')
													  FROM (SELECT c.ch, c.n, lead(c.ch) OVER (ORDER BY c.n) AS nx
															  FROM regexp_split_to_table(u.s, '') WITH ORDINALITY AS c(ch, n)) AS z
												   ) AS x(esc)) AS y(e));
		IF kind = 'limit' THEN
			RAISE EXCEPTION '%', lim_msg
				USING ERRCODE = 'program_limit_exceeded',
					  DETAIL = format('%s %s, so tier_partition cannot tell whether it reads the target.',
									  lim_detail, said);
		END IF;
		RAISE EXCEPTION 'file "%" is read by a foreign table in this database', path
			USING ERRCODE = 'duplicate_file',
				  DETAIL = said || '.';
	END IF;

	-- Every column as ATTACH will compare it: type, collation where it is not
	-- the type's own, a stored or virtual generation expression, and NOT NULL
	-- (#1317 review: each of collation and generation failed at ATTACH, after
	-- the export, leaving an orphan file).
	SELECT string_agg(format('%I %s%s%s%s', a.attname, format_type(a.atttypid, a.atttypmod),
							 CASE WHEN a.attcollation <> 0 AND a.attcollation <> t.typcollation
								  THEN ' COLLATE ' || a.attcollation::regcollation::text ELSE '' END,
							 CASE a.attgenerated
								  WHEN 's' THEN format(' GENERATED ALWAYS AS (%s) STORED', pg_get_expr(d.adbin, d.adrelid))
								  WHEN 'v' THEN format(' GENERATED ALWAYS AS (%s) VIRTUAL', pg_get_expr(d.adbin, d.adrelid))
								  ELSE '' END,
							 CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END),
					  ', ' ORDER BY a.attnum)
		INTO cols FROM pg_attribute a
		JOIN pg_type t ON t.oid = a.atttypid
		LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
		WHERE a.attrelid = partition AND a.attnum > 0 AND NOT a.attisdropped;
	note := obj_description(partition, 'pg_class');

	-- Every lock this needs waits at most lock_wait: a long reader on the parent
	-- would otherwise queue every new query behind the move's request.
	PERFORM set_config('lock_timeout',
					   (extract(epoch FROM lock_wait) * 1000)::bigint::text || 'ms', true);

	-- Writes to the cold partition wait; reads go on.
	EXECUTE format('LOCK TABLE %s IN SHARE MODE', partition);
	-- Through the server the foreign partition will read with, so the write
	-- and every later read use one endpoint and one identity (#1795).
	moved := pgcolumnar.export_parquet(partition, path, server);
	-- Under the lock nothing can commit to the partition, so a statement taken
	-- now sees what the export saw. A difference is an error, never a loss.
	EXECUTE format('SELECT count(*) FROM %s', partition) INTO seen;
	IF seen <> moved THEN
		RAISE EXCEPTION 'exported % rows but partition "%" holds %', moved, partition, seen
			USING ERRCODE = 'internal_error';
	END IF;
	IF fault = 'export' THEN RAISE EXCEPTION 'injected fault after export'; END IF;
	IF fault = 'pause' THEN PERFORM pg_sleep(2); END IF;

	-- From here the parent is held ACCESS EXCLUSIVE until commit: catalog work,
	-- then one count through the new foreign partition.
	EXECUTE format('ALTER TABLE %s DETACH PARTITION %s', parent, partition);
	IF fault = 'detach' THEN RAISE EXCEPTION 'injected fault after detach'; END IF;
	EXECUTE format('DROP TABLE %s', partition);
	IF fault = 'drop' THEN RAISE EXCEPTION 'injected fault after drop'; END IF;

	-- regnamespace and regrole quote themselves when needed, so %s, never %I:
	-- %I quoted them a second time (#1317 review: a schema "Tier" or an owner
	-- "Owner X" failed after the export).
	EXECUTE format('CREATE FOREIGN TABLE %s.%I (%s) SERVER %I OPTIONS (path %L)',
				   rel.relnamespace::regnamespace, rel.relname, cols, server, path);
	EXECUTE format('ALTER FOREIGN TABLE %s.%I OWNER TO %s',
				   rel.relnamespace::regnamespace, rel.relname, rel.relowner::regrole);
	FOR acl IN SELECT * FROM aclexplode(rel.relacl) x WHERE x.grantee <> rel.relowner LOOP
		EXECUTE format('GRANT %s ON %s.%I TO %s%s', acl.privilege_type,
					   rel.relnamespace::regnamespace, rel.relname,
					   CASE WHEN acl.grantee = 0 THEN 'PUBLIC' ELSE acl.grantee::regrole::text END,
					   CASE WHEN acl.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END);
	END LOOP;
	IF note IS NOT NULL THEN
		EXECUTE format('COMMENT ON FOREIGN TABLE %s.%I IS %L',
					   rel.relnamespace::regnamespace, rel.relname, note);
	END IF;
	IF fault = 'create' THEN RAISE EXCEPTION 'injected fault after create'; END IF;
	EXECUTE format('ALTER TABLE %s ATTACH PARTITION %s.%I %s',
				   parent, rel.relnamespace::regnamespace, rel.relname, bound);
	IF fault = 'attach' THEN RAISE EXCEPTION 'injected fault after attach'; END IF;
	-- Read the file back through the foreign partition, as the caller, before
	-- commit (#1795). The write proved the key can write; this proves the caller
	-- can read what the parent now points at. A key that can write but not read
	-- (s3:PutObject without s3:GetObject) fails here, and the move rolls back.
	EXECUTE format('SELECT count(*) FROM %s.%I', rel.relnamespace::regnamespace, rel.relname)
		INTO seen;
	IF seen <> moved THEN
		RAISE EXCEPTION 'wrote % rows to "%" but the foreign partition reads %', moved, path, seen
			USING ERRCODE = 'internal_error';
	END IF;
	-- No ANALYZE: pgcolumnar_parquet has no AnalyzeForeignTable, so there is no
	-- sample to take (checked on #1295).
	-- The caller's lock_timeout again, or it would last to the end of their
	-- transaction: set_config(..., true) is transaction-local, not call-local.
	PERFORM set_config('lock_timeout', callers_timeout, true);
	RETURN moved;
END
$tier$;

COMMENT ON FUNCTION pgcolumnar.tier_partition(regclass, name, text, interval)
	IS 'move a cold columnar partition to a Parquet file, attached in its place as a foreign partition with the same name, bounds, grants and comment, in one transaction at READ COMMITTED (#1295). Holds ACCESS EXCLUSIVE on the parent for the catalog steps; every lock waits at most lock_wait. Returns rows moved';

-- TEST HOOK (#2180), not user API: move a table's next row number forward, so
-- the #2073 tests can start a few rows from the end of the row-number space.
-- Superuser only in the C code, and EXECUTE revoked from PUBLIC.
CREATE FUNCTION pgcolumnar.reserve_row_numbers_test(rel regclass, next bigint)
	RETURNS bigint
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_reserve_row_numbers_test';

COMMENT ON FUNCTION pgcolumnar.reserve_row_numbers_test(regclass, bigint)
	IS 'test hook (#2180): move the table''s next row number forward to next; superuser only, never backward';

REVOKE ALL ON FUNCTION pgcolumnar.reserve_row_numbers_test(regclass, bigint) FROM PUBLIC;
-- Merge runs of small, settled row groups online (#2254): each a group of fewer
-- than min_fill * stripe_row_limit rows, all-visible to every transaction, with
-- no other live group between them. Returns the number of groups retired.
CREATE FUNCTION pgcolumnar.merge_small_groups(tablename regclass, min_fill float8 DEFAULT 0.5)
	RETURNS bigint
	LANGUAGE C
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_merge_small_groups';

COMMENT ON FUNCTION pgcolumnar.merge_small_groups(regclass, float8)
	IS 'merge runs of small, all-visible, adjacent row groups into full ones online; returns the groups retired (#2254)';

CREATE FUNCTION pgcolumnar.row_lock_mark_usage(OUT entries_in_use bigint,
											   OUT overflow_flushes bigint)
	RETURNS record
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_row_lock_mark_usage';

COMMENT ON FUNCTION pgcolumnar.row_lock_mark_usage()
	IS 'the shared table of unflushed row marks: entries in use now, and how many times a writer found it full and flushed its marks instead (#2095)';

CREATE FUNCTION pgcolumnar.row_lock_holder_usage(OUT relations_counted bigint,
												 OUT overflow bigint,
												 OUT fast_writes bigint,
												 OUT prepared_entries bigint)
	RETURNS record
	LANGUAGE C STRICT
	SET search_path = pg_catalog, pg_temp
	AS 'MODULE_PATHNAME', 'pgcolumnar_row_lock_holder_usage';

COMMENT ON FUNCTION pgcolumnar.row_lock_holder_usage()
	IS 'the shared holder count: relations with a row-lock holder now, holders past the table, rows written without the row-lock test since start, and prepared transactions it keeps (#2095)';
