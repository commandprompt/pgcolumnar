#!/usr/bin/env bash
#
# pgColumnar under a FOR ALL TABLES publication (#2563).
#
# A FOR ALL TABLES publication covers the extension's own catalog tables, and
# pgcolumnar warns about that when the publication is created. Core refuses an
# UPDATE or DELETE statement on a published table that has no replica identity
# ("cannot update table ... because it does not have a replica identity and
# publishes updates", 55000). pgcolumnar.options had none, and set_options,
# reset_options, ALTER TABLE ... SET and RESET, CREATE TABLE ... WITH and a
# partition of a parent with options all write it with an SQL UPDATE, or with
# INSERT ... ON CONFLICT DO UPDATE. So every one of them failed once the
# publication existed. pgcolumnar.rebuild_projections deletes from
# pgcolumnar.projection_declaration and failed the same way.
#
# Core checks the replica identity in the executor only. The catalog writes the
# C code makes with simple_heap_update and simple_heap_delete are not checked,
# so DML, VACUUM, the online rewrites, expire, TRUNCATE and DROP kept working.
# They are measured here too, so a fix cannot break them.
#
# Every catalog with a unique index on NOT NULL columns now uses that index as
# its replica identity. row_forward, column_extent and load_fingerprint have no
# such index and keep the default: no SQL statement in the extension updates or
# deletes from them, and REPLICA IDENTITY FULL would make every delete from
# them write the whole old row to the WAL under wal_level = logical.
#
# wal_level stays at replica. Core refuses the statement whatever the
# wal_level, so no logical replication is needed to see the defect. Each arm
# reads the options row back, so the value is checked as well as the status.
# Heap controls show that the publication is in force for ordinary tables.
#
# Usage:  test/publication_all_tables.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

MAJOR="$PGC_MAJOR"

# st SQL -> "ok", "connfail", or the SQLSTATE of the first error. The
# statements run as one psql -c, so a SET holds for the rest of them.
st() {
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$1" 2>&1)
	case "$out" in
		*"psql: error"*|*"could not connect"*) echo connfail ;;
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1 ;;
		*) echo ok ;;
	esac
}

# opt REL COLS -> the options row's columns joined by "|", NULL as "null", or
# "no row"
opt() {
	local cols="" c
	for c in ${2//,/ }; do cols="$cols${cols:+ || '|' || }coalesce(o.$c::text, 'null')"; done
	q "SELECT coalesce((SELECT $cols FROM pgcolumnar.options o WHERE o.regclass = '$1'::regclass), 'no row');"
}

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
# The tables whose options the C writes change are given their options before
# the publication exists, so those arms measure the C writes alone.
psql_run "CREATE TABLE sk (a int, b int, ts timestamptz) USING pgcolumnar;
          SELECT pgcolumnar.set_options('sk', sort_by => ARRAY['a','b']::name[],
                 ttl_column => 'ts', ttl_interval => '1 day');
          INSERT INTO sk SELECT g, g, now() FROM generate_series(1, 1000) g;
          SELECT pgcolumnar.vacuum_sorted('sk');
          CREATE TABLE td (a int) USING pgcolumnar WITH (compression = 'zstd');
          CREATE TABLE e (id int, ts timestamptz) USING pgcolumnar;
          INSERT INTO e SELECT g, now() - interval '2 days' FROM generate_series(1, 1000) g;
          SELECT pgcolumnar.set_options('e', ttl_column => 'ts', ttl_interval => '1 day');" >/dev/null
# rb: a rollup made and filled before the publication, over its own source.
# Three rows: two in bucket 00:00 for dev 1 (10 and 20), one in 01:00 for dev 2.
ROWS1="('2026-01-01 00:10+00', 1, 10), ('2026-01-01 00:20+00', 1, 20), ('2026-01-01 01:10+00', 2, 5)"
# Each source has replica identity FULL, so the publication lets the arms
# below delete from it.
psql_run "CREATE TABLE rsb (ts timestamptz, dev int, v int) USING pgcolumnar;
          ALTER TABLE rsb REPLICA IDENTITY FULL;
          INSERT INTO rsb VALUES $ROWS1;
          SELECT pgcolumnar.create_rollup('rb', 'rsb', 'ts', '1 hour', '2026-01-01 00:00+00',
                 '{dev}', '{count,sum}', '{*,v}');
          SELECT pgcolumnar.refresh_rollup('rb');" >/dev/null
TD_OID=$(q "SELECT 'td'::regclass::oid;")
# rollup R -> its rows as bucket/dev/count/sum, in order
rollup() {
	q "SELECT coalesce(string_agg(format('%s/%s/%s/%s', to_char(bucket AT TIME ZONE 'UTC', 'HH24:MI'), dev, count, sum_v),
	                              ' ' ORDER BY bucket, dev), 'empty') FROM $1;"
}
# sorted -> the ordering mark of sk's storage row
sorted() {
	q "SELECT coalesce((SELECT coalesce(s.sorted_by::text, 'null') || '|' || coalesce(s.sorted_kind, 'null')
	                      FROM pgcolumnar.storage s WHERE s.relation_oid = 'sk'::regclass), 'no row');"
}
check "premise: the tables for the C writes have their options, and sk is ordered on a and b" \
	"$(opt sk sort_by,ttl_column)|$(opt td compression)|$(opt e ttl_column)|$(sorted)" \
	"{a,b}|ts|zstd|ts|{a,b}|lexicographic"
check "premise: the rollup made before the publication holds its first rows" \
	"$(rollup rb)" "00:00/1/2/30 01:00/2/1/5"
q "SET client_min_messages = error; CREATE PUBLICATION pgc_pub_all FOR ALL TABLES;" >/dev/null
check "premise: the publication covers pgcolumnar.options and publishes updates and deletes" \
	"$(q "SELECT count(*) || '|' || bool_and(p.pubupdate) || '|' || bool_and(p.pubdelete)
	        FROM pg_publication p JOIN pg_publication_tables t ON t.pubname = p.pubname
	       WHERE p.pubname = 'pgc_pub_all' AND t.schemaname = 'pgcolumnar' AND t.tablename = 'options';")" \
	"1|true|true"

# ---- the option writes -----------------------------------------------------
psql_run "CREATE TABLE t (a int, b int, ts timestamptz) USING pgcolumnar;" >/dev/null
s=$(st "SELECT pgcolumnar.set_options('t', compression => 'lz4')")
check "set_options on a table with no options row succeeds and records the option" \
	"$s|$(opt t compression)" "ok|lz4"
s=$(st "SELECT pgcolumnar.set_options('t', compression => 'zstd')")
check "set_options on a table that has an options row succeeds and records the option" \
	"$s|$(opt t compression)" "ok|zstd"
s=$(st "SELECT pgcolumnar.reset_options('t', compression => true)")
check "reset_options succeeds and clears the option" \
	"$s|$(opt t compression)" "ok|null"
s=$(st "ALTER TABLE t SET (compression = 'none')")
check "ALTER TABLE ... SET (compression) succeeds and records the option" \
	"$s|$(opt t compression)" "ok|none"
s=$(st "ALTER TABLE t RESET (compression)")
check "ALTER TABLE ... RESET (compression) succeeds and clears the option" \
	"$s|$(opt t compression)" "ok|null"
s=$(st "CREATE TABLE tw (a int) USING pgcolumnar WITH (compression = 'zstd', stripe_row_limit = 2000)")
check "CREATE TABLE ... USING pgcolumnar WITH (...) succeeds and records the options" \
	"$s|$(opt tw compression,stripe_row_limit)" "ok|zstd|2000"
psql_run "CREATE TABLE hp (a int) PARTITION BY RANGE (a);" >/dev/null
s=$(st "CREATE TABLE hp1 PARTITION OF hp FOR VALUES FROM (0) TO (100) USING pgcolumnar WITH (compression = 'zstd')")
check "a columnar partition of a heap parent created WITH (...) succeeds and records the option" \
	"$s|$(opt hp1 compression)" "ok|zstd"
arm="a partition of a pgcolumnar parent with options succeeds and takes the parent's options"
if [ "$MAJOR" -ge 17 ]; then
	s1=$(st "CREATE TABLE cp (a int) PARTITION BY RANGE (a) USING pgcolumnar WITH (compression = 'zstd')")
	s2=$(st "CREATE TABLE cp1 PARTITION OF cp FOR VALUES FROM (0) TO (100)")
	check "$arm" "$s1|$s2|$(opt cp1 compression)" "ok|ok|zstd"
else
	check_skip "$arm" \
		"SKIP  $arm (a partitioned table cannot carry an access method before PG17; this server is $MAJOR)" \
		"partitioned relam needs PG17+"
fi

# ---- the C writes of the options row ----------------------------------------
s=$(st "ALTER TABLE sk DROP COLUMN b")
check "DROP COLUMN of a column the table is ordered on succeeds and clears the ordering mark" \
	"$s|$(sorted)" "ok|null|null"
s=$(st "ALTER TABLE sk DROP COLUMN ts")
check "DROP COLUMN of the retention column succeeds and clears the retention" \
	"$s|$(opt sk ttl_column,ttl_interval)" "ok|null|null"

# ---- projections ------------------------------------------------------------
s1=$(st "SELECT pgcolumnar.add_projection('t', 'p1', ARRAY['a'], ARRAY['a'])")
n1=$(q "SELECT count(*) FROM pgcolumnar.projection_declaration WHERE rel = 't'::regclass;")
s2=$(st "SELECT pgcolumnar.drop_projection('t', 'p1')")
check "add_projection and drop_projection succeed and drop_projection removes the declaration" \
	"$s1|$n1|$s2|$(q "SELECT count(*) FROM pgcolumnar.projection_declaration WHERE rel = 't'::regclass;")" \
	"ok|1|ok|0"
s=$(st "SELECT pgcolumnar.rebuild_projections()")
check "rebuild_projections() with nothing to rebuild succeeds and builds nothing" \
	"$s|$(q "SELECT pgcolumnar.rebuild_projections();")" "ok|0"

# ---- DML and maintenance on a columnar table with a primary key -------------
# 6000 rows in groups of 1000. Every third row is updated, then every even row
# deleted: 3000 rows stay, the odd ids, with 1 added to the 1000 that are
# multiples of 3. Their sum is 3000^2 + 1000.
psql_run "CREATE TABLE k (id int PRIMARY KEY, v int) USING pgcolumnar;" >/dev/null
s1=$(st "SET pgcolumnar.stripe_row_limit = 1000; INSERT INTO k SELECT g, g FROM generate_series(1, 6000) g")
s2=$(st "UPDATE k SET v = v + 1 WHERE id % 3 = 0")
s3=$(st "DELETE FROM k WHERE id % 2 = 0")
check "INSERT, UPDATE and DELETE on a columnar table with a primary key succeed" \
	"$s1|$s2|$s3|$(q "SELECT count(*) || '|' || sum(v) FROM k;")" "ok|ok|ok|3000|9001000"
check "compact_rewrite succeeds and rewrites the partly deleted groups" \
	"$(q "SELECT pgcolumnar.compact_rewrite('k', 0.2) > 0;")" "t"
check "merge_small_groups succeeds" "$(st "SELECT pgcolumnar.merge_small_groups('k')")" "ok"
check "recluster succeeds" "$(st "SELECT pgcolumnar.recluster('k', 'v')")" "ok"
check "VACUUM succeeds" "$(st "VACUUM k")" "ok"
check "pgcolumnar.vacuum succeeds" "$(st "SELECT pgcolumnar.vacuum('k')")" "ok"
check "the rows are intact after every maintenance verb" \
	"$(q "SELECT count(*) || '|' || sum(v) || '|' || count(DISTINCT id) FROM k;")" "3000|9001000|3000"
s1=$(st "ALTER TABLE k RENAME COLUMN v TO v2")
s2=$(st "ALTER TABLE k RENAME COLUMN v2 TO v")
check "ALTER TABLE ... RENAME COLUMN succeeds" "$s1|$s2|$(q "SELECT sum(v) FROM k;")" "ok|ok|9001000"
s1=$(st "ALTER TABLE k ADD COLUMN w int DEFAULT 7")
s2=$(st "ALTER TABLE k DROP COLUMN w")
check "ALTER TABLE ... ADD COLUMN and DROP COLUMN succeed" "$s1|$s2" "ok|ok"
s=$(st "TRUNCATE k")
check "TRUNCATE succeeds and empties the table" "$s|$(q "SELECT count(*) FROM k;")" "ok|0"

# ---- retention and DROP TABLE -------------------------------------------------
check "expire retires the expired rows of a table with a declared retention" \
	"$(st "SELECT pgcolumnar.expire('e')")|$(q "SELECT count(*) FROM e;")" "ok|0"
s=$(st "SELECT pgcolumnar.set_options('e', ttl_interval => '2 days')")
check "set_options of the retention succeeds and records it" \
	"$s|$(opt e ttl_column,ttl_interval)" "ok|ts|2 days"
s=$(st "ALTER TABLE e RENAME COLUMN ts TO ts2")
check "RENAME COLUMN of the retention column succeeds and the retention follows it" \
	"$s|$(opt e ttl_column)" "ok|ts2"
s=$(st "DROP TABLE td")
check "DROP TABLE of a table with options succeeds and removes its options row" \
	"$s|$(q "SELECT count(*) FROM pgcolumnar.options WHERE regclass::oid = $TD_OID;")" "ok|0"

# ---- rollups ---------------------------------------------------------------------
# ra is made under the publication. Both then take a fourth row in bucket 00:00
# (an append, a new row group), and then lose the row with v = 20 (a delete).
s1=$(st "CREATE TABLE rsa (ts timestamptz, dev int, v int) USING pgcolumnar;
          ALTER TABLE rsa REPLICA IDENTITY FULL; INSERT INTO rsa VALUES $ROWS1")
s2=$(st "SELECT pgcolumnar.create_rollup('ra', 'rsa', 'ts', '1 hour', '2026-01-01 00:00+00', '{dev}', '{count,sum}', '{*,v}')")
check "create_rollup succeeds under the publication" "$s1|$s2" "ok|ok"
s=$(st "SELECT pgcolumnar.refresh_rollup('ra')")
check "the first refresh_rollup of a rollup made under the publication succeeds and fills it" \
	"$s|$(rollup ra)" "ok|00:00/1/2/30 01:00/2/1/5"
# refresh_after R SRC: an append and a refresh, then a delete and a refresh
refresh_after() {
	local r="$1" src="$2" s1 s2
	s1=$(st "INSERT INTO $src VALUES ('2026-01-01 00:30+00', 1, 1)")
	s2=$(st "SELECT pgcolumnar.refresh_rollup('$r')")
	APPEND="$s1|$s2|$(rollup "$r")"
	s1=$(st "DELETE FROM $src WHERE v = 20")
	s2=$(st "SELECT pgcolumnar.refresh_rollup('$r')")
	DELETED="$s1|$s2|$(rollup "$r")"
}
refresh_after rb rsb
check "refresh_rollup after an append, rollup made before the publication, succeeds and folds the new row" \
	"$APPEND" "ok|ok|00:00/1/3/31 01:00/2/1/5"
check "refresh_rollup after a delete, rollup made before the publication, succeeds and recomputes the bucket" \
	"$DELETED" "ok|ok|00:00/1/2/11 01:00/2/1/5"
refresh_after ra rsa
check "refresh_rollup after an append, rollup made under the publication, succeeds and folds the new row" \
	"$APPEND" "ok|ok|00:00/1/3/31 01:00/2/1/5"
check "refresh_rollup after a delete, rollup made under the publication, succeeds and recomputes the bucket" \
	"$DELETED" "ok|ok|00:00/1/2/11 01:00/2/1/5"
check "each rollup's partials table has a replica identity, so its refresh can delete from it" \
	"$(q "SELECT string_agg(c.relname || '=' || c.relreplident::text, ',' ORDER BY c.relname) FROM pg_class c WHERE c.relname IN ('ra__partials', 'rb__partials');")" \
	"ra__partials=f,rb__partials=f"
check "rebase_rollup succeeds and keeps the rollup's rows" \
	"$(st "SELECT pgcolumnar.rebase_rollup('rb')")|$(rollup rb)" "ok|00:00/1/2/11 01:00/2/1/5"

# ---- heap controls ------------------------------------------------------------
check "heap control: under the same publication a heap table with a primary key takes UPDATE and DELETE" \
	"$(st "CREATE TABLE h (id int PRIMARY KEY, v int); INSERT INTO h VALUES (1, 1); UPDATE h SET v = 2; DELETE FROM h")" "ok"
check "heap control: under the same publication an UPDATE of a heap table without a replica identity is refused (55000)" \
	"$(st "CREATE TABLE hn (v int); INSERT INTO hn VALUES (1); UPDATE hn SET v = 2")" "55000"

# ---- the catalog ----------------------------------------------------------------
# SQL_WRITTEN: the catalogs whose name follows UPDATE or DELETE FROM in the body
# of an extension function. INSERT ... ON CONFLICT DO UPDATE is found by the
# UPDATE that reset_options makes of the same table. HAS_ID: a replica identity
# core accepts for an UPDATE or DELETE, which DEFAULT is only with a primary key.
CAT="FROM pg_class c WHERE c.relnamespace = 'pgcolumnar'::regnamespace AND c.relkind = 'r'"
SQL_WRITTEN="EXISTS (SELECT 1 FROM pg_proc p WHERE p.pronamespace = 'pgcolumnar'::regnamespace
	AND p.prosrc ~* ('(update|delete\\s+from)\\s+(only\\s+)?pgcolumnar\\.' || c.relname || '\\M'))"
HAS_ID="(c.relreplident = 'f' OR (c.relreplident = 'i' AND EXISTS
	(SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisreplident)) OR (c.relreplident = 'd' AND EXISTS
	(SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary)))"
SUITABLE="EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisunique AND i.indimmediate
	AND i.indpred IS NULL AND i.indexprs IS NULL AND NOT EXISTS (SELECT 1 FROM unnest(i.indkey::int2[]) k
	JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k WHERE NOT a.attnotnull))"
check "premise: the catalogs the extension's SQL updates or deletes from are found" \
	"$(q "SELECT string_agg(c.relname, ',' ORDER BY c.relname) $CAT AND $SQL_WRITTEN;")" \
	"options,projection_declaration,rollup,rollup_group,rollup_leaf"
check "every catalog the extension's SQL updates or deletes from has a replica identity" \
	"$(q "SELECT coalesce(string_agg(c.relname, ',' ORDER BY c.relname), 'none') $CAT AND $SQL_WRITTEN AND NOT $HAS_ID;")" \
	"none"
check "every catalog with a unique index on NOT NULL columns has a replica identity" \
	"$(q "SELECT coalesce(string_agg(c.relname, ',' ORDER BY c.relname), 'none') $CAT AND $SUITABLE AND NOT $HAS_ID;")" \
	"none"
check "the catalogs left without a replica identity are exactly those with no unique index" \
	"$(q "SELECT coalesce(string_agg(c.relname, ',' ORDER BY c.relname), 'none') $CAT AND NOT $HAS_ID;")" \
	"column_extent,load_fingerprint,row_forward"

q "DROP PUBLICATION pgc_pub_all;" >/dev/null
pgc_summary
