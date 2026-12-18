#!/usr/bin/env bash
#
# pgColumnar: every extension function, and the SQL the extension runs from C,
# resolves names under search_path pg_catalog, pg_temp, never through a schema
# on the caller's search_path.
#
# PostgreSQL recommends that the functions of an extension script pin
# search_path, so that an operator or function name in a body means the
# pg_catalog one whatever the caller's search_path holds. Every SQL-callable
# function in the extension now carries SET search_path = pg_catalog, pg_temp,
# and so does the SQL that ALTER TABLE ... SET, ALTER TABLE ... RESET and
# CREATE TABLE ... PARTITION OF run through SPI (src/columnar_reloptions.c) and
# the SQL of the maintenance daemon's worker (src/columnar_autovacuum.c).
#
# THE PROBES. An ordinary role, r_plain, owns a schema `probe` that is on the
# database's search_path (after public). In it are exact-match operators and
# functions for the argument types the extension's bodies use, for which
# pg_catalog has only an inexact match: > (real, integer), = (oid, regclass),
# = (regclass, oid), = (regclass, regclass), * (numeric, double precision),
# format(text, text, text), pg_sleep(real) and quote_ident(name). Each one
# INSERTs its name into probe.probe_log and returns exactly what the pg_catalog
# operator or function returns, so no behaviour changes. A body that resolved a
# name through the caller's search_path leaves a row in probe_log.
#
# Each arm empties probe_log, runs one operation, and asserts probe_log is still
# empty, beside a check that the operation did its normal work (the options
# really set, the table really converted, and so on). The arms: vacuum_full,
# set_options, reset_options, analyze (PG18+, as the function itself),
# rebuild_projections, alter_table_set_access_method, ALTER TABLE SET, ALTER
# TABLE RESET, CREATE TABLE ... PARTITION OF a parent with options (PG17+, a
# partitioned table carries an access method only from 17), every other
# function that works on local data, called on real tables and files, and one
# pass of the maintenance daemon over a table it must compact.
#
# The catalog arm: every function the extension owns (pg_depend), other than an
# aggregate, the ones typed internal or as a handler, and the three row loaders,
# has search_path = pg_catalog, pg_temp in pg_proc.proconfig. A function added
# later without the pin turns it red.
#
# THE ROW LOADERS are left with the caller's search_path: import_arrow,
# import_parquet and parallel_copy store rows as COPY FROM does, firing the
# target's triggers, and a trigger body resolves its names through the caller's
# search_path, as it would under COPY. One arm holds that: import_parquet into a
# table whose trigger writes to an unqualified table on the caller's path.
#
# Two premises keep the arms from passing vacuously: each probe, called directly
# under the same search_path, records itself and returns pg_catalog's answer.
# The control: core's VACUUM FULL, ALTER TABLE SET and ANALYZE on a heap table
# leave probe_log empty.
#
# alter_table_set_access_method takes regclass, so the table name is resolved
# through the caller's search_path at the call. The text form of a call still
# resolves, through text's implicit cast to regclass; one check calls it so.
#
# The pytest twin is test/pytest/test_extension_function_search_path.py, with
# the same check names.
#
# Usage:  test/extension_function_search_path.sh [PG_CONFIG]

set -uo pipefail
# max_prepared_transactions for parallel_copy's prepared workers; a short naptime
# and a low compaction threshold so one daemon pass comes within the wait below.
export PGC_EXTRA_CONF="max_prepared_transactions=8
pgcolumnar.autovacuum_naptime=1
pgcolumnar.autovacuum_compact_threshold=0.1"
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
D="$PGC_WORKDIR/files"
mkdir -p "$D"
chmod 777 "$D"
[ "$(id -u)" = "0" ] && chown postgres "$D"

# qe SQL -> the output, or the first ERROR line
qe() {
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -c "$1" 2>&1)
	case "$out" in
		*ERROR:*) grep -m1 'ERROR:' <<<"$out" ;;
		*) printf '%s\n' "$out" ;;
	esac
}
# logged -> the distinct probe names in probe_log, sorted, or "none"
logged() {
	q "SELECT coalesce(string_agg(DISTINCT fn COLLATE \"C\", ',' ORDER BY fn COLLATE \"C\"), 'none') FROM probe.probe_log;"
}
clear_log() { psql_run "TRUNCATE probe.probe_log;" >/dev/null; }
dead() { q "SELECT coalesce(sum(deletedrows), 0) FROM pgcolumnar.stats('$1');"; }

# ---- the probes ------------------------------------------------------------
psql_run "DO \$\$ BEGIN CREATE ROLE r_plain; EXCEPTION WHEN duplicate_object THEN NULL; END \$\$;"
psql_run "CREATE SCHEMA probe AUTHORIZATION r_plain;"
psql_run "SET ROLE r_plain;
CREATE TABLE probe.probe_log (fn text, who text);
CREATE FUNCTION probe.note(fn text) RETURNS void LANGUAGE plpgsql AS \$\$
BEGIN INSERT INTO probe.probe_log VALUES (fn, current_user::text); END \$\$;
CREATE FUNCTION probe.gt_real_int(real, integer) RETURNS bool LANGUAGE plpgsql AS \$\$
BEGIN PERFORM probe.note('>(real,integer)'); RETURN \$1 OPERATOR(pg_catalog.>) \$2::real; END \$\$;
CREATE OPERATOR probe.> (LEFTARG = real, RIGHTARG = integer, FUNCTION = probe.gt_real_int);
CREATE FUNCTION probe.eq_oid_regclass(oid, regclass) RETURNS bool LANGUAGE plpgsql AS \$\$
BEGIN PERFORM probe.note('=(oid,regclass)'); RETURN \$1 OPERATOR(pg_catalog.=) \$2::oid; END \$\$;
CREATE OPERATOR probe.= (LEFTARG = oid, RIGHTARG = regclass, FUNCTION = probe.eq_oid_regclass);
CREATE FUNCTION probe.eq_regclass_oid(regclass, oid) RETURNS bool LANGUAGE plpgsql AS \$\$
BEGIN PERFORM probe.note('=(regclass,oid)'); RETURN \$1::oid OPERATOR(pg_catalog.=) \$2; END \$\$;
CREATE OPERATOR probe.= (LEFTARG = regclass, RIGHTARG = oid, FUNCTION = probe.eq_regclass_oid);
CREATE FUNCTION probe.eq_regclass_regclass(regclass, regclass) RETURNS bool LANGUAGE plpgsql AS \$\$
BEGIN PERFORM probe.note('=(regclass,regclass)'); RETURN \$1::oid OPERATOR(pg_catalog.=) \$2::oid; END \$\$;
CREATE OPERATOR probe.= (LEFTARG = regclass, RIGHTARG = regclass, FUNCTION = probe.eq_regclass_regclass);
CREATE FUNCTION probe.mul_numeric_float8(numeric, double precision) RETURNS double precision LANGUAGE plpgsql AS \$\$
BEGIN PERFORM probe.note('*(numeric,double precision)'); RETURN \$1::double precision OPERATOR(pg_catalog.*) \$2; END \$\$;
CREATE OPERATOR probe.* (LEFTARG = numeric, RIGHTARG = double precision, FUNCTION = probe.mul_numeric_float8);
CREATE FUNCTION probe.format(text, text, text) RETURNS text LANGUAGE plpgsql AS \$\$
BEGIN PERFORM probe.note('format(text,text,text)'); RETURN pg_catalog.format(\$1, \$2, \$3); END \$\$;
CREATE FUNCTION probe.pg_sleep(real) RETURNS void LANGUAGE plpgsql AS \$\$
BEGIN PERFORM probe.note('pg_sleep(real)'); PERFORM pg_catalog.pg_sleep(\$1); END \$\$;
CREATE FUNCTION probe.quote_ident(name) RETURNS text LANGUAGE plpgsql AS \$\$
BEGIN PERFORM probe.note('quote_ident(name)'); RETURN pg_catalog.quote_ident(\$1::text); END \$\$;
RESET ROLE;"
# On the database's search_path, so every session below and the daemon's worker
# start with it, as a caller's would.
psql_run "ALTER DATABASE $PGC_DB SET search_path = \"\$user\", public, probe;"

ALL_PROBES="*(numeric,double precision),=(oid,regclass),=(regclass,oid),=(regclass,regclass),>(real,integer),format(text,text,text),pg_sleep(real),quote_ident(name)"
clear_log
check_text "premise: each probe answers as pg_catalog would" \
	"$(qe "SELECT concat_ws('|', 1::real > 0, 0::oid = 'pg_class'::regclass, 'pg_class'::regclass = 0::oid,
	        'pg_class'::regclass = 'pg_class'::regclass, 2::numeric * 1.5::float8,
	        format('%s-%s'::text, 'a'::text, 'b'::text), quote_ident('A'::name), pg_sleep(0::real)::text);")" \
	't|f|f|t|3|a-b|"A"|'
check_text "premise: each probe, called under the caller's search_path, records itself" \
	"$(logged)" "$ALL_PROBES"

# ---- the catalog arm ---------------------------------------------------------
CATALOG_FNS="FROM pg_depend d JOIN pg_proc p ON p.oid = d.objid
	WHERE d.classid = 'pg_proc'::regclass AND d.refclassid = 'pg_extension'::regclass
	  AND d.refobjid = (SELECT oid FROM pg_extension WHERE extname = 'pgcolumnar')
	  AND d.deptype = 'e' AND p.prokind <> 'a'
	  AND NOT (p.prorettype::regtype::text IN ('internal', 'fdw_handler', 'table_am_handler', 'index_am_handler', 'tsm_handler', 'language_handler'))
	  AND NOT ('internal'::regtype = ANY (p.proargtypes::oid[]))
	  AND p.proname NOT IN ('import_arrow', 'import_parquet', 'parallel_copy')"
n_fns="$(q "SELECT count(*) $CATALOG_FNS;")"
check "premise: the catalog arm reads at least 85 of the extension's functions" \
	"$(pgc_is_number "$n_fns" && [ "$n_fns" -ge 85 ] && echo yes || echo "no [$n_fns]")" "yes"
check_text "every extension function but the row loaders and those typed internal or as a handler pins search_path to pg_catalog, pg_temp" \
	"$(q "SELECT coalesce(string_agg(p.oid::regprocedure::text, ', ' ORDER BY 1), 'none') $CATALOG_FNS
	        AND NOT ('search_path=pg_catalog, pg_temp' = ANY (coalesce(p.proconfig, '{}')));")" "none"

# ---- vacuum_full -----------------------------------------------------------
psql_run "CREATE SCHEMA vf;
CREATE TABLE vf.t (id int, v int) USING pgcolumnar;
INSERT INTO vf.t SELECT g, g FROM generate_series(1, 3000) g;
DELETE FROM vf.t WHERE id % 3 = 0;" >/dev/null
clear_log
qe "SELECT pgcolumnar.vacuum_full('vf', 0.01);" >/dev/null
check_text "vacuum_full: nothing in the caller's search_path is used" "$(logged)" "none"
check_text "vacuum_full: the schema's table has no deleted rows left" "$(dead vf.t)" "0"

# ---- set_options and reset_options -----------------------------------------
psql_run "CREATE TABLE so (id int, v text) USING pgcolumnar;" >/dev/null
clear_log
qe "SELECT pgcolumnar.set_options('so', compression => 'lz4');" >/dev/null
check_text "set_options: nothing in the caller's search_path is used" "$(logged)" "none"
check_text "set_options: the option is stored" \
	"$(q "SELECT coalesce((SELECT compression::text FROM pgcolumnar.options WHERE regclass = 'so'::regclass), 'no row');")" "lz4"
clear_log
qe "SELECT pgcolumnar.reset_options('so', compression => true);" >/dev/null
check_text "reset_options: nothing in the caller's search_path is used" "$(logged)" "none"
check_text "reset_options: the option is cleared" \
	"$(q "SELECT coalesce((SELECT coalesce(compression::text, 'null') FROM pgcolumnar.options WHERE regclass = 'so'::regclass), 'no row');")" "null"

# ---- analyze (PG18+) -------------------------------------------------------
psql_run "CREATE TABLE an (id int, v int) USING pgcolumnar;
INSERT INTO an SELECT g, g % 10 FROM generate_series(1, 2000) g;" >/dev/null
if [ "$PGC_MAJOR" -lt 18 ]; then
	for arm in "analyze: nothing in the caller's search_path is used" \
		"analyze: statistics are written for every column"; do
		check_skip "$arm" "SKIP  $arm (pgcolumnar.analyze() needs pg_restore_attribute_stats, PG18+; this server is $PGC_MAJOR)" \
			"needs pg_restore_attribute_stats, PG18+"
	done
else
	clear_log
	qe "SELECT pgcolumnar.analyze('an');" >/dev/null
	check_text "analyze: nothing in the caller's search_path is used" "$(logged)" "none"
	check_text "analyze: statistics are written for every column" \
		"$(q "SELECT count(*) FROM pg_stats WHERE schemaname = 'public' AND tablename = 'an';")" "2"
fi

# ---- rebuild_projections ---------------------------------------------------
psql_run "CREATE TABLE rp (id int, v int) USING pgcolumnar;
INSERT INTO rp SELECT g, g FROM generate_series(1, 1000) g;
SELECT pgcolumnar.add_projection('rp', 'rp_v', ARRAY['v'], ARRAY['v']);" >/dev/null
clear_log
rebuilt="$(qe "SELECT pgcolumnar.rebuild_projections('rp');")"
check_text "rebuild_projections: nothing in the caller's search_path is used" "$(logged)" "none"
check_text "rebuild_projections: a present projection is counted as not rebuilt and still reads" \
	"$rebuilt|$(q "SELECT count(*) FROM pgcolumnar.read_projection('rp', 'rp_v');")" "0|1000"

# ---- alter_table_set_access_method -----------------------------------------
psql_run "CREATE TABLE conv (id int, v text);
INSERT INTO conv SELECT g, g::text FROM generate_series(1, 500) g;" >/dev/null
clear_log
qe "SELECT pgcolumnar.alter_table_set_access_method('conv', 'pgcolumnar');" >/dev/null
check_text "alter_table_set_access_method: nothing in the caller's search_path is used" "$(logged)" "none"
check_text "alter_table_set_access_method: an unqualified name is converted, rows kept" \
	"$(q "SELECT a.amname || '|' || (SELECT count(*) FROM conv) FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = 'public.conv'::regclass;")" \
	"pgcolumnar|500"
check_text "alter_table_set_access_method: a text argument still resolves" \
	"$(qe "SELECT pgcolumnar.alter_table_set_access_method('conv'::text, 'heap'); SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = 'public.conv'::regclass;" | tail -1)" \
	"heap"

# ---- ALTER TABLE SET and RESET ---------------------------------------------
psql_run "CREATE TABLE at (id int, v text) USING pgcolumnar;" >/dev/null
clear_log
qe "ALTER TABLE at SET (compression = 'zstd');" >/dev/null
check_text "ALTER TABLE SET: nothing in the caller's search_path is used" "$(logged)" "none"
check_text "ALTER TABLE SET: the option is stored" \
	"$(q "SELECT coalesce((SELECT compression::text FROM pgcolumnar.options WHERE regclass = 'at'::regclass), 'no row');")" "zstd"
clear_log
qe "ALTER TABLE at RESET (compression);" >/dev/null
check_text "ALTER TABLE RESET: nothing in the caller's search_path is used" "$(logged)" "none"
check_text "ALTER TABLE RESET: the option is cleared" \
	"$(q "SELECT coalesce((SELECT coalesce(compression::text, 'null') FROM pgcolumnar.options WHERE regclass = 'at'::regclass), 'no row');")" "null"

# ---- CREATE TABLE ... PARTITION OF (PG17+) ----------------------------------
if [ "$PGC_MAJOR" -lt 17 ]; then
	for arm in "PARTITION OF: nothing in the caller's search_path is used" \
		"PARTITION OF: the partition takes the parent's options"; do
		check_skip "$arm" "SKIP  $arm (a partitioned table cannot carry an access method before PG17; this server is $PGC_MAJOR)" \
			"partitioned relam needs PG17+"
	done
else
	psql_run "CREATE TABLE pp (k int, v int) PARTITION BY RANGE (k) USING pgcolumnar;
	SELECT pgcolumnar.set_options('pp', compression => 'lz4');" >/dev/null
	clear_log
	qe "CREATE TABLE pp1 PARTITION OF pp FOR VALUES FROM (0) TO (10);" >/dev/null
	check_text "PARTITION OF: nothing in the caller's search_path is used" "$(logged)" "none"
	check_text "PARTITION OF: the partition takes the parent's options" \
		"$(q "SELECT coalesce((SELECT compression::text FROM pgcolumnar.options WHERE regclass = 'pp1'::regclass), 'no row');")" "lz4"
fi

# ---- every other function that works on local data -------------------------
psql_run "CREATE TABLE sw (id int, v int) USING pgcolumnar;
INSERT INTO sw SELECT g, g % 50 FROM generate_series(1, 3000) g;
DELETE FROM sw WHERE id % 7 = 0;
CREATE TABLE sw_in (id int, v int) USING pgcolumnar;
COPY (SELECT g, g FROM generate_series(1, 500) g) TO '$D/sw.csv' WITH (FORMAT csv);
CREATE TABLE sw_ttl (ts timestamptz, v int) USING pgcolumnar;
INSERT INTO sw_ttl SELECT now() - g * interval '1 hour', g FROM generate_series(1, 100) g;
SELECT pgcolumnar.set_options('sw_ttl', ttl_column => 'ts', ttl_interval => '1 day');
CREATE TABLE sw_src (ts timestamptz, dev int, v int) USING pgcolumnar;
INSERT INTO sw_src SELECT '2024-01-01'::timestamptz + g * interval '1 minute', g % 4, g FROM generate_series(1, 600) g;
CREATE TABLE sw_pt (ts timestamptz, v int) PARTITION BY RANGE (ts);
CREATE TABLE sw_pt_old PARTITION OF sw_pt FOR VALUES FROM ('2020-01-01') TO ('2020-01-02') USING pgcolumnar;
INSERT INTO sw_pt VALUES ('2020-01-01 12:00', 1);
DO \$\$BEGIN EXECUTE format('CREATE TABLE sw_pt_now PARTITION OF sw_pt FOR VALUES FROM (%L) TO (%L) USING pgcolumnar',
	date_trunc('day', now()), date_trunc('day', now()) + interval '1 day'); END\$\$;
CREATE SERVER sw_srv FOREIGN DATA WRAPPER pgcolumnar_parquet;" >/dev/null
# name|SQL, run in this order: the exports write the files the readers read.
SWEEP=(
	"column_extent|SELECT pgcolumnar.column_extent('sw', 'id')"
	"check_sketch_column|SELECT pgcolumnar.check_sketch_column('sw', 'id')"
	"get_storage_id|SELECT pgcolumnar.get_storage_id('sw')"
	"add_projection|SELECT pgcolumnar.add_projection('sw', 'swp', ARRAY['v'], ARRAY['v'])"
	"read_projection|SELECT count(*) FROM pgcolumnar.read_projection('sw', 'swp')"
	"reconstruct_via_projection|SELECT count(*) FROM pgcolumnar.reconstruct_via_projection('sw', 'swp')"
	"drop_projection|SELECT pgcolumnar.drop_projection('sw', 'swp')"
	"require_caller_select|SELECT pgcolumnar.require_caller_select('sw')"
	"stats|SELECT count(*) FROM pgcolumnar.stats('sw')"
	"sort_status|SELECT total_groups FROM pgcolumnar.sort_status('sw')"
	"maintenance_due|SELECT recommendation FROM pgcolumnar.maintenance_due('sw')"
	"expire|SELECT pgcolumnar.expire('sw_ttl')"
	"vacuum|SELECT pgcolumnar.vacuum('sw')"
	"vacuum_sorted|SELECT pgcolumnar.vacuum_sorted('sw', 'id')"
	"cluster|SELECT pgcolumnar.cluster('sw', 'id')"
	"cluster_hilbert|SELECT pgcolumnar.cluster_hilbert('sw', 'id', 'v')"
	"compact|SELECT pgcolumnar.compact('sw')"
	"compact_rewrite|SELECT pgcolumnar.compact_rewrite('sw', 0.0)"
	"recluster|SELECT pgcolumnar.recluster('sw', 'id')"
	"recluster_hilbert|SELECT pgcolumnar.recluster_hilbert('sw', 'id', 'v')"
	"merge_small_groups|SELECT pgcolumnar.merge_small_groups('sw')"
	"vm_selftest|SELECT pgcolumnar.vm_selftest('sw', 0)"
	"vm_is_visible|SELECT pgcolumnar.vm_is_visible('sw', 0)"
	"row_tid|SELECT pgcolumnar.row_tid(1)"
	"path_glob_matches|SELECT pgcolumnar.path_glob_matches('*.parquet', 'a.parquet')"
	"export_parquet|SELECT pgcolumnar.export_parquet('sw', '$D/sw.parquet')"
	"parallel_export_parquet|SELECT pgcolumnar.parallel_export_parquet('sw', '$D/swp', 2)"
	"parquet_schema|SELECT count(*) FROM pgcolumnar.parquet_schema('$D/sw.parquet')"
	"read_parquet|SELECT count(*) FROM pgcolumnar.read_parquet('$D/sw.parquet') AS t(id int, v int)"
	"import_parquet|SELECT pgcolumnar.import_parquet('sw_in', '$D/sw.parquet')"
	"export_arrow|SELECT pgcolumnar.export_arrow('sw', '$D/sw.arrow', 'file')"
	"read_arrow|SELECT count(*) FROM pgcolumnar.read_arrow('$D/sw.arrow') AS t(id int, v int)"
	"import_arrow|SELECT pgcolumnar.import_arrow('sw_in', '$D/sw.arrow')"
	"file_split_offsets|SELECT count(*) FROM pgcolumnar.file_split_offsets('$D/sw.csv', 2)"
	"parallel_copy|SELECT pgcolumnar.parallel_copy('sw_in', '$D/sw.csv', 2, format => 'csv')"
	"create_rollup|SELECT pgcolumnar.create_rollup('sw_r', 'sw_src', 'ts', '1 hour', '2024-01-01', '{dev}', '{sum}', '{v}')"
	"refresh_rollup|SELECT pgcolumnar.refresh_rollup('sw_r')"
	"rebase_rollup|SELECT pgcolumnar.rebase_rollup('sw_r')"
	"rollup_source_groups|SELECT count(*) FROM pgcolumnar.rollup_source_groups('sw_src')"
	"rollup_source_leaves|SELECT count(*) FROM pgcolumnar.rollup_source_leaves('sw_src')"
	"rollup_source_retired|SELECT count(*) FROM pgcolumnar.rollup_source_retired('sw_src')"
	"partition_create_ahead|SELECT pgcolumnar.partition_create_ahead('sw_pt', '1 day', 2)"
	"partition_drop_candidates|SELECT count(*) FROM pgcolumnar.partition_drop_candidates('sw_pt', 'timestamptz')"
	"partition_drop_plan|SELECT count(*) FROM pgcolumnar.partition_drop_plan('sw_pt', now())"
	"tier_partition|SELECT pgcolumnar.tier_partition('sw_pt_old', 'sw_srv', '$D/sw_pt_old.parquet')"
	"truncate|SELECT pgcolumnar.truncate('sw_in')"
)
sweep_bad=""
for entry in "${SWEEP[@]}"; do
	fn="${entry%%|*}"
	clear_log
	out="$(qe "${entry#*|}")"
	case "$out" in
		*ERROR:*) sweep_bad="$sweep_bad${sweep_bad:+; }$fn failed: $out"; continue ;;
	esac
	used="$(logged)"
	[ "$used" = "none" ] || sweep_bad="$sweep_bad${sweep_bad:+; }$fn used $used"
done
echo "        swept ${#SWEEP[@]} calls"
check_text "every other function, called on real data, uses nothing in the caller's search_path" \
	"${sweep_bad:-none}" "none"

# ---- the row loaders keep the caller's search_path --------------------------
psql_run "CREATE TABLE lt (id int, v int) USING pgcolumnar;
CREATE TABLE lt_log (id int);
CREATE FUNCTION lt_note() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN INSERT INTO lt_log VALUES (NEW.id); RETURN NEW; END \$\$;
CREATE TRIGGER lt_note AFTER INSERT ON lt FOR EACH ROW EXECUTE FUNCTION lt_note();" >/dev/null
loaded="$(qe "SELECT pgcolumnar.import_parquet('lt', '$D/sw.parquet');")"
check "row loaders: import_parquet fires the table's trigger under the caller's search_path" \
	"$(pgc_is_number "$loaded" && [ "$loaded" -gt 0 ] && [ "$(q "SELECT count(*) FROM lt_log;")" = "$loaded" ] && echo yes || echo "no [$loaded]")" "yes"

# ---- the control: core's own maintenance -----------------------------------
psql_run "CREATE TABLE core_h (id int, v int);
INSERT INTO core_h SELECT g, g FROM generate_series(1, 100) g;" >/dev/null
clear_log
qe "VACUUM FULL core_h;" >/dev/null
qe "ALTER TABLE core_h SET (fillfactor = 50);" >/dev/null
qe "ANALYZE core_h;" >/dev/null
check_text "control: core VACUUM FULL, ALTER TABLE SET and ANALYZE use nothing in the caller's search_path" \
	"$(logged)" "none"

# ---- CREATE and ALTER PUBLICATION ------------------------------------------
# The utility hook reads a publication's members through SPI, before and after
# the statement, to warn about the pgcolumnar tables it brings in. That SQL
# compares relam with an integer literal, so its probe is =(oid,integer), made
# for this arm only and dropped after it.
psql_run "SET ROLE r_plain;
CREATE FUNCTION probe.eq_oid_int(oid, integer) RETURNS bool LANGUAGE plpgsql AS \$\$
BEGIN PERFORM probe.note('=(oid,integer)'); RETURN \$1 OPERATOR(pg_catalog.=) \$2::oid; END \$\$;
CREATE OPERATOR probe.= (LEFTARG = oid, RIGHTARG = integer, FUNCTION = probe.eq_oid_int);
RESET ROLE;"
clear_log
check_text "premise: the =(oid,integer) probe answers as pg_catalog would and records itself" \
	"$(q "SELECT (0::oid = 0)::text || '|' || (0::oid = 1)::text;")|$(logged)" "true|false|=(oid,integer)"
clear_log
pub_out="$(qe "CREATE PUBLICATION pub_all FOR ALL TABLES;")"
check "premise: CREATE PUBLICATION ran the member check, which warns about the pgcolumnar tables" \
	"$(grep -q 'covers pgcolumnar tables' <<<"$pub_out" && echo yes || echo "no [$pub_out]")" "yes"
check_text "CREATE PUBLICATION: nothing in the caller's search_path is used" "$(logged)" "none"
# pub_s starts with a member, so the read of its members before the ALTER has a
# row to compare.
psql_run "CREATE SCHEMA pubs; CREATE TABLE pubs.h (id int);" >/dev/null
psql_run "CREATE PUBLICATION pub_s FOR TABLES IN SCHEMA pubs;" >/dev/null 2>&1
clear_log
pub_out="$(qe "ALTER PUBLICATION pub_s ADD TABLES IN SCHEMA public;")"
check "premise: ALTER PUBLICATION ran the member check, which warns about the pgcolumnar tables" \
	"$(grep -q 'covers pgcolumnar tables' <<<"$pub_out" && echo yes || echo "no [$pub_out]")" "yes"
check_text "ALTER PUBLICATION: nothing in the caller's search_path is used" "$(logged)" "none"
psql_run "DROP PUBLICATION pub_all, pub_s;
DROP SCHEMA pubs CASCADE;
DROP OPERATOR probe.= (oid, integer);
DROP FUNCTION probe.eq_oid_int(oid, integer);" >/dev/null

# ---- one pass of the maintenance daemon -------------------------------------
# The worker reads the table list and calls the verbs through SPI. It starts with
# the database's search_path, which names probe.
psql_run "CREATE TABLE av (id int, v int, pad text) USING pgcolumnar;
SELECT pgcolumnar.set_options('av', chunk_group_row_limit => 1000);
INSERT INTO av SELECT g, g % 100, md5(g::text) FROM generate_series(1, 20000) g;
DELETE FROM av WHERE (id * 2654435761)::bigint % 100 < 40;" >/dev/null
av_before="$(dead av)"
clear_log
psql_run "ALTER SYSTEM SET pgcolumnar.autovacuum = on;" >/dev/null
q "SELECT pg_reload_conf();" >/dev/null
av_after="$av_before"
for _ in $(seq 1 60); do
	sleep 1
	av_after="$(dead av)"
	[ "$av_after" = "0" ] && break
done
psql_run "ALTER SYSTEM SET pgcolumnar.autovacuum = off;" >/dev/null
q "SELECT pg_reload_conf();" >/dev/null
check "maintenance daemon: the pass compacted the table" \
	"$(pgc_is_number "$av_before" && [ "$av_before" -gt 4000 ] && [ "$av_after" = "0" ] && echo yes || echo "no [$av_before -> $av_after]")" "yes"
check_text "maintenance daemon: nothing in the database's search_path is used" "$(logged)" "none"

pgc_summary
