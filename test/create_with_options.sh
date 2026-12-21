#!/usr/bin/env bash
#
# pgColumnar: storage options in CREATE TABLE ... WITH, ALTER TABLE ... SET and
# RESET, and a partitioned parent's defaults for its new partitions (#2115).
#
# The per-table options (chunk_group_row_limit, stripe_row_limit, compression,
# compression_level, encode_effort, sort_by, ttl_column, ttl_interval and
# sketch_columns) live in pgcolumnar.options and were reachable only through
# pgcolumnar.set_options after the table existed. Core validates WITH (...) and
# ALTER TABLE ... SET (...) against heap's reloptions for every table access
# method, on PostgreSQL 15 through 19, so each of them failed with 22023
# "unrecognized parameter". A partitioned parent could hold no options at all,
# so every partition, including each one partition_create_ahead made, started
# with the instance defaults.
#
# pgcolumnar's utility hook now takes its own option names out of the statement
# before core sees it and stores them through set_options, so the values are
# checked by the one validator and land in the one catalog. pg_class.reloptions
# never holds them: pg_dump already carries pgcolumnar.options (#248), and a
# WITH clause in the dump as well would restore each row twice.
#
# Every option arm asserts the EFFECT on the next write -- row groups, chunk
# groups, block codecs, stored bytes, a sketch, what expire() and vacuum_sorted()
# do -- beside a control table with no options, not only the stored row.
#
# A partitioned table can carry an access method only from PostgreSQL 17, so the
# parent-defaults arms are skipped by name on 15 and 16, where the parent cannot
# be a pgcolumnar relation at all.
#
# Usage:  test/create_with_options.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

run() { env PATH="$PGC_BINDIR:$PATH" "$@"; }

# st SQL -> "ok", "connfail", or the SQLSTATE of the first error. The statements
# run as one psql -c, so a SET in front of them holds for the rest.
st() {
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "${2:-$PGC_DB}" \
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
groups() { q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('$1');"; }
# codecs REL COLUMN_INDEX -> the distinct block codecs of that column's chunks
codecs() { q "SELECT string_agg(DISTINCT block_codec::text, ',') FROM pgcolumnar.column_chunk WHERE storage_id = pgcolumnar.get_storage_id('$1') AND column_index = $2;"; }
vectors() { q "SELECT count(*) FROM pgcolumnar.zone_map WHERE storage_id = pgcolumnar.get_storage_id('$1') AND vector_index >= 0 AND column_index = 0;"; }
stored() { q "SELECT coalesce(sum(page_length), 0) FROM pgcolumnar.column_chunk WHERE storage_id = pgcolumnar.get_storage_id('$1');"; }
fill() { psql_run "INSERT INTO $1 SELECT g, repeat('x', 200) FROM generate_series(1, ${2:-5000}) g;" >/dev/null; }
reloptions() { q "SELECT coalesce(array_to_string(reloptions, ','), 'null') FROM pg_class WHERE oid = '$1'::regclass;"; }
# more A B -> "yes" when the positive number A is greater than the positive number B
more() {
	pgc_is_number "$1" && pgc_is_number "$2" && [ "$2" -gt 0 ] && [ "$1" -gt "$2" ] \
		&& echo yes || echo "no ($1 vs $2)"
}

check "premise: st reports a clean statement" "$(st 'SELECT 1')" "ok"
check "premise: st reports an error's SQLSTATE" "$(st 'SELECT 1/0')" "22012"

# FSST must stay in play for encode_effort to change what is stored; see
# encode_effort.sh, which holds the same setting for the same reason.
psql_run "ALTER DATABASE $PGC_DB SET pgcolumnar.fsst_min_gain_percent = 0;" >/dev/null

# ---- CREATE TABLE ... WITH: each option, and its effect on the next write ----

psql_run "CREATE TABLE cw_ctl (a int, b text) USING pgcolumnar;" >/dev/null
fill cw_ctl
check "control: 5000 rows into a table with no options make 1 row group" "$(groups cw_ctl)" "1"
check "control: and 1 chunk group" "$(vectors cw_ctl)" "1"
check "control: and every chunk of the text column is zstd (block codec 3)" "$(codecs cw_ctl 1)" "3"

check "CREATE TABLE ... WITH (stripe_row_limit = 1000) is accepted" \
	"$(st "CREATE TABLE cw_stripe (a int, b text) USING pgcolumnar WITH (stripe_row_limit = 1000)")" "ok"
fill cw_stripe
check "stripe_row_limit from WITH cuts 5000 rows into 5 row groups" "$(groups cw_stripe)" "5"

check "CREATE TABLE ... WITH (chunk_group_row_limit = 1000) is accepted" \
	"$(st "CREATE TABLE cw_chunk (a int, b text) USING pgcolumnar WITH (chunk_group_row_limit = 1000)")" "ok"
fill cw_chunk
check "chunk_group_row_limit from WITH gives 5000 rows 5 chunk groups" "$(vectors cw_chunk)" "5"

check "CREATE TABLE ... WITH (compression = 'none') is accepted" \
	"$(st "CREATE TABLE cw_none (a int, b text) USING pgcolumnar WITH (compression = 'none')")" "ok"
fill cw_none
check "compression = 'none' from WITH stores every chunk of the text column uncompressed (block codec 0)" "$(codecs cw_none 1)" "0"

check "CREATE TABLE ... WITH (compression = 'pglz') is accepted" \
	"$(st "CREATE TABLE cw_pglz (a int, b text) USING pgcolumnar WITH (compression = 'pglz')")" "ok"
fill cw_pglz
check "compression = 'pglz' from WITH stores every chunk of the text column with pglz (block codec 1)" "$(codecs cw_pglz 1)" "1"

check "CREATE TABLE ... WITH (compression = 'zstd', compression_level = 19) is accepted" \
	"$(st "CREATE TABLE cw_l19 (a int, b text) USING pgcolumnar WITH (compression = 'zstd', compression_level = 19)")" "ok"
psql_run "CREATE TABLE cw_l1 (a int, b text) USING pgcolumnar WITH (compression = 'zstd', compression_level = 1);" >/dev/null
for t in cw_l1 cw_l19; do
	psql_run "INSERT INTO $t SELECT g, md5((g % 5000)::text) || md5(g::text) FROM generate_series(1, 20000) g;" >/dev/null
done
check "compression_level = 19 from WITH stores fewer bytes than level 1 from WITH" \
	"$(more "$(stored cw_l1)" "$(stored cw_l19)")" "yes"

check "CREATE TABLE ... WITH (encode_effort = 'fast') is accepted" \
	"$(st "CREATE TABLE cw_fast (v text) USING pgcolumnar WITH (encode_effort = 'fast')")" "ok"
psql_run "CREATE TABLE cw_full (v text) USING pgcolumnar;" >/dev/null
for t in cw_fast cw_full; do
	psql_run "INSERT INTO $t SELECT md5(g::text) FROM generate_series(1, 20000) g;" >/dev/null
done
check "encode_effort = 'fast' from WITH stores more bytes of md5 text than the default" \
	"$(more "$(stored cw_fast)" "$(stored cw_full)")" "yes"

check "CREATE TABLE ... WITH (sort_by = 'b') is accepted" \
	"$(st "CREATE TABLE cw_sort (a int, b text) USING pgcolumnar WITH (sort_by = 'b')")" "ok"
fill cw_sort 100
fill cw_ctl 100
check "vacuum_sorted() with no columns applies the sort_by WITH declared" \
	"$(st "SELECT pgcolumnar.vacuum_sorted('cw_sort')")" "ok"
check "and sort_status reports the declared key" \
	"$(q "SELECT sort_key::text FROM pgcolumnar.sort_status('cw_sort');")" "{b}"
check "control: vacuum_sorted() with no columns on a table with no sort_by is refused with 22023" \
	"$(st "SELECT pgcolumnar.vacuum_sorted('cw_ctl')")" "22023"

check "CREATE TABLE ... WITH (ttl_column = 'ts', ttl_interval = '1 day') is accepted" \
	"$(st "CREATE TABLE cw_ttl (ts timestamptz, v int) USING pgcolumnar WITH (ttl_column = 'ts', ttl_interval = '1 day')")" "ok"
psql_run "INSERT INTO cw_ttl SELECT now() - interval '10 days', g FROM generate_series(1, 100) g;" >/dev/null
psql_run "INSERT INTO cw_ttl SELECT now(), g FROM generate_series(1, 50) g;" >/dev/null
check "expire() retires the old row group under the retention WITH declared" \
	"$(q "SELECT pgcolumnar.expire('cw_ttl');")" "1"
check "and keeps the 50 rows inside it" "$(q "SELECT count(*) FROM cw_ttl;")" "50"
check "control: expire() on a table with no retention is refused with 55000" \
	"$(st "SELECT pgcolumnar.expire('cw_ctl')")" "55000"

check "CREATE TABLE ... WITH (sketch_columns = 'v') is accepted" \
	"$(st "CREATE TABLE cw_sk (a int, v int) USING pgcolumnar WITH (sketch_columns = 'v')")" "ok"
psql_run "CREATE TABLE cw_nosk (a int, v int) USING pgcolumnar;" >/dev/null
for t in cw_sk cw_nosk; do
	psql_run "INSERT INTO $t SELECT g, g % 7 FROM generate_series(1, 1000) g;" >/dev/null
done
check "sketch_columns from WITH gives the row group a sketch" \
	"$(q "SELECT count(*) FROM pgcolumnar.sketch WHERE storage_id = pgcolumnar.get_storage_id('cw_sk');")" "1"
check "control: a table with no sketch_columns has no sketch" \
	"$(q "SELECT count(*) FROM pgcolumnar.sketch WHERE storage_id = pgcolumnar.get_storage_id('cw_nosk');")" "0"

# ---- the row WITH writes is set_options' row --------------------------------

ALL="chunk_group_row_limit,stripe_row_limit,compression,compression_level,encode_effort,sort_by,ttl_column,ttl_interval,sketch_columns"
check "CREATE TABLE ... WITH every option at once is accepted" \
	"$(st "CREATE TABLE cw_all (ts timestamptz, a int, \"B\" int) USING pgcolumnar WITH (
		chunk_group_row_limit = 500, stripe_row_limit = 2000, compression = 'lz4',
		compression_level = 3, encode_effort = 'fast', sort_by = 'a, \"B\"',
		ttl_column = 'ts', ttl_interval = '3 days', sketch_columns = 'a')")" "ok"
psql_run "CREATE TABLE cw_so (ts timestamptz, a int, \"B\" int) USING pgcolumnar;
	SELECT pgcolumnar.set_options('cw_so', chunk_group_row_limit => 500, stripe_row_limit => 2000,
		compression => 'lz4', compression_level => 3, encode_effort => 'fast',
		sort_by => ARRAY['a', 'B']::name[], ttl_column => 'ts', ttl_interval => '3 days',
		sketch_columns => ARRAY['a']::name[]);" >/dev/null
so_row="$(opt cw_so "$ALL")"
check "premise: set_options recorded every value" \
	"$so_row" "500|2000|lz4|3|fast|{a,B}|ts|3 days|{a}"
check "the options row WITH records is the row set_options records for the same values" \
	"$(opt cw_all "$ALL")" "$so_row"
check "pgcolumnar options are not written to pg_class.reloptions" "$(reloptions cw_all)" "null"
check "a core option in the same WITH still reaches pg_class.reloptions" \
	"$(st "CREATE TABLE cw_mix (a int) USING pgcolumnar WITH (fillfactor = 70, compression = 'none')")|$(reloptions cw_mix)|$(opt cw_mix compression)" \
	"ok|fillfactor=70|none"
check "with default_table_access_method = pgcolumnar, WITH needs no USING" \
	"$(st "SET default_table_access_method = pgcolumnar; CREATE TABLE cw_dflt (a int) WITH (stripe_row_limit = 1000)")|$(opt cw_dflt stripe_row_limit)" \
	"ok|1000"
check "a temporary table takes WITH options too" \
	"$(q "CREATE TEMP TABLE cw_tmp (a int) USING pgcolumnar WITH (stripe_row_limit = 3000);
	      SELECT stripe_row_limit FROM pgcolumnar.options WHERE regclass = 'cw_tmp'::regclass;" | tail -1)" "3000"
check "CREATE TABLE IF NOT EXISTS on an existing table leaves its options alone" \
	"$(st "CREATE TABLE IF NOT EXISTS cw_stripe (a int) USING pgcolumnar WITH (stripe_row_limit = 5000)")|$(opt cw_stripe stripe_row_limit)" \
	"ok|1000"

# Pinned rather than fixed, and the scope says so: CREATE TABLE AS fills the table
# in the same statement that creates it, before any options row could exist.
check "CREATE TABLE AS ... WITH a pgcolumnar option is still refused with 22023 (out of scope)" \
	"$(st "CREATE TABLE cw_ctas USING pgcolumnar WITH (compression = 'none') AS SELECT 1 AS a")" "22023"

# ---- refusals ----------------------------------------------------------------

check "a pgcolumnar option in WITH on a heap table is still refused with 22023" \
	"$(st "CREATE TABLE cw_heap (a int) USING heap WITH (compression = 'none')")" "22023"
check "and the heap table is not created" \
	"$(q "SELECT count(*) FROM pg_class WHERE relname = 'cw_heap';")" "0"
check "a misspelt option is still refused with 22023" \
	"$(st "CREATE TABLE cw_typo (a int) USING pgcolumnar WITH (compresion = 'none')")" "22023"
check "an option given twice is refused with 22023" \
	"$(st "CREATE TABLE cw_twice (a int) USING pgcolumnar WITH (compression = 'none', compression = 'lz4')")" "22023"
check "an integer option that is not a number is refused with 22023" \
	"$(st "CREATE TABLE cw_nan (a int) USING pgcolumnar WITH (stripe_row_limit = 'many')")" "22023"
check "an option with no value is refused with 22023" \
	"$(st "CREATE TABLE cw_noval (a int) USING pgcolumnar WITH (compression)")" "22023"
check "a refused CREATE leaves neither a table nor an options row" \
	"$(q "SELECT count(*) FROM pg_class WHERE relname IN ('cw_typo', 'cw_twice', 'cw_nan', 'cw_noval');")|$(q "SELECT count(*) FROM pgcolumnar.options o WHERE NOT EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = o.regclass);")" \
	"0|0"

# Each bad value, through all three doors: they must give the SQLSTATE set_options
# gives, because set_options is the one validator behind the other two.
psql_run "CREATE TABLE cw_bad (ts timestamptz, a int) USING pgcolumnar;" >/dev/null
for row in "chunk_group_row_limit|10|10|22023" "stripe_row_limit|10|10|22023" \
	"compression|'brotli'|'brotli'|22023" "compression_level|99|99|22023" \
	"encode_effort|'slow'|'slow'|22023" "ttl_interval|'-1 day'|'-1 day'|22023" \
	"sort_by|'nosuch'|ARRAY['nosuch']::name[]|P0001" \
	"sketch_columns|'nosuch'|ARRAY['nosuch']::name[]|42703"; do
	IFS='|' read -r name wval sval want <<<"$row"
	check "invalid $name: CREATE ... WITH, ALTER TABLE ... SET and set_options all refuse it with $want" \
		"$(st "CREATE TABLE cw_bad2 (ts timestamptz, a int) USING pgcolumnar WITH ($name = $wval)")|$(st "ALTER TABLE cw_bad SET ($name = $wval)")|$(st "SELECT pgcolumnar.set_options('cw_bad', $name => $sval)")" \
		"$want|$want|$want"
done
check "and none of the refused values was stored" "$(opt cw_bad "$ALL")" "no row"

# ---- ALTER TABLE ... SET and RESET --------------------------------------------

psql_run "CREATE TABLE ca (a int, b text, ts timestamptz) USING pgcolumnar;" >/dev/null
check "ALTER TABLE ... SET (stripe_row_limit = 1000) is accepted" \
	"$(st "ALTER TABLE ca SET (stripe_row_limit = 1000)")" "ok"
fill ca
check "stripe_row_limit from ALTER TABLE ... SET cuts the next 5000 rows into 5 row groups" "$(groups ca)" "5"
check "ALTER TABLE ... RESET (stripe_row_limit) clears it" \
	"$(st "ALTER TABLE ca RESET (stripe_row_limit)")|$(opt ca stripe_row_limit)" "ok|null"
fill ca
check "and the next 5000 rows go into 1 row group" "$(groups ca)" "6"
check "ALTER TABLE ... SET (ttl_column, ttl_interval) records the retention" \
	"$(st "ALTER TABLE ca SET (ttl_column = 'ts', ttl_interval = '7 days')")|$(opt ca ttl_column,ttl_interval)" \
	"ok|ts|7 days"
check "ALTER TABLE ... RESET (ttl_column, ttl_interval) clears the retention, which reset_options cannot" \
	"$(st "ALTER TABLE ca RESET (ttl_column, ttl_interval)")|$(opt ca ttl_column,ttl_interval)" \
	"ok|null|null"
check "a core option in the same ALTER TABLE ... SET still reaches pg_class.reloptions" \
	"$(st "ALTER TABLE ca SET (fillfactor = 60, compression = 'pglz')")|$(reloptions ca)|$(opt ca compression)" \
	"ok|fillfactor=60|pglz"
check "ALTER TABLE ... RESET of a core and a pgcolumnar option clears both" \
	"$(st "ALTER TABLE ca RESET (fillfactor, compression)")|$(reloptions ca)|$(opt ca compression)" \
	"ok|null|null"
check "set_options and ALTER TABLE ... SET edit one row" \
	"$(st "SELECT pgcolumnar.set_options('ca', compression => 'lz4'); ALTER TABLE ca SET (compression_level = 5)")|$(opt ca compression,compression_level)" \
	"ok|lz4|5"
check "reset_options and ALTER TABLE ... RESET edit one row" \
	"$(st "SELECT pgcolumnar.reset_options('ca', compression => true); ALTER TABLE ca RESET (compression_level)")|$(opt ca compression,compression_level)" \
	"ok|null|null"
check "RESET with a value is refused with 42601" \
	"$(st "ALTER TABLE ca RESET (compression = 'none')")" "42601"
psql_run "DROP ROLE IF EXISTS cw_other; CREATE ROLE cw_other;" >/dev/null
check "ALTER TABLE ... SET by a role that does not own the table is refused with 42501" \
	"$(st "SET ROLE cw_other; ALTER TABLE ca SET (compression = 'none')")|$(opt ca compression)" "42501|null"
check "ALTER TABLE IF EXISTS ... SET on a missing table is not an error" \
	"$(st "ALTER TABLE IF EXISTS cw_missing SET (compression = 'none')")" "ok"
psql_run "CREATE TABLE ca_heap (a int);" >/dev/null
check "ALTER TABLE ... SET (compression) on a heap table is still refused with 22023" \
	"$(st "ALTER TABLE ca_heap SET (compression = 'none')")" "22023"
psql_run "CREATE MATERIALIZED VIEW ca_mv USING pgcolumnar AS SELECT g AS a FROM generate_series(1, 10) g;" >/dev/null
check "ALTER MATERIALIZED VIEW ... SET records the option for a columnar matview" \
	"$(st "ALTER MATERIALIZED VIEW ca_mv SET (stripe_row_limit = 1000)")|$(opt ca_mv stripe_row_limit)" "ok|1000"

# Subcommand order across multiple SET / RESET clauses in one ALTER (#2536).
psql_run "CREATE TABLE ca_ord_heap (a int) WITH (fillfactor = 70);" >/dev/null
check "heap control: ALTER TABLE ... RESET (fillfactor), SET (fillfactor = 80) leaves fillfactor = 80" \
	"$(st "ALTER TABLE ca_ord_heap RESET (fillfactor), SET (fillfactor = 80)")|$(reloptions ca_ord_heap)" \
	"ok|fillfactor=80"
check "heap control: sequential ALTER TABLE ... SET (fillfactor) subcommands keep the last value" \
	"$(st "ALTER TABLE ca_ord_heap SET (fillfactor = 60), SET (fillfactor = 90)")|$(reloptions ca_ord_heap)" \
	"ok|fillfactor=90"
psql_run "CREATE TABLE ca_ord (a int, b text) USING pgcolumnar WITH (stripe_row_limit = 5000);" >/dev/null
check "ALTER TABLE ... RESET (stripe_row_limit), SET (stripe_row_limit = 1000) keeps the later SET" \
	"$(st "ALTER TABLE ca_ord RESET (stripe_row_limit), SET (stripe_row_limit = 1000)")|$(opt ca_ord stripe_row_limit)" \
	"ok|1000"
fill ca_ord
check "and that stripe_row_limit = 1000 takes effect: 5000 rows make 5 row groups" \
	"$(groups ca_ord)" "5"
check "sequential ALTER TABLE ... SET (stripe_row_limit) subcommands keep the last value" \
	"$(st "ALTER TABLE ca_ord SET (stripe_row_limit = 2000), SET (stripe_row_limit = 3000)")|$(opt ca_ord stripe_row_limit)" \
	"ok|3000"
check "ALTER TABLE ... SET, RESET, SET leaves the final SET value" \
	"$(st "ALTER TABLE ca_ord SET (stripe_row_limit = 2000), RESET (stripe_row_limit), SET (stripe_row_limit = 4000)")|$(opt ca_ord stripe_row_limit)" \
	"ok|4000"
check "ALTER TABLE ... SET (stripe_row_limit = 2000), RESET (stripe_row_limit) leaves null" \
	"$(st "ALTER TABLE ca_ord SET (stripe_row_limit = 2000), RESET (stripe_row_limit)")|$(opt ca_ord stripe_row_limit)" \
	"ok|null"
check "duplicate option inside a single ALTER TABLE ... SET clause is still refused with 22023" \
	"$(st "ALTER TABLE ca_ord SET (stripe_row_limit = 2000, stripe_row_limit = 3000)")|$(opt ca_ord stripe_row_limit)" \
	"22023|null"
psql_run "ALTER TABLE ca_ord SET (stripe_row_limit = 2000);" >/dev/null
check "error in a later SET subcommand rolls back an earlier RESET in the same ALTER TABLE" \
	"$(st "ALTER TABLE ca_ord RESET (stripe_row_limit), SET (stripe_row_limit = 50)")|$(opt ca_ord stripe_row_limit)" \
	"22023|2000"
check "ALTER MATERIALIZED VIEW ... RESET (stripe_row_limit), SET (stripe_row_limit = 2000) keeps the later SET" \
	"$(st "ALTER MATERIALIZED VIEW ca_mv RESET (stripe_row_limit), SET (stripe_row_limit = 2000)")|$(opt ca_mv stripe_row_limit)" \
	"ok|2000"

# ---- a partitioned parent's defaults reach its new partitions (PG17+) ----------

check "a partitioned parent without the pgcolumnar access method is still refused by set_options with 42809" \
	"$(st "CREATE TABLE cp_plain (a int) PARTITION BY RANGE (a); SELECT pgcolumnar.set_options('cp_plain', compression => 'none')")" \
	"42809"
# Core's answer differs by major (22023 on 15, 42809 from 16), so the want is core's own
# answer for a name nobody defines, refused as long as it is not "ok".
core_says="$(st "CREATE TABLE cp_plain3 (a int) PARTITION BY RANGE (a) WITH (no_such_parameter = 1)")"
check "WITH (compression) on a partitioned parent without the pgcolumnar access method is refused as core refuses an unknown name there" \
	"$(st "CREATE TABLE cp_plain2 (a int) PARTITION BY RANGE (a) WITH (compression = 'none')")" \
	"$([ "$core_says" = ok ] && echo "core accepted an unknown name" || echo "$core_says")"

if ! pgc_is_number "${PGC_MAJOR:-}"; then
	pgc_fail "premise: the server major is known, so the PG17 floor can be applied" \
		"got [${PGC_MAJOR:-<none>}]"
fi
if [ "$PGC_MAJOR" -lt 17 ]; then
	for arm in \
		"premise: a partitioned table can carry the pgcolumnar access method" \
		"CREATE TABLE ... PARTITION BY ... USING pgcolumnar WITH (...) is accepted" \
		"the parent records the defaults WITH gave it" \
		"CREATE TABLE ... PARTITION OF takes the parent's defaults" \
		"and they take effect: 5000 rows into the new partition make 5 uncompressed row groups" \
		"a partition's own WITH beats the parent's default, and the rest still come from the parent" \
		"ATTACH PARTITION fills in only what the table did not set" \
		"premise: partition_create_ahead created at least one partition" \
		"every partition partition_create_ahead made takes the parent's defaults" \
		"a heap partition of a pgcolumnar parent gets no options row" \
		"set_options on a pgcolumnar partitioned parent is accepted" \
		"ALTER TABLE ... SET on the parent changes its defaults, not its existing partitions" \
		"ALTER TABLE ... RESET on the parent clears a default" \
		"reset_options on a pgcolumnar partitioned parent is accepted" \
		"a column rename on the parent follows into its declared retention" \
		"a column drop on the parent clears its declared retention" \
		"a sub-partitioned parent takes the defaults and passes them on" \
		"DROP TABLE on the parent removes its options row and its partitions' rows"; do
		check_skip "$arm" \
			"SKIP  $arm (a partitioned table cannot carry an access method before PG17; this server is $PGC_MAJOR)" \
			"partitioned relam needs PG17+"
	done
else
	PDEF="stripe_row_limit,compression,ttl_column,ttl_interval,sort_by,sketch_columns"
	# The premise is measured on its own table, so it does not depend on WITH.
	psql_run "CREATE TABLE cp_am (a int) PARTITION BY RANGE (a) USING pgcolumnar;" >/dev/null
	check "premise: a partitioned table can carry the pgcolumnar access method" \
		"$(q "SELECT c.relkind::text || a.amname::text FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = 'cp_am'::regclass;")" \
		"ppgcolumnar"
	check "CREATE TABLE ... PARTITION BY ... USING pgcolumnar WITH (...) is accepted" \
		"$(st "CREATE TABLE cp (ts timestamptz, at timestamptz, v int, b text)
			PARTITION BY RANGE (ts) USING pgcolumnar
			WITH (stripe_row_limit = 1000, compression = 'none', ttl_column = 'at',
			      ttl_interval = '7 days', sort_by = 'v', sketch_columns = 'v')")" "ok"
	check "the parent records the defaults WITH gave it" \
		"$(opt cp "$PDEF")" "1000|none|at|7 days|{v}|{v}"
	psql_run "CREATE TABLE cp1 PARTITION OF cp FOR VALUES FROM ('2020-01-01') TO ('2020-02-01');" >/dev/null
	check "CREATE TABLE ... PARTITION OF takes the parent's defaults" \
		"$(opt cp1 "$PDEF")" "1000|none|at|7 days|{v}|{v}"
	psql_run "INSERT INTO cp SELECT '2020-01-02', now(), g, repeat('x', 200) FROM generate_series(1, 5000) g;" >/dev/null
	check "and they take effect: 5000 rows into the new partition make 5 uncompressed row groups" \
		"$(groups cp1)|$(codecs cp1 3)" "5|0"
	psql_run "CREATE TABLE cp2 PARTITION OF cp FOR VALUES FROM ('2020-02-01') TO ('2020-03-01') WITH (compression = 'pglz');" >/dev/null
	check "a partition's own WITH beats the parent's default, and the rest still come from the parent" \
		"$(opt cp2 stripe_row_limit,compression,ttl_column)" "1000|pglz|at"
	psql_run "CREATE TABLE cpa (ts timestamptz, at timestamptz, v int, b text) USING pgcolumnar WITH (compression = 'lz4');
		ALTER TABLE cp ATTACH PARTITION cpa FOR VALUES FROM ('2020-03-01') TO ('2020-04-01');" >/dev/null
	check "ATTACH PARTITION fills in only what the table did not set" \
		"$(opt cpa stripe_row_limit,compression,sort_by)" "1000|lz4|{v}"

	# Defaults given by set_options this time, and the parent made without them, so the
	# premise below does not depend on WITH.
	psql_run "CREATE TABLE cq (ts timestamptz, v int) PARTITION BY RANGE (ts) USING pgcolumnar;" >/dev/null
	psql_run "SELECT pgcolumnar.set_options('cq', stripe_row_limit => 1500, compression => 'pglz');" >/dev/null 2>&1
	made="$(q "SELECT pgcolumnar.partition_create_ahead('cq', '1 day', 2);")"
	check "premise: partition_create_ahead created at least one partition" \
		"$(pgc_is_number "$made" && [ "$made" -ge 1 ] && echo yes || echo "no [$made]")" "yes"
	check "every partition partition_create_ahead made takes the parent's defaults" \
		"$(q "SELECT count(*) FROM pg_inherits i JOIN pgcolumnar.options o ON o.regclass = i.inhrelid
		      WHERE i.inhparent = 'cq'::regclass AND o.stripe_row_limit = 1500 AND o.compression = 'pglz';")" \
		"${made:-none made}"

	psql_run "CREATE TABLE cph PARTITION OF cp FOR VALUES FROM ('2020-04-01') TO ('2020-05-01') USING heap;" >/dev/null
	check "a heap partition of a pgcolumnar parent gets no options row" "$(opt cph compression)" "no row"
	check "set_options on a pgcolumnar partitioned parent is accepted" \
		"$(st "SELECT pgcolumnar.set_options('cp', encode_effort => 'fast')")|$(opt cp encode_effort)" "ok|fast"
	check "ALTER TABLE ... SET on the parent changes its defaults, not its existing partitions" \
		"$(st "ALTER TABLE cp SET (stripe_row_limit = 2000)")|$(opt cp stripe_row_limit)|$(opt cp1 stripe_row_limit)" \
		"ok|2000|1000"
	check "ALTER TABLE ... RESET on the parent clears a default" \
		"$(st "ALTER TABLE cp RESET (sketch_columns)")|$(opt cp sketch_columns)" "ok|null"
	check "reset_options on a pgcolumnar partitioned parent is accepted" \
		"$(st "SELECT pgcolumnar.reset_options('cp', encode_effort => true)")|$(opt cp encode_effort)" "ok|null"
	check "a column rename on the parent follows into its declared retention" \
		"$(st "ALTER TABLE cp RENAME COLUMN at TO at2")|$(opt cp ttl_column)|$(opt cp1 ttl_column)" "ok|at2|at2"
	check "a column drop on the parent clears its declared retention" \
		"$(st "ALTER TABLE cp DROP COLUMN at2")|$(opt cp ttl_column,ttl_interval)" "ok|null|null"
	psql_run "CREATE TABLE cps PARTITION OF cp FOR VALUES FROM ('2021-01-01') TO ('2022-01-01') PARTITION BY RANGE (ts);
		CREATE TABLE cps1 PARTITION OF cps FOR VALUES FROM ('2021-01-01') TO ('2021-02-01');" >/dev/null
	check "a sub-partitioned parent takes the defaults and passes them on" \
		"$(opt cps stripe_row_limit,compression)|$(opt cps1 stripe_row_limit,compression)" "2000|none|2000|none"
	oids="$(q "SELECT string_agg(relid::oid::text, ',') FROM pg_partition_tree('cp');")"
	check "DROP TABLE on the parent removes its options row and its partitions' rows" \
		"$(st "DROP TABLE cp")|$(q "SELECT count(*) FROM pgcolumnar.options WHERE regclass::oid IN (${oids:-0});")" \
		"ok|0"
fi

# ---- event triggers --------------------------------------------------------------
# An ALTER TABLE whose every subcommand is a pgcolumnar option never reaches core's
# ALTER TABLE, so no event trigger sees it. docs/limitations.md states this. The
# trigger logs one row each time it fires, so these arms fail if that changes. A
# statement that also sets a core option does reach core, and fires the trigger.
psql_run "CREATE TABLE cw_evt_log (obj text); CREATE FUNCTION cw_evt() RETURNS event_trigger LANGUAGE plpgsql AS \$\$ BEGIN INSERT INTO public.cw_evt_log VALUES (tg_tag); END \$\$; CREATE EVENT TRIGGER cw_evt ON ddl_command_end WHEN TAG IN ('ALTER TABLE') EXECUTE FUNCTION cw_evt(); CREATE TABLE cw_evh (a int) USING heap; CREATE TABLE cw_evc (a int) USING pgcolumnar;" >/dev/null
psql_run "TRUNCATE cw_evt_log;" >/dev/null
check "heap control: ALTER TABLE ... SET (fillfactor) on a heap table fires a ddl_command_end event trigger" \
	"$(st "ALTER TABLE cw_evh SET (fillfactor = 80)")|$(q "SELECT count(*) FROM cw_evt_log;")" "ok|1"
psql_run "TRUNCATE cw_evt_log;" >/dev/null
check "an ALTER TABLE ... SET that also sets a core option fires the event trigger" \
	"$(st "ALTER TABLE cw_evc SET (compression = 'none', parallel_workers = 2)")|$(q "SELECT count(*) FROM cw_evt_log;")" "ok|1"
psql_run "TRUNCATE cw_evt_log;" >/dev/null
check "an ALTER TABLE ... SET made only of pgcolumnar options fires no event trigger (a documented limit)" \
	"$(st "ALTER TABLE cw_evc SET (compression = 'lz4')")|$(q "SELECT count(*) FROM cw_evt_log;")" "ok|0"
psql_run "DROP EVENT TRIGGER cw_evt; DROP FUNCTION cw_evt(); DROP TABLE cw_evt_log, cw_evh, cw_evc;" >/dev/null

# ---- pg_dump carries the options, and the restore does not double them --------

if [ "$PGC_MAJOR" -ge 17 ]; then
	psql_run "CREATE TABLE cd_p (ts timestamptz, v int) PARTITION BY RANGE (ts) USING pgcolumnar
		WITH (stripe_row_limit = 1000, compression = 'none');
		CREATE TABLE cd_p1 PARTITION OF cd_p FOR VALUES FROM ('2020-01-01') TO ('2021-01-01');" >/dev/null
fi
ROWS_SQL="SELECT string_agg(o.regclass::text || '=' || concat_ws('/', $(sed 's/,/, o./g; s/^/o./' <<<"$ALL")), ' ' ORDER BY o.regclass::text) FROM pgcolumnar.options o"
DUMP="$PGC_WORKDIR/create_with_options.sql"
check "premise: the source holds options rows to carry" \
	"$(n="$(q "SELECT count(*) FROM pgcolumnar.options;")"; pgc_is_number "$n" && [ "$n" -ge 1 ] && echo yes || echo "no [$n]")" "yes"
run pg_dump -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -f "$DUMP"; rc=$?
check "pg_dump exited 0" "$rc" "0"
check "the dump carries no pgcolumnar option in a WITH clause" \
	"$(grep -cE '^ *WITH \(.*(stripe_row_limit|compression|sort_by|ttl_column|sketch_columns)' "$DUMP")" "0"
psql_run "DROP DATABASE IF EXISTS cw_restore;" >/dev/null
psql_run "CREATE DATABASE cw_restore;" >/dev/null
run psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d cw_restore -X -q -v ON_ERROR_STOP=1 -f "$DUMP" >/dev/null 2>&1; rc=$?
check "restoring the dump into a new database exited 0 (ON_ERROR_STOP)" "$rc" "0"
rq() { run psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d cw_restore -X -At -c "$1" 2>/dev/null; }
src_rows="$(q "$ROWS_SQL;")"
check "every options row survives the round trip" "$(rq "$ROWS_SQL;")" "${src_rows:-the source read nothing}"
g0="$(rq "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('cw_stripe');")"
rq "INSERT INTO cw_stripe SELECT g, repeat('x', 200) FROM generate_series(1, 5000) g;" >/dev/null
g1="$(rq "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('cw_stripe');")"
check "after the restore a WITH-created table still writes with its options: 5000 more rows make 5 more row groups" \
	"$(pgc_is_number "$g0" && pgc_is_number "$g1" && echo $((g1 - g0)) || echo "no reading [$g0] [$g1]")" "5"
psql_run "DROP DATABASE IF EXISTS cw_restore;" >/dev/null
rm -f "$DUMP"

pgc_summary
