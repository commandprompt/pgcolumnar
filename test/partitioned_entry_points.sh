#!/usr/bin/env bash
#
# Entry points that need a columnar table refuse a partitioned one clearly (#2337).
#
# A partitioned table has no storage of its own. pgcolumnar.stats, sort_status,
# maintenance_due and analyze reach its storage id from inside a PL/pgSQL body and
# failed there with 42809 and no hint. pgcolumnar.expire looked for a retention
# first and failed with 55000 "has no declared retention", whose hint sends the
# caller to set_options, which refuses a partitioned table in its turn. Each now
# refuses with 42809, says the relation is a partitioned table, and hints to call
# it on each partition, which pg_partition_tree lists. The privilege checks still
# run first, so a role that may not read the table is refused for that, as before.
# pgcolumnar.analyze needs PostgreSQL 18 and refuses older servers before it looks
# at the table, so its two checks run from 18.
#
# Usage:  test/partitioned_entry_points.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
psql_run "CREATE TABLE p (ts timestamptz, v int) PARTITION BY RANGE (ts);
CREATE TABLE p1 PARTITION OF p FOR VALUES FROM ('2026-01-01') TO ('2026-02-01') USING pgcolumnar;
INSERT INTO p SELECT '2026-01-01'::timestamptz + g * interval '1 minute', g FROM generate_series(1, 1000) g;
SELECT pgcolumnar.set_options('p1', ttl_column => 'ts', ttl_interval => '1 day');
CREATE INDEX p_v ON p (v);
CREATE VIEW vv AS SELECT 1 AS x;
CREATE ROLE pep_peon LOGIN;
GRANT USAGE ON SCHEMA pgcolumnar TO pep_peon;"

# hint_of SQL -> the HINT line of SQL's error, as the user reads it
hint_of() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -qtA -v VERBOSITY=verbose -c "$1" 2>&1 | sed -n 's/^HINT:  //p' | head -1
}

# refusal ROLE SQL [REL] -> SQLSTATE|partitioned:yes/no|hint:yes/no, or "ok" when SQL ran.
# REL (default p) is the relation the refusal must name.
# partitioned: the message says the relation is a partitioned table.
# hint: the HINT says to call it on each partition and names pg_partition_tree
# over the table, schema-qualified, as a definer function with a pinned search_path
# needs it.
refusal() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U "$1" -d "$PGC_DB" \
		-X -qtA -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$2" 2>&1)" && { echo ok; return; }
	local rel="${3:-p}" state part=no hint=no
	state="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | head -1)"
	grep -q "^ERROR:  [0-9A-Z]\\{5\\}: relation \"$rel\" is a partitioned table" <<<"$out" && part=yes
	case "$(sed -n 's/^HINT:  //p' <<<"$out")" in
		*"each partition"*"pg_partition_tree('public.$rel')"*) hint=yes ;;
	esac
	echo "${state:-none}|partitioned:$part|hint:$hint"
}

# not_columnar SQL REL -> SQLSTATE|not-columnar:yes/no|partition-hint:yes/no
# not-columnar: the message is the old 'relation "REL" is not a columnar table'.
# partition-hint: any HINT naming pg_partition_tree.
not_columnar() {
	local out state nc=no ph=no
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -qtA -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)" && { echo ok; return; }
	state="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | head -1)"
	grep -q "^ERROR:  [0-9A-Z]\{5\}: relation \"$2\" is not a columnar table" <<<"$out" && nc=yes
	case "$(sed -n 's/^HINT:  //p' <<<"$out")" in *pg_partition_tree*) ph=yes ;; esac
	echo "${state:-none}|not-columnar:$nc|partition-hint:$ph"
}

# --- premises: the leaf is a columnar table these functions accept ----------------
check_num "premise: the columnar partition p1 holds 1000 rows" \
	"$(q "SELECT count(*) FROM p1;")" "1000"
check "premise: on the partition, stats, sort_status and maintenance_due run" \
	"$(q "SELECT (SELECT count(*) > 0 FROM pgcolumnar.stats('p1')),
	             (SELECT total_groups > 0 FROM pgcolumnar.sort_status('p1')),
	             (SELECT total_rows = 1000 FROM pgcolumnar.maintenance_due('p1'));")" "t|t|t"
check "premise: the peon role runs its own statements" \
	"$(refusal pep_peon "SELECT 1;")" "ok"

# --- the refusals ---------------------------------------------------------------
check "stats on a partitioned table is refused with 42809, naming it partitioned, with a hint to call it on each partition" \
	"$(refusal postgres "SELECT * FROM pgcolumnar.stats('p');")" "42809|partitioned:yes|hint:yes"
check "sort_status on a partitioned table is refused the same way" \
	"$(refusal postgres "SELECT * FROM pgcolumnar.sort_status('p');")" "42809|partitioned:yes|hint:yes"
check "maintenance_due on a partitioned table is refused the same way" \
	"$(refusal postgres "SELECT * FROM pgcolumnar.maintenance_due('p');")" "42809|partitioned:yes|hint:yes"
# maintenance_due reaches get_storage_id through a nested pgcolumnar.stats, so a hint
# that named a function would name stats. The hint names none.
check "the hint of the maintenance_due refusal names no function, only the partitions" \
	"$(hint_of "SELECT * FROM pgcolumnar.maintenance_due('p');")" \
	"Call it on each partition; pg_partition_tree('public.p') lists them."
if [ "$PGC_MAJOR" -ge 18 ]; then
	check "premise: on the partition, analyze runs (PostgreSQL 18 and later)" \
		"$(refusal postgres "SELECT pgcolumnar.analyze('p1');")" "ok"
	check "analyze on a partitioned table is refused the same way" \
		"$(refusal postgres "SELECT pgcolumnar.analyze('p');")" "42809|partitioned:yes|hint:yes"
else
	for arm in "premise: on the partition, analyze runs (PostgreSQL 18 and later)" \
		"analyze on a partitioned table is refused the same way"; do
		check_skip "$arm" "SKIP  $arm (pgcolumnar.analyze needs PostgreSQL 18; this server is $PGC_MAJOR)" \
			"analyze needs PG18+"
	done
fi
check "expire on a partitioned table is refused the same way, not as a table with no declared retention" \
	"$(refusal postgres "SELECT pgcolumnar.expire('p');")" "42809|partitioned:yes|hint:yes"

# --- the privilege checks still come first --------------------------------------
check "a role that may not read the partitioned table gets 42501 from stats, not the partition hint" \
	"$(refusal pep_peon "SELECT * FROM pgcolumnar.stats('p');")" "42501|partitioned:no|hint:no"
check "a role that may not read the partitioned table gets 42501 from get_storage_id itself, not the partition hint" \
	"$(refusal pep_peon "SELECT pgcolumnar.get_storage_id('p');")" "42501|partitioned:no|hint:no"
check "a role that does not own the partitioned table gets 42501 from expire, not the partition hint" \
	"$(refusal pep_peon "SELECT pgcolumnar.expire('p');")" "42501|partitioned:no|hint:no"

# --- only a partitioned table is called one ------------------------------------
# A partitioned index and a view have no storage of their own either, but they are
# not partitioned tables: they keep the old refusal, with no partition hint.
check "premise: p_v is a partitioned index and vv a view" \
	"$(q "SELECT string_agg(relname || ':' || relkind::text, ',' ORDER BY relname) FROM pg_class WHERE relname IN ('p_v', 'vv');")" \
	"p_v:I,vv:v"
check "a partitioned index keeps get_storage_id's 42809 refusal as not a columnar table, with no partition hint" \
	"$(not_columnar "SELECT pgcolumnar.get_storage_id('p_v');" p_v)" "42809|not-columnar:yes|partition-hint:no"
check "a view keeps the 42809 refusal of stats as not a columnar table, with no partition hint" \
	"$(not_columnar "SELECT * FROM pgcolumnar.stats('vv');" vv)" "42809|not-columnar:yes|partition-hint:no"

# The partition's rows are all past its retention of 1 day, so a refusal that came
# after the work would have dropped them.
check_num "after the refusals of expire on p, its partition still holds its 1000 expired rows" \
	"$(q "SELECT count(*) FROM p1;")" "1000"
check "premise: on the partition, expire runs its declared retention and drops its 1000 expired rows" \
	"$(refusal postgres "SELECT pgcolumnar.expire('p1');")|$(q "SELECT count(*) FROM p1;")" "ok|0"

# --- a parent USING pgcolumnar holds option defaults, a retention among them ------
if [ "$PGC_MAJOR" -ge 17 ]; then
	psql_run "CREATE TABLE pu (ts timestamptz, v int) PARTITION BY RANGE (ts) USING pgcolumnar;
SELECT pgcolumnar.set_options('pu', ttl_column => 'ts', ttl_interval => '1 day');
CREATE TABLE pu1 PARTITION OF pu FOR VALUES FROM ('2000-01-01') TO ('2000-02-01');
INSERT INTO pu SELECT '2000-01-01'::timestamptz + g * interval '1 minute', g FROM generate_series(1, 500) g;"
	check "premise: the parent USING pgcolumnar holds a retention default, and its partition inherited it" \
		"$(q "SELECT string_agg(c.relname || ':' || coalesce(o.ttl_column, '-'), ',' ORDER BY c.relname)
		      FROM pg_class c LEFT JOIN pgcolumnar.options o ON o.regclass = c.oid
		      WHERE c.relname IN ('pu', 'pu1');" 2>&1)" "pu:ts,pu1:ts"
	check "expire on a parent USING pgcolumnar with a retention default is refused too, not run as a retention" \
		"$(refusal postgres "SELECT pgcolumnar.expire('pu');" pu)" "42809|partitioned:yes|hint:yes"
	check_num "and its partition, whose rows are all past that retention, keeps every row" \
		"$(q "SELECT count(*) FROM pu1;")" "500"

	# a parent USING pgcolumnar with no retention default; its partition has its own
	psql_run "CREATE TABLE pn (ts timestamptz, v int) PARTITION BY RANGE (ts) USING pgcolumnar;
CREATE TABLE pn1 PARTITION OF pn FOR VALUES FROM ('2000-01-01') TO ('2000-02-01');
SELECT pgcolumnar.set_options('pn1', ttl_column => 'ts', ttl_interval => '1 day');
INSERT INTO pn SELECT '2000-01-01'::timestamptz + g * interval '1 minute', g FROM generate_series(1, 500) g;"
	check "premise: the parent USING pgcolumnar holds no retention default, and its partition holds its own" \
		"$(q "SELECT string_agg(c.relname || ':' || coalesce(o.ttl_column, '-'), ',' ORDER BY c.relname)
		      FROM pg_class c LEFT JOIN pgcolumnar.options o ON o.regclass = c.oid
		      WHERE c.relname IN ('pn', 'pn1');" 2>&1)" "pn:-,pn1:ts"
	check "expire on a parent USING pgcolumnar with no retention default is refused the same way, not as a table with no declared retention" \
		"$(refusal postgres "SELECT pgcolumnar.expire('pn');" pn)" "42809|partitioned:yes|hint:yes"
	check_num "and its partition, whose rows are all past its own retention, keeps every row" \
		"$(q "SELECT count(*) FROM pn1;")" "500"
else
	for arm in \
		"premise: the parent USING pgcolumnar holds a retention default, and its partition inherited it" \
		"expire on a parent USING pgcolumnar with a retention default is refused too, not run as a retention" \
		"and its partition, whose rows are all past that retention, keeps every row" \
		"premise: the parent USING pgcolumnar holds no retention default, and its partition holds its own" \
		"expire on a parent USING pgcolumnar with no retention default is refused the same way, not as a table with no declared retention" \
		"and its partition, whose rows are all past its own retention, keeps every row"; do
		check_skip "$arm" \
			"SKIP  $arm (a partitioned table cannot carry an access method before PG17; this server is $PGC_MAJOR)" \
			"partitioned relam needs PG17+"
	done
fi

# --- the 14 verbs and exports of #2348 ------------------------------------------
# They refused a partitioned table with 42809 "is not a columnar table" and no hint.
# Each now says the relation is a partitioned table and hints at its partitions, for a
# heap parent and for a parent USING pgcolumnar, and each still runs its own privilege
# or ownership check first. Their own table, so the rows above stay as they are.
# drop_projection, the sibling of add_projection, joined them in #2348's review: it
# checks ownership first and then refuses a partitioned table the same way.
# read_projection and reconstruct_via_projection joined them in #2352. They checked
# the relation's type before SELECT, so a partitioned table never reached the hint;
# SELECT comes first now. Their EXECUTE is revoked from PUBLIC, so pep_peon is
# granted it: its refusal is then the SELECT check, not the function's own.
psql_run "CREATE TABLE q (ts timestamptz, v int, w int) PARTITION BY RANGE (ts);
CREATE TABLE q1 PARTITION OF q FOR VALUES FROM ('2026-01-01') TO ('2026-02-01') USING pgcolumnar;
INSERT INTO q SELECT '2026-01-01'::timestamptz + g * interval '1 minute', g, g % 7 FROM generate_series(1, 1000) g;
CREATE ROLE pep_writer LOGIN;
GRANT pg_write_server_files TO pep_writer;
GRANT USAGE ON SCHEMA pgcolumnar TO pep_writer;
GRANT EXECUTE ON FUNCTION pgcolumnar.read_projection(regclass, text) TO pep_peon;
GRANT EXECUTE ON FUNCTION pgcolumnar.reconstruct_via_projection(regclass, text) TO pep_peon;"
# The exports check pg_write_server_files before they look at the table, so a role
# without it never reaches their SELECT check. pep_writer may write server files and
# may not read q: its refusal is the SELECT check, which must come before the hint.
VERBS=(
	"compact|SELECT pgcolumnar.compact('%R')"
	"compact_rewrite|SELECT pgcolumnar.compact_rewrite('%R')"
	"merge_small_groups|SELECT pgcolumnar.merge_small_groups('%R')"
	"vacuum|SELECT pgcolumnar.vacuum('%R')"
	"vacuum_sorted|SELECT pgcolumnar.vacuum_sorted('%R', 'v')"
	"cluster|SELECT pgcolumnar.cluster('%R', 'v')"
	"cluster_hilbert|SELECT pgcolumnar.cluster_hilbert('%R', 'v', 'w')"
	"recluster|SELECT pgcolumnar.recluster('%R', 'v')"
	"recluster_hilbert|SELECT pgcolumnar.recluster_hilbert('%R', 'v', 'w')"
	"truncate|SELECT pgcolumnar.truncate('%R')"
	"export_parquet|SELECT pgcolumnar.export_parquet('%R', '$PGC_WORKDIR/q_%R.parquet')"
	"export_arrow|SELECT pgcolumnar.export_arrow('%R', '$PGC_WORKDIR/q_%R.arrow')"
	"add_projection|SELECT pgcolumnar.add_projection('%R', 'pj_%R', ARRAY['v'])"
	"drop_projection|SELECT pgcolumnar.drop_projection('%R', 'pj_%R')"
	"column_extent|SELECT * FROM pgcolumnar.column_extent('%R', 'v')"
	"read_projection|SELECT * FROM pgcolumnar.read_projection('%R', 'pj_%R')"
	"reconstruct_via_projection|SELECT * FROM pgcolumnar.reconstruct_via_projection('%R', 'pj_%R')"
)
verb_sql() { local t="${1#*|}"; echo "${t//%R/$2}"; }
for vs in "${VERBS[@]}"; do
	verb="${vs%%|*}"
	check "$verb on a partitioned table is refused with 42809, naming it partitioned, with a hint to call it on each partition" \
		"$(refusal postgres "$(verb_sql "$vs" q);" q)" "42809|partitioned:yes|hint:yes"
done
for vs in "${VERBS[@]}"; do
	verb="${vs%%|*}"
	case "$verb" in
	export_*)
		check "a role that may write server files but not read the partitioned table gets 42501 from $verb, not the partition hint" \
			"$(refusal pep_writer "$(verb_sql "$vs" q);" q)" "42501|partitioned:no|hint:no" ;;
	*)
		check "a role that may not use the partitioned table gets 42501 from $verb, not the partition hint" \
			"$(refusal pep_peon "$(verb_sql "$vs" q);" q)" "42501|partitioned:no|hint:no" ;;
	esac
done
# A plain heap table has storage and is no partitioned table: every verb keeps its
# old refusal, 42809 with no partition hint. The projection verbs and column_extent word
# theirs differently, so the message itself is not compared here.
psql_run "CREATE TABLE h (ts timestamptz, v int, w int);"
for vs in "${VERBS[@]}"; do
	verb="${vs%%|*}"
	out="$(not_columnar "$(verb_sql "$vs" h);" h)"
	check "$verb on a plain heap table keeps its 42809 refusal, with no partition hint" \
		"${out%%|*}|${out##*|}" "42809|partition-hint:no"
done
if [ "$PGC_MAJOR" -ge 17 ]; then
	psql_run "CREATE TABLE qu (ts timestamptz, v int, w int) PARTITION BY RANGE (ts) USING pgcolumnar;
CREATE TABLE qu1 PARTITION OF qu FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
INSERT INTO qu SELECT '2026-01-01'::timestamptz + g * interval '1 minute', g, g % 7 FROM generate_series(1, 500) g;"
	for vs in "${VERBS[@]}"; do
		verb="${vs%%|*}"
		check "$verb on a parent USING pgcolumnar is refused the same way" \
			"$(refusal postgres "$(verb_sql "$vs" qu);" qu)" "42809|partitioned:yes|hint:yes"
	done
else
	for vs in "${VERBS[@]}"; do
		verb="${vs%%|*}"
		arm="$verb on a parent USING pgcolumnar is refused the same way"
		check_skip "$arm" \
			"SKIP  $arm (a partitioned table cannot carry an access method before PG17; this server is $PGC_MAJOR)" \
			"partitioned relam needs PG17+"
	done
fi

# --- import_arrow (#2352) --------------------------------------------------------
# import_arrow called a partitioned table "not a columnar table". It now refuses it as
# import_parquet does, 42809 "cannot import into relation" with the detail that it has
# no storage of its own, and hints at its partitions and at the INSERT from read_arrow
# that routes each row to its partition. It checks pg_read_server_files and then INSERT
# first: pep_reader holds the role and may not insert into q, so its refusal is the
# INSERT check, which must come before the hint.
psql_run "CREATE ROLE pep_reader LOGIN;
GRANT pg_read_server_files TO pep_reader;
GRANT USAGE ON SCHEMA pgcolumnar TO pep_reader;"
ARROW="$PGC_WORKDIR/q1.arrow"

# import_refusal ROLE SQL REL -> SQLSTATE|cannot-import:yes/no|no-storage:yes/no|hint:yes/no,
# or "ok" when SQL ran.
# cannot-import: the message is import_parquet's 'cannot import into relation "REL"'.
# no-storage: the DETAIL is import_parquet's "It has no storage of its own."
# hint: the HINT says to import into each partition, names pg_partition_tree over the
# table, schema-qualified, and names pgcolumnar.read_arrow.
import_refusal() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U "$1" -d "$PGC_DB" \
		-X -qtA -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$2" 2>&1)" && { echo ok; return; }
	local rel="$3" state ci=no ns=no hint=no
	state="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | head -1)"
	grep -q "^ERROR:  [0-9A-Z]\\{5\\}: cannot import into relation \"$rel\"$" <<<"$out" && ci=yes
	grep -qx "DETAIL:  It has no storage of its own." <<<"$out" && ns=yes
	case "$(sed -n 's/^HINT:  //p' <<<"$out")" in
		*"each partition"*"pg_partition_tree('public.$rel')"*"pgcolumnar.read_arrow"*) hint=yes ;;
	esac
	echo "${state:-none}|cannot-import:$ci|no-storage:$ns|hint:$hint"
}

psql_run "SELECT pgcolumnar.export_arrow('q1', '$ARROW');
CREATE TABLE qa (ts timestamptz, v int, w int) USING pgcolumnar;"
check_num "premise: the Arrow file of the partition q1 imports its 1000 rows into a columnar table" \
	"$(q "SELECT pgcolumnar.import_arrow('qa', '$ARROW');")" "1000"
check "import_arrow on a partitioned table is refused as import_parquet refuses it, 42809 with no storage of its own, with a hint at its partitions and read_arrow" \
	"$(import_refusal postgres "SELECT pgcolumnar.import_arrow('q', '$ARROW');" q)" \
	"42809|cannot-import:yes|no-storage:yes|hint:yes"
check "a role that may read server files but not insert into the partitioned table gets 42501 from import_arrow, not the partition hint" \
	"$(import_refusal pep_reader "SELECT pgcolumnar.import_arrow('q', '$ARROW');" q)" \
	"42501|cannot-import:no|no-storage:no|hint:no"
out="$(not_columnar "SELECT pgcolumnar.import_arrow('h', '$ARROW');" h)"
check "import_arrow on a plain heap table keeps its 42809 refusal as not a columnar table, with no partition hint" \
	"$out" "42809|not-columnar:yes|partition-hint:no"
psql_run "INSERT INTO q SELECT * FROM pgcolumnar.read_arrow('$ARROW') AS t(ts timestamptz, v int, w int);"
check_num "premise: read_arrow routes the file's rows to the partition of q, as the hint says" \
	"$(q "SELECT count(*) FROM q1;")" "2000"
if [ "$PGC_MAJOR" -ge 17 ]; then
	check "import_arrow on a parent USING pgcolumnar is refused the same way" \
		"$(import_refusal postgres "SELECT pgcolumnar.import_arrow('qu', '$ARROW');" qu)" \
		"42809|cannot-import:yes|no-storage:yes|hint:yes"
else
	arm="import_arrow on a parent USING pgcolumnar is refused the same way"
	check_skip "$arm" \
		"SKIP  $arm (a partitioned table cannot carry an access method before PG17; this server is $PGC_MAJOR)" \
		"partitioned relam needs PG17+"
fi

pgc_summary
