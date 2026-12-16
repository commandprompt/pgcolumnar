#!/usr/bin/env bash
#
# A publication that names a pgcolumnar table is refused, and one that covers a
# pgcolumnar table by schema or as FOR ALL TABLES warns (#2106).
#
# Logical decoding emits no change for a pgcolumnar table (#754,
# logical_decoding_source.sh). Before #2106 PostgreSQL still let a pgcolumnar
# table into a publication, and pgcolumnar said nothing: the subscription's
# initial COPY looked right, and every later INSERT, UPDATE and DELETE was
# missing on the subscriber with no error on either side. Core refuses an
# unlogged table in a publication for the same kind of reason.
#
# THE DECISION, refuse or warn, follows how the table got in:
#
#   - named in FOR TABLE, ADD TABLE or SET TABLE (directly, as a partition of a
#     named partitioned table, or as an inheritance child of a parent named
#     without ONLY): ERROR, 0A000. The user asked for exactly this table, and it
#     cannot work.
#   - covered by FOR ALL TABLES or TABLES IN SCHEMA: WARNING. Refusing those
#     would make FOR ALL TABLES unusable in any database holding one pgcolumnar
#     table, and before PG 19 there is no way to leave a table out of it. FOR ALL
#     TABLES also covers the pgcolumnar catalog tables, and says so.
#
# THE PREMISE IS THE REPLICATION GAP ITSELF, measured with test_decoding, with a
# heap control written through the same slot: a heap change decodes and a
# pgcolumnar INSERT, UPDATE and DELETE do not. If that ever stops being true the
# guard is refusing something that works, and the premise says so first.
#
# KNOWN GAPS, PINNED AS ASSERTIONS: a pgcolumnar table created after a FOR ALL
# TABLES publication exists, and a published heap table converted with SET ACCESS
# METHOD, both enter the publication with no notice. docs/limitations.md states
# both. If a later change closes either, its check turns red and must be updated
# on purpose.
#
# Usage:  test/publication_guard.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
export PGC_EXTRA_CONF="wal_level=logical
max_replication_slots=8
max_wal_senders=8"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

if [ ! -f "$("$PGC_PG_CONFIG" --pkglibdir)/test_decoding.so" ]; then
	# The message is the check's name, so it is a literal: the twin records the same one.
	pgc_skip "test_decoding" "test_decoding.so is not installed; build contrib/test_decoding"
fi

# notices SQL -> "rc=N", then every ERROR/WARNING/NOTICE line with its DETAIL and
# HINT, as psql prints them at VERBOSITY verbose (so each carries its SQLSTATE).
# LOCATION lines are dropped: they name core's source lines, which move.
notices() {
	local out rc
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -q -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -v SHOW_CONTEXT=never -c "$1" 2>&1)"
	rc=$?
	printf 'rc=%s\n' "$rc"
	sed -n '/^\(ERROR\|WARNING\|NOTICE\|DETAIL\|HINT\):/p' <<<"$out"
}
# msg OUT N -> the Nth message of OUT (its severity line, DETAIL and HINT), joined by "|"
msg() {
	awk -v n="$2" '/^(ERROR|WARNING|NOTICE):/{k++} k==n{s = s (s=="" ? "" : "|") $0} END{print s}' <<<"$1"
}
# shape OUT -> "rc=N" and the number of messages, e.g. "rc=0 0"
shape() {
	awk '/^rc=/{r=$0} /^(ERROR|WARNING|NOTICE):/{k++} END{print r, k+0}' <<<"$1"
}
members() {	# members PUB -> its published tables, sorted, outside the pgcolumnar schema
	q "SELECT coalesce(string_agg(schemaname || '.' || tablename, ',' ORDER BY schemaname, tablename), '') FROM pg_publication_tables
	   WHERE pubname = '$1' AND schemaname <> 'pgcolumnar';"
}

ERR_DETAIL_TAIL="is a pgcolumnar table. Logical decoding emits no change for a pgcolumnar table, so a subscriber would receive its initial copy and no later change."
HINT="HINT:  Use physical replication for pgcolumnar tables, or capture their changes into a heap table with a row trigger and publish that table."
refusal() {	# refusal NAMED COLUMNAR -> the error message the guard owes
	echo "ERROR:  0A000: cannot add relation \"$1\" to publication|DETAIL:  Relation \"$2\" $ERR_DETAIL_TAIL|$HINT"
}
covers() {	# covers PUB LIST -> the warning owed for pgcolumnar tables covered by schema or ALL TABLES
	echo "WARNING:  01000: publication \"$1\" covers pgcolumnar tables, whose changes logical decoding does not emit|DETAIL:  Covered: $2. A subscriber receives their initial copy and no later change.|$HINT"
}

# ---- the fixture ---------------------------------------------------------------
psql_run "CREATE TABLE heap_t (id int PRIMARY KEY, v text) USING heap;"
psql_run "CREATE TABLE col_t (id int PRIMARY KEY, v text) USING pgcolumnar;"
psql_run "CREATE SCHEMA s_mix;
          CREATE TABLE s_mix.col_s (id int PRIMARY KEY, v text) USING pgcolumnar;
          CREATE TABLE s_mix.heap_s (id int PRIMARY KEY, v text) USING heap;"
psql_run "CREATE SCHEMA s_heap; CREATE TABLE s_heap.h1 (id int PRIMARY KEY, v text) USING heap;"
psql_run "CREATE TABLE pp (id int, v text) PARTITION BY RANGE (id);
          CREATE TABLE pp_heap PARTITION OF pp FOR VALUES FROM (0) TO (100) USING heap;
          CREATE TABLE pp_col PARTITION OF pp FOR VALUES FROM (100) TO (200) USING pgcolumnar;"
psql_run "CREATE TABLE ih (id int, v text) USING heap;
          CREATE TABLE ih_col () INHERITS (ih) USING pgcolumnar;"
psql_run "INSERT INTO heap_t VALUES (1, 'h1'); INSERT INTO col_t VALUES (1, 'c1'), (2, 'c2');"

check "premise: the server is running at wal_level=logical" "$(q "SHOW wal_level;")" "logical"
check "premise: col_t, s_mix.col_s, pp_col and ih_col are pgcolumnar, heap_t and pp_heap are heap" \
	"$(q "SELECT string_agg(c.oid::regclass::text || '=' || a.amname, ',' ORDER BY c.oid::regclass::text)
	      FROM pg_class c JOIN pg_am a ON a.oid = c.relam
	      WHERE c.oid IN ('col_t'::regclass, 's_mix.col_s'::regclass, 'pp_col'::regclass,
	                      'ih_col'::regclass, 'heap_t'::regclass, 'pp_heap'::regclass);")" \
	"col_t=pgcolumnar,heap_t=heap,ih_col=pgcolumnar,pp_col=pgcolumnar,pp_heap=heap,s_mix.col_s=pgcolumnar"

# ---- the premise: the replication gap, measured ---------------------------------
# The slot exists before the writes, so it can only miss them by not decoding them.
psql_run "SELECT pg_create_logical_replication_slot('pgc_2106', 'test_decoding');"
psql_run "INSERT INTO heap_t VALUES (2, 'h2');
          INSERT INTO col_t VALUES (3, 'c3');
          UPDATE col_t SET v = 'cu' WHERE id = 1;
          DELETE FROM col_t WHERE id = 2;"
psql_run "CREATE TABLE decoded AS SELECT data FROM pg_logical_slot_get_changes('pgc_2106', NULL, NULL);"
psql_run "SELECT pg_drop_replication_slot('pgc_2106');"
check "premise: decoding carries the heap control's insert" \
	"$(q "SELECT count(*) FROM decoded WHERE data LIKE 'table public.heap_t: INSERT:%';")" "1"
check "premise: decoding carries no INSERT, UPDATE or DELETE of the pgcolumnar table" \
	"$(q "SELECT count(*) FROM decoded WHERE data LIKE 'table public.col_t:%';")|$(q "SELECT string_agg(id || v, ',' ORDER BY id) FROM col_t;")" \
	"0|1cu,3c3"

# ---- named tables: refused -----------------------------------------------------
R="$(notices "CREATE PUBLICATION p_col FOR TABLE col_t;")"
check "CREATE PUBLICATION FOR TABLE a pgcolumnar table is refused with 0A000, naming the table" \
	"$(shape "$R")|$(msg "$R" 1 | cut -d'|' -f1)" "rc=1 1|ERROR:  0A000: cannot add relation \"col_t\" to publication"
check "the refusal says a subscriber would get the initial copy and no later change" \
	"$(msg "$R" 1 | cut -d'|' -f2)" "DETAIL:  Relation \"col_t\" $ERR_DETAIL_TAIL"
check "the refusal's hint names the documented alternatives" "$(msg "$R" 1 | cut -d'|' -f3)" "$HINT"
check "the refused CREATE PUBLICATION leaves no publication behind" \
	"$(q "SELECT count(*) FROM pg_publication WHERE pubname = 'p_col';")" "0"

R="$(notices "CREATE PUBLICATION p_mixed FOR TABLE heap_t, col_t;")"
check "a heap table listed beside the pgcolumnar table does not carry it past the refusal" \
	"$(shape "$R")|$(msg "$R" 1)|$(q "SELECT count(*) FROM pg_publication WHERE pubname = 'p_mixed';")" \
	"rc=1 1|$(refusal col_t col_t)|0"

psql_run "CREATE PUBLICATION p_heap FOR TABLE heap_t;"
R="$(notices "ALTER PUBLICATION p_heap ADD TABLE col_t;")"
check "ALTER PUBLICATION ADD TABLE a pgcolumnar table is refused with 0A000, naming the table" \
	"$(shape "$R")|$(msg "$R" 1)" "rc=1 1|$(refusal col_t col_t)"
check "and the publication keeps only its heap table" "$(members p_heap)" "public.heap_t"

R="$(notices "ALTER PUBLICATION p_heap SET TABLE heap_t, col_t;")"
check "ALTER PUBLICATION SET TABLE a pgcolumnar table is refused with 0A000, naming the table" \
	"$(shape "$R")|$(msg "$R" 1)|$(members p_heap)" "rc=1 1|$(refusal col_t col_t)|public.heap_t"

R="$(notices "CREATE PUBLICATION p_pp FOR TABLE pp;")"
check "FOR TABLE a partitioned table with a pgcolumnar partition is refused, naming the partition" \
	"$(shape "$R")|$(msg "$R" 1)" "rc=1 1|$(refusal pp pp_col)"

R="$(notices "CREATE PUBLICATION p_ih FOR TABLE ih;")"
check "FOR TABLE an inheritance parent with a pgcolumnar child is refused, naming the child" \
	"$(shape "$R")|$(msg "$R" 1)" "rc=1 1|$(refusal ih ih_col)"

R="$(notices "CREATE PUBLICATION p_ih_only FOR TABLE ONLY ih;")"
check "FOR TABLE ONLY that inheritance parent is accepted with no notice, and publishes the parent alone" \
	"$(shape "$R")|$(members p_ih_only)" "rc=0 0|public.ih"

# ---- heap tables: unaffected ----------------------------------------------------
R="$(notices "CREATE PUBLICATION p_heap2 FOR TABLE heap_t, s_mix.heap_s;")"
check "FOR TABLE heap tables alone is accepted with no notice" \
	"$(shape "$R")|$(members p_heap2)" "rc=0 0|public.heap_t,s_mix.heap_s"

R="$(notices "CREATE PUBLICATION p_sheap FOR TABLES IN SCHEMA s_heap;")"
check "FOR TABLES IN SCHEMA a schema of heap tables is accepted with no notice" \
	"$(shape "$R")|$(members p_sheap)" "rc=0 0|s_heap.h1"

# ---- covered by schema or ALL TABLES: a warning ----------------------------------
R="$(notices "CREATE PUBLICATION p_schema FOR TABLES IN SCHEMA s_mix;")"
check "FOR TABLES IN SCHEMA a schema holding a pgcolumnar table is accepted with one warning" \
	"$(shape "$R")|$(members p_schema)" "rc=0 1|s_mix.col_s,s_mix.heap_s"
check "the schema warning names the pgcolumnar table and the documented alternatives" \
	"$(msg "$R" 1)" "$(covers p_schema s_mix.col_s)"

R="$(notices "ALTER PUBLICATION p_sheap ADD TABLES IN SCHEMA s_mix;")"
check "ALTER PUBLICATION ADD TABLES IN SCHEMA warns, naming the pgcolumnar table it brings in" \
	"$(shape "$R")|$(msg "$R" 1)" "rc=0 1|$(covers p_sheap s_mix.col_s)"

R="$(notices "ALTER PUBLICATION p_schema SET TABLES IN SCHEMA s_mix;")"
check "setting the schema a publication already covers brings nothing in, and gives no notice" \
	"$(shape "$R")|$(members p_schema)" "rc=0 0|s_mix.col_s,s_mix.heap_s"

NCAT="$(q "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = 'pgcolumnar' AND c.relkind = 'r';")"
check "premise: the pgcolumnar catalog has tables" "$([ "${NCAT:-0}" -gt 0 ] 2>/dev/null && echo yes || echo "no ($NCAT)")" "yes"

R="$(notices "CREATE PUBLICATION p_all FOR ALL TABLES;")"
check "FOR ALL TABLES is accepted with two warnings" \
	"$(shape "$R")|$(q "SELECT puballtables::text FROM pg_publication WHERE pubname = 'p_all';")" "rc=0 2|true"
check "the FOR ALL TABLES warning names every pgcolumnar table it covers" \
	"$(msg "$R" 1)" "$(covers p_all "public.col_t, public.ih_col, public.pp_col, s_mix.col_s")"
check "the second warning says FOR ALL TABLES covers the pgcolumnar catalog tables" \
	"$(msg "$R" 2)" "WARNING:  01000: publication \"p_all\" covers the $NCAT tables of the pgcolumnar catalog|DETAIL:  They hold pgcolumnar's internal metadata, so a subscriber receives internal records rather than rows of any table.|HINT:  To leave them out, list the published tables explicitly or with FOR TABLES IN SCHEMA."
check "the catalog count is what the publication really carries" \
	"$(q "SELECT count(*) FROM pg_publication_tables WHERE pubname = 'p_all' AND schemaname = 'pgcolumnar';")" "$NCAT"
check "the heap tables are still in the FOR ALL TABLES publication" \
	"$(q "SELECT string_agg(schemaname || '.' || tablename, ',' ORDER BY schemaname, tablename) FROM pg_publication_tables
	      WHERE pubname = 'p_all' AND tablename IN ('heap_t', 'heap_s', 'h1', 'pp_heap');")" \
	"public.heap_t,public.pp_heap,s_heap.h1,s_mix.heap_s"

# The list is capped at 20 names, so a schema of thousands cannot make a DETAIL of thousands.
psql_run "CREATE SCHEMA s_many;
          DO \$\$ BEGIN FOR i IN 1..21 LOOP
            EXECUTE format('CREATE TABLE s_many.m%s (id int) USING pgcolumnar', lpad(i::text, 2, '0'));
          END LOOP; END \$\$;"
R="$(notices "CREATE PUBLICATION p_many FOR TABLES IN SCHEMA s_many;")"
check "a schema of 21 pgcolumnar tables warns naming the first 20 and counting the rest" \
	"$(shape "$R")|$(msg "$R" 1)" \
	"rc=0 1|$(covers p_many "$(printf 's_many.m%02d, ' $(seq 1 20))and 1 more")"

# ---- what stays allowed, and the gaps ---------------------------------------------
R="$(notices "CREATE TABLE late_col (id int PRIMARY KEY) USING pgcolumnar;")"
check "known gap: a pgcolumnar table created after FOR ALL TABLES joins it with no notice" \
	"$(shape "$R")|$(q "SELECT count(*) FROM pg_publication_tables WHERE pubname = 'p_all' AND tablename = 'late_col';")" \
	"rc=0 0|1"

psql_run "CREATE TABLE am_t (id int PRIMARY KEY, v text) USING heap; CREATE PUBLICATION p_am FOR TABLE am_t;"
R="$(notices "ALTER TABLE am_t SET ACCESS METHOD pgcolumnar;")"
check "known gap: SET ACCESS METHOD pgcolumnar on a published heap table gives no notice" \
	"$(shape "$R")|$(q "SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = 'am_t'::regclass;")|$(members p_am)" \
	"rc=0 0|pgcolumnar|public.am_t"

R="$(notices "ALTER PUBLICATION p_am ADD TABLE heap_t;")"
check "adding a heap table to a publication that already holds a pgcolumnar table is accepted with no notice" \
	"$(shape "$R")|$(members p_am)" "rc=0 0|public.am_t,public.heap_t"

R="$(notices "ALTER PUBLICATION p_am DROP TABLE am_t;")"
check "ALTER PUBLICATION DROP TABLE takes a pgcolumnar table out with no notice" \
	"$(shape "$R")|$(members p_am)" "rc=0 0|public.heap_t"

pgc_summary
