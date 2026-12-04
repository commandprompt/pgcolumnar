#!/usr/bin/env bash
#
# import_arrow and import_parquet apply NOT NULL, CHECK and the partition constraint,
# as an ordinary INSERT does (#2364).
#
# Both importers wrote each row with table_tuple_insert and nothing before it, so a
# row an INSERT refuses with 23502 or 23514 was stored: a NULL in a NOT NULL column,
# a value outside a CHECK, a row outside the bound of the partition it was imported
# into, where queries through the parent then prune it. A stored generated column
# kept the file's value instead of its expression's. Each row now goes through the
# executor's own checks first, the way COPY FROM does: ExecComputeStoredGenerated,
# ExecConstraints and ExecPartitionCheck, on a ResultRelInfo of the target.
#
# The file holds two rows. The first satisfies every constraint here and the second
# breaks each one, so a check that looked at the first row only would pass it, and a
# refused import that kept the first row would show it. For each kind the oracle is
# an ordinary INSERT of the second row into the same table: the import must fail
# with the same SQLSTATE, message and DETAIL, and leave the table as it was. A file
# whose rows all satisfy the constraints then imports into every table, and the rows
# imported into a partition are visible through its parent. A NOT ENFORCED CHECK
# (PostgreSQL 18) is not applied, as INSERT does not apply it.
#
# Usage:  test/import_constraints.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

DIR="${PGC_TMPDIR:-/tmp}/pgc_ic_$$"
mkdir -p "$DIR" && chmod 777 "$DIR"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
# bad: row 1 satisfies everything below, row 2 breaks each constraint.
# good: both rows satisfy everything below.
psql_run "CREATE TABLE src_bad (id int, v int, w int) USING pgcolumnar;
INSERT INTO src_bad VALUES (150, 1, 200), (1, NULL, 0);
CREATE TABLE src_good (id int, v int, w int) USING pgcolumnar;
INSERT INTO src_good VALUES (150, 1, 200), (160, 2, 300);
SELECT pgcolumnar.export_arrow('src_bad', '$DIR/bad.arrow');
SELECT pgcolumnar.export_parquet('src_bad', '$DIR/bad.parquet');
SELECT pgcolumnar.export_arrow('src_good', '$DIR/good.arrow');
SELECT pgcolumnar.export_parquet('src_good', '$DIR/good.parquet');
CREATE TABLE nn (id int, v int NOT NULL, w int) USING pgcolumnar;
CREATE TABLE ck (id int CHECK (id > 100), v int, w int) USING pgcolumnar;
CREATE TABLE mc (id int, v int, w int, CHECK (w > id)) USING pgcolumnar;
CREATE TABLE nv (id int, v int, w int) USING pgcolumnar;
INSERT INTO nv VALUES (5, 5, 5);
ALTER TABLE nv ADD CONSTRAINT nv_id CHECK (id > 100) NOT VALID;
CREATE TABLE ni (id int, v int, w int, CONSTRAINT ni_id CHECK (id > 100) NO INHERIT) USING pgcolumnar;
CREATE TABLE b (id int, v int, w int) PARTITION BY RANGE (id);
CREATE TABLE b1 PARTITION OF b FOR VALUES FROM (100) TO (200) USING pgcolumnar;
CREATE TABLE s (id int, v int, w int) PARTITION BY RANGE (id);
CREATE TABLE s1 PARTITION OF s FOR VALUES FROM (100) TO (200) PARTITION BY RANGE (w);
CREATE TABLE s11 PARTITION OF s1 FOR VALUES FROM (MINVALUE) TO (MAXVALUE) USING pgcolumnar;
CREATE TABLE hp (id int CHECK (id > 100), v int, w int);
CREATE TABLE g (id int, v int, w int GENERATED ALWAYS AS (id - 100) STORED CHECK (w < 100)) USING pgcolumnar;
CREATE TABLE gh (id int, v int, w int GENERATED ALWAYS AS (id - 100) STORED CHECK (w < 100));
CREATE DOMAIN ic_pos AS int CHECK (VALUE > 100);
CREATE TABLE dm (id ic_pos, v int, w int) USING pgcolumnar;
CREATE ROLE ic_ins LOGIN;
GRANT pg_read_server_files TO ic_ins;
GRANT USAGE ON SCHEMA pgcolumnar TO ic_ins;
GRANT INSERT ON nn TO ic_ins;" >/dev/null
if [ "$PGC_MAJOR" -ge 18 ]; then
	psql_run "CREATE TABLE ne (id int, v int, w int, CONSTRAINT ne_id CHECK (id > 100) NOT ENFORCED) USING pgcolumnar;
CREATE TABLE nnv (id int, v int, w int) USING pgcolumnar;
ALTER TABLE nnv ADD CONSTRAINT nnv_v NOT NULL v NOT VALID;" >/dev/null
fi

# outcome ROLE SQL TABLE -> SQLSTATE|message|DETAIL|rows=N, N the rows of TABLE after
# SQL; or ok|rows=N when SQL ran. The message and DETAIL are the server's own text.
outcome() {
	local out state msg detail
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U "$1" -d "$PGC_DB" \
		-X -qtA -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$2" 2>&1)" &&
		{ echo "ok|rows=$(q "SELECT count(*) FROM $3;")"; return; }
	state="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | head -1)"
	msg="$(sed -n 's/^ERROR:  [0-9A-Z]\{5\}: //p' <<<"$out" | head -1)"
	detail="$(sed -n 's/^DETAIL:  //p' <<<"$out" | head -1)"
	echo "${state:-none}|$msg|$detail|rows=$(q "SELECT count(*) FROM $3;")"
}

# The row the INSERT oracle writes is row 2 of the bad file.
BADROW="(1, NULL, 0)"

# --- premises -------------------------------------------------------------------
check "premise: the bad file's first row satisfies every constraint and its second breaks them" \
	"$(q "SELECT string_agg(id || ':' || coalesce(v::text, 'null') || ':' || w, ',' ORDER BY id DESC) FROM src_bad;")" \
	"150:1:200,1:null:0"
check "premise: nv holds a row its NOT VALID constraint does not hold for, and the constraint is not validated" \
	"$(q "SELECT count(*) || '|' || (SELECT convalidated FROM pg_constraint WHERE conname = 'nv_id') FROM nv;")" "1|false"
check "premise: ni's constraint is NO INHERIT" \
	"$(q "SELECT connoinherit FROM pg_constraint WHERE conname = 'ni_id';")" "t"
for t in nn ck mc nv ni b1 s11 hp; do
	check "premise: an ordinary INSERT of the bad row into $t is refused" \
		"$(outcome postgres "INSERT INTO $t VALUES $BADROW;" "$t" | cut -d'|' -f1)" \
		"$(case $t in nn) echo 23502 ;; *) echo 23514 ;; esac)"
done
check "premise: an ordinary INSERT into s11 is refused by the bound of its parent s1, not its own" \
	"$(outcome postgres "INSERT INTO s11 VALUES $BADROW;" s11 | cut -d'|' -f2)" \
	'new row for relation "s11" violates partition constraint'

# --- each constraint, each importer --------------------------------------------
for imp in arrow parquet; do
	for t in nn ck mc nv ni b1 s11; do
		check "import_$imp into $t refuses the bad row as an INSERT does, and stores nothing" \
			"$(outcome postgres "SELECT pgcolumnar.import_$imp('$t', '$DIR/bad.$imp');" "$t")" \
			"$(outcome postgres "INSERT INTO $t VALUES $BADROW;" "$t")"
	done
done
check "import_parquet into a heap table refuses the bad row as an INSERT does, and stores nothing" \
	"$(outcome postgres "SELECT pgcolumnar.import_parquet('hp', '$DIR/bad.parquet');" hp)" \
	"$(outcome postgres "INSERT INTO hp VALUES $BADROW;" hp)"

# The DETAIL shows the row to a caller who may insert the columns and not read them,
# as an INSERT's does.
check "premise: an INSERT by a role that may insert into nn and not read it shows the failing row" \
	"$(outcome ic_ins "INSERT INTO nn VALUES $BADROW;" nn | cut -d'|' -f3)" \
	"Failing row contains (id, v, w) = (1, null, 0)."
for imp in arrow parquet; do
	check "import_$imp by that role refuses the bad row with the same DETAIL as its INSERT" \
		"$(outcome ic_ins "SELECT pgcolumnar.import_$imp('nn', '$DIR/bad.$imp');" nn)" \
		"$(outcome ic_ins "INSERT INTO nn VALUES $BADROW;" nn)"
done

# --- a domain-typed column is refused, so no domain CHECK is bypassed -------------
for imp in arrow parquet; do
	check "import_$imp refuses a domain-typed column before reading a row" \
		"$(outcome postgres "SELECT pgcolumnar.import_$imp('dm', '$DIR/bad.$imp');" dm | cut -d'|' -f1,4)" \
		"$([ $imp = arrow ] && echo "0A000|rows=0" || echo "42804|rows=0")"
done

# --- PostgreSQL 18: NOT ENFORCED is not applied, NOT NULL NOT VALID is -------------
if [ "$PGC_MAJOR" -ge 18 ]; then
	check "premise: an ordinary INSERT of the bad row into ne, whose CHECK is NOT ENFORCED, succeeds" \
		"$(outcome postgres "INSERT INTO ne VALUES $BADROW;" ne)" "ok|rows=1"
	check "premise: an ordinary INSERT of the bad row into nnv, whose NOT NULL is NOT VALID, is refused" \
		"$(outcome postgres "INSERT INTO nnv VALUES $BADROW;" nnv | cut -d'|' -f1)" "23502"
	for imp in arrow parquet; do
		check "import_$imp into ne stores both rows, as its CHECK is NOT ENFORCED" \
			"$(outcome postgres "SELECT pgcolumnar.import_$imp('ne', '$DIR/bad.$imp');" ne)" \
			"$([ $imp = arrow ] && echo "ok|rows=3" || echo "ok|rows=5")"
		check "import_$imp into nnv refuses the bad row as an INSERT does, and stores nothing" \
			"$(outcome postgres "SELECT pgcolumnar.import_$imp('nnv', '$DIR/bad.$imp');" nnv)" \
			"$(outcome postgres "INSERT INTO nnv VALUES $BADROW;" nnv)"
	done
else
	for arm in "premise: an ordinary INSERT of the bad row into ne, whose CHECK is NOT ENFORCED, succeeds" \
		"premise: an ordinary INSERT of the bad row into nnv, whose NOT NULL is NOT VALID, is refused" \
		"import_arrow into ne stores both rows, as its CHECK is NOT ENFORCED" \
		"import_arrow into nnv refuses the bad row as an INSERT does, and stores nothing" \
		"import_parquet into ne stores both rows, as its CHECK is NOT ENFORCED" \
		"import_parquet into nnv refuses the bad row as an INSERT does, and stores nothing"; do
		check_skip "$arm" "SKIP  $arm (NOT ENFORCED and NOT NULL NOT VALID need PostgreSQL 18; this server is $PGC_MAJOR)" \
			"NOT ENFORCED needs PG18+"
	done
fi

# --- a stored generated column is computed, and its CHECK applied to that value ----
# The file's w is 200 and 0; the expression gives 50 and -99. CHECK (w < 100) holds
# for the computed values and not for the file's 200.
psql_run "INSERT INTO gh (id, v) SELECT id, v FROM src_bad;" >/dev/null
GH="$(q "SELECT string_agg(id || ':' || coalesce(v::text, 'null') || ':' || w, ',' ORDER BY id DESC) FROM gh;")"
check "premise: an ordinary INSERT of the bad file's rows into gh computes w as 50 and -99" "$GH" "150:1:50,1:null:-99"
for imp in arrow parquet; do
	psql_run "TRUNCATE g;" >/dev/null
	check "import_$imp into g computes the stored generated column, as INSERT does" \
		"$(q "SELECT pgcolumnar.import_$imp('g', '$DIR/bad.$imp');")|$(q "SELECT string_agg(id || ':' || coalesce(v::text, 'null') || ':' || w, ',' ORDER BY id DESC) FROM g;")" \
		"2|$GH"
done

# --- rows that satisfy the constraints import, and a partition's show in its parent -
for imp in arrow parquet; do
	got=""
	for t in nn ck mc nv ni b1 s11; do
		got="$got $t=$(q "SELECT pgcolumnar.import_$imp('$t', '$DIR/good.$imp');")"
	done
	check "import_$imp of the good file stores both rows in every constrained table" \
		"${got# }" "nn=2 ck=2 mc=2 nv=2 ni=2 b1=2 s11=2"
	n="$([ $imp = arrow ] && echo 2 || echo 4)"
	check "the rows import_$imp stored in b1 and s11 are visible through their parents b and s" \
		"$(q "SELECT (SELECT count(*) FROM b WHERE id IN (150, 160)) || '|' || (SELECT count(*) FROM s WHERE id IN (150, 160));")" \
		"$n|$n"
done
check "import_parquet of the good file into a heap table with a CHECK stores both rows" \
	"$(q "SELECT pgcolumnar.import_parquet('hp', '$DIR/good.parquet');")" "2"

psql_run "DROP OWNED BY ic_ins; DROP ROLE ic_ins;" >/dev/null 2>&1 || true
rm -rf "$DIR"
pgc_summary
