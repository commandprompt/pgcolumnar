#!/usr/bin/env bash
#
# pgColumnar: export_parquet, parallel_export_parquet and export_arrow compute
# PostgreSQL 18+ VIRTUAL generated columns instead of writing NULLs (#2491).
#
# PostgreSQL 18 defaults `GENERATED ALWAYS AS (...)` to VIRTUAL (attgenerated =
# 'v'). pgColumnar intentionally stores no column chunks for virtual generated
# columns (src/columnar_write_state.c) and lets PostgreSQL's rewriter expand
# them on SELECT. Direct-storage export paths bypass the rewriter and read from
# PgColumnarReadNextRow, which returns NULL for every virtual column. Without
# evaluating virtual generation expressions on export, export_parquet,
# parallel_export_parquet and export_arrow silently wrote NULL for every row of
# every virtual generated column (and all-NULL Parquet column statistics).
#
# STORED generated columns serve as the cross-major control on PostgreSQL 15+.
# On PostgreSQL 18+, the virtual arms cover:
#   - scalar, varlena, NULL-handling, array, STORED + VIRTUAL mix, dropped
#     columns before and between attributes, ADD COLUMN ... DEFAULT missing
#     values, and ALTER TABLE ADD COLUMN virtual generated columns;
#   - export_parquet, Parquet column statistics via pgcolumnar_parquet FDW
#     filtered scan, parallel_export_parquet (single table across multiple row
#     groups and partitioned table with a reordered attached leaf), and
#     export_arrow in both stream and file formats;
#   - clean error propagation (22012) with no leftover file when a virtual
#     expression fails mid-export, plus SAVEPOINT recovery.
#
# The pytest twin is test/pytest/test_export_virtual_generated.py, with the
# same check names.
#
# Usage:  test/export_virtual_generated.sh [PG_CONFIG]

set -uo pipefail

export PGC_EXTRA_CONF=$'max_worker_processes=8'
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg18/bin/pg_config}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null

OUT="$PGC_WORKDIR/evg"
mkdir -p "$OUT"
chmod 777 "$OUT"
[ "$(id -u)" = "0" ] && chown postgres "$OUT"

counted_hash() { echo "$(q "SELECT count(*) FROM ($1) _c"):$(pgc_set_hash "$1")"; }

first_sqlstate() {
	local out s
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -X -At -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" -v VERBOSITY=verbose -c "$1" 2>&1)
	s="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): .*/\1/p' <<<"$out" | head -1)"
	echo "${s:-ok}"
}

files_at() {
	if [ -e "$1" ]; then find "$1" -type f | wc -l | tr -d ' '; else echo 0; fi
}

# ---- STORED generated column control (all supported majors) ----------------
psql_run "CREATE TABLE gs (
    a int,
    b bigint GENERATED ALWAYS AS (a * 2) STORED,
    c text   GENERATED ALWAYS AS ('r' || coalesce(a::text, 'nil')) STORED
) USING pgcolumnar;
SELECT pgcolumnar.set_options('gs', chunk_group_row_limit => 200);
INSERT INTO gs (a) SELECT g FROM generate_series(1, 500) g;
INSERT INTO gs (a) VALUES (NULL);" >/dev/null

gs_want="$(counted_hash "SELECT a, b, c FROM gs")"
psql_run "SELECT pgcolumnar.export_parquet('gs', '$OUT/gs.parquet');" >/dev/null
check_text "stored generated: export_parquet matches SELECT" \
	"$(counted_hash "SELECT a, b, c FROM pgcolumnar.read_parquet('$OUT/gs.parquet') AS t(a int, b bigint, c text)")" \
	"$gs_want"

psql_run "SELECT pgcolumnar.parallel_export_parquet('gs', '$OUT/gs_par', 2);" >/dev/null
check_text "stored generated: parallel_export_parquet matches SELECT" \
	"$(counted_hash "SELECT a, b, c FROM pgcolumnar.read_parquet('$OUT/gs_par') AS t(a int, b bigint, c text)")" \
	"$gs_want"

psql_run "SELECT pgcolumnar.export_arrow('gs', '$OUT/gs.arrow', 'file');" >/dev/null
check_text "stored generated: export_arrow matches SELECT" \
	"$(counted_hash "SELECT a, b, c FROM pgcolumnar.read_arrow('$OUT/gs.arrow') AS t(a int, b bigint, c text)")" \
	"$gs_want"

# ---- VIRTUAL generated columns (PostgreSQL 18+) ----------------------------
VIRTUAL_CHECKS=(
	"premise: virtual columns have no stored chunks while base columns do"
	"virtual generated: export_parquet matches SELECT"
	"virtual generated: export_parquet writes accurate column statistics"
	"virtual generated: parallel_export_parquet (single table) matches SELECT"
	"virtual generated: export_arrow (stream) matches SELECT"
	"virtual generated: export_arrow (file) matches SELECT"
	"virtual generated: parallel_export_parquet (partitioned, reordered leaf) matches SELECT"
	"virtual generated: export_parquet raises on failing expression (22012)"
	"virtual generated: export_parquet leaves no file on expression error"
	"virtual generated: export_arrow raises on failing expression (22012)"
	"virtual generated: export_arrow leaves no file on expression error"
	"virtual generated: session recovers after SAVEPOINT rollback of expression error"
)

if ! pgc_is_number "${PGC_MAJOR:-}" || [ "$PGC_MAJOR" -lt 18 ]; then
	for name in "${VIRTUAL_CHECKS[@]}"; do
		check_skip "$name" \
			"SKIP  $name (VIRTUAL generated columns arrived in PostgreSQL 18; this server is ${PGC_MAJOR:-unknown})" \
			"needs VIRTUAL generated columns, PG18+"
	done
	pgc_summary
fi

psql_run "CREATE TABLE gv (
    drop_first int,
    a int,
    drop_mid text,
    b bigint GENERATED ALWAYS AS (a * 2) VIRTUAL,
    c text   GENERATED ALWAYS AS ('r' || coalesce(a::text, 'nil')) VIRTUAL,
    arr int[] GENERATED ALWAYS AS (ARRAY[a, a * 2]) VIRTUAL,
    s bigint GENERATED ALWAYS AS (a * 3) STORED
) USING pgcolumnar;
SELECT pgcolumnar.set_options('gv', chunk_group_row_limit => 250);
ALTER TABLE gv DROP COLUMN drop_first;
ALTER TABLE gv DROP COLUMN drop_mid;
INSERT INTO gv (a) SELECT g FROM generate_series(1, 1500) g;
INSERT INTO gv (a) VALUES (NULL);
ALTER TABLE gv ADD COLUMN d int DEFAULT 42;
ALTER TABLE gv ADD COLUMN vd int GENERATED ALWAYS AS (d + coalesce(a, 0)) VIRTUAL;
INSERT INTO gv (a, d) VALUES (2000, 100);" >/dev/null

# Premise: virtual columns (b=attnum 4 -> index 3, c=4, arr=5, vd=8) hold 0
# chunks, while base column a (attnum 2 -> index 1) holds chunks.
vchunks="$(q "SELECT count(*) FILTER (WHERE column_index IN (3, 4, 5, 8)) || '/' ||
                     (count(*) FILTER (WHERE column_index = 1) > 0)
              FROM pgcolumnar.column_chunk
              WHERE storage_id = pgcolumnar.get_storage_id('gv');")"
check_text "premise: virtual columns have no stored chunks while base columns do" "$vchunks" "0/true"

gv_want="$(counted_hash "SELECT a, b, c, arr, s, d, vd FROM gv")"

psql_run "SELECT pgcolumnar.export_parquet('gv', '$OUT/gv.parquet');" >/dev/null
check_text "virtual generated: export_parquet matches SELECT" \
	"$(counted_hash "SELECT a, b, c, arr, s, d, vd FROM pgcolumnar.read_parquet('$OUT/gv.parquet') AS t(a int, b bigint, c text, arr int[], s bigint, d int, vd int)")" \
	"$gv_want"

# Parquet column statistics via pgcolumnar_parquet FDW predicate pushdown:
# b > 2900 matches a in 1451..1500 plus a = 2000 (51 rows). All-NULL stats
# would skip every row group or return 0 rows.
psql_run "CREATE SERVER evg_srv FOREIGN DATA WRAPPER pgcolumnar_parquet;
CREATE FOREIGN TABLE gv_fdw (a int, b bigint, c text, arr int[], s bigint, d int, vd int)
    SERVER evg_srv OPTIONS (path '$OUT/gv.parquet');" >/dev/null
gv_filt_want="$(counted_hash "SELECT a, b FROM gv WHERE b > 2900")"
check_text "virtual generated: export_parquet writes accurate column statistics" \
	"$(counted_hash "SELECT a, b FROM gv_fdw WHERE b > 2900")" \
	"$gv_filt_want"

psql_run "SELECT pgcolumnar.parallel_export_parquet('gv', '$OUT/gv_par', 2);" >/dev/null
check_text "virtual generated: parallel_export_parquet (single table) matches SELECT" \
	"$(counted_hash "SELECT a, b, c, arr, s, d, vd FROM pgcolumnar.read_parquet('$OUT/gv_par') AS t(a int, b bigint, c text, arr int[], s bigint, d int, vd int)")" \
	"$gv_want"

psql_run "SELECT pgcolumnar.export_arrow('gv', '$OUT/gv.stream.arrow', 'stream');" >/dev/null
check_text "virtual generated: export_arrow (stream) matches SELECT" \
	"$(counted_hash "SELECT a, b, c, arr, s, d, vd FROM pgcolumnar.read_arrow('$OUT/gv.stream.arrow') AS t(a int, b bigint, c text, arr int[], s bigint, d int, vd int)")" \
	"$gv_want"

psql_run "SELECT pgcolumnar.export_arrow('gv', '$OUT/gv.file.arrow', 'file');" >/dev/null
check_text "virtual generated: export_arrow (file) matches SELECT" \
	"$(counted_hash "SELECT a, b, c, arr, s, d, vd FROM pgcolumnar.read_arrow('$OUT/gv.file.arrow') AS t(a int, b bigint, c text, arr int[], s bigint, d int, vd int)")" \
	"$gv_want"

# Partitioned table with a reordered + dropped-column leaf partition
psql_run "CREATE TABLE gvp (
    k int,
    a int,
    b bigint GENERATED ALWAYS AS (a * 10) VIRTUAL,
    c text   GENERATED ALWAYS AS ('p' || a) VIRTUAL
) PARTITION BY RANGE (k);
CREATE TABLE gvp_1 PARTITION OF gvp FOR VALUES FROM (1) TO (500) USING pgcolumnar;
CREATE TABLE gvp_2 (
    b bigint GENERATED ALWAYS AS (a * 10) VIRTUAL,
    drop_x int,
    c text   GENERATED ALWAYS AS ('p' || a) VIRTUAL,
    a int,
    k int
) USING pgcolumnar;
ALTER TABLE gvp_2 DROP COLUMN drop_x;
ALTER TABLE gvp ATTACH PARTITION gvp_2 FOR VALUES FROM (500) TO (1000);
INSERT INTO gvp (k, a) SELECT g, g FROM generate_series(1, 300) g;
INSERT INTO gvp (k, a) SELECT g, g FROM generate_series(500, 799) g;" >/dev/null

gvp_want="$(counted_hash "SELECT k, a, b, c FROM gvp")"
psql_run "SELECT pgcolumnar.parallel_export_parquet('gvp', '$OUT/gvp_par', 2);" >/dev/null
check_text "virtual generated: parallel_export_parquet (partitioned, reordered leaf) matches SELECT" \
	"$(counted_hash "SELECT k, a, b, c FROM pgcolumnar.read_parquet('$OUT/gvp_par') AS t(k int, a int, b bigint, c text)")" \
	"$gvp_want"

# Failing virtual expression mid-export: division by zero (22012)
psql_run "CREATE TABLE gv_err (
    a int,
    inv int GENERATED ALWAYS AS (100 / a) VIRTUAL
) USING pgcolumnar;
INSERT INTO gv_err (a) VALUES (10), (0), (5);" >/dev/null

check_text "virtual generated: export_parquet raises on failing expression (22012)" \
	"$(first_sqlstate "SELECT pgcolumnar.export_parquet('gv_err', '$OUT/err.parquet');")" \
	"22012"
check_num "virtual generated: export_parquet leaves no file on expression error" \
	"$(files_at "$OUT/err.parquet")" "0"

check_text "virtual generated: export_arrow raises on failing expression (22012)" \
	"$(first_sqlstate "SELECT pgcolumnar.export_arrow('gv_err', '$OUT/err.arrow', 'file');")" \
	"22012"
check_num "virtual generated: export_arrow leaves no file on expression error" \
	"$(files_at "$OUT/err.arrow")" "0"

# SAVEPOINT rollback after expression error must leave session and subsequent exports healthy
psql_run "BEGIN;
SAVEPOINT sp;
DO \$\$ BEGIN
    PERFORM pgcolumnar.export_parquet('gv_err', '$OUT/sp_err.parquet');
EXCEPTION WHEN division_by_zero THEN
    NULL;
END \$\$;
ROLLBACK TO SAVEPOINT sp;
SELECT pgcolumnar.export_parquet('gv', '$OUT/sp_ok.parquet');
COMMIT;" >/dev/null
check_text "virtual generated: session recovers after SAVEPOINT rollback of expression error" \
	"$(counted_hash "SELECT a, b, c, arr, s, d, vd FROM pgcolumnar.read_parquet('$OUT/sp_ok.parquet') AS t(a int, b bigint, c text, arr int[], s bigint, d int, vd int)")" \
	"$gv_want"

pgc_summary
