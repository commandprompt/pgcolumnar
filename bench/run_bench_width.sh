#!/usr/bin/env bash
#
# pgColumnar relation-width scan benchmark (#2478).
#
# The main benchmark (run_bench.sh) and ClickBench both load tables of a dozen
# or so columns, where a per-row cost that scales with the RELATION's column
# count rather than the projection's is a few percent and invisible. This
# harness loads the case that cost is actually about -- a table that has
# accumulated columns over time, queried for one of them -- and walks a width
# ladder, with a heap table of identical width as the control.
#
# The ladder is the measurement, not any single row of it. What matters is the
# SLOPE: nanoseconds per column per row, computed against the narrowest arm.
# A reader that honours the projection is flat, like the heap. A reader that
# walks every column of the relation once per row is a straight line through the
# widths, and that line is what #2478 was.
#
# Measured at 1,000,000 rows, one projected column, PostgreSQL 18.7:
#
#     width         100     400     800    1600
#     heap        54 ms   56 ms   63 ms   73 ms     <- 0.01 ns/column/row
#     before      202 ms  614 ms 1174 ms 2268 ms    <- 1.38 ns/column/row
#     after        47 ms   53 ms   66 ms   89 ms    <- 0.03 ns/column/row
#
# The probe column is early and populated, so every arm does the same decode
# work and the only thing changing is how many columns sit BEHIND the one being
# read. Columns past the first few are left NULL deliberately: that is the shape
# of a table someone kept adding to, and it also means the ladder's higher rungs
# cost nothing extra to load.
#
# Written fresh for pgColumnar. Run against a NON-assert build (assertions
# distort timing). Run as a user that may "runuser -u postgres" (e.g. root).
#
# Usage:   bench/run_bench_width.sh [PG_CONFIG]
# Environment:
#   BENCH_SCALE   rows to load (default 1000000)
#   BENCH_PORT    cluster port (default 55472)
#   BENCH_REPS    timed repetitions per query, median reported (default 3)
#   BENCH_WIDTHS  the ladder, space separated (default "100 400 800 1600")

set -euo pipefail

PG_CONFIG="${1:-/usr/local/pg17_nc/bin/pg_config}"

# ---------------------------------------------------------------------------
# The non-assert requirement, ENFORCED rather than documented
# ---------------------------------------------------------------------------
#
# Same guard, and the same reasoning, as every other script in this directory:
# a benchmark's whole output is numbers, a warning above a table does not travel
# with the table, and "could not tell" is refused for the same reason "yes" is.
# See bench/run_bench_fsst.sh for the history that put it here.
BENCH_CONFIGURE="$("$PG_CONFIG" --configure 2>/dev/null || true)"
if [ -z "$BENCH_CONFIGURE" ]; then
	echo "FATAL: $PG_CONFIG produced no --configure output, so this script cannot"
	echo "       tell whether it is an --enable-cassert build. Refusing rather than"
	echo "       assuming it is not: check the path is right and executable."
	exit 1
fi
BENCH_CASSERT="$(printf '%s' "$BENCH_CONFIGURE" | grep -c 'enable-cassert' || true)"
if [ "${BENCH_CASSERT:-0}" != "0" ]; then
	if [ -n "${BENCH_ALLOW_CASSERT:-}" ]; then
		echo "== WARNING: --enable-cassert build. Every number below includes"
		echo "   validation a production build never runs, and is comparable only"
		echo "   against another assert build."
	else
		echo "FATAL: $("$PG_CONFIG" --bindir) is an --enable-cassert build."
		echo "       This benchmark's numbers would carry assert-only validation."
		echo "       Use a non-assert build, or set BENCH_ALLOW_CASSERT=1 to run"
		echo "       anyway and have the output labelled as such."
		exit 1
	fi
fi

BINDIR="$("$PG_CONFIG" --bindir)"
PORT="${BENCH_PORT:-55472}"
SCALE="${BENCH_SCALE:-1000000}"
REPS="${BENCH_REPS:-3}"
WIDTHS="${BENCH_WIDTHS:-100 400 800 1600}"
SRCDIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# PostgreSQL's own ceiling is 1600 columns, and a CREATE TABLE past it fails with
# an error about the table definition rather than about this benchmark. Say so
# here instead, before the build and the initdb.
for w in $WIDTHS; do
	if [ "$w" -gt 1600 ] 2>/dev/null; then
		echo "FATAL: width $w exceeds PostgreSQL's 1600-column limit for a table."
		exit 1
	fi
	if [ "$w" -lt 14 ] 2>/dev/null; then
		echo "FATAL: width $w is below 14, the number of columns this fixture"
		echo "       populates; every arm must carry the same data."
		exit 1
	fi
done

WORKDIR="$(mktemp -d /tmp/pgcolumnar-widthbench.XXXXXX)"
PGDATA="$WORKDIR/data"
LOGFILE="$WORKDIR/server.log"

echo "== pgColumnar relation-width scan benchmark =="
echo "PG_CONFIG=$PG_CONFIG  ($("$PG_CONFIG" --version))"
echo "scale=$SCALE rows  widths=$WIDTHS  reps=$REPS  workdir=$WORKDIR"

echo "-- building (non-assert expected)"
make -C "$SRCDIR" PG_CONFIG="$PG_CONFIG" clean >/dev/null 2>&1 || true
make -C "$SRCDIR" PG_CONFIG="$PG_CONFIG" >/dev/null
make -C "$SRCDIR" install PG_CONFIG="$PG_CONFIG" >/dev/null

if [ "$(id -u)" = "0" ]; then
	RUNPG=(runuser -u postgres --)
	chown -R postgres "$WORKDIR"
else
	RUNPG=(env)
fi
run_pg() { "${RUNPG[@]}" env PATH="$BINDIR:$PATH" bash -lc "$1"; }

cleanup() {
	run_pg "pg_ctl -D '$PGDATA' stop -m immediate -w" >/dev/null 2>&1 || true
	rm -rf "$WORKDIR"
}
trap cleanup EXIT

echo "-- initdb and start"
run_pg "initdb -D '$PGDATA' -A trust" >/dev/null 2>&1
{
	echo "port=$PORT"
	echo "shared_preload_libraries='pgcolumnar'"
	echo "shared_buffers=4GB"
	echo "work_mem=512MB"
	echo "maintenance_work_mem=1GB"
	echo "max_wal_size=8GB"
	echo "checkpoint_timeout=30min"
	# Single-threaded on purpose: this measures a per-row cost in the scan, and
	# workers would divide it by a number that has nothing to do with the effect.
	echo "max_parallel_workers_per_gather=0"
} | run_pg "cat >> '$PGDATA/postgresql.conf'"
run_pg "pg_ctl -D '$PGDATA' -l '$LOGFILE' start -w" >/dev/null
run_pg "createdb -p $PORT bench"

PSQL="psql -p $PORT -d bench -v ON_ERROR_STOP=1"
run_pg "$PSQL -q -c \"CREATE EXTENSION pgcolumnar;\""

# Columns c0002..c0013 carry values and everything past them is NULL. The probe
# is c0005: early, populated, and the same in every arm, so the decode work is
# held constant and only the number of columns behind it varies.
run_pg "$PSQL -q -c \"
CREATE FUNCTION make_wide(tbl text, am text, ncols int, nrows int) RETURNS void
LANGUAGE plpgsql AS \\\$f\\\$
DECLARE defs text; cols text; vals text;
BEGIN
  SELECT string_agg('c' || lpad(i::text, 4, '0') || ' text', ', ' ORDER BY i)
    INTO defs FROM generate_series(2, ncols) i;
  SELECT string_agg('c' || lpad(i::text, 4, '0'), ', ' ORDER BY i),
         string_agg(format('%L || (g %% %s)', 'v' || i || '_', 50 + i), ', ' ORDER BY i)
    INTO cols, vals FROM generate_series(2, 13) i;
  EXECUTE format('CREATE TABLE %I (id int, %s) USING %I', tbl, defs, am);
  EXECUTE format('INSERT INTO %I (id, %s) SELECT g, %s FROM generate_series(1, %s) g',
                 tbl, cols, vals, nrows);
  EXECUTE format('ANALYZE %I', tbl);
END \\\$f\\\$;\""

# Median of REPS, timed server-side so the client round trip is not in it.
# EXECUTE discards the result, so this times the scan and the aggregate only.
run_pg "$PSQL -q -c \"
CREATE FUNCTION bench_ms(q text, runs int) RETURNS double precision
LANGUAGE plpgsql AS \\\$f\\\$
DECLARE t0 timestamptz; ms double precision[] := '{}'; res double precision;
BEGIN
  FOR i IN 1..runs LOOP
    t0 := clock_timestamp();
    EXECUTE q;
    ms := ms || (extract(epoch FROM clock_timestamp() - t0) * 1000);
  END LOOP;
  SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) INTO res FROM unnest(ms) x;
  RETURN round(res::numeric, 1);
END \\\$f\\\$;\""

declare -A MS SIZE

for am in heap pgcolumnar; do
	for w in $WIDTHS; do
		tbl="w_${am:0:4}_$w"
		echo "-- loading $tbl ($am, $w columns, $SCALE rows)"
		run_pg "$PSQL -q -c \"SELECT make_wide('$tbl', '$am', $w, $SCALE);\"" >/dev/null
		MS[$am,$w]=$(run_pg "$PSQL -qtA -c \"
			SELECT bench_ms('SELECT sum(length(c0005)) FROM $tbl', $REPS);\"")
		SIZE[$am,$w]=$(run_pg "$PSQL -qtA -c \"
			SELECT round(pg_table_size('$tbl') / 1024.0 / 1024);\"")
		# Dropped as we go: four 1600-column tables of a million rows each is
		# more disk than a benchmark should assume it has.
		run_pg "$PSQL -q -c \"DROP TABLE $tbl;\"" >/dev/null
	done
done

echo
echo "================= RELATION-WIDTH SCAN LADDER ==================="
echo "  one projected column (c0005), single-threaded, $SCALE rows"
echo
printf '  %-11s' "width"
for w in $WIDTHS; do printf '%9s' "$w"; done
printf '%14s\n' "ns/col/row"
for am in heap pgcolumnar; do
	printf '  %-11s' "$am"
	base_ms=""; base_w=""
	for w in $WIDTHS; do
		printf '%9s' "${MS[$am,$w]:-?}"
		[ -z "$base_ms" ] && { base_ms="${MS[$am,$w]}"; base_w="$w"; }
	done
	last_w="${WIDTHS##* }"
	# The slope across the whole ladder, which is the number this benchmark is
	# for: how much one more column of the RELATION costs per row, on a query
	# that never reads it.
	printf '%14s\n' "$(awk -v a="${MS[$am,$last_w]:-0}" -v b="${base_ms:-0}" \
		-v wa="$last_w" -v wb="${base_w:-0}" -v n="$SCALE" \
		'BEGIN { if (wa == wb || n == 0) { print "-" }
		         else { printf "%.2f", ((a - b) / (wa - wb)) * 1000000 / n } }')"
done
echo
printf '  %-11s' "size (MB)"
for w in $WIDTHS; do printf '%9s' "${SIZE[pgcolumnar,$w]:-?}"; done
printf '   (columnar)\n'
echo "================================================================"
echo "heap is the control for what PostgreSQL itself charges for width: same"
echo "executor, same slot, and it deforms only as far as the highest attribute"
echo "the plan asks for. A columnar slope far above the heap's is the scan"
echo "paying for columns the query never named (#2478)."
