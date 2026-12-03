#!/usr/bin/env bash
#
# pgColumnar Parquet import suite (gap 27). pgcolumnar.import_parquet(rel, path)
# reads a Parquet file (self-contained: Thrift metadata, Snappy, PLAIN and
# dictionary encodings, DATA_PAGE v1 and v2) and inserts its rows into a target
# table. pyarrow writes the reference files (its default snappy + dictionary +
# data-page-v1, and an explicit data-page-v2 run); the imported columnar table is
# compared against a heap oracle loaded from the identical data.
#
# Requires pyarrow; skips with a note if it is not importable.
#
# Usage:  test/parquet_import.sh [PG_CONFIG]
#
# Written fresh for pgColumnar; it does not reuse any upstream test file.

set -uo pipefail

. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# THE PARQUET EXAMPLES RUN AS WRITTEN (#2093). Before the pyarrow gate, because they
# need only the extension. The how-to's read_parquet declared 3 of the file's columns,
# and read_parquet needs every one. The SQL reference's round trip did not say which
# `events` it used; on the user guide's, whose amount was a bare numeric, the import
# refused it. Each block is read from its page, and its /data/ and /tmp/ paths are
# moved into a directory the server can write.
PQ_DOCDIR="$PGC_WORKDIR/pq_docs"
mkdir -p "$PQ_DOCDIR/events"; chmod 777 "$PQ_DOCDIR" "$PQ_DOCDIR/events"
if [ "$(id -u)" = "0" ]; then chown postgres "$PQ_DOCDIR" "$PQ_DOCDIR/events"; fi
# doc_sql FILE HEADING N: the Nth ```sql block in the section whose heading line starts with HEADING.
doc_sql() {
	awk -v h="$2" -v n="$3" '!f {if (index($0, h) == 1) f=1; next}
		/^```/ {if (c) {c=0; if (t) exit; next} c=1; if ($0 ~ /^```sql[[:space:]]*$/ && ++k == n) t=1; next}
		!c && /^#/ {exit}
		t {print}' "$PGC_SRCDIR/docs/$1"
}
# run_doc FILE HEADING N: run that block; "ok", "no block", or why psql stopped
# (psql_block in lib.sh, which reads psql's exit status: #2093).
run_doc() {
	local b
	b="$(doc_sql "$1" "$2" "$3" | sed -E "s#'(/(data|tmp)/|s3://bucket/)#'$PQ_DOCDIR/#g")"
	[ -n "$b" ] || { echo "no block $3 under '$2' in $1"; return; }
	psql_block "$b"
}
check "the how-to's first example creates its events table" \
	"$(run_doc how-to.md '## Create a columnar table' 1)" "ok"
# Every column is filled, and customer_id and order_id never agree, so a column list
# that swaps them returns different values under each name (#2196). amount carries a
# second decimal, so a narrower numeric in the column list changes it.
PQ_HOWTO_GEN="SELECT g AS id, timestamptz '2026-01-01 00:00+00' + g * interval '1 minute' AS ts,
	'r' || (g % 7) AS region, 1000 + g % 97 AS customer_id, 100000 + g AS order_id,
	(g / 100.0)::numeric(12,2) AS amount FROM generate_series(1, 5000) g"
psql_run "INSERT INTO events (id, ts, region, customer_id, order_id, amount) $PQ_HOWTO_GEN;"
check "the how-to's Parquet export example runs on that events table" \
	"$(run_doc how-to.md '## Read and write Parquet' 2)" "ok"
# READ BACK BY NAME (#2196). read_parquet maps the file's columns by position, so
# the checks above passed with customer_id and order_id swapped in the column list,
# or with amount declared numeric(10,1): each query ran, and returned each value
# under another name or rounded. The first statement of each read block is run, and
# its columns are read by name and compared with the generator, row by row. These
# run before the blocks themselves, which import into events and overwrite the file.
pq_by_name() {	# pq_by_name SQL -> md5 of its rows, read by column name, in id order
	q "SELECT md5(string_agg(concat_ws('|', id, ts, region, customer_id, order_id, amount), chr(10) ORDER BY id))
		FROM ($1) t"
}
doc_read() {	# doc_read FILE HEADING N -> the block's first statement, its paths moved
	doc_sql "$1" "$2" "$3" | sed -E "s#'(/(data|tmp)/|s3://bucket/)#'$PQ_DOCDIR/#g" | awk 'BEGIN {RS=";"} NR==1'
}
PQ_HOWTO_SUM="$(pq_by_name "$PQ_HOWTO_GEN")"
check "premise: the generator's checksum was read" "${#PQ_HOWTO_SUM}" "32"
check "premise: the how-to's events rows tell customer_id from order_id, and amount needs two decimals" \
	"$(q "SELECT count(*) FILTER (WHERE customer_id = order_id) || ',' || count(*) FILTER (WHERE amount <> round(amount, 1)) || ',' || count(*) FROM events")" \
	"0,4500,5000"
check "the how-to's Parquet read example returns the exported rows, column by column" \
	"$(pq_by_name "$(doc_read how-to.md '## Read and write Parquet' 1)")" "$PQ_HOWTO_SUM"
check "the how-to's object-storage read_parquet example returns the exported rows, column by column" \
	"$(pq_by_name "$(doc_read how-to.md '## Use object storage' 1)")" "$PQ_HOWTO_SUM"
# A narrower numeric rounds as a cast to it does, with no error (#2196 item 2). The
# how-to says so and points at the SQL reference's rule (#1790): 0.01 -> 0.0, 0.05 -> 0.1.
check "a narrower numeric in the column list rounds each value as a cast does" \
	"$(q "SELECT string_agg(amount::text, ',' ORDER BY id) FROM pgcolumnar.read_parquet('$PQ_DOCDIR/events.parquet')
		AS t(id bigint, ts timestamptz, region text, customer_id bigint, order_id bigint, amount numeric(10,1))
		WHERE id IN (1, 5)")" "0.0,0.1"
# By name since #2109: before, the reader bound by position and this list
# returned each value under the other name, with no error (pinned by #2196).
check "a column list with customer_id and order_id swapped returns each column under its own name" \
	"$(q "SELECT customer_id || '|' || order_id FROM pgcolumnar.read_parquet('$PQ_DOCDIR/events.parquet')
		AS t(id bigint, ts timestamptz, region text, order_id bigint, customer_id bigint, amount numeric(12,2))
		WHERE id = 1")" "1001|100001"
check "the how-to's Parquet read example runs on the file that export wrote" \
	"$(run_doc how-to.md '## Read and write Parquet' 1)" "ok"
# The object-storage block reads and writes s3://bucket/events.parquet. run_doc
# points that prefix at the same local directory, because read_parquet takes a
# local path too, so the block reads the file the export above wrote. On main its
# column list was two columns, and the read failed (OffgridwithJD's mutant M1).
check "the how-to's object-storage read_parquet example runs on that file" \
	"$(run_doc how-to.md '## Use object storage' 1)" "ok"
psql_run "DROP TABLE events CASCADE;"
check "the user guide's first example creates its events table" \
	"$(run_doc user-guide.md '## Create a columnar table' 1)" "ok"
psql_run "INSERT INTO events (id, ts, amount)
	SELECT g, timestamptz '2026-01-01 00:00+00' + g * interval '1 minute', g / 100.0
	  FROM generate_series(1, 5000) g;"
# The round trip's last line imports a directory, /data/events/; one file is put there.
psql_run "SELECT pgcolumnar.export_parquet('events', '$PQ_DOCDIR/events/part-0.parquet');" >/dev/null
check "the SQL reference's Parquet round trip runs on the user guide's events table" \
	"$(run_doc sql-reference.md '### pgcolumnar.import_parquet(' 1)" "ok"
psql_run "DROP TABLE IF EXISTS events, events_copy CASCADE;"


if ! python3 -c 'import pyarrow' 2>/dev/null; then
	pgc_skip pyarrow "pyarrow not available; skipping Parquet import verification"
fi

# A REFUSAL IS ITS SQLSTATE AND ITS MESSAGE, NOT ANY ERROR (#432). This read "psql
# failed", which a crash satisfies, and so does a refusal for the wrong reason: a file
# the server cannot open, or a mutant that lets a bad file through to fail later. It
# also recorded a red under a name no green run carries ("... (expected error)").
pq_refusal() {	# pq_refusal SQL -> "SQLSTATE: message" of the ERROR it raised, or "accepted"
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAtX -v VERBOSITY=verbose -c "$1" 2>&1)" && { echo accepted; return; }
	sed -nE 's/^ERROR:  ([0-9A-Z]{5}: .*)/\1/p' <<<"$out" | head -1 | grep . \
		|| echo "no SQLSTATE ($(head -1 <<<"$out"))"
}
expect_error() {	# expect_error LABEL SQL WANT, WANT being "SQLSTATE: message"
	local label="$1" sql="$2" want="$3"
	check "$label" "$(pq_refusal "$sql")" "$want"
}

# Generate identical data as a Parquet file (given page version) and a CSV.
gen_py="$PGC_WORKDIR/gen.py"
cat > "$gen_py" <<'PY'
import sys, csv, datetime
import pyarrow as pa, pyarrow.parquet as pq
pv = sys.argv[1]            # '1.0' or '2.0'
pf = sys.argv[2]; cf = sys.argv[3]
N = 20000
ids=[]; big=[]; f4=[]; f8=[]; s=[]; bl=[]; dt=[]; ts=[]; by=[]
base = datetime.date(2020,1,1); bts = datetime.datetime(2020,1,1)
for g in range(1, N+1):
    ids.append(g)
    big.append(None if g%11==0 else g*100000)
    f4.append(g*0.5)                       # exact in binary32
    f8.append(g*0.25)
    s.append(None if g%13==0 else 'v%d'%g)
    bl.append(None if g%7==0 else (g%2==0))
    dt.append(base + datetime.timedelta(days=g))
    ts.append(bts + datetime.timedelta(seconds=g))
    by.append(None if g%17==0 else bytes([g&0xff, (g>>8)&0xff]))
t = pa.table({
    'id': pa.array(ids, pa.int32()),
    'big': pa.array(big, pa.int64()),
    'f4': pa.array(f4, pa.float32()),
    'f8': pa.array(f8, pa.float64()),
    's': pa.array(s, pa.string()),
    'bl': pa.array(bl, pa.bool_()),
    'dt': pa.array(dt, pa.date32()),
    'ts': pa.array(ts, pa.timestamp('us')),
    'by': pa.array(by, pa.binary()),
})
pq.write_table(t, pf, compression='snappy', use_dictionary=True,
               data_page_version=pv)
with open(cf,'w',newline='') as fh:
    w=csv.writer(fh)
    for i in range(N):
        w.writerow([
            ids[i],
            r'\N' if big[i] is None else big[i],
            f4[i], f8[i],
            r'\N' if s[i] is None else s[i],
            r'\N' if bl[i] is None else ('t' if bl[i] else 'f'),
            dt[i].isoformat(),
            ts[i].isoformat(sep=' '),
            r'\N' if by[i] is None else ('\\x'+by[i].hex()),
        ])
PY

SCHEMA="id int, big bigint, f4 real, f8 double precision, s text, bl bool, dt date, ts timestamp, by bytea"
SEL="SELECT id, big, f4, f8, s, bl, dt, ts, encode(by,'hex') FROM"

run_case() {
	local label="$1" pv="$2"
	local pfile="$PGC_WORKDIR/d_$pv.parquet" cfile="$PGC_WORKDIR/d_$pv.csv"

	python3 "$gen_py" "$pv" "$pfile" "$cfile"

	psql_run "DROP TABLE IF EXISTS pc; DROP TABLE IF EXISTS po;"
	psql_run "CREATE TABLE pc ($SCHEMA) USING pgcolumnar;"
	psql_run "CREATE TABLE po ($SCHEMA) USING heap;"
	psql_run "COPY po FROM '$cfile' WITH (FORMAT csv, NULL E'\\\\N');"

	local n
	n="$(q "SELECT pgcolumnar.import_parquet('pc', '$pfile');")"
	check "$label rows imported" "$n" "20000"
	check "$label row count matches oracle" "$(q 'SELECT count(*) FROM pc;')" "$(q 'SELECT count(*) FROM po;')"
	check "$label contents match heap oracle" \
		"$(pgc_set_hash "$SEL pc")" \
		"$(pgc_set_hash "$SEL po")"
}

echo "-- Parquet import: snappy + dictionary, data page v1 (pyarrow default)"
run_case "v1" "1.0"

echo "-- Parquet import: snappy + dictionary, data page v2"
run_case "v2" "2.0"

echo "-- Parquet import: uncompressed + no dictionary"
cat > "$PGC_WORKDIR/gen2.py" <<'PY'
import sys
import pyarrow as pa, pyarrow.parquet as pq
pf=sys.argv[1]
t=pa.table({'id':pa.array(list(range(1,5001)),pa.int32()),
            's':pa.array(['x%d'%g for g in range(1,5001)],pa.string())})
pq.write_table(t, pf, compression='none', use_dictionary=False)
PY
python3 "$PGC_WORKDIR/gen2.py" "$PGC_WORKDIR/plain.parquet"
psql_run "CREATE TABLE pp (id int, s text) USING pgcolumnar;"
check "plain import rows" "$(q "SELECT pgcolumnar.import_parquet('pp', '$PGC_WORKDIR/plain.parquet');")" "5000"
check "plain import sum(id)" "$(q 'SELECT sum(id) FROM pp;')" "12502500"
check "plain import first s" "$(q "SELECT s FROM pp WHERE id = 42;")" "x42"

echo "-- argument validation"
expect_error "reject non-parquet file" "SELECT pgcolumnar.import_parquet('pp', '$gen_py');" \
	"XX001: \"$gen_py\" is not a Parquet file (bad magic)"
psql_run "CREATE TABLE pmismatch (id int, s text, extra int) USING pgcolumnar;"
expect_error "reject column-count mismatch" "SELECT pgcolumnar.import_parquet('pmismatch', '$PGC_WORKDIR/plain.parquet');" \
	"42804: Parquet file has fewer columns than the target table"

IXFILE="$PGC_WORKDIR/ix_roundtrip.parquet"

# ---------------------------------------------------------------------------
# Import into a table that already has indexes (issue #153).
#
# table_tuple_insert writes the row and nothing else: index maintenance is the
# executor's job, and an importer calling it directly has to do that itself.
# When it did not, the rows landed in the table and in no index, so an index
# scan returned nothing while a sequential scan returned everything, and a
# unique index accepted the same key twice. Nothing errored either time.
#
# The checks below compare the two access paths against each other on the same
# predicate, which is the shape that catches it: a count that only ever uses one
# path passes whether or not the index was maintained.
# ---------------------------------------------------------------------------

psql_run "CREATE TABLE ix_src (id int, v text) USING pgcolumnar;"
psql_run "INSERT INTO ix_src SELECT g, 'v' || g FROM generate_series(1, 3000) g;"
psql_run "SELECT pgcolumnar.export_parquet('ix_src', '$IXFILE');"

psql_run "CREATE TABLE ix_tgt (id int, v text) USING pgcolumnar;"
psql_run "CREATE INDEX ix_tgt_id ON ix_tgt (id);"
psql_run "SELECT pgcolumnar.import_parquet('ix_tgt', '$IXFILE');"

# q echoes one line per statement, so take the last: the count, not the SETs.
#
# enable_seqscan does not discourage a custom scan, so turning it off on its own
# leaves the columnar scan the cheapest path and the index is never consulted.
# That made an earlier version of this check pass against a build with index
# maintenance deliberately removed. pgcolumnar.enable_custom_scan is what takes
# the columnar path out of the running, and the plan is asserted below so a
# future costing change cannot quietly put it back.
IDX_SETUP="SET enable_seqscan = off; SET pgcolumnar.enable_custom_scan = off;"
idx_count() {  # force an index scan
	q "$IDX_SETUP
	   SELECT count(*) FROM ix_tgt WHERE id BETWEEN 100 AND 199;" | tail -1
}
idx_plan_is_index_scan() {
	# grep -c on a captured value, not a pipe into grep -q; see lib.sh's
	# pgc_is_columnar_scan for the mechanism and the measurement.
	local _plan
	_plan="$(q "$IDX_SETUP
	   EXPLAIN (COSTS OFF) SELECT count(*) FROM ix_tgt WHERE id BETWEEN 100 AND 199;")"
	[ "$(grep -ci 'Index.*Scan' <<<"$_plan" || true)" -ne 0 ] && echo yes || echo no
}
seq_count() {  # force a sequential scan
	q "SET enable_indexscan = off; SET enable_bitmapscan = off;
	   SET enable_indexonlyscan = off;
	   SELECT count(*) FROM ix_tgt WHERE id BETWEEN 100 AND 199;" | tail -1
}

check "the index-scan check really uses the index" "$(idx_plan_is_index_scan)" "yes"
check "import into an indexed table: both scans agree" "$(idx_count)" "$(seq_count)"
check "import into an indexed table: the rows are there" "$(seq_count)" "100"
check "import into an indexed table: a point lookup finds its row" \
	"$(q "$IDX_SETUP
	      SELECT count(*) FROM ix_tgt WHERE id = 2222;" | tail -1)" "1"

# A unique index must police the second import rather than take it.
psql_run "CREATE TABLE ix_uq (id int, v text) USING pgcolumnar;"
psql_run "CREATE UNIQUE INDEX ix_uq_id ON ix_uq (id);"
psql_run "SELECT pgcolumnar.import_parquet('ix_uq', '$IXFILE');"
expect_error "importing the same keys twice raises unique_violation" \
	"SELECT pgcolumnar.import_parquet('ix_uq', '$IXFILE');" \
	"23505: duplicate key value violates unique constraint \"ix_uq_id\""
check "the failed second import left the row count alone" \
	"$(q 'SELECT count(*) FROM ix_uq;')" "3000"

# A partial index must receive only the rows its predicate covers.
psql_run "CREATE TABLE ix_part (id int, v text) USING pgcolumnar;"
psql_run "CREATE INDEX ix_part_id ON ix_part (id) WHERE id <= 500;"
psql_run "SELECT pgcolumnar.import_parquet('ix_part', '$IXFILE');"
check "partial index covers its rows after import" \
	"$(q "$IDX_SETUP
	      SELECT count(*) FROM ix_part WHERE id BETWEEN 100 AND 199;" | tail -1)" "100"

# ---- a PARTITIONED columnar parent must be refused, not segfault (#1263) -----
#
# import_parquet never asks whether the relation is columnar. Every other
# regclass entry point resolves PgColumnarIsColumnarRelation; the file holding
# this one uses it zero times, so it was not among #1259's 31 call sites and
# #1261's predicate fix cannot reach it. Handed a partitioned parent -- relam
# pgcolumnar, relfilenode 0 -- it dereferences its way to SIGSEGV. Measured on
# main 00d3529c: signal 11, and on a build WITHOUT asserts too, so unlike
# #1259's family this takes the cluster down on a production build rather than
# returning a wrong answer.
#
# THE FILE MUST EXIST BEFORE THE CALL. A sweep that reused one fixture across
# entry points recorded this as "survived rc=1", because export had been
# refused on the parent and the import failed at the OPEN before reaching the
# crash. An arm that skips the export step passes against the unfixed build.
#
# AND "IS REFUSED" IS NOT THE PROPERTY. A crashed connection also returns
# non-zero, so expect_error alone is satisfied by the bug itself. The liveness
# check from a fresh backend is what separates a refusal from an abort.
# PG17 IS THE FLOOR AND EVERY ARM BELOW IS VACUOUS WITHOUT IT (#1264).
# PostgreSQL 15 and 16 refuse an access method on a partitioned table outright,
# so `ALTER TABLE ... SET ACCESS METHOD pgcolumnar` does nothing there and the
# fixture never exists. Measured on 15.18: the ALTER is refused and relam comes
# back empty. Every arm then fails on a correct build -- which is what the
# 2026-09-25 nightly showed on `suites (PG 15, x86_64)` and `(PG 16, x86_64)`,
# while the per-PR gate runs only 17 and 18 and was green.
#
# The same floor and the same reason as inheritance.sh's arms (#1261). Skipped
# BY NAME rather than left out, so a reader sees which properties were not
# measured on this major instead of a shorter list.
if [ "${PGC_MAJOR:-0}" -lt 17 ]; then
	for _pq_arm in \
		"premise: the parent is partitioned and carries the columnar access method" \
		"premise: so it has no storage of its own" \
		"premise: a parquet file exists, so the import reaches the relation" \
		"control: importing that file into the LEAF still works" \
		"control: a HEAP target still imports, so the guard is about storage" \
		"importing into the partitioned parent is refused" \
		"and the cluster is still up, so the refusal was not an abort"; do
		check_skip "$_pq_arm" \
			"SKIP  $_pq_arm (a partitioned table cannot carry an access method before PG17; this server is ${PGC_MAJOR:-unknown})" \
			"partitioned relam needs PG17+"
	done
else
	psql_run "DROP TABLE IF EXISTS pq_parent CASCADE;
		CREATE TABLE pq_parent (id int, v text) PARTITION BY RANGE (id);
		ALTER TABLE pq_parent SET ACCESS METHOD pgcolumnar;
		CREATE TABLE pq_leaf PARTITION OF pq_parent FOR VALUES FROM (0) TO (100);
		INSERT INTO pq_parent SELECT g, 'r' || g FROM generate_series(0, 49) g;"

	check "premise: the parent is partitioned and carries the columnar access method" \
		"$(q "SELECT c.relkind::text || am.amname::text
		      FROM pg_class c JOIN pg_am am ON am.oid = c.relam
		      WHERE c.relname = 'pq_parent';")" "ppgcolumnar"
	check_num "premise: so it has no storage of its own" \
		"$(q "SELECT relfilenode FROM pg_class WHERE relname = 'pq_parent';")" "0"

	PQFILE="$PGC_WORKDIR/pq_leaf.parquet"
	psql_run "SELECT pgcolumnar.export_parquet('pq_leaf', '$PQFILE');" >/dev/null 2>&1
	check "premise: a parquet file exists, so the import reaches the relation" \
		"$([ -s "$PQFILE" ] && echo yes || echo no)" "yes"

	# TWO CONTROLS, and the HEAP one is the reason this guard is about storage and
	# not about being columnar. import_parquet deliberately accepts a heap target --
	# native_parquet_units imports into a plain `CREATE TABLE imp_ms (t timestamp)`
	# -- which is where it differs from import_arrow. A first version of this fix
	# guarded on PgColumnarIsColumnarRelation, rejected heap targets with 42809 and
	# reddened four suites; the arm set at the time had a columnar control and no
	# heap one, so it could not see that.
	check_num "control: importing that file into the LEAF still works" \
		"$(q "SELECT pgcolumnar.import_parquet('pq_leaf', '$PQFILE');")" "50"

	psql_run "DROP TABLE IF EXISTS pq_heap;
		CREATE TABLE pq_heap (id int, v text);"
	check_num "control: a HEAP target still imports, so the guard is about storage" \
		"$(q "SELECT pgcolumnar.import_parquet('pq_heap', '$PQFILE');")" "50"

	# A REFUSAL IS 42809, AND THE CRASH IS READ FROM THE SERVER LOG (#1341). With
	# the guard removed the import SIGSEGVs, and "is refused" passed on the crash,
	# since a dropped connection is an error too; only the liveness check went red,
	# and only because it reached the server before crash recovery finished. A
	# check that connects after recovery reads a live cluster.
	pq_crashes() {
		# a number, or nothing when the log can't be read: grep -c prints 0 itself when
		# nothing matches (and exits 1), but nothing at all for a file it cannot open,
		# and a blind count must not read as "no crashes"
		local _n
		_n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
		case "$_n" in '' | *[!0-9]*) ;; *) echo "$_n" ;; esac
	}
	pq_crashes_since() {	# pq_crashes_since BEFORE -> "N backend crashes", or why it can't count
		local _now; _now="$(pq_crashes)"
		if [[ "$1" =~ ^[0-9]+$ && "$_now" =~ ^[0-9]+$ ]]; then
			echo "$(( _now - $1 )) backend crashes"
		else
			echo "crash count unreadable"
		fi
	}
	pq_crashes0="$(pq_crashes)"
	pq_out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAtX -v VERBOSITY=verbose -c "SELECT pgcolumnar.import_parquet('pq_parent', '$PQFILE');" 2>&1)" \
		&& pq_state=accepted \
		|| pq_state="$(sed -nE 's/^ERROR:  ([0-9A-Z]{5}): .*/\1/p' <<<"$pq_out" | head -1 | grep . \
			|| echo "no SQLSTATE ($(head -1 <<<"$pq_out"))")"
	check "importing into the partitioned parent is refused" "$pq_state" "42809"
	# `q`, not `psql_run`: psql_run runs -q with no -At and prints nothing, so this
	# arm returned empty on a LIVE cluster and could never pass. It read as a
	# correct red against the unfixed build and would have stayed red against the
	# fix -- a discriminator that discriminates nothing.
	check "and the cluster is still up, so the refusal was not an abort" \
		"$(q "SELECT 1;")|$(pq_crashes_since "$pq_crashes0")" "1|0 backend crashes"
fi

# ---- an import into a table with a projection keeps the server up (#2092) ----
# The import writes the projection's rows when the statement ends. The import is
# a SELECT, so its statement ends in portal cleanup, where no snapshot is active.
# The flush then read the options catalog with a snapshot nobody had registered.
# An assert build aborted on the first catalog row the read examined, and the
# postmaster restarted every backend. Any table's options row is enough, so the
# check gives one to a neighbour table first. Without it, the case without
# set_options passed on main's code, because it ran before any case had called
# set_options. The matrix crosses projection with set_options, one table per
# case. The crash count comes from the server log, not from timing.
pqp_crashes() {	# a number, or nothing when the log can't be read
	local _n
	_n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$_n" in '' | *[!0-9]*) ;; *) echo "$_n" ;; esac
}
pqp_case() {	# pqp_case OPT PROJ -> "oOPTpPROJ:imported/rows/projection rows"
	local t="pqp_o$1p$2" f out got i
	f="$PGC_WORKDIR/$t.parquet"
	psql_run "CREATE TABLE $t (id bigint, c int) USING pgcolumnar;
		INSERT INTO $t SELECT g, g % 10 FROM generate_series(1, 1000) g;"
	[ "$1" = 1 ] && psql_run "SELECT pgcolumnar.set_options('$t', compression => 'zstd');" >/dev/null
	[ "$2" = 1 ] && psql_run "SELECT pgcolumnar.add_projection('$t', 'p', columns => ARRAY['c','id'], sort_key => ARRAY['c']);" >/dev/null
	q "SELECT pgcolumnar.export_parquet('$t', '$f');" >/dev/null
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAtX -v VERBOSITY=verbose -c "SELECT pgcolumnar.import_parquet('$t', '$f');" 2>&1)"
	case "$out" in
		*ERROR:*) got="$(sed -nE 's/^ERROR:  ([0-9A-Z]{5}): .*/\1/p' <<<"$out" | head -1)" ;;
		*[!0-9]*|'') got="lost connection" ;;
		*) got="$out" ;;
	esac
	# after a crash the server needs a moment of recovery before it answers
	for i in $(seq 1 60); do [ "$(q 'SELECT 1;')" = 1 ] && break; sleep 1; done
	printf 'o%sp%s:%s/%s/%s' "$1" "$2" "$got" "$(q "SELECT count(*) FROM $t;")" \
		"$([ "$2" = 1 ] && q "SELECT count(*) FROM pgcolumnar.read_projection('$t', 'p');" || echo -)"
}
psql_run "CREATE TABLE pqp_neighbour (id int) USING pgcolumnar;
	SELECT pgcolumnar.set_options('pqp_neighbour', compression => 'zstd');" >/dev/null
_pqp_c0="$(pqp_crashes)"
_pqp_got="$(pqp_case 0 0) $(pqp_case 0 1) $(pqp_case 1 0) $(pqp_case 1 1)"
_pqp_now="$(pqp_crashes)"
if [[ "$_pqp_c0" =~ ^[0-9]+$ && "$_pqp_now" =~ ^[0-9]+$ ]]; then
	_pqp_got="$_pqp_got | $(( _pqp_now - _pqp_c0 )) backend crashes"
else
	_pqp_got="$_pqp_got | crash count unreadable"
fi
check "import_parquet into a table with a projection, with or without set_options, keeps the server up and fills the projection (#2092)" \
	"$_pqp_got" \
	"o0p0:1000/2000/- o0p1:1000/2000/2000 o1p0:1000/2000/- o1p1:1000/2000/2000 | 0 backend crashes"

pgc_summary
