#!/usr/bin/env bash
#
# pgColumnar Parquet export suite (gap 27, piece 2).
#
# pgcolumnar.export_parquet(rel, path) writes a Parquet file. This suite exports a
# mixed-type columnar table (NULLs, boundary integers, NaN/Inf floats,
# empty/unicode text, bytea) that mirrors a heap table, reads it back, and
# asserts every value equals the heap oracle. pyarrow provides exact typed
# values for the comparison; if the DuckDB CLI is present it is used as a second
# independent reader (row counts, a non-null count and a decimal), and without it
# those four checks are skipped by name. Also covers multiple row groups, an
# empty table, and error cases.
#
# Requires pyarrow (python3-pyarrow); if it is not importable the suite skips
# with a note.
#
# Usage:  test/parquet_export.sh [PG_CONFIG]
#
# Written fresh for pgColumnar; it does not reuse any upstream test file.

set -uo pipefail

. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

if ! python3 -c 'import pyarrow.parquet' 2>/dev/null; then
	pgc_skip pyarrow "pyarrow not available; skipping Parquet export verification"
fi

# expect_refusal NAME SQL MESSAGE -- SQL must fail with MESSAGE in its error. Any
# error used to count, so a backend crash or an unrelated failure passed as the
# refusal (#1341): with the columnar check removed, exporting a heap failed for
# another reason, and with the type check removed the backend aborted, and both
# passed. psql's exit status says whether it failed; the message says why.
expect_refusal() {
	local name="$1" sql="$2" msg="$3" out got
	if out="$(psql_run "$sql" 2>&1)"; then
		got="succeeded"
	elif grep -qF -- "$msg" <<<"$out"; then
		got="refused: $msg"
	else
		got="other error: $(head -n1 <<<"$out")"
	fi
	check "$name" "$got" "refused: $msg"
}

# duckdb_skip NAME -- without the duckdb CLI, record the DuckDB check NAME as
# skipped, by name. The four checks used to be left out without a word, so a run
# without DuckDB counted four checks fewer and said nothing (#1341). The twin
# declines the same four by the same names. A skip, not check_unrunnable: the
# suites job installs no DuckDB CLI, and an unrunnable check makes the suite
# INCOMPLETE, which fails its major there. CI holds the four in the twin instead,
# where PGC_REQUIRE names duckdb and turns a decline into a failure.
duckdb_skip() {
	check_skip "$1" "SKIP  $1 (the duckdb CLI is not installed)" "duckdb CLI not installed"
}

PARQUET="$PGC_WORKDIR/t.parquet"
PGCSV="$PGC_WORKDIR/pg.csv"

# > PARQUET_ROWGROUP_ROWS (65536) rows to force multiple row groups, plus
# explicit edge-case rows.
make_pair "id int, a int2, b int4, c int8, d float4, e float8, f bool, g text, h bytea"
load_pair "
  SELECT s AS id, (s%30000-15000)::int2, s*2, s::int8*1000,
         (s::float4/3), (s::float8/7), (s%2=0), 'r'||s,
         decode(lpad(to_hex(s),6,'0'),'hex')
  FROM generate_series(1,80000) s
  UNION ALL VALUES
   (100001, NULL::int2, NULL::int4, NULL::int8, NULL::float4, NULL::float8, NULL::bool, NULL::text, NULL::bytea),
   (100002, (-32768)::int2, (-2147483648)::int4, (-9223372036854775808)::int8, '-Infinity'::float4, 'NaN'::float8, false, ''::text, '\\x'::bytea),
   (100003, (32767)::int2, (2147483647)::int4, (9223372036854775807)::int8, 'Infinity'::float4, (3.14)::float8, true, 'unicode q'::text, '\\x00ff10'::bytea)
"

echo "-- export and verify against heap oracle via pyarrow"
rows_written="$(q "SELECT pgcolumnar.export_parquet('t_col', '$PARQUET');")"
check "export_parquet rows written" "$rows_written" "80003"

psql_run "COPY (SELECT id, a, b, c, (d::float8), e, f, g, encode(h,'hex')
                FROM t_heap ORDER BY id)
          TO '$PGCSV' WITH (FORMAT csv, NULL E'\\\\N')"

pyres="$(python3 - "$PARQUET" "$PGCSV" <<'PY'
import sys, csv, math
import pyarrow.parquet as pq
tbl = pq.read_table(sys.argv[1])
cols=['id','a','b','c','d','e','f','g','h']
if tbl.schema.names != cols:
    print("SCHEMA_NAMES_MISMATCH"); sys.exit(0)
ad=tbl.to_pydict()
ar={}
for i in range(tbl.num_rows):
    row=tuple(ad[c][i] for c in cols); ar[row[0]]=row
def pf(x): return None if x==r'\N' else float(x)
pg={}
for r in csv.reader(open(sys.argv[2],newline='')):
    i,a,b,c,d,e,fb,g,h=r
    pg[int(i)]=(int(i),None if a==r'\N' else int(a),None if b==r'\N' else int(b),
        None if c==r'\N' else int(c),pf(d),pf(e),None if fb==r'\N' else (fb=='t'),
        None if g==r'\N' else g,None if h==r'\N' else bytes.fromhex(h))
def feq(x,y):
    if isinstance(x,float) or isinstance(y,float):
        if x is None or y is None: return x is y
        if math.isnan(x) and math.isnan(y): return True
        return x==y
    return x==y
# The ids the generator wrote, so that two empty readings cannot agree (#1341).
ids=set(range(1,80001))|{100001,100002,100003}
# And the file's own row count: rows are compared by id, so a row written twice
# would otherwise collapse into one.
if set(pg)!=ids or set(ar)!=ids or tbl.num_rows!=len(ids):
    print("ROWS heap %d parquet %d, not the generator's 80003"%(len(pg),tbl.num_rows)); sys.exit(0)
ok = all(all(feq(a,b) for a,b in zip(ar[k],pg[k])) for k in pg)
print("MATCH" if ok else "MISMATCH")
PY
)"
check "parquet values match heap oracle" "$pyres" "MATCH"

sch="$(python3 - "$PARQUET" <<'PY'
import sys, pyarrow.parquet as pq
s=pq.read_table(sys.argv[1]).schema
print(",".join(f"{f.name}:{f.type}" for f in s))
PY
)"
check "parquet schema" "$sch" "id:int32,a:int16,b:int32,c:int64,d:float,e:double,f:bool,g:string,h:binary"

# DuckDB as a second, independent reader.
if command -v duckdb >/dev/null 2>&1; then
	dcount="$(duckdb -noheader -list -c "SELECT count(*) FROM read_parquet('$PARQUET');" 2>/dev/null | tr -d '[:space:]')"
	check "duckdb row count" "$dcount" "80003"
	dsum_d="$(duckdb -noheader -list -c "SELECT count(b) FROM read_parquet('$PARQUET');" 2>/dev/null | tr -d '[:space:]')"
	# The generator's count, 80000 rows plus the two edge rows with a b: t_col is
	# the table under test, so its own count agreed with whatever it lost, and with
	# an empty read on both sides (#1341).
	check_num "duckdb non-null count(b)" "$dsum_d" "80002"
else
	duckdb_skip "duckdb row count"
	duckdb_skip "duckdb non-null count(b)"
fi

# Empty table.
echo "-- empty table"
psql_run "CREATE TABLE t_empty (a int, b text) USING pgcolumnar;"
n0="$(q "SELECT pgcolumnar.export_parquet('t_empty', '$PGC_WORKDIR/e.parquet');")"
check "empty export rows written" "$n0" "0"
er="$(python3 - "$PGC_WORKDIR/e.parquet" <<'PY'
import sys, pyarrow.parquet as pq
t=pq.read_table(sys.argv[1]); print(t.num_rows, ",".join(t.schema.names))
PY
)"
check "empty parquet readable" "$er" "0 a,b"

# Errors.
echo "-- argument validation"
expect_refusal "reject non-columnar table" "SELECT pgcolumnar.export_parquet('t_heap', '$PGC_WORKDIR/x.parquet');" \
	"is not a columnar table"
psql_run "CREATE TABLE t_un (a int, p point) USING pgcolumnar;"
psql_run "INSERT INTO t_un VALUES (1, '(1,2)');"
expect_refusal "reject unsupported type" "SELECT pgcolumnar.export_parquet('t_un', '$PGC_WORKDIR/x.parquet');" \
	'column "p" has type point, which columnar parquet export does not support'

# ---------------------------------------------------------------------------
# Extended type coverage: date, time, timestamp(+tz), uuid, numeric(p,s) as
# DECIMAL, unconstrained numeric as text, json, jsonb. Verified against a heap
# oracle rendered to the canonical form each type maps to. Parquet's
# TIMESTAMP_MICROS is UTC-normalized, so timestamps are compared by their raw
# microsecond value rather than by schema. Row 4 holds the last date, the first
# timestamp, the last microsecond of 1969 as a timestamptz, the lowest numeric(20,4),
# and a NaN in the unconstrained numeric, which is text.
# An infinite date or timestamp and a DECIMAL NaN are refused (#2078, below); they
# used to sit in row 4 and export as null.
# ---------------------------------------------------------------------------
echo "-- extended type coverage"
EXT="$PGC_WORKDIR/ext.parquet"
EXTCSV="$PGC_WORKDIR/ext.csv"
psql_run "CREATE TABLE t_ext_heap (id int, dt date, tm time, ts timestamp,
          tz timestamptz, u uuid, num numeric(20,4), numun numeric,
          j json, jb jsonb);"
psql_run "CREATE TABLE t_ext_col (LIKE t_ext_heap) USING pgcolumnar;"
psql_run "INSERT INTO t_ext_heap VALUES
  (1,'2021-03-04','12:34:56.789012','2021-03-04 12:34:56.789012',
     '2021-03-04 12:34:56.789012+00','11111111-2222-3333-4444-555555555555',
     12345.6789, 9999999999999999.1234, '{\"a\": 1}', '{\"b\": 2}'),
  (2,'1970-01-01','00:00:00','2000-01-01 00:00:00','2000-01-01 00:00:00+00',
     '00000000-0000-0000-0000-000000000000', -0.0001, -1234567890.5,
     '[1, 2, 3]', '[3, 2, 1]'),
  (3, NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
  (4,'5874897-12-31','23:59:59.999999','4714-11-24 00:00:00 BC',
     '1969-12-31 23:59:59.999999+00', 'ffffffff-ffff-ffff-ffff-ffffffffffff',
     -9999999999999999.9999, 'NaN', 'null', 'true');"
psql_run "INSERT INTO t_ext_col SELECT * FROM t_ext_heap;"

extrows="$(q "SELECT pgcolumnar.export_parquet('t_ext_col', '$EXT');")"
check "extended export rows written" "$extrows" "4"

psql_run "COPY (SELECT id,
    CASE WHEN dt IS NULL THEN NULL
         ELSE (dt - DATE '1970-01-01') END,
    CASE WHEN tm IS NULL THEN NULL
         ELSE (extract(epoch from tm)*1000000)::bigint END,
    CASE WHEN ts IS NULL THEN NULL
         ELSE (extract(epoch from ts)*1000000)::bigint END,
    CASE WHEN tz IS NULL THEN NULL
         ELSE (extract(epoch from tz)*1000000)::bigint END,
    CASE WHEN u IS NULL THEN NULL ELSE replace(u::text,'-','') END,
    CASE WHEN num IS NULL THEN NULL ELSE num::text END,
    CASE WHEN numun IS NULL THEN NULL ELSE numun::text END,
    j::text, jb::text
   FROM t_ext_heap ORDER BY id)
   TO '$EXTCSV' WITH (FORMAT csv, NULL E'\\\\N')"

extres="$(python3 - "$EXT" "$EXTCSV" <<'PY'
import sys, csv
import pyarrow as pa, pyarrow.parquet as pq
t = pq.read_table(sys.argv[1])
def col(n): return t.column(n)
def i(n): return col(n).cast(pa.int64()).to_pylist()
ids = col('id').to_pylist()
dt = col('dt').cast(pa.int32()).to_pylist()   # date32 casts to int32, not int64
tm = i('tm'); ts = i('ts'); tz = i('tz')
u  = [None if v is None else v.hex() for v in col('u').to_pylist()]
num= [None if v is None else str(v) for v in col('num').to_pylist()]
nun= [None if v is None else str(v) for v in col('numun').to_pylist()]
j  = col('j').to_pylist(); jb = col('jb').to_pylist()
ar = {}
for k in range(t.num_rows):
    ar[ids[k]] = (ids[k], dt[k], tm[k], ts[k], tz[k], u[k], num[k], nun[k], j[k], jb[k])
def N(x): return None if x==r'\N' else x
def I(x): return None if x==r'\N' else int(x)
pg = {}
for r in csv.reader(open(sys.argv[2],newline='')):
    pg[int(r[0])] = (int(r[0]), I(r[1]), I(r[2]), I(r[3]), I(r[4]),
                     N(r[5]), N(r[6]), N(r[7]), N(r[8]), N(r[9]))
# The ids the INSERT wrote, so that two empty readings cannot agree (#1341).
if set(pg)!={1,2,3,4} or set(ar)!={1,2,3,4} or t.num_rows!=4:
    print("ROWS heap %r parquet %r, not ids 1..4"%(sorted(pg),ids)); sys.exit(0)
print("MATCH" if ar==pg else "MISMATCH %r %r"%(ar,pg))
PY
)"
check "extended values match heap oracle" "$extres" "MATCH"

# Key type mappings visible in the Parquet schema.
exttypes="$(python3 - "$EXT" <<'PY'
import sys, pyarrow.parquet as pq
s=pq.read_table(sys.argv[1]).schema
d=dict((f.name,str(f.type)) for f in s)
print("%s|%s|%s|%s" % (d['dt'], d['tm'], d['u'], d['num']))
PY
)"
check "extended parquet types" "$exttypes" \
"date32[day]|time64[us]|fixed_size_binary[16]|decimal128(20, 4)"

if command -v duckdb >/dev/null 2>&1; then
	dnum="$(duckdb -noheader -list -c "SELECT num FROM read_parquet('$EXT') WHERE id=1;" 2>/dev/null | tr -d '[:space:]')"
	check "duckdb reads decimal" "$dnum" "12345.6789"
	dext="$(duckdb -noheader -list -c "SELECT count(*) FROM read_parquet('$EXT');" 2>/dev/null | tr -d '[:space:]')"
	check "duckdb extended row count" "$dext" "4"
else
	duckdb_skip "duckdb reads decimal"
	duckdb_skip "duckdb extended row count"
fi

# ---- row groups are cut by bytes as well as by rows (#1811) ------------------------
# The writer buffers each column of a row group in one allocation, and PostgreSQL caps
# one allocation at 1 GiB. Groups were cut every 65536 rows only, so a table with more
# than 1 GiB of one column in a group failed with a raw string-buffer error.
# pgcolumnar.export_group_bytes is the byte cap; lowering it shows the cut at small
# scale. Each row buffers 10010 bytes (id: 4 + 1 level byte; s: 4-byte length + 10000 +
# 1 level byte), and the writer starts a new group before a row that would take the
# group past 65536. So 40 rows go into groups of 6, 6, 6, 6, 6, 6 and 4.
BYTESPQ="$PGC_WORKDIR/bytes.parquet"
BYTES_DIGEST="SELECT string_agg(id || ':' || length(s) || ':' || md5(s), ' ' ORDER BY id) FROM pq_bytes"
psql_run "CREATE TABLE pq_bytes (id int, s text) USING pgcolumnar;
          INSERT INTO pq_bytes SELECT g, repeat(chr(64 + g % 26), 10000) FROM generate_series(1, 40) g;"
# The SET and the export go as two commands, so the export runs even where the setting
# is unknown, and the reading is the file it wrote.
pq_bytes_rows="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At \
	-c "SET pgcolumnar.export_group_bytes = 65536" -c "SELECT pgcolumnar.export_parquet('pq_bytes', '$BYTESPQ')" 2>/dev/null | tail -1)"
pq_groups() {	# pq_groups FILE -> "rows|n1,n2,..." (rows per row group), or the read failure
	python3 - "$1" <<'PY'
import sys, pyarrow.parquet as pq
try:
    md = pq.ParquetFile(sys.argv[1]).metadata
    print("%d|%s" % (md.num_rows, ",".join(str(md.row_group(i).num_rows) for i in range(md.num_row_groups))))
except Exception as e:
    print("unreadable: %s" % e)
PY
}
pq_digest() {	# pq_digest FILE -> "id:length:md5 ..." by id, as BYTES_DIGEST reads the table
	python3 - "$1" <<'PY'
import sys, hashlib, pyarrow.parquet as pq
try:
    t = pq.read_table(sys.argv[1]).to_pydict()
    rows = sorted(zip(t["id"], t["s"]))
    print(" ".join("%d:%d:%s" % (i, len(s), hashlib.md5(s.encode()).hexdigest()) for i, s in rows))
except Exception as e:
    print("unreadable: %s" % e)
PY
}
check "a row group is cut at the byte cap: 40 rows of 10000 bytes under a 65536-byte cap make groups of 6,6,6,6,6,6,4" \
	"$pq_bytes_rows|$(pq_groups "$BYTESPQ")" "40|40|6,6,6,6,6,6,4"
check "and the byte-cut file reads back every row exactly, by id, length and md5" \
	"$(pq_digest "$BYTESPQ")" "$(q "$BYTES_DIGEST")"
# The cut counts the bytes the writer buffers for a row, not the bytes PostgreSQL stores
# (#1843 review). Under a 1024-byte cap: an int4 buffers 4 bytes and a level byte, so a
# group holds 204 rows (1020 bytes), not 205 (1025). An unconstrained numeric is written
# as text: 1e1000 stores in a few bytes but buffers 1006 (a 4-byte length, 1001 digits
# and a level byte), so each row is a group of its own. A numeric[] of three 1e300
# buffers 921 bytes (each element: 301 digits, a length and two level bytes).
pq_cut() {	# pq_cut TABLE FILE CAP -> "rows|rows|n1,n2,..." for the export under CAP
	local n
	n="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At \
		-c "SET pgcolumnar.export_group_bytes = $3" -c "SELECT pgcolumnar.export_parquet('$1', '$2')" 2>&1 | tail -1)"
	echo "$n|$(pq_groups "$2")"
}
psql_run "CREATE TABLE pq_w4 (id int) USING pgcolumnar;
          INSERT INTO pq_w4 SELECT g FROM generate_series(1, 1000) g;
          CREATE TABLE pq_wnum (n numeric) USING pgcolumnar;
          INSERT INTO pq_wnum SELECT 1e1000 FROM generate_series(1, 10);
          CREATE TABLE pq_wlist (a numeric[]) USING pgcolumnar;
          INSERT INTO pq_wlist SELECT ARRAY[1e300, 1e300, 1e300] FROM generate_series(1, 10);"
check "the byte cut counts an int4's level byte: 1000 int4 rows under a 1024-byte cap make groups of 204,204,204,204,184" \
	"$(pq_cut pq_w4 "$PGC_WORKDIR/w4.parquet" 1024)" "1000|1000|204,204,204,204,184"
check "the byte cut counts a numeric's text form: 10 rows of 1e1000 under a 1024-byte cap make 10 groups of 1" \
	"$(pq_cut pq_wnum "$PGC_WORKDIR/wnum.parquet" 1024)" "10|10|1,1,1,1,1,1,1,1,1,1"
check "the byte cut counts a list's elements as written: 10 rows of three 1e300 under a 1024-byte cap make 10 groups of 1" \
	"$(pq_cut pq_wlist "$PGC_WORKDIR/wlist.parquet" 1024)" "10|10|1,1,1,1,1,1,1,1,1,1"

# An int2 is written as a 4-byte INT32, so it buffers 4 bytes and a level byte, as an
# int4 does: 204 rows to a 1024-byte group, not 341.
psql_run "CREATE TABLE pq_w2 (id int2) USING pgcolumnar;
          INSERT INTO pq_w2 SELECT g FROM generate_series(1, 1000) g;"
check "the byte cut counts an int2 as the INT32 it is written as: 1000 int2 rows under a 1024-byte cap make groups of 204,204,204,204,184" \
	"$(pq_cut pq_w2 "$PGC_WORKDIR/w2.parquet" 1024)" "1000|1000|204,204,204,204,184"
# The incoming row's estimate must count every column shape, or a large row joins a
# nearly full group and takes it past the cap (#1843 review, second round). Under a
# 65536-byte cap: a composite of one 10000-byte text buffers its field's level byte,
# length and bytes, about 10 KB, so 40 rows make groups of 6,6,6,6,6,6,4. A text[] of
# two 5000-byte texts buffers each element's two level bytes, length and bytes, also
# 6,6,6,6,6,6,4. An int[] of 2000 elements buffers 2000 x (2 level bytes + 4) = 12000
# bytes, so groups of 5.
psql_run "CREATE TYPE pq_rec AS (t text);
          CREATE TABLE pq_wst (id int, r pq_rec) USING pgcolumnar;
          INSERT INTO pq_wst SELECT g, ROW(repeat('x', 10000))::pq_rec FROM generate_series(1, 40) g;
          CREATE TABLE pq_wtl (id int, a text[]) USING pgcolumnar;
          INSERT INTO pq_wtl SELECT g, ARRAY[repeat('x', 5000), repeat('y', 5000)] FROM generate_series(1, 40) g;
          CREATE TABLE pq_wil (id int, a int[]) USING pgcolumnar;
          INSERT INTO pq_wil SELECT g, array_fill(7, ARRAY[2000]) FROM generate_series(1, 40) g;"
check "the byte cut counts a composite's fields as written: 40 rows of a 10000-byte text field under a 65536-byte cap make groups of 6,6,6,6,6,6,4" \
	"$(pq_cut pq_wst "$PGC_WORKDIR/wst.parquet" 65536)" "40|40|6,6,6,6,6,6,4"
check "the byte cut counts a text list's elements as written: 40 rows of two 5000-byte texts under a 65536-byte cap make groups of 6,6,6,6,6,6,4" \
	"$(pq_cut pq_wtl "$PGC_WORKDIR/wtl.parquet" 65536)" "40|40|6,6,6,6,6,6,4"
check "the byte cut counts an int list's elements as written: 40 rows of 2000 int4 under a 65536-byte cap make groups of 5,5,5,5,5,5,5,5" \
	"$(pq_cut pq_wil "$PGC_WORKDIR/wil.parquet" 65536)" "40|40|5,5,5,5,5,5,5,5"
# A row larger than the cap goes in a group of its own, and no empty group is written
# before it: 3 rows of a 2000-byte text under a 1024-byte cap make 3 groups of 1.
psql_run "CREATE TABLE pq_wbig (s text) USING pgcolumnar;
          INSERT INTO pq_wbig SELECT repeat('z', 2000) FROM generate_series(1, 3);"
check "a row larger than the byte cap goes in a group of its own: 3 rows of 2000 bytes under a 1024-byte cap make groups of 1,1,1" \
	"$(pq_cut pq_wbig "$PGC_WORKDIR/wbig.parquet" 1024)" "3|3|1,1,1"
# The writer converts a numeric or jsonb to text once, while it counts the row, and
# keeps the text for the append (#1843 review). Each kept text must reach its own
# value: scalars, list elements (with a NULL among them), and a composite's field.
psql_run "CREATE TYPE pq_tpair AS (x numeric, y text);
          CREATE TABLE pq_txt (id int, n numeric, a numeric[], j jsonb, c pq_tpair) USING pgcolumnar;
          INSERT INTO pq_txt SELECT g,
                 CASE WHEN g % 10 = 0 THEN NULL ELSE g::numeric / 7 END,
                 CASE WHEN g % 7 = 0 THEN NULL ELSE ARRAY[g::numeric / 3, NULL, g * 1e20] END,
                 jsonb_build_object('k', g, 'v', g::numeric / 9),
                 ROW(g::numeric / 11, 't' || g)::pq_tpair
            FROM generate_series(1, 300) g;"
TXT_DIGEST="SELECT string_agg(id || '|' || coalesce(n::text, 'NULL') || '|' || coalesce(array_to_string(a, ',', 'N'), 'NULL')
                   || '|' || j::text || '|' || (c).x::text || '|' || (c).y, ' ' ORDER BY id) FROM pq_txt"
pq_txt_rows="$(q "SELECT pgcolumnar.export_parquet('pq_txt', '$PGC_WORKDIR/txt.parquet')")"
pq_txt_read="$(python3 - "$PGC_WORKDIR/txt.parquet" <<'PY'
import sys
try:
    import pyarrow.parquet as pq
    t = pq.read_table(sys.argv[1]).to_pydict()
    def arr(v):
        return "NULL" if v is None else ",".join("N" if e is None else e for e in v)
    print(" ".join("%d|%s|%s|%s|%s|%s" % (i, "NULL" if n is None else n, arr(a), j, c["x"], c["y"])
                   for i, n, a, j, c in sorted(zip(t["id"], t["n"], t["a"], t["j"], t["c"]))))
except Exception as e:
    print("unreadable: %s" % e)
PY
)"
check "every numeric and jsonb text reaches its own value: 300 rows of numeric, numeric[], jsonb and a composite read back from the file as PostgreSQL prints them" \
	"$pq_txt_rows|$pq_txt_read" "300|$(q "$TXT_DIGEST")"
check "export_group_bytes refuses a value above its 256 MiB maximum" \
	"$(out="$(psql_run "SET pgcolumnar.export_group_bytes = 268435457" 2>&1)"; e="$(sed -n 's/^ERROR: *//p' <<<"$out" | head -1)"; echo "${e:-accepted}")" \
	'268435457 is outside the valid range for parameter "pgcolumnar.export_group_bytes" (1024 .. 268435456)'

# ---- a table with dropped columns exports its live columns (#2076) -----------------
# A dropped column stays in the tuple descriptor, marked attisdropped. The writer
# refused any such table ("does not support dropped columns"), so a table that had
# ever lost a column could not be exported or tiered. The table below loses a middle
# column and its last column, with rows written before and after the drops; each
# export must hold the live columns a, c, d, in order, and every row.
# qerr SQL -> the value, or the ERROR line when the statement fails
qerr() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -At -c "$1" 2>&1)" || { grep -m1 '^ERROR' <<<"$out" || echo "failed: $out"; return; }
	echo "$out"
}
# pq_live PATH -> "columns|rows|md5 of a:c:d ..." read with pyarrow from a file or a
# directory, in the form DROP_DIGEST reads the table
pq_live() {
	python3 - "$1" <<'PY'
import sys, hashlib
try:
    import pyarrow.parquet as pq
    t = pq.read_table(sys.argv[1])
    d = t.to_pydict()
    rows = sorted(zip(d["a"], d["c"], d["d"]))
    s = " ".join("%d:%s:%d" % (a, "N" if c is None else c, dd) for a, c, dd in rows)
    print("%s|%d|%s" % (",".join(t.schema.names), t.num_rows, hashlib.md5(s.encode()).hexdigest()))
except Exception as e:
    print("unreadable: %s" % e)
PY
}
psql_run "CREATE TABLE pq_drop (a int, junk int, c text, d int8, tail text) USING pgcolumnar;
          INSERT INTO pq_drop SELECT g, -g, CASE WHEN g % 9 = 0 THEN NULL ELSE 'v' || g END, g * 1000, 'x'
            FROM generate_series(1, 150) g;
          ALTER TABLE pq_drop DROP COLUMN junk;
          ALTER TABLE pq_drop DROP COLUMN tail;
          INSERT INTO pq_drop SELECT g, 'w' || g, g * 1000 FROM generate_series(151, 200) g;"
DROP_DIGEST="SELECT 'a,c,d|' || count(*) || '|' || md5(string_agg(a || ':' || coalesce(c, 'N') || ':' || d, ' ' ORDER BY a)) FROM pq_drop"
drop_want="$(q "$DROP_DIGEST")"
check "export_parquet writes a table with a dropped middle and last column as its live columns a,c,d, every row" \
	"$(qerr "SELECT pgcolumnar.export_parquet('pq_drop', '$PGC_WORKDIR/drop.parquet')")|$(pq_live "$PGC_WORKDIR/drop.parquet")" \
	"200|$drop_want"
check "parallel_export_parquet writes a table with a dropped middle and last column as its live columns a,c,d, every row" \
	"$(qerr "SELECT pgcolumnar.parallel_export_parquet('pq_drop'::regclass, '$PGC_WORKDIR/drop_par', 2)")|$(pq_live "$PGC_WORKDIR/drop_par")" \
	"200|$drop_want"
# tier_partition exports with export_parquet. A partition prepared on its own, given
# an extra column that is dropped to match the parent, and then attached, is a common
# way to build one.
psql_run "CREATE SERVER pq_drop_srv FOREIGN DATA WRAPPER pgcolumnar_parquet;
          CREATE TABLE pq_dpar (id int, v text) PARTITION BY RANGE (id);
          CREATE TABLE pq_dpar1 (id int, junk int, v text) USING pgcolumnar;
          ALTER TABLE pq_dpar1 DROP COLUMN junk;
          ALTER TABLE pq_dpar ATTACH PARTITION pq_dpar1 FOR VALUES FROM (0) TO (100);
          CREATE TABLE pq_dpar2 PARTITION OF pq_dpar FOR VALUES FROM (100) TO (200) USING pgcolumnar;
          INSERT INTO pq_dpar SELECT g, 'p' || g FROM generate_series(1, 150) g;"
DPAR_DIGEST="SELECT count(*) || '|' || md5(string_agg(id || ':' || v, ' ' ORDER BY id)) FROM pq_dpar"
dpar_want="$(q "$DPAR_DIGEST")"
check "tier_partition moves a partition with a dropped column, and the parent reads back every row" \
	"$(qerr "SELECT pgcolumnar.tier_partition('pq_dpar1', 'pq_drop_srv', '$PGC_WORKDIR/dpar1.parquet')")|$(qerr "$DPAR_DIGEST")" \
	"99|$dpar_want"

# A dropped first column, and composites after the dropped columns (#2143 review,
# second round). The map of live attributes must leave out a dropped attribute 0. The
# leaves of each composite are counted through that map, so each of the 3 composites
# of 20 int fields gets its 20 leaves. pq_dcmp loses its first column and a middle
# one; rows are written before and after the drops. Each field holds a * 100 + its
# number, so a field written in another field's place does not match.
tenf() { local i out="f1 int"; for ((i = 2; i <= 20; i++)); do out+=", f$i int"; done; echo "$out"; }
tenv() { local i out="g * 100 + 1"; for ((i = 2; i <= 20; i++)); do out+=", g * 100 + $i"; done; echo "ROW($out)::pq_ten"; }
# pq_cmp PATH -> "columns|rows|md5 of a:b:t.f1:t2.f10:t3.f20 ..." read with pyarrow, in
# the form CMP_DIGEST reads the table
pq_cmp() {
	python3 - "$1" <<'PY'
import sys, hashlib
try:
    import pyarrow.parquet as pq
    t = pq.read_table(sys.argv[1])
    d = t.to_pydict()
    rows = sorted(zip(d["a"], d["b"], d["t"], d["t2"], d["t3"]), key=lambda r: r[0])
    s = " ".join("%d:%s:%d:%d:%d" % (a, b, x["f1"], y["f10"], z["f20"]) for a, b, x, y, z in rows)
    print("%s|%d|%s" % (",".join(t.schema.names), t.num_rows, hashlib.md5(s.encode()).hexdigest()))
except Exception as e:
    print("unreadable: %s" % e)
PY
}
psql_run "CREATE TYPE pq_ten AS ($(tenf));
          CREATE TABLE pq_dcmp (junk text, a int, junk2 int, b text, t pq_ten, t2 pq_ten, t3 pq_ten) USING pgcolumnar;
          INSERT INTO pq_dcmp SELECT 'j' || g, g, -g, 'b' || g, $(tenv), $(tenv), $(tenv) FROM generate_series(1, 1500) g;
          ALTER TABLE pq_dcmp DROP COLUMN junk;
          ALTER TABLE pq_dcmp DROP COLUMN junk2;
          INSERT INTO pq_dcmp SELECT g, 'b' || g, $(tenv), $(tenv), $(tenv) FROM generate_series(1501, 3000) g;"
CMP_DIGEST="SELECT 'a,b,t,t2,t3|' || count(*) || '|' || md5(string_agg(a || ':' || b || ':' || (t).f1 || ':' || (t2).f10 || ':' || (t3).f20, ' ' ORDER BY a)) FROM pq_dcmp"
cmp_want="$(q "$CMP_DIGEST")"
check "export_parquet writes a table with a dropped first column and composites after it as its live columns a,b,t,t2,t3, every row" \
	"$(qerr "SELECT pgcolumnar.export_parquet('pq_dcmp', '$PGC_WORKDIR/dcmp.parquet')")|$(pq_cmp "$PGC_WORKDIR/dcmp.parquet")" \
	"3000|$cmp_want"
check "parallel_export_parquet writes a table with a dropped first column and composites after it as its live columns a,b,t,t2,t3, every row" \
	"$(qerr "SELECT pgcolumnar.parallel_export_parquet('pq_dcmp'::regclass, '$PGC_WORKDIR/dcmp_par', 2)")|$(pq_cmp "$PGC_WORKDIR/dcmp_par")" \
	"3000|$cmp_want"

# The reader fills one slot per attribute, dropped ones included, so the writer sizes
# its row buffer by every attribute, not by the live ones (#2143 review, second round).
# pq_wdrop keeps 1 live column beside 60 dropped text columns. The first 2000 rows were
# written with text in every dropped column, the next 2000 after the drop.
xcols() { local i out=""; for ((i = 1; i <= 60; i++)); do out+=", x$i text"; done; echo "$out"; }
xvals() { local i out=""; for ((i = 1; i <= 60; i++)); do out+=", 'x$i-' || g"; done; echo "$out"; }
xdrops() { local i out="DROP COLUMN x1"; for ((i = 2; i <= 60; i++)); do out+=", DROP COLUMN x$i"; done; echo "$out"; }
# pq_one PATH -> "columns|rows|nulls|md5 of a, ascending", in the form one_live_sql reads the table
pq_one() {
	python3 - "$1" <<'PY'
import sys, hashlib
try:
    import pyarrow.parquet as pq
    t = pq.read_table(sys.argv[1])
    a = t.column("a").to_pylist()
    s = " ".join(str(v) for v in sorted(v for v in a if v is not None))
    print("%s|%d|%d|%s" % (",".join(t.schema.names), t.num_rows, sum(v is None for v in a), hashlib.md5(s.encode()).hexdigest()))
except Exception as e:
    print("unreadable: %s" % e)
PY
}
one_live_sql() { echo "SELECT 'a|' || count(*) || '|' || count(*) FILTER (WHERE a IS NULL) || '|' || md5(string_agg(a::text, ' ' ORDER BY a)) FROM $1"; }
psql_run "CREATE TABLE pq_wdrop (a int$(xcols)) USING pgcolumnar;
          INSERT INTO pq_wdrop SELECT g$(xvals) FROM generate_series(1, 2000) g;
          ALTER TABLE pq_wdrop $(xdrops);
          INSERT INTO pq_wdrop SELECT g FROM generate_series(2001, 4000) g;"
check "export_parquet writes the one live column of a table with 60 dropped text columns, every value" \
	"$(qerr "SELECT pgcolumnar.export_parquet('pq_wdrop', '$PGC_WORKDIR/wdrop.parquet')")|$(pq_one "$PGC_WORKDIR/wdrop.parquet")" \
	"4000|$(q "$(one_live_sql pq_wdrop)")"

# The byte cut sizes each row from its live values (#1811, #2143 review). In pq_bdrop a
# dropped column sits before the wide text column, so a row sized from the slots by
# position, not through the map of live attributes, reads the dropped slot in place of
# the text. As in pq_bytes, 40 rows of 10000 bytes under a 65536-byte cap make groups
# of 6,6,6,6,6,6,4.
psql_run "CREATE TABLE pq_bdrop (id int, junk int, s text) USING pgcolumnar;
          ALTER TABLE pq_bdrop DROP COLUMN junk;
          INSERT INTO pq_bdrop SELECT g, repeat(chr(64 + g % 26), 10000) FROM generate_series(1, 40) g;"
check "a row group is cut at the byte cap on a table with a dropped column before its text column: 40 rows of 10000 bytes make groups of 6,6,6,6,6,6,4" \
	"$(pq_cut pq_bdrop "$PGC_WORKDIR/bdrop.parquet" 65536)" "40|40|6,6,6,6,6,6,4"

# ---- a timestamp past Parquet's int64 range is refused, not wrapped (#2160) ----------
# Parquet stores a timestamp as int64 microseconds since 1970-01-01, so its last value
# is 294247-01-10 04:00:54.775807. PostgreSQL timestamps reach 294276-12-31. The writer
# added the epoch shift without an overflow check, so a later value wrapped to a large
# negative number, and the export reported success. Now the export fails with SQLSTATE
# 22008, names the table column, and leaves no file. This is the Parquet twin of #2085.
TS_RANGE_MSG='is out of range for a Parquet timestamp'
# refusal_code NAME SQL MESSAGE SQLSTATE -- SQL must fail with MESSAGE and SQLSTATE.
# psql prints the code before the message with VERBOSITY verbose.
refusal_code() {
	local name="$1" sql="$2" msg="$3" code="$4" out got
	if out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -q -c "$sql" 2>&1)"; then
		got="succeeded"
	elif grep -qF -- "ERROR:  $code: " <<<"$out" && grep -qF -- "$msg" <<<"$out"; then
		got="refused: $code: $msg"
	else
		got="other error: $(grep -m1 '^ERROR' <<<"$out" || head -n1 <<<"$out")"
	fi
	check "$name" "$got" "refused: $code: $msg"
}
TSOVER="$PGC_WORKDIR/tsover.parquet"
TSEDGE="$PGC_WORKDIR/tsedge.parquet"
psql_run "CREATE TABLE pq_tsover (ts timestamp) USING pgcolumnar;
          INSERT INTO pq_tsover VALUES ('294247-01-10 04:00:54.775808');
          CREATE TABLE pq_tzover (tz timestamptz) USING pgcolumnar;
          INSERT INTO pq_tzover VALUES ('294276-12-31 23:59:59.999999+00');
          CREATE TABLE pq_tsedge (ts timestamp, tz timestamptz) USING pgcolumnar;
          INSERT INTO pq_tsedge VALUES ('294247-01-10 04:00:54.775807', '294247-01-10 04:00:54.775807+00');" >/dev/null
refusal_code "a timestamp one microsecond past 294247-01-10 04:00:54.775807 is refused as out of range for Parquet, not written as a wrapped negative value (#2160)" \
	"SELECT pgcolumnar.export_parquet('pq_tsover', '$TSOVER')" "columnar: a value in column \"ts\" $TS_RANGE_MSG" 22008
check "and the refused Parquet timestamp export leaves no file at the target path (#2160)" \
	"$([ -e "$TSOVER" ] && echo present || echo absent)" "absent"
refusal_code "a timestamptz of 294276-12-31 23:59:59.999999+00 is refused as out of range for Parquet, not written as a wrapped negative value (#2160)" \
	"SELECT pgcolumnar.export_parquet('pq_tzover', '$PGC_WORKDIR/tzover.parquet')" "columnar: a value in column \"tz\" $TS_RANGE_MSG" 22008
edge_rows="$(qerr "SELECT pgcolumnar.export_parquet('pq_tsedge', '$TSEDGE')")"
edge_read="$(python3 - "$TSEDGE" <<'PY'
import sys
try:
    import pyarrow as pa, pyarrow.parquet as pq
    t = pq.read_table(sys.argv[1])
    print(",".join(str(t.column(n).cast(pa.int64())[0].as_py()) for n in ("ts", "tz")))
except Exception as e:
    print("unreadable: %s" % e)
PY
)"
check "the last timestamp Parquet can hold, 294247-01-10 04:00:54.775807, still exports as int64 9223372036854775807 in timestamp and timestamptz (#2160)" \
	"$edge_rows|$edge_read" "1|9223372036854775807,9223372036854775807"
check "and read_parquet reads that last timestamp back unchanged, in timestamp and timestamptz (#2160)" \
	"$(qerr "SELECT ts::text || ',' || (tz AT TIME ZONE 'UTC')::text FROM pgcolumnar.read_parquet('$TSEDGE') AS t(ts timestamp, tz timestamptz)")" \
	"294247-01-10 04:00:54.775807,294247-01-10 04:00:54.775807"
# The range check must not refuse a value before 1970-01-01, which Parquet stores as a
# negative number. The last microsecond of 1969 is -1; PostgreSQL's first timestamp,
# 4714-11-24 00:00:00 BC, is -210866803200000000, well inside int64.
TSPRE="$PGC_WORKDIR/tspre.parquet"
psql_run "CREATE TABLE pq_tspre (ts timestamp, tz timestamptz) USING pgcolumnar;
          INSERT INTO pq_tspre VALUES ('1969-12-31 23:59:59.999999', '1969-12-31 23:59:59.999999+00'),
                                      ('4714-11-24 00:00:00 BC', '4714-11-24 00:00:00+00 BC');" >/dev/null
pre_rows="$(qerr "SELECT pgcolumnar.export_parquet('pq_tspre', '$TSPRE')")"
pre_read="$(python3 - "$TSPRE" <<'PY'
import sys
try:
    import pyarrow as pa, pyarrow.parquet as pq
    t = pq.read_table(sys.argv[1])
    ts, tz = (t.column(n).cast(pa.int64()).to_pylist() for n in ("ts", "tz"))
    print(" ".join("%s,%s" % p for p in zip(ts, tz)))
except Exception as e:
    print("unreadable: %s" % e)
PY
)"
check "a timestamp before 1970 still exports to Parquet: 1969-12-31 23:59:59.999999 and 4714-11-24 00:00:00 BC read back as int64 -1 and -210866803200000000, in timestamp and timestamptz (#2160)" \
	"$pre_rows|$pre_read" "2|-1,-1 -210866803200000000,-210866803200000000"
# The check runs on every timestamp the writer encodes, including an array element and a
# composite field. Parquet calls those "element" and the field name; the error must name
# the table column the reader can find, not them.
psql_run "CREATE TABLE pq_tsarr (tsarr timestamp[]) USING pgcolumnar;
          INSERT INTO pq_tsarr VALUES (ARRAY['2000-01-01', '294247-01-10 04:00:54.775808']::timestamp[]);
          CREATE TYPE pq_tsfield AS (t timestamp);
          CREATE TABLE pq_tscomp (tscomp pq_tsfield) USING pgcolumnar;
          INSERT INTO pq_tscomp VALUES (ROW('294247-01-10 04:00:54.775808'));" >/dev/null
refusal_code "a timestamp[] element past Parquet's range is refused, and the error names the table column, not the Parquet element (#2160)" \
	"SELECT pgcolumnar.export_parquet('pq_tsarr', '$PGC_WORKDIR/tsarr.parquet')" \
	"columnar: a value in column \"tsarr\" $TS_RANGE_MSG" 22008
refusal_code "a timestamp field of a composite column past Parquet's range is refused, and the error names the table column, not the field (#2160)" \
	"SELECT pgcolumnar.export_parquet('pq_tscomp', '$PGC_WORKDIR/tscomp.parquet')" \
	"columnar: a value in column \"tscomp\" $TS_RANGE_MSG" 22008
# The range check must not refuse an in-range timestamp inside an array or a composite.
# The values sit next to the two ends of the check: -1 and the largest int64.
TSNEST="$PGC_WORKDIR/tsnest.parquet"
psql_run "CREATE TYPE pq_tspair AS (lo timestamp, hi timestamptz);
          CREATE TABLE pq_tsnest (tsa timestamp[], tza timestamptz[], tsc pq_tspair) USING pgcolumnar;
          INSERT INTO pq_tsnest VALUES (
            ARRAY['1969-12-31 23:59:59.999999', '294247-01-10 04:00:54.775807']::timestamp[],
            ARRAY['1969-12-31 23:59:59.999999+00', '294247-01-10 04:00:54.775807+00']::timestamptz[],
            ROW('1969-12-31 23:59:59.999999', '294247-01-10 04:00:54.775807+00')::pq_tspair);" >/dev/null
nest_rows="$(qerr "SELECT pgcolumnar.export_parquet('pq_tsnest', '$TSNEST')")"
nest_read="$(python3 - "$TSNEST" <<'PY'
import sys
try:
    import pyarrow as pa, pyarrow.parquet as pq
    t = pq.read_table(sys.argv[1])
    lists = [t.column(n).combine_chunks().flatten().cast(pa.int64()).to_pylist() for n in ("tsa", "tza")]
    tsc = t.column("tsc").combine_chunks()
    pair = [tsc.field(n).cast(pa.int64())[0].as_py() for n in ("lo", "hi")]
    print(" ".join(",".join(str(v) for v in vals) for vals in lists + [pair]))
except Exception as e:
    print("unreadable: %s" % e)
PY
)"
check "an in-range timestamp inside an array or a composite still exports to Parquet: 1969-12-31 23:59:59.999999 and 294247-01-10 04:00:54.775807 read back as int64 -1 and 9223372036854775807 from timestamp[], timestamptz[] and composite fields (#2160)" \
	"$nest_rows|$nest_read" "1|-1,9223372036854775807 -1,9223372036854775807 -1,9223372036854775807"
# The refusal's DETAIL tells the reader where Parquet's range ends.
detail_out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
	-d "$PGC_DB" -v ON_ERROR_STOP=1 -q -c "SELECT pgcolumnar.export_parquet('pq_tsover', '$TSOVER')" 2>&1)"
case "$detail_out" in
*"DETAIL:  Parquet stores a timestamp as 64-bit microseconds since 1970-01-01, so its last value is 294247-01-10 04:00:54.775807."*) detail_got="present" ;;
*) detail_got="missing: $(printf '%s' "$detail_out" | tr '\n' ' ')" ;;
esac
check "and the out-of-range Parquet timestamp error's DETAIL gives Parquet's last timestamp, 294247-01-10 04:00:54.775807 (#2160)" \
	"$detail_got" "present"
# parallel_export_parquet's workers and tier_partition write through the same encoder.
# Each must fail the same way. A failed parallel export removes its part files; a failed
# tier_partition leaves the partition as it was, readable through the parent.
TSPAR="$PGC_WORKDIR/tsover_par"
refusal_code "parallel_export_parquet refuses a timestamp past Parquet's range, and the error names the table column (#2160)" \
	"SELECT pgcolumnar.parallel_export_parquet('pq_tsover'::regclass, '$TSPAR', 2)" \
	"columnar: a value in column \"ts\" $TS_RANGE_MSG" 22008
check "and the refused parallel export leaves no Parquet part file in its directory (#2160)" \
	"$(find "$TSPAR" -name '*.parquet*' 2>/dev/null | wc -l | tr -d ' ')" "0"
psql_run "CREATE SERVER pq_ts_srv FOREIGN DATA WRAPPER pgcolumnar_parquet;
          CREATE TABLE pq_tspar (id int, ts timestamp) PARTITION BY RANGE (id);
          CREATE TABLE pq_tspar1 PARTITION OF pq_tspar FOR VALUES FROM (0) TO (100) USING pgcolumnar;
          INSERT INTO pq_tspar VALUES (1, '294247-01-10 04:00:54.775808');" >/dev/null
TSTIER="$PGC_WORKDIR/tstier.parquet"
refusal_code "tier_partition refuses a partition holding a timestamp past Parquet's range, and the error names the table column (#2160)" \
	"SELECT pgcolumnar.tier_partition('pq_tspar1', 'pq_ts_srv', '$TSTIER')" \
	"columnar: a value in column \"ts\" $TS_RANGE_MSG" 22008
check "and the refused tier_partition leaves the partition in place: it is still a pgcolumnar table, the parent reads its timestamp back unchanged, and no file is left (#2160)" \
	"$(qerr "SELECT c.relkind::text || ',' || a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = 'pq_tspar1'::regclass")|$(qerr "SELECT ts::text FROM pq_tspar")|$([ -e "$TSTIER" ] && echo present || echo absent)" \
	"r,pgcolumnar|294247-01-10 04:00:54.775808|absent"

# ---- a value Parquet cannot represent is refused, not written as NULL (#2078) ------
# Parquet's DATE and TIMESTAMP are plain counts of days and microseconds since
# 1970-01-01, with no infinity, and its DECIMAL is a scaled integer with no NaN. The
# writer wrote date, timestamp and timestamptz +-infinity, and a NaN in a numeric(p,s)
# column, as NULL, and reported success. tier_partition checks its move by row count
# only, so it committed, and the values were gone from the database and the file. Now
# the export fails, names the table column and the value, and leaves no file: 22008 for
# a datetime, as for #2160, and 0A000 for a decimal, as PostgreSQL's own numeric to
# integer casts refuse NaN. A numeric(p,s) cannot hold +-Infinity (PostgreSQL refuses
# it on input), so NaN is the one decimal case. Each case is its own table, so a
# refusal of one value cannot hide a missing refusal of another.
NF_DATE_MSG='which a Parquet date cannot represent'
NF_TS_MSG='which a Parquet timestamp cannot represent'
NF_DEC_MSG='which a Parquet decimal cannot represent'
psql_run "CREATE TABLE pq_nf_dpinf (id int, d date) USING pgcolumnar;
          INSERT INTO pq_nf_dpinf VALUES (1, '2000-01-01'), (2, 'infinity');
          CREATE TABLE pq_nf_dninf (id int, d date) USING pgcolumnar;
          INSERT INTO pq_nf_dninf VALUES (1, '2000-01-01'), (2, '-infinity');
          CREATE TABLE pq_nf_tspinf (id int, ts timestamp) USING pgcolumnar;
          INSERT INTO pq_nf_tspinf VALUES (1, '2000-01-01'), (2, 'infinity');
          CREATE TABLE pq_nf_tsninf (id int, ts timestamp) USING pgcolumnar;
          INSERT INTO pq_nf_tsninf VALUES (1, '2000-01-01'), (2, '-infinity');
          CREATE TABLE pq_nf_tzpinf (id int, tz timestamptz) USING pgcolumnar;
          INSERT INTO pq_nf_tzpinf VALUES (1, '2000-01-01+00'), (2, 'infinity');
          CREATE TABLE pq_nf_tzninf (id int, tz timestamptz) USING pgcolumnar;
          INSERT INTO pq_nf_tzninf VALUES (1, '2000-01-01+00'), (2, '-infinity');
          CREATE TABLE pq_nf_nan (id int, n numeric(10,2)) USING pgcolumnar;
          INSERT INTO pq_nf_nan VALUES (1, 9.99), (2, 'NaN');
          CREATE TABLE pq_nf_darr (id int, da date[]) USING pgcolumnar;
          INSERT INTO pq_nf_darr VALUES (1, ARRAY['2000-01-01', 'infinity']::date[]);
          CREATE TYPE pq_nf_amount AS (amt numeric(12,3));
          CREATE TABLE pq_nf_ncomp (id int, nc pq_nf_amount) USING pgcolumnar;
          INSERT INTO pq_nf_ncomp VALUES (1, ROW('NaN'));" >/dev/null
NFDP="$PGC_WORKDIR/nf_dpinf.parquet"
refusal_code "export_parquet refuses a date of infinity with 22008 and names the column and the value, not writing a NULL (#2078)" \
	"SELECT pgcolumnar.export_parquet('pq_nf_dpinf', '$NFDP')" \
	"columnar: a value in column \"d\" is infinity, $NF_DATE_MSG" 22008
check "and the refused date export leaves no file at the target path (#2078)" \
	"$([ -e "$NFDP" ] && echo present || echo absent)" "absent"
refusal_code "export_parquet refuses a date of -infinity with 22008 and names the column and the value, not writing a NULL (#2078)" \
	"SELECT pgcolumnar.export_parquet('pq_nf_dninf', '$PGC_WORKDIR/nf_dninf.parquet')" \
	"columnar: a value in column \"d\" is -infinity, $NF_DATE_MSG" 22008
refusal_code "export_parquet refuses a timestamp of infinity with 22008 and names the column and the value, not writing a NULL (#2078)" \
	"SELECT pgcolumnar.export_parquet('pq_nf_tspinf', '$PGC_WORKDIR/nf_tspinf.parquet')" \
	"columnar: a value in column \"ts\" is infinity, $NF_TS_MSG" 22008
refusal_code "export_parquet refuses a timestamp of -infinity with 22008 and names the column and the value, not writing a NULL (#2078)" \
	"SELECT pgcolumnar.export_parquet('pq_nf_tsninf', '$PGC_WORKDIR/nf_tsninf.parquet')" \
	"columnar: a value in column \"ts\" is -infinity, $NF_TS_MSG" 22008
refusal_code "export_parquet refuses a timestamptz of infinity with 22008 and names the column and the value, not writing a NULL (#2078)" \
	"SELECT pgcolumnar.export_parquet('pq_nf_tzpinf', '$PGC_WORKDIR/nf_tzpinf.parquet')" \
	"columnar: a value in column \"tz\" is infinity, $NF_TS_MSG" 22008
refusal_code "export_parquet refuses a timestamptz of -infinity with 22008 and names the column and the value, not writing a NULL (#2078)" \
	"SELECT pgcolumnar.export_parquet('pq_nf_tzninf', '$PGC_WORKDIR/nf_tzninf.parquet')" \
	"columnar: a value in column \"tz\" is -infinity, $NF_TS_MSG" 22008
refusal_code "export_parquet refuses a NaN in a numeric(10,2) column with 0A000 and names the column and the value, not writing a NULL (#2078)" \
	"SELECT pgcolumnar.export_parquet('pq_nf_nan', '$PGC_WORKDIR/nf_nan.parquet')" \
	"columnar: a value in column \"n\" is NaN, $NF_DEC_MSG" 0A000
refusal_code "export_parquet refuses an infinite date[] element, and the error names the table column, not the Parquet element (#2078)" \
	"SELECT pgcolumnar.export_parquet('pq_nf_darr', '$PGC_WORKDIR/nf_darr.parquet')" \
	"columnar: a value in column \"da\" is infinity, $NF_DATE_MSG" 22008
refusal_code "export_parquet refuses a NaN in a numeric(12,3) field of a composite column, and the error names the table column, not the field (#2078)" \
	"SELECT pgcolumnar.export_parquet('pq_nf_ncomp', '$PGC_WORKDIR/nf_ncomp.parquet')" \
	"columnar: a value in column \"nc\" is NaN, $NF_DEC_MSG" 0A000
# The DETAIL says what Parquet stores, so a reader knows why the value has no form there.
nf_detail() {	# nf_detail SQL -> the DETAIL line of the error SQL raises, or what happened
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -v ON_ERROR_STOP=1 -q -c "$1" 2>&1)" && { echo "succeeded"; return; }
	grep -m1 '^DETAIL:  ' <<<"$out" | sed 's/^DETAIL:  //' || echo "no detail"
}
check "the refusals' DETAIL says what Parquet stores: days or microseconds since 1970-01-01 with no infinity, and a DECIMAL with no NaN (#2078)" \
	"$(nf_detail "SELECT pgcolumnar.export_parquet('pq_nf_dpinf', '$NFDP')")|$(nf_detail "SELECT pgcolumnar.export_parquet('pq_nf_tspinf', '$PGC_WORKDIR/nf_tspinf.parquet')")|$(nf_detail "SELECT pgcolumnar.export_parquet('pq_nf_nan', '$PGC_WORKDIR/nf_nan.parquet')")" \
	"Parquet stores a date as a count of days since 1970-01-01, with no infinity.|Parquet stores a timestamp as a count of microseconds since 1970-01-01, with no infinity.|A numeric(10,2) column is written as a Parquet DECIMAL, which has no NaN or infinity."
nf_hint() {	# nf_hint SQL -> the HINT line of the error SQL raises, or what happened
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -v ON_ERROR_STOP=1 -q -c "$1" 2>&1)" && { echo "succeeded"; return; }
	grep -m1 '^HINT:  ' <<<"$out" | sed 's/^HINT:  //' || echo "no hint"
}
check "and the refusals' HINT says to replace the value first, or for a decimal to declare the column unconstrained numeric (#2078)" \
	"$(nf_hint "SELECT pgcolumnar.export_parquet('pq_nf_dninf', '$PGC_WORKDIR/nf_dninf.parquet')")|$(nf_hint "SELECT pgcolumnar.export_parquet('pq_nf_tzninf', '$PGC_WORKDIR/nf_tzninf.parquet')")|$(nf_hint "SELECT pgcolumnar.export_parquet('pq_nf_nan', '$PGC_WORKDIR/nf_nan.parquet')")" \
	"Replace the value before the export, for example with NULL or a far-off date.|Replace the value before the export, for example with NULL or a far-off timestamp.|Replace the value before the export, or declare the column as unconstrained numeric, which is written as text."

# parallel_export_parquet's workers write through the same encoder, and the caller
# re-raises a worker's error with its SQLSTATE (#2245). Each case must fail the same
# way, and a failed parallel export removes its part files.
NFPAR="$PGC_WORKDIR/nf_par"
refusal_code "parallel_export_parquet refuses a date of infinity with 22008, not writing a NULL (#2078)" \
	"SELECT pgcolumnar.parallel_export_parquet('pq_nf_dpinf'::regclass, '$NFPAR', 2)" \
	"columnar: a value in column \"d\" is infinity, $NF_DATE_MSG" 22008
check "and the refused parallel export leaves no Parquet part file in its directory (#2078)" \
	"$(find "$NFPAR" -name '*.parquet*' 2>/dev/null | wc -l | tr -d ' ')" "0"
refusal_code "parallel_export_parquet refuses a date of -infinity with 22008, not writing a NULL (#2078)" \
	"SELECT pgcolumnar.parallel_export_parquet('pq_nf_dninf'::regclass, '$PGC_WORKDIR/nf_par_dninf', 2)" \
	"columnar: a value in column \"d\" is -infinity, $NF_DATE_MSG" 22008
refusal_code "parallel_export_parquet refuses a timestamp of infinity with 22008, not writing a NULL (#2078)" \
	"SELECT pgcolumnar.parallel_export_parquet('pq_nf_tspinf'::regclass, '$PGC_WORKDIR/nf_par_tspinf', 2)" \
	"columnar: a value in column \"ts\" is infinity, $NF_TS_MSG" 22008
refusal_code "parallel_export_parquet refuses a timestamp of -infinity with 22008, not writing a NULL (#2078)" \
	"SELECT pgcolumnar.parallel_export_parquet('pq_nf_tsninf'::regclass, '$PGC_WORKDIR/nf_par_tsninf', 2)" \
	"columnar: a value in column \"ts\" is -infinity, $NF_TS_MSG" 22008
refusal_code "parallel_export_parquet refuses a timestamptz of infinity with 22008, not writing a NULL (#2078)" \
	"SELECT pgcolumnar.parallel_export_parquet('pq_nf_tzpinf'::regclass, '$PGC_WORKDIR/nf_par_tzpinf', 2)" \
	"columnar: a value in column \"tz\" is infinity, $NF_TS_MSG" 22008
refusal_code "parallel_export_parquet refuses a timestamptz of -infinity with 22008, not writing a NULL (#2078)" \
	"SELECT pgcolumnar.parallel_export_parquet('pq_nf_tzninf'::regclass, '$PGC_WORKDIR/nf_par_tzninf', 2)" \
	"columnar: a value in column \"tz\" is -infinity, $NF_TS_MSG" 22008
refusal_code "parallel_export_parquet refuses a NaN in a numeric(10,2) column with 0A000, not writing a NULL (#2078)" \
	"SELECT pgcolumnar.parallel_export_parquet('pq_nf_nan'::regclass, '$PGC_WORKDIR/nf_par_nan', 2)" \
	"columnar: a value in column \"n\" is NaN, $NF_DEC_MSG" 0A000

# tier_partition exports with export_parquet, so each case now fails the move, and the
# move rolls back: the partition stays a pgcolumnar table and holds its values. On main
# the move committed with each value NULL in the file. One partition per case, under
# one parent, so each refusal is its own reading.
psql_run "CREATE SERVER pq_nf_srv FOREIGN DATA WRAPPER pgcolumnar_parquet;
          CREATE TABLE pq_nft (k int, d date, ts timestamp, tz timestamptz, n numeric(10,2)) PARTITION BY RANGE (k);
          CREATE TABLE pq_nft1 PARTITION OF pq_nft FOR VALUES FROM (10) TO (20) USING pgcolumnar;
          CREATE TABLE pq_nft2 PARTITION OF pq_nft FOR VALUES FROM (20) TO (30) USING pgcolumnar;
          CREATE TABLE pq_nft3 PARTITION OF pq_nft FOR VALUES FROM (30) TO (40) USING pgcolumnar;
          CREATE TABLE pq_nft4 PARTITION OF pq_nft FOR VALUES FROM (40) TO (50) USING pgcolumnar;
          CREATE TABLE pq_nft5 PARTITION OF pq_nft FOR VALUES FROM (50) TO (60) USING pgcolumnar;
          CREATE TABLE pq_nft6 PARTITION OF pq_nft FOR VALUES FROM (60) TO (70) USING pgcolumnar;
          CREATE TABLE pq_nft7 PARTITION OF pq_nft FOR VALUES FROM (70) TO (80) USING pgcolumnar;
          INSERT INTO pq_nft SELECT k * 10 + 1, '2000-01-01', '2000-01-01', '2000-01-01+00', 1.25 FROM generate_series(1, 7) k;
          INSERT INTO pq_nft (k, d) VALUES (12, 'infinity'), (22, '-infinity');
          INSERT INTO pq_nft (k, ts) VALUES (32, 'infinity'), (42, '-infinity');
          INSERT INTO pq_nft (k, tz) VALUES (52, 'infinity'), (62, '-infinity');
          INSERT INTO pq_nft (k, n) VALUES (72, 'NaN');" >/dev/null
NFT_DIGEST="SELECT string_agg(k || ':' || coalesce(d::text, '-') || ',' || coalesce(ts::text, '-') || ','
            || coalesce(tz::text, '-') || ',' || coalesce(n::text, '-'), ' ' ORDER BY k) FROM pq_nft"
NFT_BEFORE="$(qerr "$NFT_DIGEST")"
check "premise: the seven partitions hold infinity and -infinity in date, timestamp and timestamptz, and a NaN numeric (#2078)" \
	"$(qerr "SELECT concat(count(*) FILTER (WHERE d = 'infinity'), count(*) FILTER (WHERE d = '-infinity'),
	         count(*) FILTER (WHERE ts = 'infinity'), count(*) FILTER (WHERE ts = '-infinity'),
	         count(*) FILTER (WHERE tz = 'infinity'), count(*) FILTER (WHERE tz = '-infinity'),
	         count(*) FILTER (WHERE n = 'NaN'), '|', count(*)) FROM pq_nft")" "1111111|14"
refusal_code "tier_partition refuses a partition holding a date of infinity with 22008, not moving it with a NULL (#2078)" \
	"SELECT pgcolumnar.tier_partition('pq_nft1', 'pq_nf_srv', '$PGC_WORKDIR/nft1.parquet')" \
	"columnar: a value in column \"d\" is infinity, $NF_DATE_MSG" 22008
refusal_code "tier_partition refuses a partition holding a date of -infinity with 22008, not moving it with a NULL (#2078)" \
	"SELECT pgcolumnar.tier_partition('pq_nft2', 'pq_nf_srv', '$PGC_WORKDIR/nft2.parquet')" \
	"columnar: a value in column \"d\" is -infinity, $NF_DATE_MSG" 22008
refusal_code "tier_partition refuses a partition holding a timestamp of infinity with 22008, not moving it with a NULL (#2078)" \
	"SELECT pgcolumnar.tier_partition('pq_nft3', 'pq_nf_srv', '$PGC_WORKDIR/nft3.parquet')" \
	"columnar: a value in column \"ts\" is infinity, $NF_TS_MSG" 22008
refusal_code "tier_partition refuses a partition holding a timestamp of -infinity with 22008, not moving it with a NULL (#2078)" \
	"SELECT pgcolumnar.tier_partition('pq_nft4', 'pq_nf_srv', '$PGC_WORKDIR/nft4.parquet')" \
	"columnar: a value in column \"ts\" is -infinity, $NF_TS_MSG" 22008
refusal_code "tier_partition refuses a partition holding a timestamptz of infinity with 22008, not moving it with a NULL (#2078)" \
	"SELECT pgcolumnar.tier_partition('pq_nft5', 'pq_nf_srv', '$PGC_WORKDIR/nft5.parquet')" \
	"columnar: a value in column \"tz\" is infinity, $NF_TS_MSG" 22008
refusal_code "tier_partition refuses a partition holding a timestamptz of -infinity with 22008, not moving it with a NULL (#2078)" \
	"SELECT pgcolumnar.tier_partition('pq_nft6', 'pq_nf_srv', '$PGC_WORKDIR/nft6.parquet')" \
	"columnar: a value in column \"tz\" is -infinity, $NF_TS_MSG" 22008
refusal_code "tier_partition refuses a partition holding a NaN numeric(10,2) with 0A000, not moving it with a NULL (#2078)" \
	"SELECT pgcolumnar.tier_partition('pq_nft7', 'pq_nf_srv', '$PGC_WORKDIR/nft7.parquet')" \
	"columnar: a value in column \"n\" is NaN, $NF_DEC_MSG" 0A000
check "and the refused moves leave all seven partitions in place: each is still a pgcolumnar table, the parent reads every value back unchanged, and no file is left (#2078)" \
	"$(qerr "SELECT string_agg(c.relkind::text || a.amname, ',' ORDER BY c.relname) FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.relname LIKE 'pq\_nft_'")|$(qerr "$NFT_DIGEST")|$(ls "$PGC_WORKDIR"/nft?.parquet 2>/dev/null | wc -l | tr -d ' ')" \
	"rpgcolumnar,rpgcolumnar,rpgcolumnar,rpgcolumnar,rpgcolumnar,rpgcolumnar,rpgcolumnar|$NFT_BEFORE|0"
# The NOT NULL case from the issue. On main the move committed, the foreign partition
# kept the NOT NULL flag, and the planner folded IS NULL to false, so no query could
# find the row. Now the move is refused and the row is still found by its value.
psql_run "CREATE TABLE pq_nfnn (k int, until date NOT NULL) PARTITION BY RANGE (k);
          CREATE TABLE pq_nfnn1 PARTITION OF pq_nfnn FOR VALUES FROM (0) TO (10) USING pgcolumnar;
          INSERT INTO pq_nfnn VALUES (1, 'infinity'), (2, '2030-01-01');" >/dev/null
refusal_code "tier_partition refuses a partition whose NOT NULL date column holds infinity with 22008 (#2078)" \
	"SELECT pgcolumnar.tier_partition('pq_nfnn1', 'pq_nf_srv', '$PGC_WORKDIR/nfnn1.parquet')" \
	"columnar: a value in column \"until\" is infinity, $NF_DATE_MSG" 22008
check "and after the refused NOT NULL move the partition is still a pgcolumnar table and WHERE until = 'infinity' finds its row (#2078)" \
	"$(qerr "SELECT c.relkind::text || a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = 'pq_nfnn1'::regclass")|$(qerr "SELECT string_agg(k::text, ',' ORDER BY k) FROM pq_nfnn WHERE until = 'infinity'")" \
	"rpgcolumnar|1"

# What Parquet can hold must still round-trip exactly, through every path: float and
# double NaN, +-Infinity and -0, the first and last finite date and timestamp
# PostgreSQL holds (the last timestamp is also Parquet's, #2160), the extremes of a
# numeric(38,10) DECIMAL, and unconstrained numeric NaN and +-Infinity, which are
# written as text. The readings are byte for byte: the digest is over record_send, the
# binary form of each row, so -0 against 0 or a lost digit of scale shows. read_parquet
# and import_parquet read an unconstrained numeric back as text (the reader takes no
# text column as numeric), so the digest casts it back.
NFRT_COLS="id int, d date, ts timestamp, tz timestamptz, n numeric(38,10), nu numeric, f4 float4, f8 float8, na numeric[], fa float8[]"
NFRT_READ="id int, d date, ts timestamp, tz timestamptz, n numeric(38,10), nu text, f4 float4, f8 float8, na text[], fa float8[]"
NFRT_ROW="ROW(id, d, ts, tz, n, nu::numeric, f4, f8, na::numeric[], fa)"
NFRT_VALUES="(1, '4714-11-24 BC', '4714-11-24 00:00:00 BC', '4714-11-24 00:00:00+00 BC', '9999999999999999999999999999.9999999999', 'NaN', 'NaN', 'NaN', '{NaN,Infinity}', '{NaN,-Infinity}'),
  (2, '5874897-12-31', '294247-01-10 04:00:54.775807', '294247-01-10 04:00:54.775807+00', '-9999999999999999999999999999.9999999999', 'Infinity', 'Infinity', '-Infinity', '{-Infinity,1.5}', '{Infinity,-0}'),
  (3, '1970-01-01', '1969-12-31 23:59:59.999999', '1969-12-31 23:59:59.999999+00', '-0.0000000001', '-Infinity', '-0', '-0', NULL, NULL),
  (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
  (5, '2000-01-01', '2000-01-01', '2000-01-01+00', 0, '1.000000000000000000000000000000000000000000001', '1.4e-45', '4.9e-324', '{}', '{}')"
nfrt_digest() {	# nfrt_digest FROM-CLAUSE -> md5 over the binary form of each row, by id
	qerr "SELECT md5(string_agg(encode(record_send($NFRT_ROW), 'hex'), ',' ORDER BY id)) FROM $1"
}
NFRT="$PGC_WORKDIR/nfrt.parquet"
psql_run "CREATE TABLE pq_nfrt ($NFRT_COLS) USING pgcolumnar;
          INSERT INTO pq_nfrt VALUES $NFRT_VALUES;
          CREATE TABLE pq_nfrt_in ($NFRT_READ) USING pgcolumnar;" >/dev/null
NFRT_SRC="$(nfrt_digest pq_nfrt)"
# Two failed digests are the same text, so the source must be a real digest of 5 rows.
check "premise: the round-trip source holds 5 rows and its byte digest is an md5 (#2078)" \
	"$(qerr "SELECT count(*) FROM pq_nfrt")|$(grep -cE '^[0-9a-f]{32}$' <<<"$NFRT_SRC")" "5|1"
nfrt_rows="$(qerr "SELECT pgcolumnar.export_parquet('pq_nfrt', '$NFRT')")"
check "export_parquet writes the special values Parquet can hold, and read_parquet reads them back byte for byte: float NaN, +-Infinity and -0, the first and last date and timestamp, numeric(38,10) extremes, and unconstrained numeric NaN and +-Infinity (#2078)" \
	"$nfrt_rows|$(nfrt_digest "pgcolumnar.read_parquet('$NFRT') AS t($NFRT_READ)")" "5|$NFRT_SRC"
check "and import_parquet loads that file back byte for byte (#2078)" \
	"$(qerr "SELECT pgcolumnar.import_parquet('pq_nfrt_in', '$NFRT')")|$(nfrt_digest pq_nfrt_in)" "5|$NFRT_SRC"
# pyarrow, a reader that is not ours: each value in its physical form. Days and
# microseconds since 1970-01-01, the decimal as text, and each float as its IEEE bits,
# so NaN, -0 and the smallest subnormals are exact.
nfrt_arrow="$(python3 - "$NFRT" <<'PY'
import sys, struct
try:
    import pyarrow as pa, pyarrow.parquet as pq
    t = pq.read_table(sys.argv[1])
    bits4 = lambda v: "-" if v is None else struct.pack(">f", v).hex()
    bits8 = lambda v: "-" if v is None else struct.pack(">d", v).hex()
    s = lambda v: "-" if v is None else str(v)
    out = []
    for k in range(t.num_rows):
        row = [s(t.column("id")[k].as_py()),
               s(t.column("d").cast(pa.int32())[k].as_py()),
               s(t.column("ts").cast(pa.int64())[k].as_py()),
               s(t.column("tz").cast(pa.int64())[k].as_py()),
               s(t.column("n")[k].as_py()), s(t.column("nu")[k].as_py()),
               bits4(t.column("f4")[k].as_py()), bits8(t.column("f8")[k].as_py())]
        na, fa = t.column("na")[k].as_py(), t.column("fa")[k].as_py()
        row.append("-" if na is None else "[" + ",".join(na) + "]")
        row.append("-" if fa is None else "[" + ",".join(bits8(v) for v in fa) + "]")
        out.append(" ".join(row))
    print(" | ".join(out))
except Exception as e:
    print("unreadable: %s" % e)
PY
)"
check "pyarrow reads each special value Parquet can hold in its exact physical form (#2078)" \
	"$nfrt_arrow" \
	"1 -2440588 -210866803200000000 -210866803200000000 9999999999999999999999999999.9999999999 NaN 7fc00000 7ff8000000000000 [NaN,Infinity] [7ff8000000000000,fff0000000000000] | 2 2145042905 9223372036854775807 9223372036854775807 -9999999999999999999999999999.9999999999 Infinity 7f800000 fff0000000000000 [-Infinity,1.5] [7ff0000000000000,8000000000000000] | 3 0 -1 -1 -1E-10 -Infinity 80000000 8000000000000000 - - | 4 - - - - - - - - - | 5 10957 946684800000000 946684800000000 0E-10 1.000000000000000000000000000000000000000000001 00000001 0000000000000001 [] []"
NFRT_PAR="$PGC_WORKDIR/nfrt_par"
check "parallel_export_parquet writes the same values, and read_parquet reads its part back byte for byte (#2078)" \
	"$(qerr "SELECT pgcolumnar.parallel_export_parquet('pq_nfrt'::regclass, '$NFRT_PAR', 2)")|$(nfrt_digest "pgcolumnar.read_parquet('$NFRT_PAR/part-0000.parquet') AS t($NFRT_READ)")" \
	"5|$NFRT_SRC"
# tier_partition reads its partition back through the Parquet foreign-data wrapper,
# which refuses an unconstrained numeric column, so the moved partition holds the
# other columns. The parent then reads them from the foreign partition.
NFRT_TROW="ROW(id, d, ts, tz, n, f4, f8, fa)"
psql_run "CREATE TABLE pq_nfrtp (id int, d date, ts timestamp, tz timestamptz, n numeric(38,10), f4 float4, f8 float8, fa float8[]) PARTITION BY RANGE (id);
          CREATE TABLE pq_nfrtp1 PARTITION OF pq_nfrtp FOR VALUES FROM (0) TO (100) USING pgcolumnar;
          INSERT INTO pq_nfrtp SELECT id, d, ts, tz, n, f4, f8, fa FROM pq_nfrt;" >/dev/null
NFRTP_SRC="$(qerr "SELECT md5(string_agg(encode(record_send($NFRT_TROW), 'hex'), ',' ORDER BY id)) FROM pq_nfrt")"
check "tier_partition moves a partition holding the special values Parquet can hold, and the parent reads them back byte for byte from the foreign partition (#2078)" \
	"$(qerr "SELECT pgcolumnar.tier_partition('pq_nfrtp1', 'pq_nf_srv', '$PGC_WORKDIR/nfrtp1.parquet')")|$(qerr "SELECT relkind FROM pg_class WHERE oid = 'pq_nfrtp1'::regclass")|$(qerr "SELECT md5(string_agg(encode(record_send($NFRT_TROW), 'hex'), ',' ORDER BY id)) FROM pq_nfrtp")" \
	"5|f|$NFRTP_SRC"

# Over 1 GiB of one column at the default cap (#1811's repro). Opt-in, as
# large_values.sh's arm is: the table and its file are each about 1.1 GB. 2200 rows of
# 500000 bytes; each row buffers 500010 bytes, so a 256 MiB group holds 536 rows and
# the file has 5 groups (4 of 536, then 56).
OVERPQ="over 1 GiB of one column (2200 values of 500000 bytes) exports whole, in 5 row groups of at most 536 rows"
if [ "${PGC_RUN_OVER_1GB:-0}" = 1 ]; then
	HUGEPQ="$PGC_WORKDIR/huge.parquet"
	psql_run "CREATE TABLE pq_huge (id int, s text) USING pgcolumnar;
	          SELECT pgcolumnar.set_options('pq_huge', stripe_row_limit => 1000);
	          INSERT INTO pq_huge SELECT g, repeat('x', 500000) FROM generate_series(1, 2200) g;" >/dev/null
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At \
		-c "SET statement_timeout = '900s'" \
		-c "SELECT pgcolumnar.export_parquet('pq_huge', '$HUGEPQ')" 2>&1)"
	got="$(grep -m1 '^ERROR' <<<"$out" || tail -1 <<<"$out")"
	check "$OVERPQ" "$got|$(pq_groups "$HUGEPQ")" "2200|2200|536,536,536,536,56"
	rm -f "$HUGEPQ"
	psql_run "DROP TABLE pq_huge;"
else
	check_skip "$OVERPQ" "SKIP  $OVERPQ (set PGC_RUN_OVER_1GB=1; it needs several GB of memory and disk)" "opt-in heavy arm"
fi

# A row whose written form is far larger than its stored form, after a large row (#1843
# review). Opt-in for the same reason. Row 1 holds 260 MB of text. Row 2 holds 8200
# numerics of 1e100000: about 98 KB stored, but 820 MB as text. Counted by its stored
# size, row 2 joined row 1's group, and the export wrote one 1.08 GB group of 2 rows
# (each Parquet column has its own buffer, so it did not fail as Arrow did). Counted as
# written, it goes in a group of its own.
WIDEPQN="a row of 8200 numerics of 1e100000 (98 KB stored, 820 MB as text) after a 260 MB row exports whole, in 2 row groups of 1"
if [ "${PGC_RUN_OVER_1GB:-0}" = 1 ]; then
	WIDEPQ="$PGC_WORKDIR/wide.parquet"
	psql_run "CREATE TABLE pq_wide (id int, t text, n numeric[]) USING pgcolumnar;
	          INSERT INTO pq_wide VALUES (1, repeat('a', 260000000), NULL);
	          INSERT INTO pq_wide SELECT 2, NULL, array_fill(1e100000::numeric, ARRAY[8200]);" >/dev/null
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At \
		-c "SET statement_timeout = '900s'" \
		-c "SELECT pgcolumnar.export_parquet('pq_wide', '$WIDEPQ')" 2>&1)"
	got="$(grep -m1 '^ERROR' <<<"$out" || tail -1 <<<"$out")"
	check "$WIDEPQN" "$got|$(pq_groups "$WIDEPQ")" "2|2|1,1"
	rm -f "$WIDEPQ"
	psql_run "DROP TABLE pq_wide;"
else
	check_skip "$WIDEPQN" "SKIP  $WIDEPQN (set PGC_RUN_OVER_1GB=1; it needs several GB of memory and disk)" "opt-in heavy arm"
fi

pgc_summary
