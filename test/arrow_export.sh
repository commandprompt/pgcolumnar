#!/usr/bin/env bash
#
# pgColumnar Arrow IPC export suite (gap 27, piece 1).
#
# pgcolumnar.export_arrow(rel, path) writes an Arrow IPC stream file. This suite
# exports a mixed-type columnar table (with NULLs, boundary integers, NaN/Inf
# floats, empty/unicode text, and bytea) that mirrors a heap table, reads the
# file back with pyarrow, and asserts every value equals the heap oracle. It
# also exercises multiple record batches, an empty table, and error cases.
#
# Requires pyarrow (python3-pyarrow) as the reference reader; if it is not
# importable the suite skips with a note (like the DuckDB-gated benchmarks).
#
# Usage:  test/arrow_export.sh [PG_CONFIG]
#
# Written fresh for pgColumnar; it does not reuse any upstream test file.

set -uo pipefail

. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

if ! python3 -c 'import pyarrow' 2>/dev/null; then
	pgc_skip pyarrow "pyarrow not available; skipping Arrow export verification"
fi

# refusal LABEL SQL MESSAGE [SQLSTATE]: the SQL must fail with MESSAGE. Any error used
# to pass, so a missing table, or a refusal removed and a later error raised in its
# place, read as the refusal. With SQLSTATE, psql prints the error code before the
# message (VERBOSITY verbose), and the error must carry that code too.
refusal() {
	local label="$1" sql="$2" msg="$3" code="${4:-}" out got rc
	if [ -n "$code" ]; then
		msg="ERROR:  $code: $msg"
		out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
			-d "$PGC_DB" -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -q -c "$sql" 2>&1)"
		rc=$?
	else
		out="$(psql_run "$sql" 2>&1)"
		rc=$?
	fi
	if [ "$rc" -eq 0 ]; then
		got="succeeded"
	else
		case "$out" in
		*"$msg"*) got="refused" ;;
		*) got="other error: $(printf '%s' "$out" | head -n 1)" ;;
		esac
	fi
	check "$label" "$got" "refused"
}

ARROW="$PGC_WORKDIR/t.arrows"
PGCSV="$PGC_WORKDIR/pg.csv"

# Mixed-type pair; > ARROW_BATCH_ROWS (16384) rows to force multiple batches,
# plus explicit edge-case rows (NULLs, int boundaries, NaN/Inf, empty/unicode).
make_pair "id int, a int2, b int4, c int8, d float4, e float8, f bool, g text, h bytea"
load_pair "
  SELECT s AS id, (s%30000-15000)::int2, s*2, s::int8*1000,
         (s::float4/3), (s::float8/7), (s%2=0), 'r'||s,
         decode(lpad(to_hex(s),6,'0'),'hex')
  FROM generate_series(1,20000) s
  UNION ALL VALUES
   (100001, NULL::int2, NULL::int4, NULL::int8, NULL::float4, NULL::float8, NULL::bool, NULL::text, NULL::bytea),
   (100002, (-32768)::int2, (-2147483648)::int4, (-9223372036854775808)::int8, '-Infinity'::float4, 'NaN'::float8, false, ''::text, '\\x'::bytea),
   (100003, (32767)::int2, (2147483647)::int4, (9223372036854775807)::int8, 'Infinity'::float4, (3.14)::float8, true, 'unicode q'::text, '\\x00ff10'::bytea)
"

echo "-- export and verify against heap oracle via pyarrow"
rows_written="$(q "SELECT pgcolumnar.export_arrow('t_col', '$ARROW');")"
check "export_arrow rows written" "$rows_written" "20003"

# Heap oracle as CSV; float4 widened to float8 so its text matches Arrow's value.
psql_run "COPY (SELECT id, a, b, c, (d::float8), e, f, g, encode(h,'hex')
                FROM t_heap ORDER BY id)
          TO '$PGCSV' WITH (FORMAT csv, NULL E'\\\\N')"

pyres="$(python3 - "$ARROW" "$PGCSV" <<'PY'
import sys, csv, math
import pyarrow as pa, pyarrow.ipc as ipc
tbl = ipc.open_stream(pa.OSFile(sys.argv[1],'rb')).read_all()
cols=['id','a','b','c','d','e','f','g','h']
ad=tbl.to_pydict(); ar={tuple(ad[c][i] for c in cols)[0]:tuple(ad[c][i] for c in cols) for i in range(tbl.num_rows)}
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
# the oracle must hold the fixture's rows: with the load failed, both sides were
# empty and agreed over nothing
if len(pg) != 20003:
    print("ORACLE %d rows, not 20003" % len(pg))
    sys.exit(0)
# the file's own row count too: ar is keyed by id, so a row written twice collapsed
# into one and an export that repeated a whole batch read MATCH
if tbl.num_rows != len(pg):
    print("ROWS %d in the file, %d in the oracle" % (tbl.num_rows, len(pg)))
    sys.exit(0)
ok = set(ar)==set(pg) and all(all(feq(a,b) for a,b in zip(ar[k],pg[k])) for k in pg)
print("MATCH" if ok else "MISMATCH")
PY
)"
check "arrow values match heap oracle" "$pyres" "MATCH"

# Schema fidelity: pyarrow sees the expected field types.
sch="$(python3 - "$ARROW" <<'PY'
import sys, pyarrow as pa, pyarrow.ipc as ipc
s=ipc.open_stream(pa.OSFile(sys.argv[1],'rb')).read_all().schema
print(",".join(f"{f.name}:{f.type}" for f in s))
PY
)"
check "arrow schema" "$sch" "id:int32,a:int16,b:int32,c:int64,d:float,e:double,f:bool,g:string,h:binary"

# Empty table: schema-only stream, zero rows, still readable.
echo "-- empty table"
psql_run "CREATE TABLE t_empty (a int, b text) USING pgcolumnar;"
n0="$(q "SELECT pgcolumnar.export_arrow('t_empty', '$PGC_WORKDIR/e.arrows');")"
check "empty export rows written" "$n0" "0"
emptyrows="$(python3 - "$PGC_WORKDIR/e.arrows" <<'PY'
import sys, pyarrow as pa, pyarrow.ipc as ipc
t=ipc.open_stream(pa.OSFile(sys.argv[1],'rb')).read_all()
print(t.num_rows, ",".join(t.schema.names))
PY
)"
check "empty arrow readable" "$emptyrows" "0 a,b"

# Errors.
echo "-- argument validation"
refusal "reject non-columnar table" "SELECT pgcolumnar.export_arrow('t_heap', '$PGC_WORKDIR/x.arrows');" \
	'is not a columnar table'
psql_run "CREATE TABLE t_un (a int, p point) USING pgcolumnar;"
psql_run "INSERT INTO t_un VALUES (1, '(1,2)');"
refusal "reject unsupported type" "SELECT pgcolumnar.export_arrow('t_un', '$PGC_WORKDIR/x.arrows');" \
	'which columnar.export_arrow does not support'

# ---------------------------------------------------------------------------
# Extended type coverage: date, time, timestamp(+tz), uuid, numeric(p,s) as
# Decimal128, unconstrained numeric as text, json, jsonb. Verified against a
# heap oracle rendered to the same canonical form each type maps to (raw
# day/us integers, uuid hex, decimal/numeric text). Row 4 holds the last date, the
# first timestamp, the last microsecond of 1969 as a timestamptz, the lowest
# numeric(20,4), and a NaN in the unconstrained numeric, which is text. An infinite date
# or timestamp and a decimal NaN are refused (#2294, below); they used to sit in row 4
# and export as null.
# ---------------------------------------------------------------------------
echo "-- extended type coverage"
EXT="$PGC_WORKDIR/ext.arrows"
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

extrows="$(q "SELECT pgcolumnar.export_arrow('t_ext_col', '$EXT');")"
check "extended export rows written" "$extrows" "4"

# Canonical oracle: the exact representation each type maps into.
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
import pyarrow as pa, pyarrow.ipc as ipc
t = ipc.open_stream(pa.OSFile(sys.argv[1],'rb')).read_all()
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
if len(pg) != 4:
    print("ORACLE %d rows, not 4" % len(pg))
    sys.exit(0)
if t.num_rows != len(pg):
    print("ROWS %d in the file, %d in the oracle" % (t.num_rows, len(pg)))
    sys.exit(0)
print("MATCH" if ar==pg else "MISMATCH %r %r"%(ar,pg))
PY
)"
check "extended values match heap oracle" "$extres" "MATCH"

extsch="$(python3 - "$EXT" <<'PY'
import sys, pyarrow as pa, pyarrow.ipc as ipc
s=ipc.open_stream(pa.OSFile(sys.argv[1],'rb')).read_all().schema
print(",".join(f"{f.name}:{f.type}" for f in s))
PY
)"
check "extended arrow schema" "$extsch" \
"id:int32,dt:date32[day],tm:time64[us],ts:timestamp[us],tz:timestamp[us, tz=UTC],u:fixed_size_binary[16],num:decimal128(20, 4),numun:string,j:string,jb:string"

# ---- record batches are cut by bytes as well as by rows (#1811) --------------------
# The writer builds a whole record batch in one allocation, and PostgreSQL caps one
# allocation at 1 GiB. Batches were cut every 16384 rows only, so a table with more than
# 1 GiB in a batch failed with a raw string-buffer error. pgcolumnar.export_group_bytes
# is the byte cap; lowering it shows the cut at small scale. Each row buffers 10010
# bytes (id: 1 validity + 4; s: 1 validity + 10000 + a 4-byte offset), and the writer
# starts a new batch before a row that would take the batch past 65536. So 40 rows go
# into batches of 6, 6, 6, 6, 6, 6 and 4.
BYTESAR="$PGC_WORKDIR/bytes.arrow"
BYTES_DIGEST="SELECT string_agg(id || ':' || length(s) || ':' || md5(s), ' ' ORDER BY id) FROM ar_bytes"
psql_run "CREATE TABLE ar_bytes (id int, s text) USING pgcolumnar;
          INSERT INTO ar_bytes SELECT g, repeat(chr(64 + g % 26), 10000) FROM generate_series(1, 40) g;"
# The SET and the export go as two commands, so the export runs even where the setting
# is unknown, and the reading is the file it wrote.
ar_bytes_rows="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At \
	-c "SET pgcolumnar.export_group_bytes = 65536" -c "SELECT pgcolumnar.export_arrow('ar_bytes', '$BYTESAR')" 2>/dev/null | tail -1)"
ar_batches() {	# ar_batches FILE -> "rows|n1,n2,..." (rows per record batch), or the read failure
	python3 - "$1" <<'PY'
import sys, pyarrow as pa, pyarrow.ipc as ipc
try:
    sizes = [b.num_rows for b in ipc.open_stream(pa.OSFile(sys.argv[1], 'rb'))]
    print("%d|%s" % (sum(sizes), ",".join(str(n) for n in sizes)))
except Exception as e:
    print("unreadable: %s" % e)
PY
}
ar_digest() {	# ar_digest FILE -> "id:length:md5 ..." by id, as BYTES_DIGEST reads the table
	python3 - "$1" <<'PY'
import sys, hashlib, pyarrow as pa, pyarrow.ipc as ipc
try:
    t = ipc.open_stream(pa.OSFile(sys.argv[1], 'rb')).read_all().to_pydict()
    rows = sorted(zip(t["id"], t["s"]))
    print(" ".join("%d:%d:%s" % (i, len(s), hashlib.md5(s.encode()).hexdigest()) for i, s in rows))
except Exception as e:
    print("unreadable: %s" % e)
PY
}
check "a record batch is cut at the byte cap: 40 rows of 10000 bytes under a 65536-byte cap make batches of 6,6,6,6,6,6,4" \
	"$ar_bytes_rows|$(ar_batches "$BYTESAR")" "40|40|6,6,6,6,6,6,4"
check "and the byte-cut stream reads back every row exactly, by id, length and md5" \
	"$(ar_digest "$BYTESAR")" "$(q "$BYTES_DIGEST")"

# The cut counts the bytes the writer buffers for a row, not the bytes PostgreSQL stores
# (#1843 review). Under a 1024-byte cap: an int4 buffers 4 bytes and a validity byte, so
# a batch holds 204 rows (1020 bytes), not 205 (1025). An unconstrained numeric is
# written as text: 1e1000 stores in a few bytes but buffers 1006 (a validity byte, a
# 4-byte offset and 1001 digits), so each row is a batch of its own. A numeric[] of
# three 1e300 buffers 923 bytes (the list's validity and offset, then each element's).
ar_cut() {	# ar_cut TABLE FILE CAP -> "rows|rows|n1,n2,..." for the export under CAP
	local n
	n="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At \
		-c "SET pgcolumnar.export_group_bytes = $3" -c "SELECT pgcolumnar.export_arrow('$1', '$2')" 2>&1 | tail -1)"
	echo "$n|$(ar_batches "$2")"
}
psql_run "CREATE TABLE ar_w4 (id int) USING pgcolumnar;
          INSERT INTO ar_w4 SELECT g FROM generate_series(1, 1000) g;
          CREATE TABLE ar_wnum (n numeric) USING pgcolumnar;
          INSERT INTO ar_wnum SELECT 1e1000 FROM generate_series(1, 10);
          CREATE TABLE ar_wlist (a numeric[]) USING pgcolumnar;
          INSERT INTO ar_wlist SELECT ARRAY[1e300, 1e300, 1e300] FROM generate_series(1, 10);"
check "the byte cut counts an int4's validity byte: 1000 int4 rows under a 1024-byte cap make batches of 204,204,204,204,184" \
	"$(ar_cut ar_w4 "$PGC_WORKDIR/w4.arrow" 1024)" "1000|1000|204,204,204,204,184"
check "the byte cut counts a numeric's text form: 10 rows of 1e1000 under a 1024-byte cap make 10 batches of 1" \
	"$(ar_cut ar_wnum "$PGC_WORKDIR/wnum.arrow" 1024)" "10|10|1,1,1,1,1,1,1,1,1,1"
check "the byte cut counts a list's elements as written: 10 rows of three 1e300 under a 1024-byte cap make 10 batches of 1" \
	"$(ar_cut ar_wlist "$PGC_WORKDIR/wlist.arrow" 1024)" "10|10|1,1,1,1,1,1,1,1,1,1"

# The incoming row's estimate must count every column shape, or a large row joins a
# nearly full batch and takes it past the cap (#1843 review, second round). Under a
# 65536-byte cap, each of these rows buffers about 10 KB, so 40 rows make batches of
# 6,6,6,6,6,6,4. A composite of one 10000-byte text buffers its validity byte, then
# its field's validity, offset and bytes. A text[] of two 5000-byte texts buffers its
# list validity and offset, then each element's validity, offset and bytes. An int[]
# of 2000 elements buffers 2000 x (1 validity + 4) = 10000 bytes.
psql_run "CREATE TYPE ar_rec AS (t text);
          CREATE TABLE ar_wst (id int, r ar_rec) USING pgcolumnar;
          INSERT INTO ar_wst SELECT g, ROW(repeat('x', 10000))::ar_rec FROM generate_series(1, 40) g;
          CREATE TABLE ar_wtl (id int, a text[]) USING pgcolumnar;
          INSERT INTO ar_wtl SELECT g, ARRAY[repeat('x', 5000), repeat('y', 5000)] FROM generate_series(1, 40) g;
          CREATE TABLE ar_wil (id int, a int[]) USING pgcolumnar;
          INSERT INTO ar_wil SELECT g, array_fill(7, ARRAY[2000]) FROM generate_series(1, 40) g;"
check "the byte cut counts a composite's fields as written: 40 rows of a 10000-byte text field under a 65536-byte cap make batches of 6,6,6,6,6,6,4" \
	"$(ar_cut ar_wst "$PGC_WORKDIR/wst.arrow" 65536)" "40|40|6,6,6,6,6,6,4"
check "the byte cut counts a text list's elements as written: 40 rows of two 5000-byte texts under a 65536-byte cap make batches of 6,6,6,6,6,6,4" \
	"$(ar_cut ar_wtl "$PGC_WORKDIR/wtl.arrow" 65536)" "40|40|6,6,6,6,6,6,4"
check "the byte cut counts an int list's elements as written: 40 rows of 2000 int4 under a 65536-byte cap make batches of 6,6,6,6,6,6,4" \
	"$(ar_cut ar_wil "$PGC_WORKDIR/wil.arrow" 65536)" "40|40|6,6,6,6,6,6,4"
# A row larger than the cap goes in a batch of its own, and no empty batch is written
# before it: 3 rows of a 2000-byte text under a 1024-byte cap make 3 batches of 1.
psql_run "CREATE TABLE ar_wbig (s text) USING pgcolumnar;
          INSERT INTO ar_wbig SELECT repeat('z', 2000) FROM generate_series(1, 3);"
check "a row larger than the byte cap goes in a batch of its own: 3 rows of 2000 bytes under a 1024-byte cap make batches of 1,1,1" \
	"$(ar_cut ar_wbig "$PGC_WORKDIR/wbig.arrow" 1024)" "3|3|1,1,1"

# The writer converts a numeric or jsonb to text once, while it counts the row, and
# keeps the text for the append (#1843 review). Each kept text must reach its own
# value: scalars, list elements (with a NULL among them), and a composite's field.
psql_run "CREATE TYPE ar_tpair AS (x numeric, y text);
          CREATE TABLE ar_txt (id int, n numeric, a numeric[], j jsonb, c ar_tpair) USING pgcolumnar;
          INSERT INTO ar_txt SELECT g,
                 CASE WHEN g % 10 = 0 THEN NULL ELSE g::numeric / 7 END,
                 CASE WHEN g % 7 = 0 THEN NULL ELSE ARRAY[g::numeric / 3, NULL, g * 1e20] END,
                 jsonb_build_object('k', g, 'v', g::numeric / 9),
                 ROW(g::numeric / 11, 't' || g)::ar_tpair
            FROM generate_series(1, 300) g;"
TXT_DIGEST="SELECT string_agg(id || '|' || coalesce(n::text, 'NULL') || '|' || coalesce(array_to_string(a, ',', 'N'), 'NULL')
                   || '|' || j::text || '|' || (c).x::text || '|' || (c).y, ' ' ORDER BY id) FROM ar_txt"
ar_txt_rows="$(q "SELECT pgcolumnar.export_arrow('ar_txt', '$PGC_WORKDIR/txt.arrow')")"
ar_txt_read="$(python3 - "$PGC_WORKDIR/txt.arrow" <<'PY'
import sys
try:
    import pyarrow as pa, pyarrow.ipc as ipc
    t = ipc.open_stream(pa.OSFile(sys.argv[1], 'rb')).read_all().to_pydict()
    def arr(v):
        return "NULL" if v is None else ",".join("N" if e is None else e for e in v)
    print(" ".join("%d|%s|%s|%s|%s|%s" % (i, "NULL" if n is None else n, arr(a), j, c["x"], c["y"])
                   for i, n, a, j, c in sorted(zip(t["id"], t["n"], t["a"], t["j"], t["c"]))))
except Exception as e:
    print("unreadable: %s" % e)
PY
)"
check "every numeric and jsonb text reaches its own value: 300 rows of numeric, numeric[], jsonb and a composite read back from the stream as PostgreSQL prints them" \
	"$ar_txt_rows|$ar_txt_read" "300|$(q "$TXT_DIGEST")"

# ---- a timestamp past Arrow's int64 range is refused, not wrapped (#2085) ------------
# Arrow stores a timestamp as int64 microseconds since 1970-01-01, so its last value is
# 294247-01-10 04:00:54.775807. PostgreSQL timestamps reach 294276-12-31. The writer
# added the epoch shift without an overflow check, so a later value wrapped to a large
# negative number, and the export reported success. Now the export fails with an
# out-of-range error and leaves no file at the target path.
TSOVER="$PGC_WORKDIR/tsover.arrows"
TZOVER="$PGC_WORKDIR/tzover.arrows"
TSEDGE="$PGC_WORKDIR/tsedge.arrows"
psql_run "CREATE TABLE ar_tsover (ts timestamp) USING pgcolumnar;
          INSERT INTO ar_tsover VALUES ('294247-01-10 04:00:54.775808');
          CREATE TABLE ar_tzover (tz timestamptz) USING pgcolumnar;
          INSERT INTO ar_tzover VALUES ('294276-12-31 23:59:59.999999+00');
          CREATE TABLE ar_tsedge (ts timestamp, tz timestamptz) USING pgcolumnar;
          INSERT INTO ar_tsedge VALUES ('294247-01-10 04:00:54.775807', '294247-01-10 04:00:54.775807+00');" >/dev/null
refusal "a timestamp one microsecond past 294247-01-10 04:00:54.775807 is refused as out of range for Arrow, not written as a wrapped negative value (#2085)" \
	"SELECT pgcolumnar.export_arrow('ar_tsover', '$TSOVER')" 'columnar: a value in column "ts" is out of range for an Arrow timestamp' 22008
check "and the refused timestamp export leaves no file at the target path" \
	"$([ -e "$TSOVER" ] && echo present || echo absent)" "absent"
refusal "a timestamptz of 294276-12-31 23:59:59.999999+00 is refused as out of range for Arrow, not written as a wrapped negative value (#2085)" \
	"SELECT pgcolumnar.export_arrow('ar_tzover', '$TZOVER')" 'columnar: a value in column "tz" is out of range for an Arrow timestamp' 22008
edge_rows="$(q "SELECT pgcolumnar.export_arrow('ar_tsedge', '$TSEDGE')")"
edge_read="$(python3 - "$TSEDGE" <<'PY'
import sys
try:
    import pyarrow as pa, pyarrow.ipc as ipc
    t = ipc.open_stream(pa.OSFile(sys.argv[1], 'rb')).read_all()
    print(",".join(str(t.column(n).cast(pa.int64())[0].as_py()) for n in ("ts", "tz")))
except Exception as e:
    print("unreadable: %s" % e)
PY
)"
check "the last timestamp Arrow can hold, 294247-01-10 04:00:54.775807, still exports as int64 9223372036854775807 in timestamp and timestamptz" \
	"$edge_rows|$edge_read" "1|9223372036854775807,9223372036854775807"
psql_run "CREATE TABLE ar_tsback (ts timestamp, tz timestamptz) USING pgcolumnar;" >/dev/null
back_rows="$(q "SELECT pgcolumnar.import_arrow('ar_tsback', '$TSEDGE')")"
back_vals="$(q "SELECT string_agg(ts::text || ',' || (tz AT TIME ZONE 'UTC')::text, ' ') FROM ar_tsback")"
check "and that last timestamp imports back unchanged from the export, in timestamp and timestamptz (#2085)" \
	"$back_rows|$back_vals" "1|294247-01-10 04:00:54.775807,294247-01-10 04:00:54.775807"
# The range check must not refuse a value before 1970-01-01, which Arrow stores as a
# negative number. The last microsecond of 1969 is -1; PostgreSQL's first timestamp,
# 4714-11-24 00:00:00 BC, is -210866803200000000, well inside int64.
TSPRE="$PGC_WORKDIR/tspre.arrows"
psql_run "CREATE TABLE ar_tspre (ts timestamp, tz timestamptz) USING pgcolumnar;
          INSERT INTO ar_tspre VALUES ('1969-12-31 23:59:59.999999', '1969-12-31 23:59:59.999999+00'),
                                      ('4714-11-24 00:00:00 BC', '4714-11-24 00:00:00+00 BC');" >/dev/null
pre_rows="$(q "SELECT pgcolumnar.export_arrow('ar_tspre', '$TSPRE')")"
pre_read="$(python3 - "$TSPRE" <<'PY'
import sys
try:
    import pyarrow as pa, pyarrow.ipc as ipc
    t = ipc.open_stream(pa.OSFile(sys.argv[1], 'rb')).read_all()
    ts, tz = (t.column(n).cast(pa.int64()).to_pylist() for n in ("ts", "tz"))
    print(" ".join("%s,%s" % p for p in zip(ts, tz)))
except Exception as e:
    print("unreadable: %s" % e)
PY
)"
check "a timestamp before 1970 still exports: 1969-12-31 23:59:59.999999 and 4714-11-24 00:00:00 BC read back as int64 -1 and -210866803200000000, in timestamp and timestamptz (#2085 review)" \
	"$pre_rows|$pre_read" "2|-1,-1 -210866803200000000,-210866803200000000"
# The check runs on every timestamp the writer appends, including an array element and a
# composite field. Arrow calls those "item" and the field name; the error must name the
# table column the reader can find, not them.
psql_run "CREATE TABLE ar_tsarr (tsarr timestamp[]) USING pgcolumnar;
          INSERT INTO ar_tsarr VALUES (ARRAY['2000-01-01', '294247-01-10 04:00:54.775808']::timestamp[]);
          CREATE TYPE ar_tsfield AS (t timestamp);
          CREATE TABLE ar_tscomp (tscomp ar_tsfield) USING pgcolumnar;
          INSERT INTO ar_tscomp VALUES (ROW('294247-01-10 04:00:54.775808'));" >/dev/null
refusal "a timestamp[] element past Arrow's range is refused, and the error names the table column, not the Arrow element (#2085)" \
	"SELECT pgcolumnar.export_arrow('ar_tsarr', '$PGC_WORKDIR/tsarr.arrows')" \
	'columnar: a value in column "tsarr" is out of range for an Arrow timestamp' 22008
refusal "a timestamp field of a composite column past Arrow's range is refused, and the error names the table column, not the field (#2085)" \
	"SELECT pgcolumnar.export_arrow('ar_tscomp', '$PGC_WORKDIR/tscomp.arrows')" \
	'columnar: a value in column "tscomp" is out of range for an Arrow timestamp' 22008
# Two levels deep, the parent of the timestamp is itself a child, so its own name
# ("item" or a field name) differs from the table column. Each child must pass the table
# column down, not its own name.
psql_run "CREATE TYPE ar_tsrow AS (a int, ts timestamp);
          CREATE TABLE ar_aoc (aoc ar_tsrow[]) USING pgcolumnar;
          INSERT INTO ar_aoc VALUES (ARRAY[ROW(1, '294247-01-10 04:00:54.775808')::ar_tsrow]);
          CREATE TYPE ar_tsarrrow AS (a int, tsa timestamp[]);
          CREATE TABLE ar_coa (coa ar_tsarrrow) USING pgcolumnar;
          INSERT INTO ar_coa VALUES (ROW(1, ARRAY['294247-01-10 04:00:54.775808'::timestamp]));" >/dev/null
refusal "a timestamp field of an array-of-composites column past Arrow's range is refused, and the error names the table column, not the Arrow element or the field (#2085 review)" \
	"SELECT pgcolumnar.export_arrow('ar_aoc', '$PGC_WORKDIR/aoc.arrows')" \
	'columnar: a value in column "aoc" is out of range for an Arrow timestamp' 22008
refusal "a timestamp[] element inside a composite column past Arrow's range is refused, and the error names the table column, not the field (#2085 review)" \
	"SELECT pgcolumnar.export_arrow('ar_coa', '$PGC_WORKDIR/coa.arrows')" \
	'columnar: a value in column "coa" is out of range for an Arrow timestamp' 22008
# The range check must not refuse an in-range timestamp inside an array or a composite.
# The first and last values here sit next to the two ends of the check: -1 and the
# largest int64.
TSNEST="$PGC_WORKDIR/tsnest.arrows"
psql_run "CREATE TYPE ar_tspair AS (lo timestamp, hi timestamptz);
          CREATE TABLE ar_tsnest (tsa timestamp[], tza timestamptz[], tsc ar_tspair) USING pgcolumnar;
          INSERT INTO ar_tsnest VALUES (
            ARRAY['1969-12-31 23:59:59.999999', '294247-01-10 04:00:54.775807']::timestamp[],
            ARRAY['1969-12-31 23:59:59.999999+00', '294247-01-10 04:00:54.775807+00']::timestamptz[],
            ROW('1969-12-31 23:59:59.999999', '294247-01-10 04:00:54.775807+00')::ar_tspair);" >/dev/null
nest_rows="$(q "SELECT pgcolumnar.export_arrow('ar_tsnest', '$TSNEST')")"
nest_read="$(python3 - "$TSNEST" <<'PY'
import sys
try:
    import pyarrow as pa, pyarrow.ipc as ipc
    t = ipc.open_stream(pa.OSFile(sys.argv[1], 'rb')).read_all()
    lists = [t.column(n).combine_chunks().flatten().cast(pa.int64()).to_pylist() for n in ("tsa", "tza")]
    tsc = t.column("tsc").combine_chunks()
    pair = [tsc.field(n).cast(pa.int64())[0].as_py() for n in ("lo", "hi")]
    print(" ".join(",".join(str(v) for v in vals) for vals in lists + [pair]))
except Exception as e:
    print("unreadable: %s" % e)
PY
)"
check "an in-range timestamp inside an array or a composite still exports: 1969-12-31 23:59:59.999999 and 294247-01-10 04:00:54.775807 read back as int64 -1 and 9223372036854775807 from timestamp[], timestamptz[] and composite fields (#2085 review)" \
	"$nest_rows|$nest_read" "1|-1,9223372036854775807 -1,9223372036854775807 -1,9223372036854775807"
# The refusal's DETAIL tells the reader where Arrow's range ends.
detail_out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
	-d "$PGC_DB" -v ON_ERROR_STOP=1 -q -c "SELECT pgcolumnar.export_arrow('ar_tsover', '$TSOVER')" 2>&1)"
case "$detail_out" in
*"DETAIL:  Arrow stores a timestamp as 64-bit microseconds since 1970-01-01, so its last value is 294247-01-10 04:00:54.775807."*) detail_got="present" ;;
*) detail_got="missing: $(printf '%s' "$detail_out" | tr '\n' ' ')" ;;
esac
check "and the out-of-range timestamp error's DETAIL gives Arrow's last timestamp, 294247-01-10 04:00:54.775807 (#2085 review)" \
	"$detail_got" "present"

# ---- a table with dropped columns exports and imports its live columns (#2076) -----
# A dropped column stays in the tuple descriptor, marked attisdropped. export_arrow
# and import_arrow refused any such table ("does not support dropped columns"). The
# table below loses a middle column and its last column, with rows written before and
# after the drops. The stream must hold the live columns a, c, d, in order, and every
# row. import_arrow must load a stream of a, c, d into a table that has a dropped
# column. That stream comes from a copy of the table with no dropped column, so the
# import is tested on its own, whatever export_arrow does. The dropped column in
# ar_drop_in is text: import_arrow must set every slot to null before it fills the live
# ones, or the dropped slot keeps a stale pointer and the server crashes (#2143 review).
# qerr SQL -> the value, or the ERROR line when the statement fails
qerr() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -At -c "$1" 2>&1)" || { grep -m1 '^ERROR' <<<"$out" || echo "failed: $out"; return; }
	echo "$out"
}
# ar_live PATH -> "columns|rows|md5 of a:c:d ..." read with pyarrow, in the form
# drop_digest reads a table
ar_live() {
	python3 - "$1" <<'PY'
import sys, hashlib
try:
    import pyarrow as pa, pyarrow.ipc as ipc
    t = ipc.open_stream(pa.OSFile(sys.argv[1], 'rb')).read_all()
    d = t.to_pydict()
    rows = sorted(zip(d["a"], d["c"], d["d"]))
    s = " ".join("%d:%s:%d" % (a, "N" if c is None else c, dd) for a, c, dd in rows)
    print("%s|%d|%s" % (",".join(t.schema.names), t.num_rows, hashlib.md5(s.encode()).hexdigest()))
except Exception as e:
    print("unreadable: %s" % e)
PY
}
drop_digest() { echo "SELECT 'a,c,d|' || count(*) || '|' || md5(string_agg(a || ':' || coalesce(c, 'N') || ':' || d, ' ' ORDER BY a)) FROM $1"; }
psql_run "CREATE TABLE ar_drop (a int, junk int, c text, d int8, tail text) USING pgcolumnar;
          INSERT INTO ar_drop SELECT g, -g, CASE WHEN g % 9 = 0 THEN NULL ELSE 'v' || g END, g * 1000, 'x'
            FROM generate_series(1, 150) g;
          ALTER TABLE ar_drop DROP COLUMN junk;
          ALTER TABLE ar_drop DROP COLUMN tail;
          INSERT INTO ar_drop SELECT g, 'w' || g, g * 1000 FROM generate_series(151, 200) g;
          CREATE TABLE ar_nodrop USING pgcolumnar AS SELECT a, c, d FROM ar_drop;
          CREATE TABLE ar_drop_in (a int, junk text, c text, d int8) USING pgcolumnar;
          ALTER TABLE ar_drop_in DROP COLUMN junk;"
ar_drop_want="$(q "$(drop_digest ar_drop)")"
check "export_arrow writes a table with a dropped middle and last column as its live columns a,c,d, every row" \
	"$(qerr "SELECT pgcolumnar.export_arrow('ar_drop', '$PGC_WORKDIR/drop.arrow')")|$(ar_live "$PGC_WORKDIR/drop.arrow")" \
	"200|$ar_drop_want"
q "SELECT pgcolumnar.export_arrow('ar_nodrop', '$PGC_WORKDIR/nodrop.arrow')" >/dev/null
check "import_arrow loads a,c,d into a table with a dropped column, every row" \
	"$(qerr "SELECT pgcolumnar.import_arrow('ar_drop_in', '$PGC_WORKDIR/nodrop.arrow')")|$(qerr "$(drop_digest ar_drop_in)")" \
	"200|$ar_drop_want"

# export_arrow writes at most 16 columns. The limit counts live columns, so a table with
# 16 live columns and 1 dropped column exports, and a table with 17 live columns is
# refused (#2143 review).
wide_cols() { local n=$1 i out="c1 int"; for ((i = 2; i <= n; i++)); do out+=", c$i int"; done; echo "$out"; }
wide_vals() { local n=$1 i out="g"; for ((i = 2; i <= n; i++)); do out+=", g + $i"; done; echo "$out"; }
psql_run "CREATE TABLE ar_w16 (junk text, $(wide_cols 16)) USING pgcolumnar;
          ALTER TABLE ar_w16 DROP COLUMN junk;
          INSERT INTO ar_w16 SELECT $(wide_vals 16) FROM generate_series(1, 5) g;
          CREATE TABLE ar_w17 ($(wide_cols 17)) USING pgcolumnar;
          INSERT INTO ar_w17 SELECT $(wide_vals 17) FROM generate_series(1, 5) g;"
check "export_arrow writes a table with 16 live columns and 1 dropped column, every row" \
	"$(qerr "SELECT pgcolumnar.export_arrow('ar_w16', '$PGC_WORKDIR/w16.arrow')")" "5"
# qstate SQL -> the value, or the ERROR line with its SQLSTATE when the statement
# fails, so a refusal is checked by its code as well as its message
qstate() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -At -v VERBOSITY=verbose -c "$1" 2>&1)" || { grep -m1 '^ERROR' <<<"$out" || echo "failed: $out"; return; }
	echo "$out"
}
check "export_arrow refuses a table with 17 live columns" \
	"$(qstate "SELECT pgcolumnar.export_arrow('ar_w17', '$PGC_WORKDIR/w17.arrow')")" \
	"ERROR:  0A000: columnar.export_arrow supports at most 16 columns"

# A dropped column can be first or last, not only in the middle (#2143 review, second
# round). import_arrow must set the slot of a dropped column to null wherever it sits,
# and its map of live attributes must leave it out. Each table below takes the stream
# of a, c, d; its dropped column is text, last in ar_drop_last and first in
# ar_drop_first.
psql_run "CREATE TABLE ar_drop_last (a int, c text, d int8, junk text) USING pgcolumnar;
          ALTER TABLE ar_drop_last DROP COLUMN junk;
          CREATE TABLE ar_drop_first (junk text, a int, c text, d int8) USING pgcolumnar;
          ALTER TABLE ar_drop_first DROP COLUMN junk;"
check "import_arrow loads a,c,d into a table whose last column is dropped, every row" \
	"$(qerr "SELECT pgcolumnar.import_arrow('ar_drop_last', '$PGC_WORKDIR/nodrop.arrow')")|$(qerr "$(drop_digest ar_drop_last)")" \
	"200|$ar_drop_want"
check "import_arrow loads a,c,d into a table whose first column is dropped, every row" \
	"$(qerr "SELECT pgcolumnar.import_arrow('ar_drop_first', '$PGC_WORKDIR/nodrop.arrow')")|$(qerr "$(drop_digest ar_drop_first)")" \
	"200|$ar_drop_want"

# The reader fills one slot per attribute, dropped ones included, so export_arrow sizes
# its row buffer by every attribute, not by the live ones (#2143 review, second round).
# ar_wdrop keeps 1 live column beside 60 dropped text columns. The first 2000 rows were
# written with text in every dropped column, the next 2000 after the drop. The check
# reads the values back, not only the row count.
xcols() { local i out=""; for ((i = 1; i <= 60; i++)); do out+=", x$i text"; done; echo "$out"; }
xvals() { local i out=""; for ((i = 1; i <= 60; i++)); do out+=", 'x$i-' || g"; done; echo "$out"; }
xdrops() { local i out="DROP COLUMN x1"; for ((i = 2; i <= 60; i++)); do out+=", DROP COLUMN x$i"; done; echo "$out"; }
# one_live READER PATH -> "columns|rows|nulls|md5 of a, ascending" read with pyarrow, in
# the form ONE_LIVE reads the table
one_live() {
	python3 - "$1" "$2" <<'PY'
import sys, hashlib
try:
    import pyarrow as pa
    if sys.argv[1] == "arrow":
        import pyarrow.ipc as ipc
        t = ipc.open_stream(pa.OSFile(sys.argv[2], 'rb')).read_all()
    else:
        import pyarrow.parquet as pq
        t = pq.read_table(sys.argv[2])
    a = t.column("a").to_pylist()
    s = " ".join(str(v) for v in sorted(v for v in a if v is not None))
    print("%s|%d|%d|%s" % (",".join(t.schema.names), t.num_rows, sum(v is None for v in a), hashlib.md5(s.encode()).hexdigest()))
except Exception as e:
    print("unreadable: %s" % e)
PY
}
one_live_sql() { echo "SELECT 'a|' || count(*) || '|' || count(*) FILTER (WHERE a IS NULL) || '|' || md5(string_agg(a::text, ' ' ORDER BY a)) FROM $1"; }
psql_run "CREATE TABLE ar_wdrop (a int$(xcols)) USING pgcolumnar;
          INSERT INTO ar_wdrop SELECT g$(xvals) FROM generate_series(1, 2000) g;
          ALTER TABLE ar_wdrop $(xdrops);
          INSERT INTO ar_wdrop SELECT g FROM generate_series(2001, 4000) g;"
check "export_arrow writes the one live column of a table with 60 dropped text columns, every value" \
	"$(qerr "SELECT pgcolumnar.export_arrow('ar_wdrop', '$PGC_WORKDIR/wdrop.arrow')")|$(one_live arrow "$PGC_WORKDIR/wdrop.arrow")" \
	"4000|$(q "$(one_live_sql ar_wdrop)")"

# The byte cut sizes each row from its live values (#1811, #2143 review). In ar_bdrop a
# dropped column sits before the wide text column, so a row sized from the slots by
# position, not through the map of live attributes, reads the dropped slot in place of
# the text and comes out 10000 bytes short. As in ar_bytes, 40 rows of 10010 bytes
# under a 65536-byte cap make batches of 6,6,6,6,6,6,4.
psql_run "CREATE TABLE ar_bdrop (id int, junk int, s text) USING pgcolumnar;
          ALTER TABLE ar_bdrop DROP COLUMN junk;
          INSERT INTO ar_bdrop SELECT g, repeat(chr(64 + g % 26), 10000) FROM generate_series(1, 40) g;"
check "a record batch is cut at the byte cap on a table with a dropped column before its text column: 40 rows of 10000 bytes make batches of 6,6,6,6,6,6,4" \
	"$(ar_cut ar_bdrop "$PGC_WORKDIR/bdrop.arrow" 65536)" "40|40|6,6,6,6,6,6,4"

# ---- a value Arrow cannot represent is refused, not written as NULL (#2294) --------
# Arrow's date32 and timestamp are plain counts of days and microseconds since
# 1970-01-01, with no infinity, and its decimal128 is a scaled integer with no NaN. The
# writer wrote date, timestamp and timestamptz +-infinity, and a NaN in a numeric(p,s)
# column, as NULL, and reported success. Now the export fails, names the table column
# and the value, and leaves no file, as export_parquet does since #2078: 22008 for a
# datetime, as for #2085, and 0A000 for a decimal, as PostgreSQL's own numeric to
# integer casts refuse NaN. A numeric(p,s) cannot hold +-Infinity (PostgreSQL refuses it
# on input), so NaN is the one decimal case. Each case is its own table, so a refusal of
# one value cannot hide a missing refusal of another.
NF_DATE_MSG='which an Arrow date cannot represent'
NF_TS_MSG='which an Arrow timestamp cannot represent'
NF_DEC_MSG='which an Arrow decimal cannot represent'
psql_run "CREATE TABLE ar_nf_dpinf (id int, d date) USING pgcolumnar;
          INSERT INTO ar_nf_dpinf VALUES (1, '2000-01-01'), (2, 'infinity');
          CREATE TABLE ar_nf_dninf (id int, d date) USING pgcolumnar;
          INSERT INTO ar_nf_dninf VALUES (1, '2000-01-01'), (2, '-infinity');
          CREATE TABLE ar_nf_tspinf (id int, ts timestamp) USING pgcolumnar;
          INSERT INTO ar_nf_tspinf VALUES (1, '2000-01-01'), (2, 'infinity');
          CREATE TABLE ar_nf_tsninf (id int, ts timestamp) USING pgcolumnar;
          INSERT INTO ar_nf_tsninf VALUES (1, '2000-01-01'), (2, '-infinity');
          CREATE TABLE ar_nf_tzpinf (id int, tz timestamptz) USING pgcolumnar;
          INSERT INTO ar_nf_tzpinf VALUES (1, '2000-01-01+00'), (2, 'infinity');
          CREATE TABLE ar_nf_tzninf (id int, tz timestamptz) USING pgcolumnar;
          INSERT INTO ar_nf_tzninf VALUES (1, '2000-01-01+00'), (2, '-infinity');
          CREATE TABLE ar_nf_nan (id int, n numeric(10,2)) USING pgcolumnar;
          INSERT INTO ar_nf_nan VALUES (1, 9.99), (2, 'NaN');
          CREATE TABLE ar_nf_darr (id int, da date[]) USING pgcolumnar;
          INSERT INTO ar_nf_darr VALUES (1, ARRAY['2000-01-01', 'infinity']::date[]);
          CREATE TYPE ar_nf_amount AS (amt numeric(12,3));
          CREATE TABLE ar_nf_ncomp (id int, nc ar_nf_amount) USING pgcolumnar;
          INSERT INTO ar_nf_ncomp VALUES (1, ROW('NaN'));
          CREATE TYPE ar_nf_when AS (a int, at timestamptz);
          CREATE TABLE ar_nf_aoc (id int, w ar_nf_when[]) USING pgcolumnar;
          INSERT INTO ar_nf_aoc VALUES (1, ARRAY[ROW(1, '2000-01-01+00'), ROW(2, '-infinity')]::ar_nf_when[]);" >/dev/null
NFDP="$PGC_WORKDIR/nf_dpinf.arrows"
refusal "export_arrow refuses a date of infinity with 22008 and names the column and the value, not writing a NULL (#2294)" \
	"SELECT pgcolumnar.export_arrow('ar_nf_dpinf', '$NFDP')" \
	"columnar: a value in column \"d\" is infinity, $NF_DATE_MSG" 22008
check "and the refused Arrow date export leaves no file at the target path (#2294)" \
	"$([ -e "$NFDP" ] && echo present || echo absent)" "absent"
refusal "export_arrow refuses a date of -infinity with 22008 and names the column and the value, not writing a NULL (#2294)" \
	"SELECT pgcolumnar.export_arrow('ar_nf_dninf', '$PGC_WORKDIR/nf_dninf.arrows')" \
	"columnar: a value in column \"d\" is -infinity, $NF_DATE_MSG" 22008
refusal "export_arrow refuses a timestamp of infinity with 22008 and names the column and the value, not writing a NULL (#2294)" \
	"SELECT pgcolumnar.export_arrow('ar_nf_tspinf', '$PGC_WORKDIR/nf_tspinf.arrows')" \
	"columnar: a value in column \"ts\" is infinity, $NF_TS_MSG" 22008
refusal "export_arrow refuses a timestamp of -infinity with 22008 and names the column and the value, not writing a NULL (#2294)" \
	"SELECT pgcolumnar.export_arrow('ar_nf_tsninf', '$PGC_WORKDIR/nf_tsninf.arrows')" \
	"columnar: a value in column \"ts\" is -infinity, $NF_TS_MSG" 22008
refusal "export_arrow refuses a timestamptz of infinity with 22008 and names the column and the value, not writing a NULL (#2294)" \
	"SELECT pgcolumnar.export_arrow('ar_nf_tzpinf', '$PGC_WORKDIR/nf_tzpinf.arrows')" \
	"columnar: a value in column \"tz\" is infinity, $NF_TS_MSG" 22008
refusal "export_arrow refuses a timestamptz of -infinity with 22008 and names the column and the value, not writing a NULL (#2294)" \
	"SELECT pgcolumnar.export_arrow('ar_nf_tzninf', '$PGC_WORKDIR/nf_tzninf.arrows')" \
	"columnar: a value in column \"tz\" is -infinity, $NF_TS_MSG" 22008
refusal "export_arrow refuses a NaN in a numeric(10,2) column with 0A000 and names the column and the value, not writing a NULL (#2294)" \
	"SELECT pgcolumnar.export_arrow('ar_nf_nan', '$PGC_WORKDIR/nf_nan.arrows')" \
	"columnar: a value in column \"n\" is NaN, $NF_DEC_MSG" 0A000
refusal "export_arrow refuses an infinite date[] element, and the error names the table column, not the Arrow element (#2294)" \
	"SELECT pgcolumnar.export_arrow('ar_nf_darr', '$PGC_WORKDIR/nf_darr.arrows')" \
	"columnar: a value in column \"da\" is infinity, $NF_DATE_MSG" 22008
refusal "export_arrow refuses a NaN in a numeric(12,3) field of a composite column, and the error names the table column, not the field (#2294)" \
	"SELECT pgcolumnar.export_arrow('ar_nf_ncomp', '$PGC_WORKDIR/nf_ncomp.arrows')" \
	"columnar: a value in column \"nc\" is NaN, $NF_DEC_MSG" 0A000
refusal "export_arrow refuses a timestamptz of -infinity in a field of an array-of-composites column, and the error names the table column (#2294)" \
	"SELECT pgcolumnar.export_arrow('ar_nf_aoc', '$PGC_WORKDIR/nf_aoc.arrows')" \
	"columnar: a value in column \"w\" is -infinity, $NF_TS_MSG" 22008
# The DETAIL says what Arrow stores, so a reader knows why the value has no form there.
nf_diag() {	# nf_diag DETAIL|HINT SQL -> that line of the error SQL raises, or what happened
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -v ON_ERROR_STOP=1 -q -c "$2" 2>&1)" && { echo "succeeded"; return; }
	grep -m1 "^$1:  " <<<"$out" | sed "s/^$1:  //" || echo "no $1"
}
check "the Arrow refusals' DETAIL says what Arrow stores: days or microseconds since 1970-01-01 with no infinity, and a decimal128 with no NaN (#2294)" \
	"$(nf_diag DETAIL "SELECT pgcolumnar.export_arrow('ar_nf_dpinf', '$NFDP')")|$(nf_diag DETAIL "SELECT pgcolumnar.export_arrow('ar_nf_tspinf', '$PGC_WORKDIR/nf_tspinf.arrows')")|$(nf_diag DETAIL "SELECT pgcolumnar.export_arrow('ar_nf_nan', '$PGC_WORKDIR/nf_nan.arrows')")" \
	"Arrow stores a date as a count of days since 1970-01-01, with no infinity.|Arrow stores a timestamp as a count of microseconds since 1970-01-01, with no infinity.|A numeric(10,2) column is written as an Arrow decimal128, which has no NaN or infinity."
check "and the Arrow refusals' HINT says to replace the value first, or for a decimal to declare the column unconstrained numeric (#2294)" \
	"$(nf_diag HINT "SELECT pgcolumnar.export_arrow('ar_nf_dninf', '$PGC_WORKDIR/nf_dninf.arrows')")|$(nf_diag HINT "SELECT pgcolumnar.export_arrow('ar_nf_tzninf', '$PGC_WORKDIR/nf_tzninf.arrows')")|$(nf_diag HINT "SELECT pgcolumnar.export_arrow('ar_nf_nan', '$PGC_WORKDIR/nf_nan.arrows')")" \
	"Replace the value before the export, for example with NULL or a far-off date.|Replace the value before the export, for example with NULL or a far-off timestamp.|Replace the value before the export, or declare the column as unconstrained numeric, which is written as text."

# What Arrow can hold must still round-trip exactly: float and double NaN, +-Infinity
# and -0, the first and last finite date PostgreSQL holds, its first timestamp and
# Arrow's last (#2085), the extremes of a numeric(38,10) decimal128, an unconstrained
# numeric's NaN and +-Infinity, which are written as text, and the same values in
# arrays and a composite. The readings are byte for byte: the digest is over
# record_send, the binary form of each row, so -0 against 0 or a lost digit of scale
# shows. import_arrow reads the text back into an unconstrained numeric, so the target
# table has the source's columns.
NFRT_COLS="id int, d date, ts timestamp, tz timestamptz, n numeric(38,10), nu numeric, f4 float4, f8 float8, na numeric[], fa float8[], c ar_nf_amount"
NFRT_VALUES="(1, '4714-11-24 BC', '4714-11-24 00:00:00 BC', '4714-11-24 00:00:00+00 BC', '9999999999999999999999999999.9999999999', 'NaN', 'NaN', 'NaN', '{NaN,Infinity}', '{NaN,-Infinity}', ROW(999999999.999)),
  (2, '5874897-12-31', '294247-01-10 04:00:54.775807', '294247-01-10 04:00:54.775807+00', '-9999999999999999999999999999.9999999999', 'Infinity', 'Infinity', '-Infinity', '{-Infinity,1.5}', '{Infinity,-0}', ROW(-999999999.999)),
  (3, '1970-01-01', '1969-12-31 23:59:59.999999', '1969-12-31 23:59:59.999999+00', '-0.0000000001', '-Infinity', '-0', '-0', NULL, NULL, ROW(NULL)),
  (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
  (5, '2000-01-01', '2000-01-01', '2000-01-01+00', 0, '1.000000000000000000000000000000000000000000001', '1.4e-45', '4.9e-324', '{}', '{}', ROW(0.001))"
nfrt_digest() {	# nfrt_digest TABLE -> md5 over the binary form of each row, by id
	qerr "SELECT md5(string_agg(encode(record_send(t), 'hex'), ',' ORDER BY id)) FROM $1 t"
}
NFRT="$PGC_WORKDIR/nfrt.arrows"
psql_run "CREATE TABLE ar_nfrt ($NFRT_COLS) USING pgcolumnar;
          INSERT INTO ar_nfrt VALUES $NFRT_VALUES;
          CREATE TABLE ar_nfrt_in ($NFRT_COLS) USING pgcolumnar;" >/dev/null
NFRT_SRC="$(nfrt_digest ar_nfrt)"
# Two failed digests are the same text, so the source must be a real digest of 5 rows.
check "premise: the Arrow round-trip source holds 5 rows and its byte digest is an md5 (#2294)" \
	"$(qerr "SELECT count(*) FROM ar_nfrt")|$(grep -cE '^[0-9a-f]{32}$' <<<"$NFRT_SRC")" "5|1"
nfrt_rows="$(qerr "SELECT pgcolumnar.export_arrow('ar_nfrt', '$NFRT')")"
check "export_arrow writes the special values Arrow can hold, and import_arrow loads them back byte for byte: float NaN, +-Infinity and -0, the first and last date and timestamp, numeric(38,10) extremes, and unconstrained numeric NaN and +-Infinity (#2294)" \
	"$nfrt_rows|$(qerr "SELECT pgcolumnar.import_arrow('ar_nfrt_in', '$NFRT')")|$(nfrt_digest ar_nfrt_in)" "5|5|$NFRT_SRC"
# pyarrow, a reader that is not ours: each value in its physical form. Days and
# microseconds since 1970-01-01, the decimal as text, and each float as its IEEE bits,
# so NaN, -0 and the smallest subnormals are exact.
nfrt_arrow="$(python3 - "$NFRT" <<'PY'
import sys, struct
try:
    import pyarrow as pa, pyarrow.ipc as ipc
    t = ipc.open_stream(pa.OSFile(sys.argv[1], 'rb')).read_all()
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
        na, fa, c = t.column("na")[k].as_py(), t.column("fa")[k].as_py(), t.column("c")[k].as_py()
        row.append("-" if na is None else "[" + ",".join(na) + "]")
        row.append("-" if fa is None else "[" + ",".join(bits8(v) for v in fa) + "]")
        row.append("-" if c is None else s(c["amt"]))
        out.append(" ".join(row))
    print(" | ".join(out))
except Exception as e:
    print("unreadable: %s" % e)
PY
)"
check "pyarrow reads each special value Arrow can hold in its exact physical form (#2294)" \
	"$nfrt_arrow" \
	"1 -2440588 -210866803200000000 -210866803200000000 9999999999999999999999999999.9999999999 NaN 7fc00000 7ff8000000000000 [NaN,Infinity] [7ff8000000000000,fff0000000000000] 999999999.999 | 2 2145042905 9223372036854775807 9223372036854775807 -9999999999999999999999999999.9999999999 Infinity 7f800000 fff0000000000000 [-Infinity,1.5] [7ff0000000000000,8000000000000000] -999999999.999 | 3 0 -1 -1 -1E-10 -Infinity 80000000 8000000000000000 - - - | 4 - - - - - - - - - - | 5 10957 946684800000000 946684800000000 0E-10 1.000000000000000000000000000000000000000000001 00000001 0000000000000001 [] [] 0.001"

# Over 1 GiB in one batch at the default cap (#1811's repro). Opt-in, as
# large_values.sh's arm is: the table and its file are each about 1.1 GB. 2200 rows of
# 500000 bytes; each row buffers 500010 bytes, so a 256 MiB batch holds 536 rows and
# the stream has 5 batches (4 of 536, then 56).
OVERAR="over 1 GiB of one column (2200 values of 500000 bytes) exports whole, in 5 record batches of at most 536 rows"
if [ "${PGC_RUN_OVER_1GB:-0}" = 1 ]; then
	HUGEAR="$PGC_WORKDIR/huge.arrow"
	psql_run "CREATE TABLE ar_huge (id int, s text) USING pgcolumnar;
	          SELECT pgcolumnar.set_options('ar_huge', stripe_row_limit => 1000);
	          INSERT INTO ar_huge SELECT g, repeat('x', 500000) FROM generate_series(1, 2200) g;" >/dev/null
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At \
		-c "SET statement_timeout = '900s'" \
		-c "SELECT pgcolumnar.export_arrow('ar_huge', '$HUGEAR')" 2>&1)"
	got="$(grep -m1 '^ERROR' <<<"$out" || tail -1 <<<"$out")"
	check "$OVERAR" "$got|$(ar_batches "$HUGEAR")" "2200|2200|536,536,536,536,56"
	rm -f "$HUGEAR"
	psql_run "DROP TABLE ar_huge;"
else
	check_skip "$OVERAR" "SKIP  $OVERAR (set PGC_RUN_OVER_1GB=1; it needs several GB of memory and disk)" "opt-in heavy arm"
fi

# A row whose written form is far larger than its stored form, after a large row (#1843
# review). Opt-in for the same reason. Row 1 holds 260 MB of text. Row 2 holds 8200
# numerics of 1e100000: about 98 KB stored, but 820 MB as text. Counted by its stored
# size, row 2 joined row 1's group and the export failed with the raw string-buffer
# error. Counted as written, it goes in a group of its own.
WIDEARN="a row of 8200 numerics of 1e100000 (98 KB stored, 820 MB as text) after a 260 MB row exports whole, in 2 record batches of 1"
if [ "${PGC_RUN_OVER_1GB:-0}" = 1 ]; then
	WIDEAR="$PGC_WORKDIR/wide.arrow"
	psql_run "CREATE TABLE ar_wide (id int, t text, n numeric[]) USING pgcolumnar;
	          INSERT INTO ar_wide VALUES (1, repeat('a', 260000000), NULL);
	          INSERT INTO ar_wide SELECT 2, NULL, array_fill(1e100000::numeric, ARRAY[8200]);" >/dev/null
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At \
		-c "SET statement_timeout = '900s'" \
		-c "SELECT pgcolumnar.export_arrow('ar_wide', '$WIDEAR')" 2>&1)"
	got="$(grep -m1 '^ERROR' <<<"$out" || tail -1 <<<"$out")"
	check "$WIDEARN" "$got|$(ar_batches "$WIDEAR")" "2|2|1,1"
	rm -f "$WIDEAR"
	psql_run "DROP TABLE ar_wide;"
else
	check_skip "$WIDEARN" "SKIP  $WIDEARN (set PGC_RUN_OVER_1GB=1; it needs several GB of memory and disk)" "opt-in heavy arm"
fi

pgc_summary
