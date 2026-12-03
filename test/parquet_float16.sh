#!/usr/bin/env bash
#
# pgColumnar reads a Parquet FLOAT16 column as real or double precision (#2122).
#
# FLOAT16 is a logical type on a 2-byte FIXED_LEN_BYTE_ARRAY: an IEEE 754 half
# precision value, little-endian. pyarrow writes it for pa.float16(). Before
# #2122 the reader ignored the annotation and saw a plain 2-byte binary, so
# parquet_schema advised bytea, and read_parquet, import_parquet and a foreign
# table refused real with 42804. The reader now converts each value exactly:
# every half value, subnormals, both zeros, both infinities and NaN included, is
# exactly representable in a float4.
#
# The oracle is Python's, not the reader's: numpy's float16 -> float32 cast when
# numpy is importable, and the standard library's struct "<e" otherwise (both
# exact; they agree on all 65536 patterns). Each value is put in a canonical text
# form that both sides can produce without rounding -- NaN (any payload), the
# infinities, or a sign and the integer value * 2^24, which every finite half
# value is a whole multiple of -- and the comparison is an md5 of "id|value"
# lines in id order, the id being the bit pattern.
#
# Every arm needs pyarrow to write the files, so without it each is skipped by
# name (#1215).
#
# Usage:  test/parquet_float16.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is
# test/pytest/test_parquet_float16.py, with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

W="$PGC_WORKDIR/pqf16"
mkdir -p "$W"; chmod 777 "$W"
if [ "$(id -u)" = "0" ]; then chown postgres "$W"; fi

ALL_CHECKS=(
	"premise: pyarrow wrote the column as Float16 on a 2-byte FIXED_LEN_BYTE_ARRAY"
	"premise: all.parquet is PLAIN and all_dict.parquet is dictionary-encoded"
	"premise: the oracle holds 2046 NaN patterns, both infinities, 2046 subnormals, both zeros and 4 NULLs"
	"premise: read as bytea, the full file holds 65536 distinct 2-byte values and 4 NULLs"
	"parquet_schema advises real for a FLOAT16 column"
	"read_parquet into real: all 65536 bit patterns and the NULLs match the oracle"
	"read_parquet into real from a dictionary-encoded file matches the oracle"
	"read_parquet into double precision matches the oracle"
	"import_parquet into real matches the oracle"
	"import_parquet into double precision matches the oracle"
	"a foreign table with a real column matches the oracle"
	"a foreign table with a double precision column matches the oracle"
	"read_parquet into real gives the issue's 1.5, -2.25, Infinity and NULL"
	"read_parquet into real gives -0, the subnormal bounds, the normal bounds, -Infinity and NaN"
	"the four NULL rows read as NULL into real"
	"a list of FLOAT16 reads into real[], with its NULL list, empty list and NULL element"
	"a FLOAT16 column is refused for an integer target with 42804"
	"a FLOAT16 column still reads as bytea, its raw little-endian bytes"
)
if ! python3 -c 'import pyarrow.parquet' 2>/dev/null; then
	for c in "${ALL_CHECKS[@]}"; do
		check_skip "$c" "SKIP  $c (pyarrow is optional on a developer box, see #1215)" \
			"pyarrow is optional on a developer box, see #1215"
	done
	pgc_summary
fi

psql_run "CREATE FUNCTION pgc_try(q text) RETURNS text LANGUAGE plpgsql AS \$\$
          BEGIN EXECUTE q; RETURN 'NO ERROR';
          EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE; END \$\$;"
sqlstate() { q "SELECT pgc_try(\$q\$$1\$q\$);"; }

# ---- the files, and the oracle ---------------------------------------------
# all.parquet and all_dict.parquet: id 0..65535 holds the half whose bit pattern
# is id, then ids 65536..65539 are NULL. The values are laid in as raw bytes, so
# no float conversion stands between the pattern and the file. few.parquet is the
# issue's file (1.5, -2.25, inf, NULL) and then the edge patterns.
# Output: the oracle md5, then the oracle's class counts, then which oracle ran.
ORACLE="$(python3 - "$W" <<'PY'
import sys, struct, hashlib, math
import pyarrow as pa, pyarrow.parquet as pq
W = sys.argv[1]
N = 65536

def halves(patterns, nulls=0):
    data = pa.py_buffer(b"".join(struct.pack("<H", p) for p in patterns))
    a = pa.Array.from_buffers(pa.float16(), len(patterns), [None, data])
    return pa.concat_arrays([a, pa.nulls(nulls, pa.float16())]) if nulls else a

t = pa.table({"id": pa.array(range(N + 4), pa.int32()), "h": halves(range(N), 4)})
pq.write_table(t, f"{W}/all.parquet", use_dictionary=False)
pq.write_table(t, f"{W}/all_dict.parquet")
few = [0x3E00, 0xC080, 0x7C00, None,
       0x8000, 0x0001, 0x8001, 0x03FF, 0x0400, 0x7BFF, 0xFBFF, 0xFC00, 0x7E00]
fh = halves([p for p in few if p is not None][:3])
fh = pa.concat_arrays([fh, pa.nulls(1, pa.float16()), halves([p for p in few[4:]])])
pq.write_table(pa.table({"id": pa.array(range(1, len(few) + 1), pa.int32()), "h": fh}),
               f"{W}/few.parquet")
# [1.5, -2.25], NULL, [], [inf, NULL]
la = pa.ListArray.from_arrays(pa.array([0, 2, 2, 2, 4], pa.int32()),
                              pa.concat_arrays([halves([0x3E00, 0xC080, 0x7C00]), pa.nulls(1, pa.float16())]),
                              mask=pa.array([False, True, False, False]))
pq.write_table(pa.table({"id": pa.array([1, 2, 3, 4], pa.int32()), "a": la}), f"{W}/list.parquet")

try:
    import numpy as np
    vals = [float(x) for x in np.arange(N, dtype=np.uint16).view(np.float16).astype(np.float32)]
    which = "numpy"
except ImportError:
    vals = [struct.unpack("<e", struct.pack("<H", p))[0] for p in range(N)]
    which = "struct"

def canon(v):
    if v is None:
        return "NULL"
    if math.isnan(v):
        return "NaN"
    if math.isinf(v):
        return "-Infinity" if v < 0 else "Infinity"
    m = abs(v) * 16777216
    assert m == int(m)
    return ("-" if math.copysign(1.0, v) < 0 else "") + str(int(m))

lines = [f"{i}|{canon(v)}" for i, v in enumerate(vals)] + [f"{i}|NULL" for i in range(N, N + 4)]
print(hashlib.md5("\n".join(lines).encode()).hexdigest())
nan = sum(math.isnan(v) for v in vals)
inf = sum(math.isinf(v) for v in vals)
sub = sum(v != 0 and not math.isnan(v) and abs(v) < 2.0 ** -14 for v in vals)
zero = sum(v == 0 for v in vals)
print(f"nan={nan} inf={inf} sub={sub} zero={zero} null={sum(l.endswith('|NULL') for l in lines)}")
print(which)
PY
)"
chmod 644 "$W"/*.parquet 2>/dev/null
ORACLE_MD5="$(sed -n 1p <<<"$ORACLE")"
echo "oracle: $(sed -n 3p <<<"$ORACLE")"

check "premise: pyarrow wrote the column as Float16 on a 2-byte FIXED_LEN_BYTE_ARRAY" \
	"$(python3 - "$W/all.parquet" <<'PY'
import sys, pyarrow.parquet as pq
c = pq.ParquetFile(sys.argv[1]).schema.column(1)
print(f"{c.logical_type}|{c.physical_type}|{c.length}")
PY
)" "Float16|FIXED_LEN_BYTE_ARRAY|2"
check "premise: all.parquet is PLAIN and all_dict.parquet is dictionary-encoded" \
	"$(python3 - "$W" <<'PY'
import sys, pyarrow.parquet as pq
print("|".join(str(any("RLE_DICTIONARY" in pq.ParquetFile(f"{sys.argv[1]}/{f}.parquet").metadata
                         .row_group(g).column(1).encodings
                       for g in range(pq.ParquetFile(f"{sys.argv[1]}/{f}.parquet").metadata.num_row_groups)))
               for f in ("all", "all_dict")))
PY
)" "False|True"
check "premise: the oracle holds 2046 NaN patterns, both infinities, 2046 subnormals, both zeros and 4 NULLs" \
	"$(sed -n 2p <<<"$ORACLE")" "nan=2046 inf=2 sub=2046 zero=2 null=4"
check "premise: read as bytea, the full file holds 65536 distinct 2-byte values and 4 NULLs" \
	"$(q "SELECT count(DISTINCT h) || ',' || count(*) FILTER (WHERE length(h) = 2)
		|| ',' || count(*) FILTER (WHERE h IS NULL)
		FROM pgcolumnar.read_parquet('$W/all.parquet') AS t(id int, h bytea)")" "65536,65536,4"

check "parquet_schema advises real for a FLOAT16 column" \
	"$(q "SELECT string_agg(column_name || '=' || data_type, ',')
		FROM pgcolumnar.parquet_schema('$W/all.parquet')")" "id=integer,h=real"

# ---- every bit pattern, through each read path -----------------------------
# The canonical form of the oracle above, computed by the server. float4 ->
# float8 and the multiplication by 2^24 are exact, and so the bigint is.
canon_md5() {	# canon_md5 FROM_ITEM -- a relation or subquery with columns id, h
	q "SELECT md5(string_agg(id || '|' || CASE WHEN h IS NULL THEN 'NULL'
			WHEN h = 'NaN' THEN 'NaN'
			WHEN h = 'Infinity' THEN 'Infinity' WHEN h = '-Infinity' THEN '-Infinity'
			ELSE CASE WHEN h::float8::text LIKE '-%' THEN '-' ELSE '' END
				|| (abs(h::float8) * 16777216)::bigint END, chr(10) ORDER BY id)) FROM $1"
}
check_text "read_parquet into real: all 65536 bit patterns and the NULLs match the oracle" \
	"$(canon_md5 "pgcolumnar.read_parquet('$W/all.parquet') AS t(id int, h real)")" "$ORACLE_MD5"
check_text "read_parquet into real from a dictionary-encoded file matches the oracle" \
	"$(canon_md5 "pgcolumnar.read_parquet('$W/all_dict.parquet') AS t(id int, h real)")" "$ORACLE_MD5"
check_text "read_parquet into double precision matches the oracle" \
	"$(canon_md5 "pgcolumnar.read_parquet('$W/all.parquet') AS t(id int, h double precision)")" "$ORACLE_MD5"

psql_run "CREATE TABLE imp4 (id int, h real) USING pgcolumnar;"
psql_run "CREATE TABLE imp8 (id int, h double precision) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.import_parquet('imp4', '$W/all.parquet');" >/dev/null 2>&1
psql_run "SELECT pgcolumnar.import_parquet('imp8', '$W/all.parquet');" >/dev/null 2>&1
check_text "import_parquet into real matches the oracle" "$(canon_md5 imp4)" "$ORACLE_MD5"
check_text "import_parquet into double precision matches the oracle" "$(canon_md5 imp8)" "$ORACLE_MD5"

psql_run "CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet;"
psql_run "CREATE FOREIGN TABLE f4 (id int, h real) SERVER pq OPTIONS (path '$W/all.parquet');"
psql_run "CREATE FOREIGN TABLE f8 (id int, h double precision) SERVER pq OPTIONS (path '$W/all.parquet');"
check_text "a foreign table with a real column matches the oracle" "$(canon_md5 f4)" "$ORACLE_MD5"
check_text "a foreign table with a double precision column matches the oracle" "$(canon_md5 f8)" "$ORACLE_MD5"

# ---- literal values, as PostgreSQL prints a real ----------------------------
FEW="pgcolumnar.read_parquet('$W/few.parquet') AS t(id int, h real)"
check "read_parquet into real gives the issue's 1.5, -2.25, Infinity and NULL" \
	"$(q "SELECT string_agg(coalesce(h::text, 'NULL'), ',' ORDER BY id) FROM $FEW WHERE id <= 4")" \
	"1.5,-2.25,Infinity,NULL"
# 0x8000 -0, 0x0001 2^-24, 0x8001 -2^-24, 0x03ff the largest subnormal, 0x0400
# 2^-14, 0x7bff 65504, 0xfbff -65504, 0xfc00 -inf, 0x7e00 NaN
check "read_parquet into real gives -0, the subnormal bounds, the normal bounds, -Infinity and NaN" \
	"$(q "SELECT string_agg(h::text, ',' ORDER BY id) FROM $FEW WHERE id > 4")" \
	"-0,5.9604645e-08,-5.9604645e-08,6.097555e-05,6.1035156e-05,65504,-65504,-Infinity,NaN"
check "the four NULL rows read as NULL into real" \
	"$(q "SELECT string_agg(id::text, ',' ORDER BY id)
		FROM pgcolumnar.read_parquet('$W/all.parquet') AS t(id int, h real) WHERE h IS NULL")" \
	"65536,65537,65538,65539"
check "a list of FLOAT16 reads into real[], with its NULL list, empty list and NULL element" \
	"$(q "SELECT string_agg(coalesce(a::text, 'NULL'), '|' ORDER BY id)
		FROM pgcolumnar.read_parquet('$W/list.parquet') AS t(id int, a real[])")" \
	"{1.5,-2.25}|NULL|{}|{Infinity,NULL}"

# ---- what is refused, and what still works ---------------------------------
check "a FLOAT16 column is refused for an integer target with 42804" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/few.parquet') AS t(id int, h int)")" "42804"
check "a FLOAT16 column still reads as bytea, its raw little-endian bytes" \
	"$(q "SELECT string_agg(coalesce(h::text, 'NULL'), ',' ORDER BY id)
		FROM pgcolumnar.read_parquet('$W/few.parquet') AS t(id int, h bytea) WHERE id <= 4")" \
	'\x003e,\x80c0,\x007c,NULL'

pgc_summary
