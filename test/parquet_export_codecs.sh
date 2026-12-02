#!/usr/bin/env bash
#
# Compression and dictionary encoding in the Parquet files we export (#2116).
#
# export_parquet and parallel_export_parquet wrote every column chunk
# UNCOMPRESSED and PLAIN, with no way to ask for anything else, so an export was
# several times the size of the same rows written by pyarrow. Both functions now
# take `compression` (none, snappy, gzip, zstd, lz4_raw), `compression_level`
# and `dictionary`. The default is snappy with dictionary encoding: snappy is
# compiled into every build, so the reader of every build reads the default,
# while gzip, zstd and lz4_raw need the system library at build time.
#
# What this suite pins, each against the product and never against a reader's
# opinion of a file alone:
#   * every codec's file reads back EQUAL TO THE SOURCE through read_parquet,
#     import_parquet and pyarrow, across two row groups, NULLs, every exported
#     type and the nested leaves of an array and a composite;
#   * every column chunk of every row group names the codec asked for, read from
#     the footer by pyarrow, so a writer that compresses and records UNCOMPRESSED,
#     or the reverse, cannot pass on the readers alone;
#   * zstd shrinks a compressible table by a fixed factor, and a higher level
#     writes fewer bytes than a lower one, so a level that is accepted and then
#     ignored is caught. Sizes are bytes of a deterministic encoding, not times;
#   * dictionary encoding: a low-cardinality column gets a dictionary page and
#     RLE_DICTIONARY data, a column of unique values does not, and dictionary
#     => false writes none;
#   * parallel_export_parquet applies the same options in its workers;
#   * an unknown codec, a level out of range or a level for a codec that has
#     none is refused with 22023 before a file is written, a null option with
#     22004, and a positional third argument still names a server.
#
# Usage:  test/parquet_export_codecs.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

if ! python3 -c 'import pyarrow.parquet' 2>/dev/null; then
	pgc_skip pyarrow "pyarrow not available; Parquet export codec suite needs it"
fi

W="$PGC_WORKDIR"
CODECS="none snappy gzip zstd lz4_raw"
# 70003 rows: over PARQUET_ROWGROUP_ROWS (65536), so every file holds two row groups
ROWS=70000
COLS="id int, i2 int2, i8 int8, f4 float4, f8 float8, b bool, lc text, tx text, by bytea,
      d date, tm time, ts timestamp, tz timestamptz, u uuid, n numeric(12,3), a int4[], c ec_pt,
      l8 int8, lf8 float8, lu uuid, ldec numeric(12,3), z int"

# sqlstate SQL -> the SQLSTATE of the failure, or "ok"
sqlstate() {
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$1" 2>&1 >/dev/null)
	[ -z "$out" ] && { echo ok; return; }
	echo "$out" | sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' | head -1
}
bytes() { stat -c %s "$1" 2>/dev/null || echo "missing $1"; }
partbytes() {	# partbytes DIR -> the parts' total bytes
	local t=0 f n=0
	for f in "$1"/*.parquet; do [ -e "$f" ] || continue; t=$(( t + $(stat -c %s "$f") )); n=$((n + 1)); done
	[ "$n" -gt 0 ] && echo "$t" || echo "no parts in $1"
}
# smaller A B -> "yes" when A < B, else both sizes
smaller() {
	if [[ "$1" =~ ^[0-9]+$ && "$2" =~ ^[0-9]+$ ]] && [ "$1" -lt "$2" ]; then echo yes
	else echo "no ($1 vs $2)"; fi
}

# The footer reader: pyarrow, which shares no code with the writer.
#   meta.py codecs FILE...  -> "<codec set> in <n> row groups"
#   meta.py dict FILE...    -> leaf paths with a dictionary page and RLE_DICTIONARY
#                              data in every row group, or "none"
#   meta.py rows FILE REF   -> md5 of the rows rendered as the SQL below renders the
#                              source, then "|" and whether FILE reads equal to REF
cat > "$W/meta.py" <<'PY'
import hashlib, sys
import pyarrow.parquet as pq
mode, files = sys.argv[1], sys.argv[2:]
if mode == "codecs":
    seen, rgs = set(), 0
    for f in files:
        m = pq.ParquetFile(f).metadata
        rgs += m.num_row_groups
        for i in range(m.num_row_groups):
            for j in range(m.num_columns):
                seen.add(m.row_group(i).column(j).compression)
    print(",".join(sorted(seen)) or "no chunks", "in", rgs, "row groups")
elif mode == "dict":
    per = {}
    for f in files:
        m = pq.ParquetFile(f).metadata
        for i in range(m.num_row_groups):
            for j in range(m.num_columns):
                c = m.row_group(i).column(j)
                per.setdefault(c.path_in_schema, []).append(
                    c.has_dictionary_page and "RLE_DICTIONARY" in c.encodings)
    print(",".join(sorted(p for p, v in per.items() if all(v))) or "none")
elif mode == "rows":
    def r(v):
        if v is None:
            return "~"
        if isinstance(v, bool):
            return "true" if v else "false"
        if isinstance(v, bytes):
            return v.hex()
        return str(v)
    lines = []
    for row in pq.read_table(files[0]).to_pylist():
        a = row["a"]
        c = row["c"] or {"x": None, "y": None}
        lines.append("|".join([r(row[k]) for k in ("id", "i2", "i8", "b", "lc", "tx", "by", "d", "ts", "u", "n")]
                              + ["~" if a is None else ",".join(r(e) for e in a), r(c["x"]), r(c["y"])]
                              + [r(row[k]) for k in ("l8", "lu", "ldec", "z")]))
    same = pq.read_table(files[0]).equals(pq.read_table(files[1]))
    print(hashlib.md5("\n".join(sorted(lines)).encode()).hexdigest() + "|" + str(same))
PY
meta() { python3 "$W/meta.py" "$@" 2>&1 | tail -1; }

psql_run "CREATE SERVER ec_srv FOREIGN DATA WRAPPER pgcolumnar_parquet;"
psql_run "CREATE TYPE ec_pt AS (x int, y text);"
psql_run "CREATE TABLE ec_h ($COLS);"
# Every column has NULLs (one row in nine) and three all-NULL rows follow; z is
# NULL in every row. lc, i2, d, the array's elements, both composite fields, l8,
# lf8, lu and ldec are low-cardinality, so they take the dictionary: INT32,
# INT64, DOUBLE, BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY (UUID and DECIMAL) leaves,
# nested and not. tx, u, f8 and n are unique, so they do not.
psql_run "INSERT INTO ec_h
          SELECT g,
                 CASE WHEN g % 9 = 0 THEN NULL ELSE g % 100 END,
                 CASE WHEN g % 9 = 1 THEN NULL ELSE g::int8 * 1000 END,
                 CASE WHEN g % 9 = 2 THEN NULL ELSE g / 3.0 END,
                 CASE WHEN g % 9 = 3 THEN NULL ELSE g / 7.0 END,
                 CASE WHEN g % 9 = 4 THEN NULL ELSE g % 2 = 0 END,
                 CASE WHEN g % 9 = 5 THEN NULL ELSE 'category-' || (g % 5) END,
                 CASE WHEN g % 9 = 6 THEN NULL ELSE 'row-' || g END,
                 CASE WHEN g % 9 = 7 THEN NULL ELSE decode(lpad(to_hex(g), 6, '0'), 'hex') END,
                 CASE WHEN g % 9 = 8 THEN NULL ELSE DATE '2000-01-01' + g % 1000 END,
                 CASE WHEN g % 9 = 0 THEN NULL ELSE TIME '00:00' + (g % 86400 || ' s')::interval END,
                 CASE WHEN g % 9 = 1 THEN NULL ELSE TIMESTAMP '2000-01-01' + (g || ' s')::interval END,
                 CASE WHEN g % 9 = 2 THEN NULL ELSE TIMESTAMPTZ '2000-01-01 00:00+00' + (g || ' s')::interval END,
                 CASE WHEN g % 9 = 3 THEN NULL ELSE md5(g::text)::uuid END,
                 CASE WHEN g % 9 = 4 THEN NULL ELSE g / 7.0 END,
                 CASE WHEN g % 9 = 5 THEN NULL ELSE ARRAY[g % 4, CASE WHEN g % 5 = 0 THEN NULL ELSE g % 3 END] END,
                 CASE WHEN g % 9 = 6 THEN NULL ELSE ROW(g % 3, CASE WHEN g % 7 = 0 THEN NULL ELSE 'y' || g % 4 END)::ec_pt END,
                 CASE WHEN g % 9 = 7 THEN NULL ELSE (g % 5)::int8 * 1000000000000 END,
                 CASE WHEN g % 9 = 8 THEN NULL ELSE (g % 3) * 0.5 END,
                 CASE WHEN g % 9 = 0 THEN NULL ELSE md5((g % 4)::text)::uuid END,
                 CASE WHEN g % 9 = 1 THEN NULL ELSE (g % 6) / 4.0 END,
                 NULL
          FROM generate_series(1, $ROWS) g;
          INSERT INTO ec_h (id) VALUES (0), (-1), (-2);"
psql_run "CREATE TABLE ec_c ($COLS) USING pgcolumnar; INSERT INTO ec_c SELECT * FROM ec_h;"

SRC="$(pgc_set_hash "SELECT * FROM ec_h")"
# the source rendered as meta.py renders a file, NULL as ~
SRCROWS="$(q "SELECT md5(string_agg(l, E'\n' ORDER BY l COLLATE \"C\")) FROM (
  SELECT concat_ws('|', id, coalesce(i2::text, '~'), coalesce(i8::text, '~'), coalesce(b::text, '~'),
         coalesce(lc, '~'), coalesce(tx, '~'), coalesce(encode(by, 'hex'), '~'), coalesce(d::text, '~'),
         coalesce(ts::text, '~'), coalesce(replace(u::text, '-', ''), '~'), coalesce(n::text, '~'),
         coalesce(array_to_string(a, ',', '~'), '~'), coalesce((c).x::text, '~'), coalesce((c).y, '~'),
         coalesce(l8::text, '~'), coalesce(replace(lu::text, '-', ''), '~'), coalesce(ldec::text, '~'),
         coalesce(z::text, '~')) AS l
  FROM ec_h) s")"
check_num "premise: the source holds the generator's rows" "$(q "SELECT count(*) FROM ec_h")" "$((ROWS + 3))"

# The reference file: no codec, no dictionary, the PLAIN writer every earlier
# export suite validated. pyarrow compares each codec's file with it whole, which
# covers the float, time and timestamptz columns the rendering above leaves out.
psql_run "SELECT pgcolumnar.export_parquet('ec_c', '$W/ref.parquet', compression => 'none', dictionary => false);"
check "premise: the reference file reads equal to the source through pyarrow" \
	"$(meta rows "$W/ref.parquet" "$W/ref.parquet")" "$SRCROWS|True"
check "premise: the reference file holds no dictionary page" "$(meta dict "$W/ref.parquet")" "none"

pyname() { case "$1" in none) echo UNCOMPRESSED;; lz4_raw) echo LZ4;; *) echo "${1^^}";; esac; }
rp() { pgc_set_hash "SELECT * FROM pgcolumnar.read_parquet('$1') AS r($COLS)"; }

for c in $CODECS; do
	psql_run "SELECT pgcolumnar.export_parquet('ec_c', '$W/e_$c.parquet', compression => '$c');"
	# pyarrow names the LZ4_RAW codec "LZ4"
	check "compression $c: every column chunk of both row groups names the codec" \
		"$(meta codecs "$W/e_$c.parquet")" "$(pyname "$c") in 2 row groups"
	check "compression $c: read_parquet returns the source rows" "$(rp "$W/e_$c.parquet")" "$SRC"
	psql_run "CREATE TABLE ec_b_$c ($COLS) USING pgcolumnar;"
	q "SELECT pgcolumnar.import_parquet('ec_b_$c', '$W/e_$c.parquet')" >/dev/null
	check "compression $c: import_parquet loads the source rows" \
		"$(pgc_set_hash "SELECT * FROM ec_b_$c")" "$SRC"
	check "compression $c: pyarrow reads the source rows" \
		"$(meta rows "$W/e_$c.parquet" "$W/ref.parquet")" "$SRCROWS|True"
done

# ---- the default ------------------------------------------------------------
psql_run "SELECT pgcolumnar.export_parquet('ec_c', '$W/e_default.parquet');"
check "with no compression argument every column chunk is SNAPPY" \
	"$(meta codecs "$W/e_default.parquet")" "SNAPPY in 2 row groups"
check "with no compression argument read_parquet returns the source rows" \
	"$(rp "$W/e_default.parquet")" "$SRC"

# ---- dictionary encoding ----------------------------------------------------
DICTS="a.list.element,c.x,c.y,d,i2,l8,lc,ldec,lf8,lu"
check "dictionary on: exactly the low-cardinality leaves carry a dictionary page and RLE_DICTIONARY data" \
	"$(meta dict "$W/e_none.parquet")" "$DICTS"
check "with no dictionary argument the same leaves are dictionary-encoded" \
	"$(meta dict "$W/e_default.parquet")" "$DICTS"
psql_run "SELECT pgcolumnar.export_parquet('ec_c', '$W/e_zstd_nodict.parquet', compression => 'zstd', dictionary => false);"
check "dictionary off: no column chunk carries a dictionary page" "$(meta dict "$W/e_zstd_nodict.parquet")" "none"
check "dictionary off with zstd: pyarrow reads the source rows" \
	"$(meta rows "$W/e_zstd_nodict.parquet" "$W/ref.parquet")" "$SRCROWS|True"

# ---- sizes, on a compressible table -----------------------------------------
psql_run "CREATE TABLE ec_s (id int, k text, v int8) USING pgcolumnar;
          INSERT INTO ec_s SELECT g, 'category-' || (g % 7), g % 1000 FROM generate_series(1, 100000) g;"
for c in $CODECS; do
	psql_run "SELECT pgcolumnar.export_parquet('ec_s', '$W/s_$c.parquet', compression => '$c', dictionary => false);"
done
NONE="$(bytes "$W/s_none.parquet")"
for c in snappy gzip zstd lz4_raw; do
	check "compression $c writes a smaller file than none" "$(smaller "$(bytes "$W/s_$c.parquet")" "$NONE")" "yes"
done
ZSTD="$(bytes "$W/s_zstd.parquet")"
check "zstd writes at most a third of the uncompressed bytes of a compressible table" \
	"$( [[ "$ZSTD" =~ ^[0-9]+$ && "$NONE" =~ ^[0-9]+$ ]] && [ $((ZSTD * 3)) -le "$NONE" ] && echo yes || echo "no ($ZSTD vs $NONE)")" "yes"
psql_run "SELECT pgcolumnar.export_parquet('ec_s', '$W/s_dict.parquet', compression => 'none');"
check "dictionary encoding alone writes a smaller file than PLAIN" \
	"$(smaller "$(bytes "$W/s_dict.parquet")" "$NONE")" "yes"
for lv in 1 19; do
	psql_run "SELECT pgcolumnar.export_parquet('ec_s', '$W/s_z$lv.parquet', compression => 'zstd', compression_level => $lv, dictionary => false);"
done
for lv in 1 9; do
	psql_run "SELECT pgcolumnar.export_parquet('ec_s', '$W/s_g$lv.parquet', compression => 'gzip', compression_level => $lv, dictionary => false);"
done
check "zstd level 19 writes a smaller file than level 1" \
	"$(smaller "$(bytes "$W/s_z19.parquet")" "$(bytes "$W/s_z1.parquet")")" "yes"
check "gzip level 9 writes a smaller file than level 1" \
	"$(smaller "$(bytes "$W/s_g9.parquet")" "$(bytes "$W/s_g1.parquet")")" "yes"
check "zstd level 19 reads back the compressible table" \
	"$(pgc_set_hash "SELECT * FROM pgcolumnar.read_parquet('$W/s_z19.parquet') AS r(id int, k text, v int8)")" \
	"$(pgc_set_hash "SELECT * FROM ec_s")"

# ---- numeric, json and jsonb, which the export writes as text ---------------
psql_run "CREATE TABLE ec_t (id int, nu numeric, j json, jb jsonb) USING pgcolumnar;
          INSERT INTO ec_t SELECT g, CASE WHEN g % 4 = 0 THEN NULL ELSE g / 3.0 END,
                 ('{\"a\": ' || g % 3 || '}')::json, ('{\"b\": ' || g || '}')::jsonb
          FROM generate_series(1, 5000) g;"
psql_run "SELECT pgcolumnar.export_parquet('ec_t', '$W/t_zstd.parquet', compression => 'zstd');"
check "numeric, json and jsonb written as text with zstd read back through pyarrow as their text" \
	"$(python3 -c "
import hashlib, pyarrow.parquet as pq
rows = pq.read_table('$W/t_zstd.parquet').to_pylist()
print(hashlib.md5('\n'.join(sorted('|'.join('~' if r[k] is None else str(r[k]) for k in ('id', 'nu', 'j', 'jb')) for r in rows)).encode()).hexdigest())" 2>&1 | tail -1)" \
	"$(q "SELECT md5(string_agg(l, E'\n' ORDER BY l COLLATE \"C\")) FROM (SELECT concat_ws('|', id, coalesce(nu::text, '~'), coalesce(j::text, '~'), coalesce(jb::text, '~')) AS l FROM ec_t) s")"

# ---- options are case-insensitive, and pass through the server form ---------
psql_run "SELECT pgcolumnar.export_parquet('ec_c', '$W/e_upper.parquet', compression => 'ZSTD');"
check "a codec name is read in any case: ZSTD writes ZSTD chunks" \
	"$(meta codecs "$W/e_upper.parquet")" "ZSTD in 2 row groups"
psql_run "SELECT pgcolumnar.export_parquet('ec_c', '$W/e_srv.parquet', 'ec_srv', compression => 'gzip');"
check "through a server, compression gzip: every column chunk is GZIP" \
	"$(meta codecs "$W/e_srv.parquet")" "GZIP in 2 row groups"
check "through a server, compression gzip: read_parquet returns the source rows" \
	"$(rp "$W/e_srv.parquet")" "$SRC"

# ---- refusals ---------------------------------------------------------------
check "an unknown codec is refused (22023)" \
	"$(sqlstate "SELECT pgcolumnar.export_parquet('ec_c', '$W/bad1.parquet', compression => 'brotli')")" "22023"
check "lz4 without _raw is refused (22023)" \
	"$(sqlstate "SELECT pgcolumnar.export_parquet('ec_c', '$W/bad2.parquet', compression => 'lz4')")" "22023"
check "zstd level 0 is refused (22023)" \
	"$(sqlstate "SELECT pgcolumnar.export_parquet('ec_c', '$W/bad3.parquet', compression => 'zstd', compression_level => 0)")" "22023"
check "zstd level 23 is refused (22023)" \
	"$(sqlstate "SELECT pgcolumnar.export_parquet('ec_c', '$W/bad4.parquet', compression => 'zstd', compression_level => 23)")" "22023"
check "gzip level 10 is refused (22023)" \
	"$(sqlstate "SELECT pgcolumnar.export_parquet('ec_c', '$W/bad5.parquet', compression => 'gzip', compression_level => 10)")" "22023"
check "a level for snappy, which has none, is refused (22023)" \
	"$(sqlstate "SELECT pgcolumnar.export_parquet('ec_c', '$W/bad6.parquet', compression => 'snappy', compression_level => 3)")" "22023"
check "a null compression is refused (22004)" \
	"$(sqlstate "SELECT pgcolumnar.export_parquet('ec_c', '$W/bad7.parquet', compression => NULL)")" "22004"
check "a null dictionary is refused (22004)" \
	"$(sqlstate "SELECT pgcolumnar.export_parquet('ec_c', '$W/bad8.parquet', dictionary => NULL)")" "22004"
check "parallel_export_parquet refuses an unknown codec (22023)" \
	"$(sqlstate "SELECT pgcolumnar.parallel_export_parquet('ec_c', '$W/pbad1', 2, compression => 'brotli')")" "22023"
check "parallel_export_parquet refuses zstd level 23 (22023)" \
	"$(sqlstate "SELECT pgcolumnar.parallel_export_parquet('ec_c', '$W/pbad2', 2, compression => 'zstd', compression_level => 23)")" "22023"
check "no refused export left a file behind" \
	"$(ls -d "$W"/bad*.parquet* "$W"/pbad*/*.parquet 2>/dev/null | wc -l | tr -d ' ') files" "0 files"
check "a positional third argument still names a server (42704)" \
	"$(sqlstate "SELECT pgcolumnar.export_parquet('ec_c', '$W/bad9.parquet', 'ec_no_such_server')")" "42704"
check "a null server is still refused (22004)" \
	"$(sqlstate "SELECT pgcolumnar.export_parquet('ec_c', '$W/bad10.parquet', NULL)")" "22004"

# ---- parallel_export_parquet ------------------------------------------------
psql_run "SELECT pgcolumnar.parallel_export_parquet('ec_c', '$W/p_zstd', 2, compression => 'zstd');"
check "parallel_export_parquet with zstd: every column chunk of every part is ZSTD" \
	"$(meta codecs "$W"/p_zstd/*.parquet | sed 's/ in [0-9]* row groups//')" "ZSTD"
check "parallel_export_parquet with zstd: read_parquet over the parts returns the source rows" \
	"$(pgc_set_hash "SELECT * FROM pgcolumnar.read_parquet('$W/p_zstd/*.parquet') AS r($COLS)")" "$SRC"
psql_run "SELECT pgcolumnar.parallel_export_parquet('ec_c', '$W/p_default', 2);"
check "parallel_export_parquet with no compression argument writes SNAPPY parts" \
	"$(meta codecs "$W"/p_default/*.parquet | sed 's/ in [0-9]* row groups//')" "SNAPPY"
check "parallel_export_parquet with no dictionary argument dictionary-encodes the low-cardinality leaves" \
	"$(meta dict "$W"/p_default/*.parquet)" "$DICTS"
psql_run "SELECT pgcolumnar.parallel_export_parquet('ec_c', '$W/p_nodict', 2, compression => 'lz4_raw', dictionary => false);"
check "parallel_export_parquet with dictionary off writes no dictionary page" \
	"$(meta dict "$W"/p_nodict/*.parquet)" "none"
check "parallel_export_parquet with lz4_raw: read_parquet over the parts returns the source rows" \
	"$(pgc_set_hash "SELECT * FROM pgcolumnar.read_parquet('$W/p_nodict/*.parquet') AS r($COLS)")" "$SRC"
for lv in 1 19; do
	psql_run "SELECT pgcolumnar.parallel_export_parquet('ec_s', '$W/p_z$lv', 2, compression => 'zstd', compression_level => $lv, dictionary => false);"
done
check "parallel_export_parquet applies the level: zstd level 19 parts are smaller than level 1" \
	"$(smaller "$(partbytes "$W/p_z19")" "$(partbytes "$W/p_z1")")" "yes"

pgc_summary
