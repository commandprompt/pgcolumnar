#!/usr/bin/env bash
#
# pgcolumnar.read_arrow reads an Arrow IPC stream or file in place (#2121).
#
# There was no way to query an Arrow file without loading it with import_arrow
# first: no read_arrow, and the pgcolumnar_parquet foreign data wrapper refuses
# an Arrow file as "not a Parquet file". read_arrow(path) returns the file's rows
# under a column definition list, as read_parquet does:
#
#   SELECT * FROM pgcolumnar.read_arrow(path) AS t(id int, s text);
#
# It goes through import_arrow's decoder and type rules. The declared columns
# bind to the file's columns BY POSITION, and the counts must be equal: a list
# with fewer or more columns than the file, or a type the file's column cannot be
# read into, is 42804. It is gated by pg_read_server_files as read_parquet is.
#
# The oracles: a columnar table exported by export_arrow, compared row set by
# row set with the table; and pyarrow-written files from
# test/arrow_codec_fixtures.py (LZ4_FRAME and ZSTD bodies, dictionaries, deltas,
# Feather v2), whose md5 the generator computes from pyarrow's own reading,
# every row rendered as text in rid order. A malformed file is XX001 and the
# server stays up: the suite counts "terminated by signal" in the server log.
#
# The pytest twin is test/pytest/test_arrow_read.py, with the same check names.
#
# Usage:  test/arrow_read.sh [PG_CONFIG]
# Written fresh for pgColumnar; it does not reuse any upstream test file.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

python3 -c 'import pyarrow' 2>/dev/null ||
	pgc_skip pyarrow "pyarrow not available; the read_arrow suite builds its files with it"

ra_crashes() {	# a number, or why the log could not be read
	local n
	n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$n" in '' | *[!0-9]*) echo "(server log unreadable)";; *) echo "$n";; esac
}
CRASH0="$(ra_crashes)"

# ra_outcome SQL [ROLE] -> what the statement printed, or "SQLSTATE message" of its error
ra_outcome() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U "${2:-postgres}" -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)"
	case "$out" in
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): \(.*\)$/\1 \2/p' <<<"$out" | head -1;;
		*) printf '%s\n' "$out";;
	esac
}

# ---- fixtures ------------------------------------------------------------------
FX="$PGC_WORKDIR/codec"
mkdir -p "$FX" && chmod 755 "$FX"
declare -A F_PATH F_COLS F_ROWS F_MD5 F_FACTS
while IFS=$'\t' read -r _n _p _c _r _m _f; do
	F_PATH[$_n]="$_p"
	F_COLS[$_n]="$_c"
	F_ROWS[$_n]="$_r"
	F_MD5[$_n]="$_m"
	F_FACTS[$_n]="$_f"
done < <(python3 "$PGC_SRCDIR/test/arrow_codec_fixtures.py" "$FX" 2>"$PGC_WORKDIR/codec_fixtures.err")
check "premise: the fixture generator wrote all 48 files" "${#F_PATH[@]}" "48"

# A date renders in ISO form on every connection, as the generator renders it.
psql_run "ALTER DATABASE \"$PGC_DB\" SET datestyle TO ISO;"

# ra_md5 FIXTURE -> "<rows>|<md5>" of read_arrow over the fixture, rendered as the
# generator renders pyarrow's reading: the columns in order, NULL as \N, joined by
# "|", the rows in rid order joined by newlines; or the error
ra_md5() {
	local cols="${F_COLS[$1]:-}" expr part out
	if [ -z "$cols" ]; then
		echo "(no fixture $1)"
		return
	fi
	expr=""
	while IFS= read -r part; do
		part="${part# }"
		expr="$expr${expr:+, }coalesce(${part%% *}::text, '\\N')"
	done < <(tr ',' '\n' <<<"$cols")
	ra_outcome "SELECT count(*) || '|' || md5(string_agg(concat_ws('|', $expr), E'\n' ORDER BY rid))
	            FROM pgcolumnar.read_arrow('${F_PATH[$1]}') AS t($cols)"
}

psql_run "CREATE TYPE ra_pair AS (x int, y text);"
psql_run "CREATE TABLE ra_src (id int, s text, a int[], c ra_pair, ts timestamptz, n numeric(10,2),
          b bytea, f float8) USING pgcolumnar;"
psql_run "INSERT INTO ra_src
          SELECT g, CASE WHEN g % 7 = 0 THEN NULL ELSE 's' || g END,
                 CASE WHEN g % 11 = 0 THEN NULL ELSE ARRAY[g, NULL, g + 1] END,
                 CASE WHEN g % 13 = 0 THEN NULL ELSE ROW(g, 'y' || g)::ra_pair END,
                 timestamptz '2020-01-01 00:00:00+00' + g * interval '1 second',
                 g / 3.0, decode(lpad(to_hex(g), 6, '0'), 'hex'), g / 8.0
          FROM generate_series(1, 5000) g;
          INSERT INTO ra_src (id) VALUES (NULL);"
RA_COLS="id int, s text, a int[], c ra_pair, ts timestamptz, n numeric(10,2), b bytea, f float8"
D="$PGC_WORKDIR/ra"
mkdir -p "$D" && chmod 777 "$D"
# The stream export is the two-argument call, which every version has.
q "SELECT pgcolumnar.export_arrow('ra_src', '$D/src.arrows')" >/dev/null
q "SELECT pgcolumnar.export_arrow('ra_src', '$D/src.arrow', 'file')" >/dev/null
check "premise: the stream export holds the 5001 rows of the source" \
	"$(python3 -c 'import sys, pyarrow.ipc as i; print(i.open_stream(sys.argv[1]).read_all().num_rows)' "$D/src.arrows" 2>&1 | tail -1)" \
	"5001"

# ---- the exports read back ----------------------------------------------------
check_text "read_arrow reads a stream export with the source table's rows (#2121)" \
	"$(pgc_set_hash "SELECT * FROM pgcolumnar.read_arrow('$D/src.arrows') AS t($RA_COLS)")" \
	"$(pgc_set_hash "SELECT * FROM ra_src")"
check_text "read_arrow reads an IPC file export with the source table's rows (#2121)" \
	"$(pgc_set_hash "SELECT * FROM pgcolumnar.read_arrow('$D/src.arrow') AS t($RA_COLS)")" \
	"$(pgc_set_hash "SELECT * FROM ra_src")"
NULLS_SQL="count(*) FILTER (WHERE id IS NULL) || ' ' || count(*) FILTER (WHERE s IS NULL) || ' ' ||
	count(*) FILTER (WHERE a IS NULL) || ' ' || count(*) FILTER (WHERE c IS NULL) || ' ' || count(*) FILTER (WHERE b IS NULL)"
check "read_arrow returns NULL where the file holds one, column by column (#2121)" \
	"$(ra_outcome "SELECT $NULLS_SQL FROM pgcolumnar.read_arrow('$D/src.arrows') AS t($RA_COLS)")" \
	"$(q "SELECT $NULLS_SQL FROM ra_src")"
check "read_arrow reads a list with a NULL element and a composite (#2121)" \
	"$(ra_outcome "SELECT a::text || ' ' || c::text || ' ' || (c).y FROM pgcolumnar.read_arrow('$D/src.arrows') AS t($RA_COLS) WHERE id = 12")" \
	"{12,NULL,13} (12,y12) y12"

# ---- pyarrow-written files ------------------------------------------------------
check "read_arrow reads pyarrow's LZ4_FRAME-compressed IPC file with pyarrow's md5 (#2121)" \
	"$(ra_md5 lz4_file)" "${F_ROWS[lz4_file]:-?}|${F_MD5[lz4_file]:-?}"
check "read_arrow reads pyarrow's ZSTD-compressed IPC stream with pyarrow's md5 (#2121)" \
	"$(ra_md5 zstd_stream)" "${F_ROWS[zstd_stream]:-?}|${F_MD5[zstd_stream]:-?}"
check "read_arrow reads pyarrow's default Feather v2 output with pyarrow's md5 (#2121)" \
	"$(ra_md5 feather_default)" "${F_ROWS[feather_default]:-?}|${F_MD5[feather_default]:-?}"
check "read_arrow reads dictionary-encoded columns from an IPC file with pyarrow's md5 (#2121)" \
	"$(ra_md5 dict_file)" "${F_ROWS[dict_file]:-?}|${F_MD5[dict_file]:-?}"
check "read_arrow reads a stream with a delta and a replacement dictionary with pyarrow's md5 (#2121)" \
	"$(ra_md5 delta_stream)" "${F_ROWS[delta_stream]:-?}|${F_MD5[delta_stream]:-?}"
check "read_arrow reads lists of dictionary-encoded strings with pyarrow's md5 (#2121)" \
	"$(ra_md5 dict_nested)" "${F_ROWS[dict_nested]:-?}|${F_MD5[dict_nested]:-?}"

# ---- binding by position ----------------------------------------------------------
check "read_arrow binds the column definition list by position, not by name (#2121)" \
	"$(ra_outcome "SELECT q || ' ' || p FROM pgcolumnar.read_arrow('$D/src.arrows')
	               AS t(p int, q text, r int[], s ra_pair, t timestamptz, u numeric(10,2), v bytea, w float8) WHERE p = 3")" \
	"s3 3"
check "a column definition list whose types do not match the file's by position is refused with 42804 (#2121)" \
	"$(ra_outcome "SELECT count(*) FROM pgcolumnar.read_arrow('$D/src.arrows')
	               AS t(s text, id int, a int[], c ra_pair, ts timestamptz, n numeric(10,2), b bytea, f float8)" | sed 's/, which .*//')" \
	"42804 Arrow column \"s\" holds an integer"
check "a column definition list with fewer columns than the file is refused with 42804 (#2121)" \
	"$(ra_outcome "SELECT count(*) FROM pgcolumnar.read_arrow('$D/src.arrows') AS t(id int, s text)")" \
	"42804 Arrow file has 8 columns, the column definition list has 2"
check "a column definition list with more columns than the file is refused with 42804 (#2121)" \
	"$(ra_outcome "SELECT count(*) FROM pgcolumnar.read_arrow('$D/src.arrows') AS t($RA_COLS, extra int)")" \
	"42804 Arrow file has 8 columns, the column definition list has 9"
check "read_arrow without a column definition list is refused with 42601 (#2121)" \
	"$(ra_outcome "SELECT * FROM pgcolumnar.read_arrow('$D/src.arrows')" | cut -c1-5)" "42601"
check "a declared type import_arrow has no mapping for is refused with 0A000 (#2121)" \
	"$(ra_outcome "SELECT count(*) FROM pgcolumnar.read_arrow('$D/src.arrows') AS t(id int, s text, a int[], c ra_pair, ts timestamptz, n numeric(10,2), b bytea, f point)")" \
	"0A000 column \"f\" has type point, which pgcolumnar.read_arrow does not support"

# ---- privilege ---------------------------------------------------------------------
psql_run "CREATE ROLE ra_nopriv LOGIN; CREATE ROLE ra_priv LOGIN; GRANT pg_read_server_files TO ra_priv;
          GRANT USAGE ON SCHEMA public, pgcolumnar TO ra_nopriv, ra_priv;"
check "a role without pg_read_server_files is refused by read_arrow as read_parquet refuses it (#2121)" \
	"$(ra_outcome "SELECT count(*) FROM pgcolumnar.read_arrow('$D/src.arrows') AS t(id int)" ra_nopriv)" \
	"$(ra_outcome "SELECT count(*) FROM pgcolumnar.read_parquet('$D/src.parquet') AS t(id int)" ra_nopriv)"
check "premise: read_parquet refuses that role by the pg_read_server_files gate" \
	"$(ra_outcome "SELECT count(*) FROM pgcolumnar.read_parquet('$D/src.parquet') AS t(id int)" ra_nopriv)" \
	"42501 must be superuser or a member of the pg_read_server_files role to read a server file"
check "a member of pg_read_server_files reads the file with read_arrow (#2121)" \
	"$(ra_outcome "SELECT count(*) FROM pgcolumnar.read_arrow('$D/src.arrows') AS t($RA_COLS)" ra_priv)" "5001"

# ---- use in a query -----------------------------------------------------------------
check "read_arrow's rows join a columnar table (#2121)" \
	"$(ra_outcome "SELECT count(*) || ' ' || sum(r.id) FROM ra_src s JOIN pgcolumnar.read_arrow('$D/src.arrows') AS r($RA_COLS) ON r.id = s.id AND r.s IS NOT DISTINCT FROM s.s")" \
	"5000 12502500"

# A large file: 300000 rows in 19 record batches, through a tuplestore that spills
# past a 64 kB work_mem.
psql_run "CREATE TABLE ra_big (id int8, s text) USING pgcolumnar;
          INSERT INTO ra_big SELECT g, repeat('x', g % 50) FROM generate_series(1, 300000) g;"
q "SELECT pgcolumnar.export_arrow('ra_big', '$D/big.arrows')" >/dev/null
check "read_arrow reads a large file: 300000 rows in 19 record batches, past work_mem (#2121)" \
	"$(PGOPTIONS="-c work_mem=64kB" ra_outcome "SELECT count(*) || ' ' || sum(id) || ' ' || sum(length(s)) FROM pgcolumnar.read_arrow('$D/big.arrows') AS t(id int8, s text)")" \
	"$(q "SELECT count(*) || ' ' || sum(id) || ' ' || sum(length(s)) FROM ra_big")"
check "premise: the large export holds 19 record batches" \
	"$(python3 -c 'import sys, pyarrow.ipc as i; r = i.open_stream(sys.argv[1]); print(sum(1 for _ in r))' "$D/big.arrows" 2>&1 | tail -1)" \
	"19"

# ---- refusals --------------------------------------------------------------------------
check "read_arrow reports a missing file as 58P01 (#2121)" \
	"$(ra_outcome "SELECT count(*) FROM pgcolumnar.read_arrow('$D/nope.arrows') AS t(id int)" | cut -d' ' -f1-5)" \
	"58P01 could not open file"
check "read_arrow refuses a malformed file with XX001 (#2121)" \
	"$(ra_outcome "SELECT count(*) FROM pgcolumnar.read_arrow('${F_PATH[bad_index_past]:-}') AS t(${F_COLS[bad_index_past]:-x int})")" \
	"XX001 columnar: malformed Arrow IPC file: dictionary index 5 is out of range for dictionary id 0 of 5 values"
# An IPC file whose 4-row int64 column's data buffer claims more than the column
# can use (#2340's bound, through the file format of #2121): 2^28 bytes behind
# a ZSTD frame of RLE blocks, and 2^20 behind an LZ4 frame of about 4 KB, each
# inside its codec's ratio bound. The footer indexes the re-laid messages, so
# pyarrow.ipc.open_file reads it.
OVERF="columnar: malformed Arrow IPC file: compressed buffer 3 claims an uncompressed length of"
fx_fact() { local kv; for kv in ${F_FACTS[$1]:-}; do case "$kv" in "$2="*) echo "${kv#*=}"; return;; esac; done; echo "(no $2)"; }
check "premise: the over_file_* fixtures are IPC files, one ZSTD and one LZ4_FRAME, that pyarrow opens" \
	"$(fx_fact over_file_zstd format) $(fx_fact over_file_zstd codec) $(fx_fact over_file_lz4 format) $(fx_fact over_file_lz4 codec) $(python3 -c 'import sys, pyarrow.ipc as i; print(sum(i.open_file(p).num_record_batches for p in sys.argv[1:]))' "${F_PATH[over_file_zstd]:-/x}" "${F_PATH[over_file_lz4]:-/x}" 2>&1 | tail -1)" \
	"file ZSTD file LZ4_FRAME 2"
for c in zstd lz4; do
	case "$c" in zstd) n=268435456; cn=ZSTD; e="2^28";; lz4) n=1048576; cn=LZ4_FRAME; e="2^20";; esac
	check "read_arrow refuses an IPC file whose $cn buffer claims $e bytes for a 4-row int64 column with XX001 (#2340)" \
		"$(ra_outcome "SELECT count(*) FROM pgcolumnar.read_arrow('${F_PATH[over_file_$c]:-}') AS t(rid bigint, x bigint)")" \
		"XX001 $OVERF $n bytes, more than its field can use"
	psql_run "DROP TABLE IF EXISTS ra_over_$c; CREATE TABLE ra_over_$c (rid bigint, x bigint) USING pgcolumnar;"
	check "import_arrow refuses an IPC file whose $cn buffer claims $e bytes for a 4-row int64 column with XX001, and loads no row (#2340)" \
		"$(ra_outcome "SELECT pgcolumnar.import_arrow('ra_over_$c', '${F_PATH[over_file_$c]:-}')")|$(q "SELECT count(*) FROM ra_over_$c")" \
		"XX001 $OVERF $n bytes, more than its field can use|0"
done
check "read_arrow is a STRICT function returning setof record from path text (#2121)" \
	"$(q "SELECT pg_get_function_arguments(p.oid) || ' ' || p.prorettype::regtype || ' ' || p.proretset || ' ' || p.proisstrict
	      FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'pgcolumnar' AND p.proname = 'read_arrow'")" \
	"path text record true true"

CRASH1="$(ra_crashes)"
check "no read_arrow call crashed the server (#2121)" \
	"$(pgc_is_number "$CRASH0" && pgc_is_number "$CRASH1" && echo "$((CRASH1 - CRASH0)) crashes, $(q 'SELECT 1;')" || echo "$CRASH0 / $CRASH1")" \
	"0 crashes, 1"

pgc_summary
