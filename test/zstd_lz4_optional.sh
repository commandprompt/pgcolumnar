#!/usr/bin/env bash
#
# pgColumnar: zstd and lz4 are optional, and a build without them says so (#2385).
#
# The Makefile links libzstd and liblz4 when pkg-config finds them, and defines the
# extension's own PGC_HAVE_ZSTD and PGC_HAVE_LZ4. `make PGC_WITHOUT_ZSTD=1` and
# `make PGC_WITHOUT_LZ4=1` leave each out. The sources used to test PostgreSQL's
# HAVE_LIBZSTD and HAVE_LIBLZ4, which pg_config.h defines on every server configured
# --with-zstd/--with-lz4, so no build on such a server could leave them out. Where
# pkg-config could not find the library, the code was compiled anyway and its calls
# were left for the dynamic loader, which found them in the postgres binary's own
# libzstd: the module "built without" still decoded zstd.
#
# EVERY ARM RUNS IN BOTH KINDS OF BUILD, as parquet_brotli's do. Whether the module
# links each library is read from the installed .so (its undefined dynamic symbols),
# never from the code under test. Each arm then expects what a build with the library
# answers, or what one without it must answer:
#   - a columnar table asking for the codec is written uncompressed (block_codec 0),
#     and reads back the same rows; the setting and the option are still accepted;
#   - a chunk recorded as compressed with the codec is refused with 0A000;
#   - a Parquet ZSTD or LZ4_RAW column is refused by name with 0A000 (#2124 part 2),
#     and export_parquet refuses to write the codec with 0A000;
#   - an Arrow IPC body compressed with ZSTD or LZ4_FRAME is refused with 0A000.
# Premises pin which kind of build this must be: it links libzstd unless
# PGC_WITHOUT_ZSTD=1, and liblz4 unless PGC_WITHOUT_LZ4=1, the variables CI's steps
# set one at a time. So neither kind of build can pass in place of the other, and a
# build that swapped the two libraries fails both.
#
# THE CHUNK ARMS ARE FORGED IN THE CATALOG. No build without the library can write a
# chunk with it, so the arm writes a table uncompressed and then records its chunks as
# zstd (3) or lz4 (2) in pgcolumnar.column_chunk, which is what the reader dispatches
# on. A build with the library then tries to decompress raw bytes and fails with
# XX000; one without refuses with 0A000 before touching them.
#
# The pytest twin is test/pytest/test_zstd_lz4_optional.py, by the same names.
#
# Usage:  test/zstd_lz4_optional.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

if ! python3 -c 'import pyarrow.parquet' 2>/dev/null; then
	pgc_skip pyarrow "pyarrow not available; the zstd and lz4 suite needs it to write the files"
fi

W="$PGC_WORKDIR"
python3 "$(dirname "${BASH_SOURCE[0]}")/craft_zstd_lz4_optional.py" "$W"
fact() { awk -v f="$1" '$1 == f { $1 = ""; sub(/^ /, ""); print }' "$W/facts.txt" 2>/dev/null; }

SO="$("$PGC_PG_CONFIG" --pkglibdir)/pgcolumnar.so"
UNDEF="$(nm -D --undefined-only "$SO" 2>/dev/null | awk '{ print $NF }')"
NEEDED="$(readelf -d "$SO" 2>/dev/null | sed -n 's/.*(NEEDED).*\[\(.*\)\]/\1/p')"
refs() { if grep -q "$1" <<<"$UNDEF"; then echo yes; else echo no; fi; }
needs() { if grep -q "$1" <<<"$NEEDED"; then echo yes; else echo no; fi; }
ZSTD="$(refs '^ZSTD_')"
LZ4="$(refs '^LZ4')"
if [ "${PGC_WITHOUT_ZSTD:-}" = 1 ]; then WANT_ZSTD=no; else WANT_ZSTD=yes; fi
if [ "${PGC_WITHOUT_LZ4:-}" = 1 ]; then WANT_LZ4=no; else WANT_LZ4=yes; fi

# outcome SQL -> "<sqlstate>|<primary message>" when SQL fails, "ok|<first value>" when not
outcome() {
	local _out _line _state
	_out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -X -At -q -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)"
	_line="$(grep -m1 '^ERROR:' <<<"$_out")"
	if [ -z "$_line" ]; then echo "ok|$(head -1 <<<"$_out")"; return; fi
	_state="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): *\(.*\)$/\1/p' <<<"$_line")"
	echo "${_state:-?}|$(sed -n 's/^ERROR: *[0-9A-Z]\{5\}: *//p' <<<"$_line")"
}
# zstd WHEN-LINKED WHEN-NOT -> the first when the module links libzstd, else the second
zstd() { if [ "$ZSTD" = yes ]; then echo "$1"; else echo "$2"; fi; }
lz4() { if [ "$LZ4" = yes ]; then echo "$1"; else echo "$2"; fi; }
pq_refusal() { echo "0A000|Parquet file \"$W/$1.parquet\" column \"id\" is compressed with $2, which this build cannot decode"; }

check "premise: zstd.parquet and lz4.parquet store every column as ZSTD and LZ4_RAW (pyarrow says LZ4)" \
	"$(fact pq_codecs)" "ZSTD LZ4"
check "premise: zstd.arrows and lz4.arrows carry ZSTD and LZ4_FRAME bodies" "$(fact arrow_codecs)" "ZSTD LZ4_FRAME"
check "premise: the module links libzstd unless PGC_WITHOUT_ZSTD=1" "$ZSTD" "$WANT_ZSTD"
check "premise: the module links liblz4 unless PGC_WITHOUT_LZ4=1" "$LZ4" "$WANT_LZ4"
# A module that calls ZSTD_ functions without listing libzstd still loads, because
# the postgres binary of a --with-zstd server has libzstd loaded already. That is the
# build this issue found: pg_config.h compiled the calls in, pkg-config added no -lzstd.
check "the module references ZSTD_ symbols exactly when it lists libzstd as needed" \
	"$ZSTD $(needs '^libzstd\.')" "$ZSTD $ZSTD"
check "the module references LZ4 symbols exactly when it lists liblz4 as needed" \
	"$LZ4 $(needs '^liblz4\.')" "$LZ4 $LZ4"

# Preprocessor lines only: prose may name PostgreSQL's macros freely.
SWEEP="$(grep -nE '^[[:space:]]*#[[:space:]]*(if|ifdef|ifndef|elif)\b.*\bHAVE_LIB(ZSTD|LZ4)\b' \
	"$PGC_SRCDIR"/src/*.[ch] "$PGC_SRCDIR"/objstore/*.[ch] 2>/dev/null | sed "s|^$PGC_SRCDIR/||")"
check "no source tests PostgreSQL's HAVE_LIBZSTD or HAVE_LIBLZ4" "${SWEEP:-none}" "none"

check "pgcolumnar.compression and the table option still accept zstd and lz4" \
	"$(q "SELECT set_config('pgcolumnar.compression', 'zstd', false);") $(q "SELECT set_config('pgcolumnar.compression', 'lz4', false);") $(outcome "CREATE TABLE opt_z (a int) USING pgcolumnar WITH (compression = 'zstd'); CREATE TABLE opt_l (a int) USING pgcolumnar WITH (compression = 'lz4'); SELECT 'made'")" \
	"zstd lz4 ok|made"

ROWSQL="SELECT i, 'row-' || (i % 100) || '-' || repeat(md5((i % 13)::text), 4) FROM generate_series(1, 20000) i"
psql_run "CREATE TABLE heap_src (id int, s text); INSERT INTO heap_src $ROWSQL;"
WANT_ROWS="$(q "SELECT md5(string_agg(id || ':' || s, '|' ORDER BY id)) FROM heap_src;")"
codecs() { q "SELECT string_agg(DISTINCT block_codec::text, ',' ORDER BY block_codec::text) FROM pgcolumnar.column_chunk WHERE storage_id = pgcolumnar.get_storage_id('$1');"; }
rows() { q "SELECT md5(string_agg(id || ':' || s, '|' ORDER BY id)) FROM $1;"; }
for c in zstd lz4; do
	psql_run "CREATE TABLE t_$c (id int, s text) USING pgcolumnar WITH (compression = '$c'); INSERT INTO t_$c SELECT * FROM heap_src;"
done
check "a zstd table's chunks are zstd (3), or stored uncompressed (0) without libzstd" \
	"$(codecs t_zstd)" "$(zstd 3 0)"
check "a zstd table reads back its rows either way" "$(rows t_zstd)" "$WANT_ROWS"
check "an lz4 table's chunks are lz4 (2), or stored uncompressed (0) without liblz4" \
	"$(codecs t_lz4)" "$(lz4 2 0)"
check "an lz4 table reads back its rows either way" "$(rows t_lz4)" "$WANT_ROWS"

# Two tables written uncompressed, whose chunks are then recorded as zstd and lz4.
for f in f_zstd f_lz4; do
	psql_run "CREATE TABLE $f (id int, s text) USING pgcolumnar WITH (compression = 'none'); INSERT INTO $f SELECT * FROM heap_src;"
done
check "premise: the tables to forge were written uncompressed" "$(codecs f_zstd) $(codecs f_lz4)" "0 0"
psql_run "UPDATE pgcolumnar.column_chunk SET block_codec = 3 WHERE storage_id = pgcolumnar.get_storage_id('f_zstd');
	UPDATE pgcolumnar.column_chunk SET block_codec = 2 WHERE storage_id = pgcolumnar.get_storage_id('f_lz4');"
# forged TABLE -> the outcome of reading TABLE, its message's numbers as N: they are
# the forged chunk's lengths, not a property of the build
forged() {
	local o
	o="$(outcome "SELECT md5(string_agg(s, '|' ORDER BY id)) FROM $1")"
	echo "${o%%|*}|$(sed -E 's/(^|[^A-Za-z0-9_])-?[0-9]+/\1N/g' <<<"${o#*|}")"
}
check "a chunk recorded as zstd fails to decompress, or is refused with 0A000 without libzstd" \
	"$(forged f_zstd)" \
	"$(zstd "XX000|columnar: zstd decompression failed or produced the wrong length (expected N)" \
		"0A000|columnar: this build was compiled without zstd support, but a chunk requires it")"
check "a chunk recorded as lz4 fails to decompress, or is refused with 0A000 without liblz4" \
	"$(forged f_lz4)" \
	"$(lz4 "XX000|columnar: lz4 decompression produced N bytes, expected N" \
		"0A000|columnar: this build was compiled without lz4 support, but a chunk requires it")"

COLS="id int, s text"
digest() { echo "SELECT md5(string_agg(t::text, '|' ORDER BY id)) FROM $1"; }
rp() { echo "pgcolumnar.read_parquet('$W/$1.parquet') AS t($COLS)"; }
WANT_PQ="ok|$(q "$(digest "$(rp rows)")")"
check "read_parquet decodes a ZSTD file, or refuses it by name without libzstd" \
	"$(outcome "$(digest "$(rp zstd)")")" "$(zstd "$WANT_PQ" "$(pq_refusal zstd ZSTD)")"
check "read_parquet decodes an LZ4_RAW file, or refuses it by name without liblz4" \
	"$(outcome "$(digest "$(rp lz4)")")" "$(lz4 "$WANT_PQ" "$(pq_refusal lz4 LZ4_RAW)")"

psql_run "CREATE TABLE ex_src (id int, s text) USING pgcolumnar; INSERT INTO ex_src SELECT id, 'row-' || (id % 100) || '-' || (id % 7) FROM generate_series(0, 19999) id;"
# export CODEC -> the exported file's rows read back, or the refusal
export_as() {
	local out
	out="$(outcome "SELECT pgcolumnar.export_parquet('ex_src', '$W/ex_$1.parquet', compression => '$1')")"
	case "$out" in ok\|*) outcome "$(digest "$(rp "ex_$1")")" ;; *) echo "$out" ;; esac
}
check "export_parquet writes ZSTD, or refuses it with 0A000 without libzstd" \
	"$(export_as zstd)" "$(zstd "$WANT_PQ" "0A000|columnar: this build of pgcolumnar cannot write Parquet compression \"zstd\"")"
check "export_parquet writes LZ4_RAW, or refuses it with 0A000 without liblz4" \
	"$(export_as lz4_raw)" "$(lz4 "$WANT_PQ" "0A000|columnar: this build of pgcolumnar cannot write Parquet compression \"lz4_raw\"")"

ra() { echo "SELECT md5(string_agg(t::text, '|' ORDER BY id)) FROM pgcolumnar.read_arrow('$W/$1.arrows') AS t($COLS)"; }
WANT_AR="$(outcome "$(ra rows)")"
ar_refusal() { echo "0A000|columnar: this build of pgcolumnar cannot read an Arrow body compressed with $1: it was built without $2"; }
check "read_arrow reads a ZSTD body, or refuses it with 0A000 without libzstd" \
	"$(outcome "$(ra zstd)")" "$(zstd "$WANT_AR" "$(ar_refusal ZSTD zstd)")"
check "read_arrow reads an LZ4_FRAME body, or refuses it with 0A000 without liblz4" \
	"$(outcome "$(ra lz4)")" "$(lz4 "$WANT_AR" "$(ar_refusal LZ4_FRAME lz4)")"
# import ID -> rows imported and their digest, or the refusal
import_as() {
	local out
	psql_run "CREATE TABLE ia_$1 (id int, s text) USING pgcolumnar;"
	out="$(outcome "SELECT pgcolumnar.import_arrow('ia_$1', '$W/$1.arrows')")"
	case "$out" in ok\|*) outcome "$(digest "ia_$1 t")" ;; *) echo "$out" ;; esac
}
check "import_arrow stores a ZSTD body's rows, or refuses it with 0A000 without libzstd" \
	"$(import_as zstd)" "$(zstd "$WANT_AR" "$(ar_refusal ZSTD zstd)")"
check "import_arrow stores an LZ4_FRAME body's rows, or refuses it with 0A000 without liblz4" \
	"$(import_as lz4)" "$(lz4 "$WANT_AR" "$(ar_refusal LZ4_FRAME lz4)")"

check "no backend was terminated by a signal" \
	"$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)" "0"

pgc_summary
