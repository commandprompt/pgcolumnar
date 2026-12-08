#!/usr/bin/env bash
#
# pgColumnar: zlib is optional, and a build without it says so (#2389).
#
# The Makefile links zlib when pkg-config finds it, and defines the extension's own
# PGC_HAVE_ZLIB; `make PGC_WITHOUT_ZLIB=1` leaves it out. The sources used to test
# PostgreSQL's HAVE_LIBZ, which pg_config.h defines on every server built with zlib
# (every PGDG server), so no build could leave zlib out there. And two files used it
# with no test at all: the Avro reader (deflate blocks, and the CRC of a snappy
# block) and the Puffin reader (the CRC of a deletion vector). So a build without
# zlib did not compile, and its refusals never ran.
#
# THE CRCs NEED NO zlib. They are the standard CRC-32: zlib's crc32 when the build
# has zlib, else PostgreSQL's INIT/COMP/FIN_TRADITIONAL_CRC32 (src/columnar_crc32.h).
# So a snappy Avro manifest and a Puffin deletion vector read the same in either
# build, and a wrong CRC is refused in either: the same stored CRCs pass both paths. Only real inflating needs zlib: without it an Avro deflate block, a gzip
# metadata.json, and a Parquet GZIP page or export are refused with 0A000, naming
# what they could not decode.
#
# EVERY ARM RUNS IN BOTH KINDS OF BUILD, as zstd_lz4_optional's do. Whether the
# module links zlib is read from the installed .so, never from the code under test,
# and a premise ties it to PGC_WITHOUT_ZLIB, the variable CI's step sets.
#
# The pytest twin is test/pytest/test_zlib_optional.py, by the same names.
#
# Usage:  test/zlib_optional.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

if ! python3 -c 'import pyarrow.parquet' 2>/dev/null; then
	pgc_skip pyarrow "pyarrow not available; the zlib suite needs it to write the files"
fi

W="$PGC_WORKDIR"
python3 "$(dirname "${BASH_SOURCE[0]}")/craft_zlib_optional.py" "$W"
fact() { awk -v f="$1" '$1 == f { $1 = ""; sub(/^ /, ""); print }' "$W/facts.txt" 2>/dev/null; }

SO="$("$PGC_PG_CONFIG" --pkglibdir)/pgcolumnar.so"
UNDEF="$(nm -D --undefined-only "$SO" 2>/dev/null | awk '{ print $NF }')"
NEEDED="$(readelf -d "$SO" 2>/dev/null | sed -n 's/.*(NEEDED).*\[\(.*\)\]/\1/p')"
if grep -qE '^(inflate|deflate|crc32|adler32)' <<<"$UNDEF"; then ZLIB=yes; else ZLIB=no; fi
if grep -q '^libz\.' <<<"$NEEDED"; then NEEDS=yes; else NEEDS=no; fi
if [ "${PGC_WITHOUT_ZLIB:-}" = 1 ]; then WANT_ZLIB=no; else WANT_ZLIB=yes; fi
zlib() { if [ "$ZLIB" = yes ]; then echo "$1"; else echo "$2"; fi; }

# outcome SQL -> "<sqlstate>|<primary message>" when SQL fails, "ok|<first value>" when
# not. Each quoted path in a message is cut to its last component: the test reads
# where the file is, not where the harness put it.
outcome() {
	local _out _line _state
	_out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -X -At -q -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)"
	_line="$(grep -m1 '^ERROR:' <<<"$_out")"
	if [ -z "$_line" ]; then echo "ok|$(head -1 <<<"$_out")"; return; fi
	_state="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): *\(.*\)$/\1/p' <<<"$_line")"
	echo "${_state:-?}|$(sed -n 's/^ERROR: *[0-9A-Z]\{5\}: *//p' <<<"$_line" | sed -E 's#"[^"]*/([^/"]+)"#"\1"#g')"
}

check "premise: gzip.parquet stores every column as GZIP" "$(fact pq_codecs)" "GZIP"
# Every manifest of the deletes warehouse, counted from the committed tree, not a
# number: a PR that adds a manifest there would otherwise redden this premise (#2395).
DEL_AVRO_N="$(find "$PGC_SRCDIR/test/fixtures/iceberg/warehouse_del" -path '*/metadata/*.avro' -type f | wc -l)"
check "premise: the Iceberg copies' manifests were re-encoded and decoded back, their data uncompressed" \
	"$(fact day_avro) $(fact day_data_codecs) $(fact del_avro) $(fact del_data_codecs)" \
	"day-null:2 day-deflate:2 day-snappy:2 day-badcrc:2 UNCOMPRESSED del-null:$DEL_AVRO_N UNCOMPRESSED"
check "the module links zlib unless PGC_WITHOUT_ZLIB=1" "$ZLIB" "$WANT_ZLIB"
check "the module references zlib symbols exactly when it lists libz as needed" "$ZLIB $NEEDS" "$ZLIB $ZLIB"

# Preprocessor lines only: prose may name PostgreSQL's macro freely.
SWEEP="$(grep -nE '^[[:space:]]*#[[:space:]]*(if|ifdef|ifndef|elif)\b.*\bHAVE_LIBZ\b' \
	"$PGC_SRCDIR"/src/*.[ch] "$PGC_SRCDIR"/objstore/*.[ch] 2>/dev/null | sed "s|^$PGC_SRCDIR/||")"
check "no source tests PostgreSQL's HAVE_LIBZ" "${SWEEP:-none}" "none"
INC="$(grep -nE '^[[:space:]]*#[[:space:]]*include[[:space:]]*<zlib\.h>' "$PGC_SRCDIR"/src/*.[ch] "$PGC_SRCDIR"/objstore/*.[ch] 2>/dev/null |
	while IFS=: read -r f n _; do
		prev="$(sed -n "$((n - 1))p" "$f")"
		[[ "$prev" =~ ^[[:space:]]*#[[:space:]]*ifdef[[:space:]]+PGC_HAVE_ZLIB ]] || echo "${f#"$PGC_SRCDIR"/}:$n"
	done)"
check "every source includes zlib.h only under PGC_HAVE_ZLIB" "${INC:-none}" "none"

# ---- Iceberg: manifests in each Avro codec ------------------------------------
md_of() { ls "$W/$1"/db/byday/metadata/*.metadata.json | grep -v '\.gz\.metadata\.json$' | sort | tail -1; }
day() { echo "SELECT count(*) || ':' || sum(id) || ':' || min(dt) || ':' || max(dt) FROM pgcolumnar.iceberg_scan('$1') AS t(id bigint, dt date)"; }
WANT_DAY="$(outcome "$(day "$(md_of day-null)")")"
check "premise: the table with null-codec manifests reads" "${WANT_DAY%%|*}" "ok"
check "a snappy manifest reads as the null one in either build: its CRC needs no zlib" \
	"$(outcome "$(day "$(md_of day-snappy)")")" "$WANT_DAY"
BADCRC="$(outcome "$(day "$(md_of day-badcrc)")")"
check "a snappy manifest with a wrong CRC is refused in either build" \
	"${BADCRC%%|*}|$(grep -c 'CRC' <<<"$BADCRC")" "XX001|1"
LIST="$(basename "$(ls "$W"/day-deflate/db/byday/metadata/snap-*.avro)")"
check "a deflate manifest reads as the null one, or is refused naming the codec and file without zlib" \
	"$(outcome "$(day "$(md_of day-deflate)")")" \
	"$(zlib "$WANT_DAY" "0A000|columnar: Avro file \"$LIST\" uses codec \"deflate\", which this build cannot decode")"
GZ="$(ls "$W"/day-null/db/byday/metadata/*.gz.metadata.json)"
check "premise: the gzip metadata.json starts with the gzip magic" "$(fact gz_magic)" "1f8b"
check "a gzip metadata.json reads as the plain one, or is refused by name without zlib" \
	"$(outcome "$(day "$GZ")")" \
	"$(zlib "$WANT_DAY" "0A000|iceberg: \"$(basename "$GZ")\" is gzip-compressed metadata, and this build has no zlib")"

# ---- Iceberg: Puffin deletion vectors, whose CRC needs no zlib ----------------
DMD="$W/del-null/db/t/metadata"
oracle() {
	python3 - "$PGC_SRCDIR/test/fixtures/iceberg/warehouse_del/expected_deletes.json" "$1" <<'PY'
import json, sys
print(",".join(str(i) for i in json.load(open(sys.argv[1]))["dv_surviving"][sys.argv[2]]))
PY
}
dv() { outcome "SELECT string_agg(id::text, ',' ORDER BY id) FROM pgcolumnar.iceberg_scan('$DMD/$1.metadata.json') AS t(id bigint, region text, amount int)"; }
check "a deletion vector applies in either build (survivors as the oracle)" "$(dv dvapply)" "ok|$(oracle dvapply)"
check "a run-optimized deletion vector decodes in either build" "$(dv dvrun)" "ok|$(oracle dvrun)"
DVBAD="$(dv dvbadcrc)"
check "a deletion vector with a wrong CRC is refused in either build" \
	"${DVBAD%%|*}|$(grep -c 'fails its CRC-32 check' <<<"$DVBAD")" "XX001|1"

# ---- Parquet GZIP ------------------------------------------------------------
COLS="id int, s text"
digest() { echo "SELECT md5(string_agg(t::text, '|' ORDER BY id)) FROM $1"; }
rp() { echo "pgcolumnar.read_parquet('$W/$1.parquet') AS t($COLS)"; }
WANT_PQ="ok|$(q "$(digest "$(rp rows)")")"
check "read_parquet decodes a GZIP file, or refuses it by name without zlib" \
	"$(outcome "$(digest "$(rp gzip)")")" \
	"$(zlib "$WANT_PQ" "0A000|Parquet file \"gzip.parquet\" column \"id\" is compressed with GZIP, which this build cannot decode")"
psql_run "CREATE TABLE ex_src (id int, s text) USING pgcolumnar; INSERT INTO ex_src SELECT id, s FROM $(rp rows);"
EX="$(outcome "SELECT pgcolumnar.export_parquet('ex_src', '$W/ex_gzip.parquet', compression => 'gzip')")"
case "$EX" in ok\|*) EX="$(outcome "$(digest "$(rp ex_gzip)")")" ;; esac
check "export_parquet writes GZIP, or refuses it with 0A000 without zlib" \
	"$EX" "$(zlib "$WANT_PQ" "0A000|columnar: this build of pgcolumnar cannot write Parquet compression \"gzip\"")"

check "no backend was terminated by a signal" \
	"$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)" "0"

pgc_summary
