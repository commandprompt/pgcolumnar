#!/usr/bin/env bash
#
# pgcolumnar.export_arrow writes the Arrow IPC file format (#2121).
#
# export_arrow wrote the IPC stream format only. pyarrow.ipc.open_file,
# pyarrow.feather.read_table and every memory-mapping reader need the file
# format: "ARROW1" padded to 8 bytes, the stream, then a footer flatbuffer that
# holds the schema and one Block {offset, metaDataLength, bodyLength} per
# record batch, its int32 length, and "ARROW1". They refused what export_arrow
# wrote ("Not an Arrow file"). export_arrow now takes a third argument, format,
# 'stream' (the default) or 'file'.
#
# The oracle is pyarrow plus this suite's own reading of the bytes:
#   - pyarrow reads the file export through open_file and feather.read_table,
#     and the rows it gets must have the md5 of what open_stream gets from the
#     stream export of the same table, over every type export_arrow writes;
#   - the footer is parsed here by hand, and each Block must name the offset,
#     metadata length and body length of a RecordBatch message found by walking
#     the stream from byte 8; the bytes between the header and the footer must be
#     the stream export, byte for byte.
# The two-argument call must write exactly what format 'stream' writes. A format
# other than 'stream' or 'file' is 22023 and writes nothing.
#
# The pytest twin is test/pytest/test_arrow_file_format.py, with the same check
# names.
#
# Usage:  test/arrow_file_format.sh [PG_CONFIG]
# Written fresh for pgColumnar; it does not reuse any upstream test file.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

python3 -c 'import pyarrow' 2>/dev/null ||
	pgc_skip pyarrow "pyarrow not available; the Arrow file format suite reads every export with it"

ff_crashes() {	# a number, or why the log could not be read
	local n
	n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$n" in '' | *[!0-9]*) echo "(server log unreadable)";; *) echo "$n";; esac
}
CRASH0="$(ff_crashes)"

# ff_outcome SQL -> what the statement printed, or "SQLSTATE message" of its error
ff_outcome() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)"
	case "$out" in
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): \(.*\)$/\1 \2/p' <<<"$out" | head -1;;
		*) printf '%s\n' "$out";;
	esac
}

# ---- fixture: every type export_arrow writes, in two tables of 16 columns or fewer ----
psql_run "CREATE TYPE ff_pair AS (x int, y text);"
psql_run "CREATE TABLE ff_all (id int4, a int2, c int8, d float4, e float8, f bool, g text,
          h bytea, dt date, tm time, ts timestamp, tz timestamptz, u uuid, n numeric(12,3),
          arr int[], comp ff_pair) USING pgcolumnar;"
psql_run "INSERT INTO ff_all
          SELECT g, (g % 30000 - 15000)::int2, g::int8 * 1000003, g / 3.0, g / 7.0, g % 2 = 0,
                 'r' || g, decode(lpad(to_hex(g), 8, '0'), 'hex'), date '2000-01-01' + g % 5000,
                 time '00:00' + g * interval '1 second', timestamp '2001-02-03 04:05:06' + g * interval '1 minute',
                 timestamptz '2001-02-03 04:05:06+00' + g * interval '1 hour',
                 md5(g::text)::uuid, g * 1.125, ARRAY[g, NULL, g + 1], ROW(g, 'y' || g)::ff_pair
          FROM generate_series(1, 40000) g;"
psql_run "INSERT INTO ff_all (id) VALUES (40001);"
psql_run "CREATE TABLE ff_more (id int, v varchar(20), j jsonb, js json, ta text[]) USING pgcolumnar;"
psql_run "INSERT INTO ff_more
          SELECT g, 'v' || g, jsonb_build_object('k', g), json_build_object('n', g), ARRAY['a' || g, NULL]
          FROM generate_series(1, 3000) g;
          INSERT INTO ff_more (id) VALUES (3001);"
psql_run "CREATE TABLE ff_empty (a int, b text) USING pgcolumnar;"
check "premise: the type table holds 40001 rows in 16 columns" \
	"$(q "SELECT count(*) || ' rows, ' || (SELECT count(*) FROM pg_attribute WHERE attrelid = 'ff_all'::regclass AND attnum > 0 AND NOT attisdropped) || ' columns' FROM ff_all")" \
	"40001 rows, 16 columns"

D="$PGC_WORKDIR/ff"
mkdir -p "$D" && chmod 777 "$D"
check "export_arrow with format 'file' returns the rows it wrote (#2121)" \
	"$(ff_outcome "SELECT pgcolumnar.export_arrow('ff_all', '$D/all.arrow', 'file')")" "40001"
# The stream references come from the two-argument call, which exists on every
# version, so the premise below reads them whatever export_arrow does with format.
q "SELECT pgcolumnar.export_arrow('ff_all', '$D/all.arrows')" >/dev/null
q "SELECT pgcolumnar.export_arrow('ff_all', '$D/all3.arrows', 'stream')" >/dev/null
q "SELECT pgcolumnar.export_arrow('ff_more', '$D/more.arrow', 'file')" >/dev/null
q "SELECT pgcolumnar.export_arrow('ff_more', '$D/more.arrows')" >/dev/null
q "SELECT pgcolumnar.export_arrow('ff_empty', '$D/empty.arrow', 'file')" >/dev/null
q "SELECT pgcolumnar.export_arrow('ff_all', '$D/upper.arrow', 'FILE')" >/dev/null

# ff_facts FILE [STREAM] -> one "key=value" per line: what pyarrow reads from FILE
# and STREAM, and what the footer of FILE says against a walk of its messages
ff_facts() {
	python3 - "$@" <<'PY' 2>&1
import hashlib, struct, sys
path = sys.argv[1]
stream = sys.argv[2] if len(sys.argv) > 2 else None
def out(k, v):
    print("%s=%s" % (k, v))
def u16(b, o): return struct.unpack_from("<H", b, o)[0]
def u32(b, o): return struct.unpack_from("<I", b, o)[0]
def i32(b, o): return struct.unpack_from("<i", b, o)[0]
def i64(b, o): return struct.unpack_from("<q", b, o)[0]
def field(b, tab, slot):
    """-> the position of a flatbuffer table's field, or None when absent"""
    vt = tab - i32(b, tab)
    if 4 + 2 * slot >= u16(b, vt):
        return None
    off = u16(b, vt + 4 + 2 * slot)
    return tab + off if off else None
try:
    data = open(path, "rb").read()
except OSError:     # no file export: every fact of it is red, the stream's are still read
    data = b""
out("head", "ok" if data[:8] == b"ARROW1\0\0" else repr(data[:8]))
out("tail", "ok" if data[-6:] == b"ARROW1" else repr(data[-6:]))
try:
    flen = i32(data, len(data) - 10)
    fstart = len(data) - 10 - flen
    fb = data[fstart:len(data) - 10]
    root = u32(fb, 0)
    p = field(fb, root, 0)
    out("version", struct.unpack_from("<h", fb, p)[0] if p else 0)
    out("schema", "yes" if field(fb, root, 1) else "no")
    def blocks(slot):
        p = field(fb, root, slot)
        if p is None:
            return None
        v = p + u32(fb, p)
        return [(i64(fb, v + 4 + 24 * k), i32(fb, v + 4 + 24 * k + 8), i64(fb, v + 4 + 24 * k + 16))
                for k in range(u32(fb, v))]
    dicts, batches = blocks(2), blocks(3)
    out("dicts", "absent" if dicts is None else len(dicts))
    out("blocks", "absent" if batches is None else len(batches))
    # walk the stream from byte 8 to the footer, as a reader without the footer would
    walked, pos = [], 8
    while pos < fstart:
        cont = u32(data, pos)
        hdr, ml = (8, u32(data, pos + 4)) if cont == 0xFFFFFFFF else (4, cont)
        if ml == 0:
            pos += hdr
            break
        meta = data[pos + hdr:pos + hdr + ml]
        mroot = u32(meta, 0)
        ht = field(meta, mroot, 1)
        bl = field(meta, mroot, 3)
        body = i64(meta, bl) if bl else 0
        if ht and meta[ht] == 3:
            walked.append((pos, hdr + ml, body))
        pos += hdr + ml + body
    out("walked", len(walked))
    out("eos_at_footer", "yes" if pos == fstart else "no (%d, footer at %d)" % (pos, fstart))
    out("match", "yes" if batches == walked else "no: footer %s, messages %s" % (batches, walked))
    out("inner_md5", hashlib.md5(data[8:fstart]).hexdigest())
except Exception as e:
    out("footer_error", "%s: %s" % (type(e).__name__, e))
import pyarrow as pa, pyarrow.feather as feather, pyarrow.ipc as ipc
def digest(t):
    return "%d|%s" % (t.num_rows, hashlib.md5(repr(t.to_pylist()).encode()).hexdigest())
try:
    r = ipc.open_file(path)
    t = r.read_all()
    out("open_file", digest(t))
    out("open_file_batches", r.num_record_batches)
    out("open_file_schema", ", ".join("%s: %s" % (f.name, f.type) for f in r.schema))
except Exception as e:
    out("open_file", "%s: %s" % (type(e).__name__, str(e).splitlines()[0] if str(e) else ""))
try:
    out("feather", digest(feather.read_table(path)))
except Exception as e:
    out("feather", "%s: %s" % (type(e).__name__, str(e).splitlines()[0] if str(e) else ""))
if stream:
    sdata = open(stream, "rb").read()
    out("stream_md5", hashlib.md5(sdata).hexdigest())
    out("stream_head", sdata[:4].hex())
    try:
        s = ipc.open_stream(stream).read_all()
        out("stream", digest(s))
        out("stream_schema", ", ".join("%s: %s" % (f.name, f.type) for f in s.schema))
    except Exception as e:
        out("stream", "%s: %s" % (type(e).__name__, e))
PY
}
# fact FACTS KEY -> the value of KEY, or "(no KEY)"
fact() {
	local v
	v="$(sed -n "s/^$2=//p" <<<"$1" | head -1)"
	printf '%s\n' "${v:-(no $2)}"
}

ALL="$(ff_facts "$D/all.arrow" "$D/all.arrows")"
MORE="$(ff_facts "$D/more.arrow" "$D/more.arrows")"
EMPTY="$(ff_facts "$D/empty.arrow")"

check "premise: pyarrow reads the stream export of the type table, 40001 rows" \
	"$(fact "$ALL" stream | cut -d'|' -f1)" "40001"
check "an IPC file starts with ARROW1 padded to 8 bytes and ends with ARROW1 (#2121)" \
	"$(fact "$ALL" head) $(fact "$ALL" tail)" "ok ok"
check_text "pyarrow.ipc.open_file reads the file export with the stream export's md5, every type (#2121)" \
	"$(fact "$ALL" open_file)" "$(fact "$ALL" stream)"
check_text "pyarrow.feather.read_table reads the file export with the stream export's md5 (#2121)" \
	"$(fact "$ALL" feather)" "$(fact "$ALL" stream)"
check_text "json, jsonb, varchar and text[] columns read back through open_file with the stream's md5 (#2121)" \
	"$(fact "$MORE" open_file)" "$(fact "$MORE" stream)"
check_text "the file's schema, read from its footer, equals the stream's schema (#2121)" \
	"$(fact "$ALL" open_file_schema)" "$(fact "$ALL" stream_schema)"
check "the footer has one Block per record batch, 3 for 40001 rows (#2121)" \
	"blocks=$(fact "$ALL" blocks) walked=$(fact "$ALL" walked) pyarrow=$(fact "$ALL" open_file_batches)" \
	"blocks=3 walked=3 pyarrow=3"
check "each footer Block's offset, metadata length and body length match its RecordBatch message (#2121)" \
	"$(fact "$ALL" match)" "yes"
check "the footer is MetadataVersion V5 with a schema and an empty dictionaries vector (#2121)" \
	"version=$(fact "$ALL" version) schema=$(fact "$ALL" schema) dicts=$(fact "$ALL" dicts)" \
	"version=4 schema=yes dicts=0"
check_text "the bytes between the header and the footer are the stream export, byte for byte (#2121)" \
	"$(fact "$ALL" inner_md5) $(fact "$ALL" eos_at_footer)" "$(fact "$ALL" stream_md5) yes"
check "an empty table exports in the file format with its schema and no record batch (#2121)" \
	"$(fact "$EMPTY" open_file) batches=$(fact "$EMPTY" open_file_batches) $(fact "$EMPTY" open_file_schema)" \
	"0|d751713988987e9331980363e24189ce batches=0 a: int32, b: string"

# The two-argument call: what format 'stream' writes, byte for byte, which starts
# with the continuation marker and not with ARROW1.
check "the two-argument call still writes the stream format, byte-identical to format 'stream' (#2121)" \
	"$(cmp -s "$D/all3.arrows" "$D/all.arrows" && echo identical || echo differs) $(fact "$ALL" stream_head)" \
	"identical ffffffff"
check "format is matched without regard to case: 'FILE' writes the file format (#2121)" \
	"$(cmp -s "$D/upper.arrow" "$D/all.arrow" && echo identical || echo "differs ($(head -c 6 "$D/upper.arrow" 2>&1))")" \
	"identical"

psql_run "CREATE TABLE ff_back (LIKE ff_all) USING pgcolumnar;"
q "SELECT pgcolumnar.import_arrow('ff_back', '$D/all.arrow')" >/dev/null
check_text "import_arrow round-trips the file export (#2121)" \
	"$(pgc_set_hash "SELECT * FROM ff_back")" "$(pgc_set_hash "SELECT * FROM ff_all")"

check "a format other than 'stream' or 'file' is refused with 22023 and writes no file (#2121)" \
	"$(ff_outcome "SELECT pgcolumnar.export_arrow('ff_all', '$D/bad.arrow', 'parquet')")|$([ -e "$D/bad.arrow" ] && echo written || echo none)" \
	"22023 invalid export_arrow format \"parquet\"|none"
check "a NULL format is refused with 22004 (#2121)" \
	"$(ff_outcome "SELECT pgcolumnar.export_arrow('ff_all', '$D/null.arrow', NULL)")" \
	"22004 format must not be null"
check "export_arrow takes format text DEFAULT 'stream' as its third argument (#2121)" \
	"$(q "SELECT string_agg(pg_get_function_arguments(p.oid), ' ; ') FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'pgcolumnar' AND p.proname = 'export_arrow'")" \
	"rel regclass, path text, format text DEFAULT 'stream'::text"

CRASH1="$(ff_crashes)"
check "no export in the file format crashed the server (#2121)" \
	"$(pgc_is_number "$CRASH0" && pgc_is_number "$CRASH1" && echo "$((CRASH1 - CRASH0)) crashes, $(q 'SELECT 1;')" || echo "$CRASH0 / $CRASH1")" \
	"0 crashes, 1"

pgc_summary
