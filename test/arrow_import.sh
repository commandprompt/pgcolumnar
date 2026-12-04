#!/usr/bin/env bash
#
# pgColumnar Arrow IPC import suite.
#
# pgcolumnar.import_arrow(rel, path) inserts the rows of an Arrow IPC stream file
# into an existing columnar table, the reverse of pgcolumnar.export_arrow. This
# suite covers three things:
#   1. Round trip: export a mixed-type columnar table, import it into a fresh
#      columnar table, and assert the two are identical (differential oracle).
#   2. Foreign file: read a file written by pyarrow (not by pgColumnar) and
#      assert the values arrive correctly.
#   3. The documented lossy mapping (nanoseconds narrowed to microseconds) and
#      the error cases. Non-finite dates and timestamps and a decimal NaN used to
#      export as null; export_arrow refuses them since #2294.
#
# Requires pyarrow to build the foreign file and to cross-check; if it is not
# importable the suite skips with a note.
#
# Usage:  test/arrow_import.sh [PG_CONFIG]
#
# Written fresh for pgColumnar; it does not reuse any upstream test file.

set -uo pipefail

. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

# The remote-URL arms want the object-store module's own refusals (#2121), so an
# ambient AWS_* must not reach the postmaster.
unset AWS_ENDPOINT_URL AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN \
	AWS_REGION AWS_DEFAULT_REGION
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# Run one statement under a HARD wall-clock cap. A cancel-resistant open (a FIFO)
# cannot be ended by statement_timeout, so the external timeout is the only
# reliable detector. Prints the 5-char SQLSTATE, or HANG when psql was KILLed.
sqlstate_or_hang() {
	local out rc
	out="$(timeout -s KILL 5 env PATH="$PGC_BINDIR:$PATH" psql \
		-h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA 2>&1 <<SQLEOF
\\set VERBOSITY sqlstate
$1;
SQLEOF
)"
	rc=$?
	if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then echo HANG; return; fi
	printf '%s\n' "$out" | sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\).*/\1/p' | head -1
}
fifo_release() { exec 9<>"$1" 2>/dev/null; exec 9>&- 2>/dev/null; }
# ai_outcome SQL -> what the statement printed, or "SQLSTATE message" of its
# error. Either way the check shows what the server did, not just pass or fail.
ai_outcome() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)"
	case "$out" in
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): \(.*\)$/\1 \2/p' <<<"$out" | head -1;;
		*) printf '%s\n' "$out";;
	esac
}

# WITHOUT pyarrow THIS SUITE SHRANK IN SILENCE (#1159). The three blocks below
# need a file a foreign producer wrote, so they cannot run without pyarrow. They
# recorded NOTHING when they did not run, and the accounting -- which reconciles
# what ran against what was recorded -- was satisfied by construction. Measured
# on PG17, same tree and build, with a python3 that fails only `import pyarrow`:
#
#     with pyarrow     72 passed + 0 failed + 0 unrunnable + 0 skipped   PASSED
#     without          16 passed + 0 failed + 0 unrunnable + 0 skipped   PASSED
#     identity         16 kept + 56 lost == 72
#
# A SUITE THAT RUNS FEWER CHECKS READ EXACTLY LIKE A SUITE THAT HAS FEWER. Two of
# the three blocks did print an unrecorded `-- pyarrow not available` line; the
# third, which carries 44 of the 56, printed nothing at all. An unrecorded line
# is not evidence: it is not in the accounting, not in the verdict, and not in
# the RESULT records a driver reads.
#
# ONE SKIP PER ARM, UNDER THE ARM'S OWN NAME, which is the pattern #994 settled
# on in native_parquet_flba.sh. A single skip named for none of the 56 would
# leave all 56 with no record of their own, and a name-keyed reader could not
# tell a skipped arm from an absent one. The three lists are MEASURED, not read
# off the source: the suite was run with and without pyarrow, the records were
# compared in execution order, and the lost ones fall into exactly three
# contiguous runs of 2, 10 and 44, which is the three blocks. 51 guarded call
# sites produce 56 records because some sit in loops, so a list copied from the
# `check` lines would have been short by five.
#
# WHY NOT `pgc_skip`, WHICH 25 SUITES USE FOR pyarrow. The count names its
# population because the number this sentence used to carry did not, and that
# is the whole lesson here.
#
# IT SAID 29, AND 29 WAS HONESTLY COUNTED. At f738dd4d, the commit that wrote
# the sentence, 29 suites other than this one ran `import pyarrow`. But the
# sentence is about the suites that USE `pgc_skip`, and 25 did. The number was
# right for one population and attached to another in the same breath.
# Measured four ways, because three invites the reader to guess which "names
# pyarrow" means -- and guessing wrong is how two of us got different totals for
# the same tree. Excluding this file, lib.sh and the three drivers:
#
#                                        at f738dd4d   today
#     names pyarrow anywhere                 34          35
#     names pyarrow in CODE                  29          30
#     runs `import pyarrow` in code          29          30
#     imports it AND calls pgc_skip          25          25
#
# THE PREDICATE THAT SEPARATES 34 FROM 29 IS COMMENT STRIPPING. The five in the
# gap name pyarrow only to say they do NOT use it: native_parquet_stack and
# parallel_export_parquet hand-craft their fixtures, and avro_manifest,
# iceberg_deletes and iceberg_name_mapping gate on other capabilities. Which is
# the same house-style trap as searching this file for the helper's name and
# matching the sentence that says WHY NOT to use it.
#
# So 29 was honestly counted, of the suites whose CODE names pyarrow. 25 has not
# moved at all. The number that drifted is the one the sentence did not mean:
# capability_sweep.sh joined the pyarrow population when #1235 landed.
#
# Read at that commit with `git worktree add --detach`. `git archive` returns
# nothing for test/*.sh, because .gitattributes export-ignores them.
#
# COUNTING HERE NEEDS COMMENTS STRIPPED: searching this file for the helper's
# name matches the sentence you are reading, which is how a recount came back
# one too high. (#1215)
#
# pgc_skip is terminal: it
# ends the run with a named FAIL, or a named SKIP when the dependency is waived.
# That is right for a suite with nothing else to do and wrong here, because 16 of
# these checks need no pyarrow at all -- the round trip through our own writer,
# the FIFO refusal, the index behaviour after an import, the unique violation,
# and the column-count and non-columnar rejections. Ending the suite would trade
# one silence for a different loss.
have_pyarrow=1
python3 -c 'import pyarrow' 2>/dev/null || have_pyarrow=0

ARROW="$PGC_WORKDIR/rt.arrows"

# --- 1. round trip through pgColumnar's own writer ---------------------------
echo "-- round trip: export then import"
# 16 columns: the maximum pgcolumnar.export_arrow supports.
psql_run "CREATE TABLE ri_src (id int, c int8, d float4, e float8, f bool,
          g text, h bytea, dt date, tm time, ts timestamp, tz timestamptz,
          u uuid, num numeric(20,4), numun numeric, j json, jb jsonb) USING pgcolumnar;"
psql_run "INSERT INTO ri_src
  SELECT s, s::int8*7, (s::float4/3), (s::float8/9), (s%2=0),
         'row'||s, decode(lpad(to_hex(s),4,'0'),'hex'),
         DATE '2000-01-01' + s, TIME '00:00:00' + (s || ' seconds')::interval,
         TIMESTAMP '2001-01-01' + (s||' minutes')::interval,
         TIMESTAMPTZ '2001-01-01 00:00:00+00' + (s||' minutes')::interval,
         ('00000000-0000-0000-0000-' || lpad(to_hex(s),12,'0'))::uuid,
         (s::numeric/100)::numeric(20,4), (s::numeric/7),
         json_build_object('n', s), jsonb_build_object('n', s)
  FROM generate_series(1, 3000) s;"
# a few explicit NULL rows and float NaN/Inf (these round trip exactly)
psql_run "INSERT INTO ri_src (id, d, e) VALUES
  (900001, NULL, NULL),
  (900002, 'NaN'::float4, 'Infinity'::float8),
  (900003, '-Infinity'::float4, 'NaN'::float8);"

src_rows="$(q "SELECT count(*) FROM ri_src;")"
w="$(q "SELECT pgcolumnar.export_arrow('ri_src', '$ARROW');")"
check "export rows" "$w" "$src_rows"

psql_run "CREATE TABLE ri_dst (LIKE ri_src) USING pgcolumnar;"
n="$(q "SELECT pgcolumnar.import_arrow('ri_dst', '$ARROW');")"
check "import rows" "$n" "$src_rows"

h_src="$(pgc_set_hash "SELECT * FROM ri_src")"
h_dst="$(pgc_set_hash "SELECT * FROM ri_dst")"
check "round trip identical" "$h_dst" "$h_src"

# --- 2. a file written by pyarrow (foreign producer) ------------------------
if [ "$have_pyarrow" = 1 ]; then
	echo "-- import a pyarrow-written file"
	PYF="$PGC_WORKDIR/foreign.arrows"
	python3 - "$PYF" <<'PY'
import sys, pyarrow as pa, pyarrow.ipc as ipc
t = pa.table({
    'a': pa.array([1, 2, None, 4], pa.int64()),
    'b': pa.array([1.5, None, 3.5, 4.5], pa.float64()),
    'c': pa.array(['x', 'y', 'z', None], pa.string()),
})
with ipc.new_stream(pa.OSFile(sys.argv[1], 'wb'), t.schema) as w:
    w.write_table(t)
PY
	psql_run "CREATE TABLE ri_for (a bigint, b float8, c text) USING pgcolumnar;"
	nf="$(q "SELECT pgcolumnar.import_arrow('ri_for', '$PYF');")"
	check "pyarrow import rows" "$nf" "4"
	vals="$(q "SELECT string_agg(coalesce(a::text,'-')||'/'||coalesce(b::text,'-')||'/'||coalesce(c,'-'), ',' ORDER BY a NULLS LAST) FROM ri_for;")"
	check "pyarrow values" "$vals" "1/1.5/x,2/-/y,4/4.5/-,-/3.5/z"

	# The Arrow IPC FILE format (#1806): the "ARROW1" magic and 2 bytes of
	# padding, then a stream, then a footer, its 4-byte length and "ARROW1"
	# again. Feather v2 is the same format. The reader took "ARRO" as a message
	# length (1330795073) and failed in palloc with "invalid memory alloc
	# request size". It must read the stream inside the file instead.
	PYFILE="$PGC_WORKDIR/foreign.arrow"
	PYFEATHER="$PGC_WORKDIR/foreign.feather"
	python3 - "$PYFILE" "$PYFEATHER" <<'PY'
import sys, pyarrow as pa, pyarrow.ipc as ipc, pyarrow.feather as feather
t = pa.table({
    'a': pa.array([1, 2, None, 4], pa.int64()),
    'b': pa.array([1.5, None, 3.5, 4.5], pa.float64()),
    'c': pa.array(['x', 'y', 'z', None], pa.string()),
})
with ipc.new_file(pa.OSFile(sys.argv[1], 'wb'), t.schema) as w:
    w.write_table(t)
feather.write_feather(t, sys.argv[2], compression='uncompressed')
PY
	ai_file_rows() {	# ai_file_rows TABLE PATH -> "<import result>|<values>"
		psql_run "CREATE TABLE $1 (a bigint, b float8, c text) USING pgcolumnar;"
		printf '%s|%s\n' "$(ai_outcome "SELECT pgcolumnar.import_arrow('$1', '$2')")" \
			"$(q "SELECT string_agg(coalesce(a::text,'-')||'/'||coalesce(b::text,'-')||'/'||coalesce(c,'-'), ',' ORDER BY a NULLS LAST) FROM $1;")"
	}
	check "an Arrow IPC file (ARROW1 magic) imports its rows (#1806)" \
		"$(ai_file_rows ri_ipcfile "$PYFILE")" "4|1/1.5/x,2/-/y,4/4.5/-,-/3.5/z"
	check "a Feather v2 file imports its rows too (#1806)" \
		"$(ai_file_rows ri_feather "$PYFEATHER")" "4|1/1.5/x,2/-/y,4/4.5/-,-/3.5/z"
	# The same file with its last 10 bytes (footer length and trailing magic)
	# cut off: the reader cannot tell where the stream ends, so it refuses.
	head -c "$(( $(stat -c %s "$PYFILE") - 10 ))" "$PYFILE" > "$PGC_WORKDIR/nofooter.arrow"
	chmod 644 "$PGC_WORKDIR/nofooter.arrow"
	psql_run "CREATE TABLE ri_nofooter (a bigint, b float8, c text) USING pgcolumnar;"
	check "an Arrow IPC file without its trailing magic is refused as malformed (#1806)" \
		"$(ai_outcome "SELECT pgcolumnar.import_arrow('ri_nofooter', '$PGC_WORKDIR/nofooter.arrow')")|$(q 'SELECT count(*) FROM ri_nofooter')" \
		"XX001 columnar: malformed Arrow IPC file: the file starts with ARROW1 but does not end with it|0"
	# The same file without the 8-byte end-of-stream marker before its footer
	# (#1806). The marker is optional, so the reader must stop at the footer by
	# counting the bytes it read, not by finding the marker. The builder prints
	# the 8 bytes it removed, which must be the marker (ffffffff00000000).
	NOEOS="$PGC_WORKDIR/noeos.arrow"
	_ai_eos="$(python3 - "$PYFILE" "$NOEOS" <<'PY'
import sys, struct
d = open(sys.argv[1], 'rb').read()
flen = struct.unpack_from('<i', d, len(d) - 10)[0]
fstart = len(d) - 10 - flen
open(sys.argv[2], 'wb').write(d[:fstart - 8] + d[fstart:])
print(d[fstart - 8:fstart].hex())
PY
)"
	chmod 644 "$NOEOS"
	check "an Arrow IPC file without an end-of-stream marker before its footer imports its rows (#1806)" \
		"$_ai_eos|$(ai_file_rows ri_noeos "$NOEOS")" "ffffffff00000000|4|1/1.5/x,2/-/y,4/4.5/-,-/3.5/z"
else
	for _ai_foreign in \
			"pyarrow import rows" \
			"pyarrow values" \
			"an Arrow IPC file (ARROW1 magic) imports its rows (#1806)" \
			"a Feather v2 file imports its rows too (#1806)" \
			"an Arrow IPC file without its trailing magic is refused as malformed (#1806)" \
			"an Arrow IPC file without an end-of-stream marker before its footer imports its rows (#1806)"; do
		check_skip "$_ai_foreign" \
			"SKIP  $_ai_foreign (pyarrow not available)" \
			"pyarrow not available"
	done
fi

# --- 3. non-finite date/timestamp and NaN numeric --------------------------
# These used to export as null, and this section checked that import_arrow read them
# back as null. export_arrow now refuses them (#2294), so no export holds them, and
# arrow_export.sh checks the refusals and the round trip of the values Arrow can hold.

# --- 3b. documented lossy mapping: nanosecond -> microsecond, and it is REPORTED
#
# PostgreSQL timestamps and times are int64 MICROSECONDS; Arrow parameterises the
# unit in the type. Of the four Arrow units, second, millisecond and microsecond
# all widen or match exactly, so only nanosecond can lose anything -- and only for
# values that are not already on a microsecond boundary. A pandas datetime64[ns]
# column built from second- or millisecond-resolution data is nanosecond-TYPED and
# entirely lossless to convert.
#
# The contract is: never refuse over this. Narrow it, keep every row, and say how
# many values actually lost digits. Silence would make an import that changed the
# data indistinguishable from one that did not -- and truncation does more than
# reduce precision, it can make distinct rows EQUAL, which is what a later UNIQUE
# violation would be reporting without explaining.
#
# The two controls are the point of the section: an ns-typed file whose values are
# all on a microsecond boundary must report NOTHING, and a microsecond file must
# report nothing, or the counter is measuring the unit rather than the loss.
if [ "$have_pyarrow" = 1 ]; then
	echo "-- nanosecond narrowing is reported, never refused"
	psql_c() { env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" -At -c "$1" 2>&1; }

	NSLOSSY="$PGC_WORKDIR/ns_lossy.arrows"
	NSEXACT="$PGC_WORKDIR/ns_exact.arrows"
	USPLAIN="$PGC_WORKDIR/us_plain.arrows"
	NSDEEP="$PGC_WORKDIR/ns_deep.arrows"
	python3 - "$NSLOSSY" "$NSEXACT" "$USPLAIN" "$NSDEEP" <<'PY'
import sys, pyarrow as pa, pyarrow.ipc as ipc
S2000 = 946684800
def w(path, a, b):
    t = pa.table({'ts': a, 'ts2': b})
    with ipc.new_stream(pa.OSFile(path, 'wb'), t.schema) as o:
        o.write_table(t)
# TWO temporal columns over four rows, so the number of VALUES that lose digits
# (8) differs from the number of ROWS (4). With one column the two coincide and
# an arm cannot tell which one the message is reporting.
def ns(off):
    return pa.array([(S2000 + i) * 10**9 + off for i in range(4)], pa.timestamp('ns'))
# every value carries 123ns past a microsecond boundary: all EIGHT truncate
w(sys.argv[1], ns(123), ns(123))
# nanosecond-TYPED but microsecond-exact: nothing is lost, nothing to report
w(sys.argv[2], ns(0), ns(0))
# a different unit entirely: the counter must not fire on it
us = lambda: pa.array([(S2000 + i) * 10**6 for i in range(4)], pa.timestamp('us'))
w(sys.argv[3], us(), us())
# The counter is reached from TWO call sites -- the time arm and the timestamp
# arm -- and is threaded through the list and struct recursion. A file with only
# a top-level timestamp column leaves the other three paths unmeasured: passing
# NULL at the time site, or dropping the counter from the nested recursion,
# would not move a single arm above. This file covers them.
#   time64[ns]                  4 values, all 123ns past a boundary
#   list<timestamp[ns]> x2      8 values, likewise
#                              12 total
NOON = 12 * 3600
tm = pa.array([(NOON + i) * 10**9 + 123 for i in range(4)], pa.time64('ns'))
lst = pa.array([[(S2000 + i) * 10**9 + 123, (S2000 + i + 1) * 10**9 + 123]
                for i in range(4)], pa.list_(pa.timestamp('ns')))
deep = pa.table({'tm': tm, 'lst': lst})
with ipc.new_stream(pa.OSFile(sys.argv[4], 'wb'), deep.schema) as o:
    o.write_table(deep)
PY

	psql_run "CREATE TABLE ri_nsl (ts timestamp, ts2 timestamp) USING pgcolumnar;"
	psql_run "CREATE TABLE ri_nse (ts timestamp, ts2 timestamp) USING pgcolumnar;"
	psql_run "CREATE TABLE ri_usp (ts timestamp, ts2 timestamp) USING pgcolumnar;"

	nsl_out="$(psql_c "SELECT pgcolumnar.import_arrow('ri_nsl', '$NSLOSSY');")"
	nse_out="$(psql_c "SELECT pgcolumnar.import_arrow('ri_nse', '$NSEXACT');")"
	usp_out="$(psql_c "SELECT pgcolumnar.import_arrow('ri_usp', '$USPLAIN');")"

	# THE CONTRACT: not one row refused, on any of the three.
	check "a lossy nanosecond file imports every row" \
		"$(q "SELECT count(*) FROM ri_nsl;")" "4"
	check "so does a microsecond-exact nanosecond file" \
		"$(q "SELECT count(*) FROM ri_nse;")" "4"
	check "and a microsecond file" \
		"$(q "SELECT count(*) FROM ri_usp;")" "4"

	# THE ARM: the loss is counted and reported, once, with the number -- and the
	# number is the count of VALUES (8), not of rows (4). The fixture has two
	# temporal columns precisely so those two differ: with one column they
	# coincide, and an arm matching "4" is satisfied by either, which is how an
	# earlier revision of this suite passed a build whose counter reported the
	# wrong population entirely.
	check "the narrowing reports the number of VALUES that lost digits, not rows" \
		"$(printf '%s' "$nsl_out" | grep -c 'columnar.import_arrow: 8 values lost sub-microsecond precision')" "1"
	check "and does not report the row count instead" \
		"$(printf '%s' "$nsl_out" | grep -c 'import_arrow: 4 values lost')" "0"

	# The other three paths that reach the counter. Without this arm, passing
	# NULL for nsTrunc at the time call site, or dropping it from the list or
	# struct recursion, leaves every arm above green.
	psql_run "CREATE TABLE ri_nsd (tm time, lst timestamp[]) USING pgcolumnar;"
	nsd_out="$(psql_c "SELECT pgcolumnar.import_arrow('ri_nsd', '$NSDEEP');")"
	check "a time64 column and a nested list are counted too, not just a top-level timestamp" \
		"$(printf '%s' "$nsd_out" | grep -c 'columnar.import_arrow: 12 values lost sub-microsecond precision')" "1"
	check "and that file imports every row as well" \
		"$(q "SELECT count(*) FROM ri_nsd;")" "4"

	# THE CONTROLS: no report when nothing was lost.
	check "control: an ns file on microsecond boundaries reports nothing" \
		"$(printf '%s' "$nse_out" | grep -ci 'sub-microsecond')" "0"
	check "control: a microsecond file reports nothing" \
		"$(printf '%s' "$usp_out" | grep -ci 'sub-microsecond')" "0"

	# The conversion itself is unchanged: floor to the microsecond, not rounded
	# and not refused. 123ns past the boundary lands ON the boundary.
	check "the narrowed values are floored to the microsecond" \
		"$(q "SELECT string_agg(ts::text, ',' ORDER BY ts) FROM ri_nsl;")" \
		"2000-01-01 00:00:00,2000-01-01 00:00:01,2000-01-01 00:00:02,2000-01-01 00:00:03"
else
	for _ai_narrow in \
			"a lossy nanosecond file imports every row" \
			"so does a microsecond-exact nanosecond file" \
			"and a microsecond file" \
			"the narrowing reports the number of VALUES that lost digits, not rows" \
			"and does not report the row count instead" \
			"a time64 column and a nested list are counted too, not just a top-level timestamp" \
			"and that file imports every row as well" \
			"control: an ns file on microsecond boundaries reports nothing" \
			"control: a microsecond file reports nothing" \
			"the narrowed values are floored to the microsecond"; do
		check_skip "$_ai_narrow" \
			"SKIP  $_ai_narrow (pyarrow not available)" \
			"pyarrow not available"
	done
fi

# --- 4. error cases ---------------------------------------------------------
echo "-- argument validation"
# BY SQLSTATE (#1341). These accepted any error at all, and a check that failed
# was recorded under a different name, "<label> (expected error)", so its red
# never reached the name the ledger keeps. 42809 is wrong_object_type, 42804
# datatype_mismatch; an empty state is a success.
psql_run "CREATE TABLE ri_heap (a bigint, b float8, c text) USING heap;"
check "reject non-columnar target" \
	"$(sqlstate_or_hang "SELECT pgcolumnar.import_arrow('ri_heap', '$ARROW')")" "42809"
psql_run "CREATE TABLE ri_wrong (a int) USING pgcolumnar;"
check "reject column-count mismatch" \
	"$(sqlstate_or_hang "SELECT pgcolumnar.import_arrow('ri_wrong', '$ARROW')")" "42804"

# What export_arrow writes (#1806): the IPC STREAM format, whose first message
# starts with the 0xFFFFFFFF continuation marker. The IPC FILE format would
# start with "ARROW1" (41 52 52 4f 57 31). docs/how-to.md names this format.
check "export_arrow writes the IPC stream format, not the ARROW1 file format (#1806)" \
	"$(head -c 4 "$ARROW" | od -An -tx1 | tr -d ' \n')" "ffffffff"

# Lengths larger than the file (#1806). The reader allocated whatever length
# the file claimed before it read a byte, so a length of 1 GB or more failed in
# palloc ("invalid memory alloc request size"), and a smaller one allocated
# that much memory and only then found the file truncated. Both must be
# refused as malformed before the allocation.
BIGMETA="$PGC_WORKDIR/bigmeta.arrows"
printf '\xff\xff\xff\xff\x00\x00\x10\x00\x00\x00\x00\x00\x00\x00\x00\x00' > "$BIGMETA"
chmod 644 "$BIGMETA"
psql_run "CREATE TABLE ri_len (a int) USING pgcolumnar;"
check "a metadata length larger than the file is refused before it is allocated (#1806)" \
	"$(ai_outcome "SELECT pgcolumnar.import_arrow('ri_len', '$BIGMETA')")" \
	"XX001 columnar: malformed Arrow IPC file: metadata length 1048576 is larger than the 8 bytes left in the file"
# A one-row export, cut halfway through its only record-batch body: the batch's
# bodyLength now claims more bytes than the file holds. With one batch, the
# body runs from the end of its metadata to the 8-byte end-of-stream marker,
# which gives the bodyLength the error must name.
psql_run "CREATE TABLE ri_one (a int) USING pgcolumnar; INSERT INTO ri_one VALUES (7);"
ONE="$PGC_WORKDIR/one.arrows"
psql_run "SELECT pgcolumnar.export_arrow('ri_one', '$ONE');"
BIGBODY="$PGC_WORKDIR/bigbody.arrows"
BODYLEN="$(python3 -c '
import sys, struct
d = open(sys.argv[1], "rb").read()
p = 0
for _ in range(2):	# the Schema message, then the RecordBatch metadata
    cont, mlen = struct.unpack_from("<Ii", d, p)
    assert cont == 0xFFFFFFFF, cont
    p += 8 + mlen
body = len(d) - 8 - p
open(sys.argv[2], "wb").write(d[:p + body // 2])
print(body, body // 2)' "$ONE" "$BIGBODY")" || BODYLEN="(fixture-builder-failed) (fixture-builder-failed)"
chmod 644 "$BIGBODY"
psql_run "CREATE TABLE ri_body (a int) USING pgcolumnar;"
check "a body length larger than the rest of the file is refused before it is allocated (#1806)" \
	"$(ai_outcome "SELECT pgcolumnar.import_arrow('ri_body', '$BIGBODY')")|$(q 'SELECT count(*) FROM ri_body')" \
	"XX001 columnar: malformed Arrow IPC file: body length ${BODYLEN% *} is larger than the ${BODYLEN#* } bytes left in the file|0"

# An IPC file whose footer length is larger than the file, or negative (#1806).
# Either one puts the end of the stream before its start. A reader that
# accepts it reads nothing and returns 0 with no error, so a corrupt file
# looks like an empty one. The files wrap the one-row export in the IPC file
# layout: "ARROW1", 2 padding bytes, the stream, a 4-byte footer, the footer
# length and "ARROW1". The builder prints the file size, which is the length.
FOOTLONG="$PGC_WORKDIR/footlong.arrow"
FOOTNEG="$PGC_WORKDIR/footneg.arrow"
FOOTSIZE="$(python3 -c '
import sys, struct
w = b"ARROW1\0\0" + open(sys.argv[1], "rb").read() + bytes(4)
size = len(w) + 10
for path, flen in ((sys.argv[2], size), (sys.argv[3], -1)):
    open(path, "wb").write(w + struct.pack("<i", flen) + b"ARROW1")
print(size)' "$ONE" "$FOOTLONG" "$FOOTNEG")" || FOOTSIZE="(fixture-builder-failed)"
chmod 644 "$FOOTLONG" "$FOOTNEG"
psql_run "CREATE TABLE ri_foot (a int) USING pgcolumnar;"
check "an Arrow IPC file whose footer length is negative or larger than the file is refused as malformed (#1806)" \
	"$(ai_outcome "SELECT pgcolumnar.import_arrow('ri_foot', '$FOOTLONG')") / $(ai_outcome "SELECT pgcolumnar.import_arrow('ri_foot', '$FOOTNEG')")|$(q 'SELECT count(*) FROM ri_foot')" \
	"XX001 columnar: malformed Arrow IPC file: footer length $FOOTSIZE is out of range / XX001 columnar: malformed Arrow IPC file: footer length -1 is out of range|0"

if [ "$have_pyarrow" = 1 ]; then
	DICTF="$PGC_WORKDIR/dict.arrows"
	python3 - "$DICTF" <<'PY'
import sys, pyarrow as pa, pyarrow.ipc as ipc
arr = pa.array(['a', 'b', 'a', 'b']).dictionary_encode()
t = pa.table({'c': arr})
with ipc.new_stream(pa.OSFile(sys.argv[1], 'wb'), t.schema) as w:
    w.write_table(t)
PY
	psql_run "CREATE TABLE ri_d (c text) USING pgcolumnar;"
	# BY SQLSTATE AND MESSAGE (#1341). expect_error accepted any error, and a
	# dictionary column's int32 indices into a text target can fail on their own, so
	# the refusal of the DictionaryBatch itself was never what the arm saw.
	ai_refusal() {	# ai_refusal SQL -> "SQLSTATE message" of its error, or "ok"
		local out
		out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
			-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)"
		case "$out" in *ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): \(.*\)$/\1 \2/p' <<<"$out" | head -1;; *) echo ok;; esac
	}
	# The reader refused a DictionaryBatch with 0A000 until #2117. It decodes the
	# dictionary now, so the file imports its values.
	check "a dictionary-encoded file imports its values, where it was refused with 0A000 (#2117)" \
		"$(ai_refusal "SELECT pgcolumnar.import_arrow('ri_d', '$DICTF')")|$(q "SELECT string_agg(c, ',' ORDER BY c) FROM ri_d")" \
		"ok|a,a,b,b"

	# A compressed record-batch body (#1341). The reader refused it with 0A000
	# until #2117, and decompresses it now.
	ZIPF="$PGC_WORKDIR/compressed.arrows"
	ZIPCODEC="$(python3 - "$ZIPF" <<'PY'
import sys, pyarrow as pa, pyarrow.ipc as ipc
codec = next((c for c in ('zstd', 'lz4') if pa.Codec.is_available(c)), None)
if codec:
    t = pa.table({'a': pa.array(range(1000), pa.int64())})
    opts = ipc.IpcWriteOptions(compression=codec)
    with ipc.new_stream(pa.OSFile(sys.argv[1], 'wb'), t.schema, options=opts) as w:
        w.write_table(t)
print(codec or 'none')
PY
)"
	psql_run "CREATE TABLE ri_z (a bigint) USING pgcolumnar;"
	check "premise: this pyarrow writes a compressed body (zstd or lz4)" \
		"$(case "$ZIPCODEC" in zstd|lz4) echo codec;; *) echo "none ($ZIPCODEC)";; esac)" "codec"
	check "a compressed record-batch body imports its values, where it was refused with 0A000 (#2117)" \
		"$(ai_refusal "SELECT pgcolumnar.import_arrow('ri_z', '$ZIPF')")|$(q 'SELECT count(*) || '"'/'"' || sum(a) FROM ri_z')" \
		"ok|1000/499500"

	# ---- temporal carriers and units (#864, #865) -----------------------------
	#
	# Arrow gives Date two carriers (DAY on 4 bytes, MILLISECOND on 8) and gives
	# Timestamp and Time four units each (s, ms, us, ns). The reader decoded every
	# one of them as though it were the single shape our own exporter writes, so a
	# VALID file in any other shape imported as a different, valid-looking value:
	#
	#     date64        2000-01-01  ->  4908285-05-04
	#     timestamp(s)  2000-01-01  ->  1970-01-01 00:15:46.6848
	#     timestamp(ms) 2000-01-01  ->  1970-01-11 22:58:04.8
	#     timestamp(ns) 2000-01-01  ->  31969-04-01
	#     time64(ns)    12:00:00    ->  12000:00:00
	#
	# These assert the VALUE, not that an error was raised. A wrong value cannot
	# satisfy them for an unrelated reason the way a deny arm can: a missing
	# fixture or a renamed table gives an empty result, not the right timestamp.
	# Every file below holds a value that is valid in its own unit, so nothing here
	# is testing overflow handling -- that is what the out-of-range arms are for.
	python3 - "$PGC_WORKDIR" <<'PY'
import os, struct, sys, pyarrow as pa, pyarrow.ipc as ipc
out = sys.argv[1]
S2000 = 946684800                      # 2000-01-01T00:00:00Z in seconds
NOON  = 12 * 3600                      # 12:00:00 in seconds
cases = {
    'tu_date32':  (pa.date32(),               S2000 // 86400),
    'tu_date64':  (pa.date64(),               S2000 * 1000),
    'tu_ts_s':    (pa.timestamp('s'),         S2000),
    'tu_ts_ms':   (pa.timestamp('ms'),        S2000 * 1000),
    'tu_ts_us':   (pa.timestamp('us'),        S2000 * 1000000),
    'tu_ts_ns':   (pa.timestamp('ns'),        S2000 * 1000000000),
    'tu_t64_us':  (pa.time64('us'),           NOON * 1000000),
    'tu_t64_ns':  (pa.time64('ns'),           NOON * 1000000000),
    'tu_t32_s':   (pa.time32('s'),            NOON),
    'tu_t32_ms':  (pa.time32('ms'),           NOON * 1000),
    # guard inputs: each is valid for its carrier and wrong for PostgreSQL
    'tu_ts_s_ovf':   (pa.timestamp('s'),  2**63 - 1),        # x1e6 overflows int64
    'tu_ts_ms_far':  (pa.timestamp('ms'), -300000000000000),  # far past, below MIN_TIMESTAMP
    'tu_d64_frac':   (pa.date64(),        86400001),         # not a whole day
    'tu_d64_neg':    (pa.date64(),        -1),               # 1969-12-31T23:59:59.999
    'tu_t64_ns_ovf': (pa.time64('ns'),    25 * 3600 * 10**9),# past midnight
    'tu_ts_ns_trunc':(pa.timestamp('ns'), S2000 * 10**9 + 1500),  # 1.5us past the epoch
    'tu_t64_ns_neg': (pa.time64('ns'),    -500),              # narrows to 0us: not midnight
    'tu_ts_ns_neg':  (pa.timestamp('ns'), -1500),             # 1.5us BEFORE the epoch
    # dates outside PostgreSQL's range, each valid in its own carrier (#1341)
    'tu_d32_far':    (pa.date32(),        2**31 - 1),         # ~5.88 million years on
    'tu_d32_past':   (pa.date32(),        -2**31),            # before 4713 BC
    'tu_d64_far':    (pa.date64(),        2**62),             # milliseconds, far past 5874897 AD
    # a temporal carrier whose tag no other temporal target can hold
    'tu_t64_plain':  (pa.time64('us'),    NOON * 10**6),
}
# #881 fixtures. These go through pa.array rather than the raw-byte packing
# below, because that builder derives its struct format from bit_width and can
# express neither a uint64 above 2^63, nor a float, nor a 128-bit decimal.
import decimal
extra = {
    'tu_u64': pa.array([2**63 + 5], pa.uint64()),
    'tu_i32': pa.array([7], pa.int32()),
    'tu_i64': pa.array([7], pa.int64()),
    'tu_f32': pa.array([1.5], pa.float32()),
    'tu_f64': pa.array([1.5], pa.float64()),
    'tu_d102': pa.array([decimal.Decimal('1.25')], pa.decimal128(10, 2)),
    'tu_d204': pa.array([decimal.Decimal('1.25')], pa.decimal128(20, 4)),
    # A WIDER fixed-size binary is the case the buffer-length check cannot see:
    # 32 bytes per row is more than uuid's 16, so the buffer is long enough and
    # the reader would take the first half of each value.
    'tu_fsb32': pa.array([b'0123456789abcdef0123456789abcdef'], pa.binary(32)),
    'tu_fsb16': pa.array([b'0123456789abcdef'], pa.binary(16)),
    # #2082 fixtures: a file whose type family differs from the column's
    'tu_utf8': pa.array(['10']),
    'tu_bin': pa.array([b'ab'], pa.binary()),
    'tu_bool': pa.array([True], pa.bool_()),
    'tu_lf64': pa.array([[1.5]], pa.list_(pa.float64())),
    # A struct whose one field is float64, and one whose field is a decimal.
    # Each goes into a composite (a bigint), where the field must be refused
    # by its own type, as a top-level column of that type is.
    'tu_sf64': pa.array([{'a': 1.5}, {'a': -2.0}], pa.struct([('a', pa.float64())])),
    'tu_sdec': pa.array([{'a': decimal.Decimal(7)}, {'a': decimal.Decimal(-3)}],
                        pa.struct([('a', pa.decimal128(10, 0))])),
    # Two rows each, so a reader that takes 64-bit offsets as 32-bit ones
    # stores a wrong value rather than failing (#2082).
    'tu_lstr': pa.array(['a', 'b'], pa.large_string()),
    'tu_lbin': pa.array([b'a', b'b'], pa.large_binary()),
    'tu_dur': pa.array([5, 6], pa.duration('s')),
    'tu_null': pa.array([None, None], pa.null()),
    # The tag-by-target matrix (#2082): one file per Arrow type, two rows each.
    # Every kept pairing must import, so the values are ones each kept target
    # accepts: '10' parses as numeric, and int64 rows are valid instants.
    'mx_i16': pa.array([7, -3], pa.int16()),
    'mx_i32': pa.array([7, -3], pa.int32()),
    'mx_i64': pa.array([946684800 * 10**6, 1], pa.int64()),
    'mx_u64': pa.array([7, 3], pa.uint64()),
    'mx_f32': pa.array([1.5, -3], pa.float32()),
    'mx_f64': pa.array([1.5, -3], pa.float64()),
    'mx_bool': pa.array([True, False], pa.bool_()),
    'mx_utf8': pa.array(['10', '-3'], pa.string()),
    'mx_bin': pa.array([b'10', b'-3'], pa.binary()),
    'mx_lutf8': pa.array(['10', '-3'], pa.large_string()),
    'mx_lbin': pa.array([b'10', b'-3'], pa.large_binary()),
    'mx_d32': pa.array([10957, 10958], pa.date32()),
    'mx_t64': pa.array([43200 * 10**6, 1], pa.time64('us')),
    'mx_ts': pa.array([946684800 * 10**6, 1], pa.timestamp('us')),
    'mx_dur': pa.array([5, 6], pa.duration('us')),
    'mx_dec': pa.array([decimal.Decimal(7), decimal.Decimal(-3)], pa.decimal128(10, 0)),
    'mx_fsb16': pa.array([b'0123456789abcdef', b'fedcba9876543210'], pa.binary(16)),
    'mx_null': pa.array([None, None], pa.null()),
    # An interval has no kept target. Main read it into bigint as raw bytes:
    # (1 month, 2 days, 3000 ns) stored 8589934593.
    'mx_iv': pa.array([(1, 2, 3000), (0, 5, 7000)], pa.month_day_nano_interval()),
    # #2081: the same three values in every Decimal bit width. The reader's
    # stride is 16 bytes, so a 32-byte decimal256 buffer is long enough and was
    # read at the wrong offsets: 1.25, 2.50, -3.75 stored 1.25, 0.00, 2.50.
    'tu_dw128': pa.array([decimal.Decimal(x) for x in ('1.25', '2.50', '-3.75')], pa.decimal128(10, 2)),
    'tu_dw256': pa.array([decimal.Decimal(x) for x in ('1.25', '2.50', '-3.75')], pa.decimal256(10, 2)),
    'tu_dw64':  pa.array([decimal.Decimal(x) for x in ('1.25', '2.50', '-3.75')], pa.decimal64(10, 2)),
    'tu_dw32':  pa.array([decimal.Decimal(x) for x in ('1.25', '2.50', '-3.75')], pa.decimal32(9, 2)),
}
for name, arr in extra.items():
    tab = pa.table({'v': arr})
    with ipc.new_stream(pa.OSFile(os.path.join(out, name + '.arrows'), 'wb'), tab.schema) as w:
        w.write_table(tab)

for name, (typ, v) in cases.items():
    raw = struct.pack('<i' if typ.bit_width == 32 else '<q', v)
    arr = pa.Array.from_buffers(typ, 1, [None, pa.py_buffer(raw)])
    tab = pa.table({'v': arr})
    with ipc.new_stream(pa.OSFile(os.path.join(out, name + '.arrows'), 'wb'), tab.schema) as w:
        w.write_table(tab)
PY

	python3 - "$PGC_WORKDIR" <<'PY'
import os, sys, pyarrow as pa, pyarrow.ipc as ipc
out = sys.argv[1]
t = pa.table({'v': pa.array([946684800 * 10**6], pa.int64())})
with ipc.new_stream(pa.OSFile(os.path.join(out, 'tu_int64_ts.arrows'), 'wb'), t.schema) as w:
    w.write_table(t)
# Three date32 rows: a 12-byte data buffer. A decoder reading 8 bytes at stride 4
# runs off the end of it, which is what the width/kind cross-check prevents.
t = pa.table({'v': pa.array([10957, 10958, 10959], pa.date32())})
with ipc.new_stream(pa.OSFile(os.path.join(out, 'tu_d32_3.arrows'), 'wb'), t.schema) as w:
    w.write_table(t)
PY

	# Nested temporal carriers. The unit lives on the CHILD field, so these fail
	# unless the schema walk recurses. The struct puts its timestamp SECOND: a list
	# only ever reaches children[0], so it cannot catch an error in the child
	# vector's index arithmetic, and a struct at index 1 can.
	python3 - "$PGC_WORKDIR" <<'PY'
import os, sys, pyarrow as pa, pyarrow.ipc as ipc
out = sys.argv[1]
S2000 = 946684800
ns = S2000 * 10**9

lst = pa.array([[ns]], type=pa.list_(pa.timestamp('ns')))
with ipc.new_stream(pa.OSFile(os.path.join(out, 'tu_list_ns.arrows'), 'wb'),
                    pa.schema([pa.field('v', lst.type)])) as w:
    w.write_table(pa.table({'v': lst}))

st = pa.array([{'a': 7, 'b': ns}],
              type=pa.struct([('a', pa.int32()), ('b', pa.timestamp('ns'))]))
with ipc.new_stream(pa.OSFile(os.path.join(out, 'tu_struct_ns.arrows'), 'wb'),
                    pa.schema([pa.field('v', st.type)])) as w:
    w.write_table(pa.table({'v': st}))
PY

	tu_value() {	# tu_value FIXTURE PGTYPE -> the stored value, or the empty string
		psql_run "DROP TABLE IF EXISTS tu_t; CREATE TABLE tu_t (v $2) USING pgcolumnar;" \
			>/dev/null 2>&1
		psql_run "SELECT pgcolumnar.import_arrow('tu_t', '$PGC_WORKDIR/$1.arrows');" \
			>/dev/null 2>&1 || { echo "IMPORT-FAILED"; return; }
		q "SELECT v::text FROM tu_t LIMIT 1;"
	}

	# PREMISE. The unit our own exporter writes must still round-trip, or every
	# check below could pass on a reader that rejects everything.
	check "premise: the exporter's own timestamp unit still imports correctly" \
		"$(tu_value tu_ts_us timestamp)" "2000-01-01 00:00:00"
	check "premise: and its own time unit does too" \
		"$(tu_value tu_t64_us time)" "12:00:00"
	check "premise: and a date32 carrier, which shares Arrow's tag 8 with date64" \
		"$(tu_value tu_date32 date)" "2000-01-01"

	check "a date64 carrier decodes to the date it holds (#864)" \
		"$(tu_value tu_date64 date)" "2000-01-01"

	check "a timestamp in seconds decodes to the instant it holds (#865)" \
		"$(tu_value tu_ts_s timestamp)" "2000-01-01 00:00:00"
	check "a timestamp in milliseconds decodes to the instant it holds (#865)" \
		"$(tu_value tu_ts_ms timestamp)" "2000-01-01 00:00:00"
	check "a timestamp in nanoseconds decodes to the instant it holds (#865)" \
		"$(tu_value tu_ts_ns timestamp)" "2000-01-01 00:00:00"

	check "a time64 in nanoseconds decodes to the time it holds (#865)" \
		"$(tu_value tu_t64_ns time)" "12:00:00"
	check "a time32 in seconds decodes to the time it holds (#865)" \
		"$(tu_value tu_t32_s time)" "12:00:00"
	check "a time32 in milliseconds decodes to the time it holds (#865)" \
		"$(tu_value tu_t32_ms time)" "12:00:00"

	# ---- the guards the unit fix introduced -------------------------------
	#
	# Scaling a coarse unit up can leave the value outside what PostgreSQL can
	# store, and in C a signed overflow is undefined behaviour rather than a
	# wraparound, so each of these has to be refused before the multiply lands.
	# 22008 is datetime_field_overflow.
	tu_values() {	# tu_values FIXTURE PGTYPE -> every stored value, sorted, comma-separated
		psql_run "DROP TABLE IF EXISTS tu_t; CREATE TABLE tu_t (v $2) USING pgcolumnar;" \
			>/dev/null 2>&1
		psql_run "SELECT pgcolumnar.import_arrow('tu_t', '$PGC_WORKDIR/$1.arrows');" \
			>/dev/null 2>&1 || { echo "IMPORT-FAILED"; return; }
		q "SELECT string_agg(v::text, ',' ORDER BY v) FROM tu_t;"
	}

	tu_import_state() {	# tu_import_state FIXTURE PGTYPE -> SQLSTATE, 00000 on success
		psql_run "DROP TABLE IF EXISTS tu_t; CREATE TABLE tu_t (v $2) USING pgcolumnar;" \
			>/dev/null 2>&1
		local st
		st="$(sqlstate_or_hang "SELECT pgcolumnar.import_arrow('tu_t', '$PGC_WORKDIR/$1.arrows')")"
		[ -z "$st" ] && st=00000
		printf '%s\n' "$st"
	}

	check "premise: a well-formed import reports 00000, so the probe reads success" \
		"$(tu_import_state tu_ts_us timestamp)" "00000"

	check "a second count that overflows on scaling is refused, not wrapped" \
		"$(tu_import_state tu_ts_s_ovf timestamp)" "22008"
	# Far PAST, not far future. The two bounds are not symmetric here: exceeding
	# END_TIMESTAMP needs 9224318016000000000 microseconds, which is larger than
	# INT64_MAX, so for every unit the overflow guard fires before the range check
	# can. Only the lower bound is reachable, so only it can be asserted.
	check "a timestamp before PostgreSQL's range is refused" \
		"$(tu_import_state tu_ts_ms_far timestamp)" "22008"
	check "a time past midnight is refused" \
		"$(tu_import_state tu_t64_ns_ovf time)" "22008"

	# date64 is milliseconds, so an instant need not land on midnight. The date
	# it falls IN is the floor, and C division truncates toward zero: without a
	# floor correction a pre-epoch instant reports the day after the one it is in.
	check "a date64 instant mid-day reports the day it falls in" \
		"$(tu_value tu_d64_frac date)" "1970-01-02"
	check "a date64 instant before the epoch floors rather than truncating" \
		"$(tu_value tu_d64_neg date)" "1969-12-31"

	# PostgreSQL has no nanosecond timestamp, so sub-microsecond precision cannot
	# survive; truncating keeps the instant, where reading ns as us is 1000x wrong.
	check "a nanosecond timestamp truncates to microseconds" \
		"$(tu_value tu_ts_ns_trunc timestamp)" "2000-01-01 00:00:00.000001"

	# Narrowing floors rather than truncating toward zero, so an instant before
	# the epoch reports the microsecond and the day it is IN. Truncation would
	# move both of these forward, and would disagree with the date64 arm above.
	check "a nanosecond timestamp before the epoch floors rather than truncating" \
		"$(tu_value tu_ts_ns_neg timestamp)" "1969-12-31 23:59:59.999998"
	check "a negative nanosecond time is refused, not narrowed into midnight" \
		"$(tu_import_state tu_t64_ns_neg time)" "22008"

	# A date outside PostgreSQL's range, in either carrier and at either end (#1341).
	# Without the range check the day count is cast to DateADT and stored, so the
	# import succeeds with a date nothing can read back as the one in the file.
	check "a date32 past PostgreSQL's last date is refused" \
		"$(tu_import_state tu_d32_far date)" "22008"
	check "a date32 before PostgreSQL's first date is refused" \
		"$(tu_import_state tu_d32_past date)" "22008"
	check "a date64 past PostgreSQL's last date is refused" \
		"$(tu_import_state tu_d64_far date)" "22008"

	# ---- the file's declared type must match the target's -------------------
	#
	# n->width is both the decode stride and the divisor in the row-count bounds
	# check, while each non-temporal decode arm reads a size fixed by its kind.
	# Taking a width from a tag the target does not share separates the two: a
	# Date-tagged field under a bigint node gave stride 4 to an arm reading 8,
	# which passed the bounds check and read past the body. Every arm below is
	# refused on unpatched main with XX001; these pin that it stays refused.
	for tu_target in bigint uuid time "numeric(20,4)" timestamp; do
		check "a date32 file is refused for a $tu_target column, not read past its buffer" \
			"$(tu_import_state tu_d32_3 "$tu_target")" "42804"
	done

	# The other direction, and the reason the refusal is by name rather than a
	# bounds error. These three were ACCEPTED on unpatched main, storing the low
	# 4 bytes of an 8-byte carrier as a plausible value: 687342-02-27,
	# 2722128-09-17, and 1970-01-11 22:58:04.8 respectively.
	check "a time64 file is refused for a date column, not stored as year 687342" \
		"$(tu_import_state tu_t64_plain date)" "42804"
	check "a timestamp file is refused for a date column" \
		"$(tu_import_state tu_ts_us date)" "42804"
	check "a date64 file is refused for a timestamp column" \
		"$(tu_import_state tu_date64 timestamp)" "42804"

	# ---- the file's own Int/Float/Decimal parameters (#881) ----------------
	#
	# The stride, the sign and the scale all came from the TARGET column, so a
	# file that declared something else was decoded as though it had not:
	#
	#     uint64 2^63+5      into bigint          -> -9223372036854775803
	#     int64  1,2,3,4     into int             -> 0,0,1,2
	#     decimal(10,2) 1.25 into numeric(20,4)   -> 0.0125
	#
	# Every one imported without an error. They are refused now. The controls
	# below are the matching files, which must still import, or the refusal is
	# just "no Arrow file works".
	check "a uint64 file is refused for bigint (#881)" \
		"$(tu_import_state tu_u64 bigint)" "42804"
	check "an int64 file is refused for a 4-byte int (#881)" \
		"$(tu_import_state tu_i64 int)" "42804"
	check "an int32 file is refused for bigint (#881)" \
		"$(tu_import_state tu_i32 bigint)" "42804"
	check "a float32 file is refused for float8 (#881)" \
		"$(tu_import_state tu_f32 float8)" "42804"
	check "control: a matching int64 file imports into bigint" \
		"$(tu_import_state tu_i64 bigint)" "00000"
	check "control: a matching int32 file imports into int" \
		"$(tu_import_state tu_i32 int)" "00000"
	check "control: a matching float64 file imports into float8" \
		"$(tu_import_state tu_f64 float8)" "00000"
	check "control: a matching float32 file imports into float4" \
		"$(tu_import_state tu_f32 float4)" "00000"
	# A NARROWER carrier is already caught by the buffer-length check, so it
	# cannot tell this guard from its absence. A WIDER one can: the buffer is
	# long enough and the reader would silently take the first 16 bytes.
	check "a wider fixed-size binary is refused for uuid (#881)" \
		"$(tu_import_state tu_fsb32 uuid)" "42804"
	check "control: a 16-byte fixed-size binary imports into uuid" \
		"$(tu_import_state tu_fsb16 uuid)" "00000"
	check "a decimal at another scale is refused (#881)" \
		"$(tu_import_state tu_d102 'numeric(20,4)')" "42804"
	check "control: a matching decimal imports" \
		"$(tu_import_state tu_d204 'numeric(20,4)')" "00000"

	# The Decimal bit width (#2081). The reader decodes 16-byte decimal128
	# values only. A decimal256 file stored every other row as the high half
	# of the row before, with no error. A decimal64 or decimal32 file was
	# refused only by the buffer-length check, as "malformed". All three now
	# get the same 42804 refusal as the other width mismatches. The control
	# is the same three values as decimal128, read back value by value.
	check "control: a 3-row decimal128 file imports every value (#2081)" \
		"$(tu_import_state tu_dw128 'numeric(10,2)')|$(q "SELECT string_agg(v::text, ',') FROM tu_t;")" \
		"00000|1.25,2.50,-3.75"
	check "a decimal256 file is refused, not read at a 16-byte stride (#2081)" \
		"$(tu_import_state tu_dw256 'numeric(10,2)')|$(q "SELECT count(*) FROM tu_t;")" \
		"42804|0"
	check "a decimal64 file is refused as a width mismatch (#2081)" \
		"$(tu_import_state tu_dw64 'numeric(10,2)')" "42804"
	check "a decimal32 file is refused as a width mismatch (#2081)" \
		"$(tu_import_state tu_dw32 'numeric(10,2)')" "42804"

	# A refusal must leave nothing behind: an arm that only reads the SQLSTATE
	# would pass for a fix that errored after writing the row.
	tu_import_state tu_u64 bigint >/dev/null
	check "and a refused import leaves the target empty" \
		"$(q "SELECT count(*) FROM tu_t;")" "0"

	# A NON-temporal tag is still left alone: an int64 file keeps importing into
	# a timestamp column as raw microseconds, exactly as it did before.
	check "control: a non-temporal tag is not caught by the temporal refusal" \
		"$(tu_import_state tu_int64_ts timestamp)" "00000"

	# ---- a file of another type family (#2082) -----------------------------
	#
	# The #881 checks run only when the file and the column share a family.
	# Across families the reader copied the file's bytes as the column's type,
	# so these imported bit patterns with no error on unpatched main:
	#
	#     float64 1.5      into bigint   -> 4609434218613702656
	#     int64   7        into float8   -> 3.5e-323
	#     decimal 1.25     into uuid     -> 7d000000-0000-...
	#     list<float64>    into bigint[] -> {4609434218613702656}
	#
	# When the buffer layouts differed, the error was XX001 "malformed Arrow IPC
	# file", which blames a valid file. Each is now refused by type, 42804.
	check "a float64 file is refused for bigint (#2082)" \
		"$(tu_import_state tu_f64 bigint)" "42804"
	check "an int64 file is refused for float8 (#2082)" \
		"$(tu_import_state tu_i64 float8)" "42804"
	check "a float32 file is refused for a 4-byte int (#2082)" \
		"$(tu_import_state tu_f32 int)" "42804"
	check "a decimal file is refused for uuid (#2082)" \
		"$(tu_import_state tu_d102 uuid)" "42804"
	check "a float64 file is refused for timestamp (#2082)" \
		"$(tu_import_state tu_f64 timestamp)" "42804"
	check "an int32 file is refused for timestamp (#2082)" \
		"$(tu_import_state tu_i32 timestamp)" "42804"
	check "an int32 file is refused for bool (#2082)" \
		"$(tu_import_state tu_i32 bool)" "42804"
	check "a string file is refused for bigint, not called malformed (#2082)" \
		"$(tu_import_state tu_utf8 bigint)" "42804"
	check "a boolean file is refused for a 4-byte int (#2082)" \
		"$(tu_import_state tu_bool int)" "42804"
	check "a list of float64 is refused for a bigint[] column (#2082)" \
		"$(tu_import_state tu_lf64 'bigint[]')" "42804"
	# A struct field is checked by its own type too. No check pinned that:
	# with a two-token change that skips the type check for struct fields
	# only, every check here stayed green, and these two imported raw bytes:
	#
	#     struct<a: float64> 1.5, -2.0     into (a bigint) -> (4609434218613702656),
	#                                                         (-4611686018427387904)
	#     struct<a: decimal128(10,0)> 7, -3 into (a bigint) -> (7), (0)
	psql_run "DROP TYPE IF EXISTS tu_sb CASCADE; CREATE TYPE tu_sb AS (a bigint);" \
		>/dev/null 2>&1
	check "a struct field of float64 is refused for a composite (a bigint) field (#2082)" \
		"$(tu_import_state tu_sf64 tu_sb)" "42804"
	check "a struct field of decimal128(10,0) is refused for a composite (a bigint) field (#2082)" \
		"$(tu_import_state tu_sdec tu_sb)" "42804"
	tu_import_state tu_f64 bigint >/dev/null
	check "and a cross-family refusal leaves the target empty (#2082)" \
		"$(q "SELECT count(*) FROM tu_t;")" "0"
	# The one cross-family pairing that is documented behaviour, and the two
	# variable-width pairings that carry the same bytes, still import.
	check "control: an int64 file still imports into timestamp as microseconds (#2082)" \
		"$(tu_value tu_int64_ts timestamp)" "2000-01-01 00:00:00"
	check "control: a string file still imports into bytea (#2082)" \
		"$(tu_value tu_utf8 bytea)" '\x3130'
	check "control: a binary file still imports into text (#2082)" \
		"$(tu_value tu_bin text)" "ab"

	# Tags outside the scalar families above. On unpatched main a large string
	# ['a','b'] into text stored '' and 'a', and a large binary into bytea
	# stored '\x' and '\x61': the reader took the 64-bit offsets as 32-bit
	# ones. #2082 refused both, and #2119 reads their 64-bit offsets, so each
	# now stores its own values. A duration into a 4-byte int stored 5 and 0,
	# read at half width. A null-type column failed with XX001, and a binary
	# into numeric(5,2), whose node is a decimal, did too. Each is refused by
	# type.
	check "a large string file imports into text with its values, not read with short offsets (#2119)" \
		"$(tu_values tu_lstr text)" "a,b"
	check "a large binary file imports into bytea with its values, not read with short offsets (#2119)" \
		"$(tu_values tu_lbin bytea)" '\x61,\x62'
	check "a duration file is refused for a 4-byte int, not read at half width (#2082)" \
		"$(tu_import_state tu_dur int)" "42804"
	check "a null-type file is refused for text, not called malformed (#2082)" \
		"$(tu_import_state tu_null text)" "42804"
	check "a binary file is refused for a numeric(5,2) column, not called malformed (#2082)" \
		"$(tu_import_state tu_bin 'numeric(5,2)')" "42804"
	# The message names the declared type with its precision and scale. With
	# format_type_be it said "type numeric", which hid why a binary that reads
	# into a plain numeric is refused here.
	check "the refusal names the target as numeric(5,2), with its typmod (#2082)" \
		"$(ai_outcome "SELECT pgcolumnar.import_arrow('tu_t', '$PGC_WORKDIR/tu_bin.arrows')")" \
		"42804 Arrow column \"v\" holds a binary, which pgcolumnar.import_arrow cannot read into type numeric(5,2)"
	# A duration is a signed 64-bit count, so it reads into bigint as that count,
	# as it did on main. The unit is not stored.
	check "control: a duration file still imports into bigint as its count (#2082)" \
		"$(tu_values tu_dur bigint)" "5,6"

	# ---- every Arrow type against every target (#2082) ---------------------
	#
	# The checks above sample arrow_tag_fits_kind. These pin each of its rows.
	# Each of the four below is a row that a one-line mutant could change with
	# every sampled check still green: the decimal and fixed-size binary rows
	# could accept bigint and store raw bytes, and the int16 and int64 rows
	# could drop smallint or timestamptz and refuse a documented pairing.
	check "a decimal128(10,0) file is refused for bigint (#2082)" \
		"$(tu_import_state mx_dec bigint)" "42804"
	check "a 16-byte fixed-size binary is refused for bigint (#2082)" \
		"$(tu_import_state mx_fsb16 bigint)" "42804"
	check "control: an int16 file still imports into smallint (#2082)" \
		"$(tu_values mx_i16 smallint)" "-3,7"
	check "control: an int64 file still imports into timestamptz as microseconds (#2082)" \
		"$(PGOPTIONS='-c timezone=UTC' tu_values mx_i64 timestamptz)" \
		"1970-01-01 00:00:00.000001+00,2000-01-01 00:00:00+00"

	# The whole table. A pair listed here must import; every other pair must be
	# refused with 42804. The list is the documented one in docs/limitations.md
	# and docs/sql-reference.md. A mismatch prints as FILE:TYPE=GOT.
	mx_kept=" mx_i16:smallint mx_i32:int mx_i64:bigint mx_i64:timestamp
		mx_i64:timestamptz mx_f32:float4 mx_f64:float8 mx_bool:bool
		mx_utf8:text mx_utf8:bytea mx_utf8:numeric mx_utf8:numeric(50,2)
		mx_utf8:varchar mx_utf8:json mx_utf8:jsonb
		mx_bin:text mx_bin:bytea mx_bin:numeric mx_bin:numeric(50,2)
		mx_bin:varchar mx_bin:json mx_bin:jsonb
		mx_lutf8:text mx_lutf8:bytea mx_lutf8:numeric mx_lutf8:numeric(50,2)
		mx_lutf8:varchar mx_lutf8:json mx_lutf8:jsonb
		mx_lbin:text mx_lbin:bytea mx_lbin:numeric mx_lbin:numeric(50,2)
		mx_lbin:varchar mx_lbin:json mx_lbin:jsonb
		mx_d32:date mx_t64:time mx_ts:timestamp mx_ts:timestamptz
		mx_dur:bigint mx_dec:numeric(10,0) mx_fsb16:uuid "
	mx_kept=" $(printf '%s ' $mx_kept)"
	mx_bad=""
	for mx_f in mx_i16 mx_i32 mx_i64 mx_u64 mx_f32 mx_f64 mx_bool mx_utf8 \
			mx_bin mx_lutf8 mx_lbin mx_d32 mx_t64 mx_ts mx_dur mx_dec mx_fsb16 \
			mx_null mx_iv; do
		for mx_t in smallint int bigint float4 float8 bool text bytea date \
				time timestamp timestamptz uuid 'numeric(10,0)' numeric \
				'numeric(50,2)' varchar json jsonb; do
			case "$mx_kept" in
				*" $mx_f:$mx_t "*) mx_want=00000 ;;
				*) mx_want=42804 ;;
			esac
			mx_got="$(tu_import_state "$mx_f" "$mx_t")"
			[ "$mx_got" = "$mx_want" ] || mx_bad="${mx_bad:+$mx_bad }$mx_f:$mx_t=$mx_got"
		done
	done
	check "every Arrow type imports into its documented targets and no other (#2082)" \
		"${mx_bad:-none}" "none"

	# ---- the unit on a nested field ---------------------------------------
	check "a list element's nanosecond unit is honoured, not just the top level" \
		"$(tu_value tu_list_ns 'timestamp[]')" "{\"2000-01-01 00:00:00\"}"

	psql_run "DROP TYPE IF EXISTS tu_st CASCADE; CREATE TYPE tu_st AS (a int, b timestamp);" \
		>/dev/null 2>&1
	check "a struct field's nanosecond unit is honoured at child index 1" \
		"$(tu_value tu_struct_ns tu_st)" "(7,\"2000-01-01 00:00:00\")"
else
	for _ai_types in \
			"a dictionary-encoded file imports its values, where it was refused with 0A000 (#2117)" \
			"premise: this pyarrow writes a compressed body (zstd or lz4)" \
			"a compressed record-batch body imports its values, where it was refused with 0A000 (#2117)" \
			"premise: the exporter's own timestamp unit still imports correctly" \
			"premise: and its own time unit does too" \
			"premise: and a date32 carrier, which shares Arrow's tag 8 with date64" \
			"a date64 carrier decodes to the date it holds (#864)" \
			"a timestamp in seconds decodes to the instant it holds (#865)" \
			"a timestamp in milliseconds decodes to the instant it holds (#865)" \
			"a timestamp in nanoseconds decodes to the instant it holds (#865)" \
			"a time64 in nanoseconds decodes to the time it holds (#865)" \
			"a time32 in seconds decodes to the time it holds (#865)" \
			"a time32 in milliseconds decodes to the time it holds (#865)" \
			"premise: a well-formed import reports 00000, so the probe reads success" \
			"a date32 before PostgreSQL's first date is refused" \
			"a date32 past PostgreSQL's last date is refused" \
			"a date64 past PostgreSQL's last date is refused" \
			"a second count that overflows on scaling is refused, not wrapped" \
			"a timestamp before PostgreSQL's range is refused" \
			"a time past midnight is refused" \
			"a date64 instant mid-day reports the day it falls in" \
			"a date64 instant before the epoch floors rather than truncating" \
			"a nanosecond timestamp truncates to microseconds" \
			"a nanosecond timestamp before the epoch floors rather than truncating" \
			"a negative nanosecond time is refused, not narrowed into midnight" \
			"a date32 file is refused for a bigint column, not read past its buffer" \
			"a date32 file is refused for a uuid column, not read past its buffer" \
			"a date32 file is refused for a time column, not read past its buffer" \
			"a date32 file is refused for a numeric(20,4) column, not read past its buffer" \
			"a date32 file is refused for a timestamp column, not read past its buffer" \
			"a time64 file is refused for a date column, not stored as year 687342" \
			"a timestamp file is refused for a date column" \
			"a date64 file is refused for a timestamp column" \
			"a uint64 file is refused for bigint (#881)" \
			"an int64 file is refused for a 4-byte int (#881)" \
			"an int32 file is refused for bigint (#881)" \
			"a float32 file is refused for float8 (#881)" \
			"control: a matching int64 file imports into bigint" \
			"control: a matching int32 file imports into int" \
			"control: a matching float64 file imports into float8" \
			"control: a matching float32 file imports into float4" \
			"a wider fixed-size binary is refused for uuid (#881)" \
			"control: a 16-byte fixed-size binary imports into uuid" \
			"a decimal at another scale is refused (#881)" \
			"control: a matching decimal imports" \
			"control: a 3-row decimal128 file imports every value (#2081)" \
			"a decimal256 file is refused, not read at a 16-byte stride (#2081)" \
			"a decimal64 file is refused as a width mismatch (#2081)" \
			"a decimal32 file is refused as a width mismatch (#2081)" \
			"and a refused import leaves the target empty" \
			"control: a non-temporal tag is not caught by the temporal refusal" \
			"a float64 file is refused for bigint (#2082)" \
			"an int64 file is refused for float8 (#2082)" \
			"a float32 file is refused for a 4-byte int (#2082)" \
			"a decimal file is refused for uuid (#2082)" \
			"a float64 file is refused for timestamp (#2082)" \
			"an int32 file is refused for timestamp (#2082)" \
			"an int32 file is refused for bool (#2082)" \
			"a string file is refused for bigint, not called malformed (#2082)" \
			"a boolean file is refused for a 4-byte int (#2082)" \
			"a list of float64 is refused for a bigint[] column (#2082)" \
			"a struct field of float64 is refused for a composite (a bigint) field (#2082)" \
			"a struct field of decimal128(10,0) is refused for a composite (a bigint) field (#2082)" \
			"and a cross-family refusal leaves the target empty (#2082)" \
			"control: an int64 file still imports into timestamp as microseconds (#2082)" \
			"control: a string file still imports into bytea (#2082)" \
			"control: a binary file still imports into text (#2082)" \
			"a large string file imports into text with its values, not read with short offsets (#2119)" \
			"a large binary file imports into bytea with its values, not read with short offsets (#2119)" \
			"a duration file is refused for a 4-byte int, not read at half width (#2082)" \
			"a null-type file is refused for text, not called malformed (#2082)" \
			"a binary file is refused for a numeric(5,2) column, not called malformed (#2082)" \
			"the refusal names the target as numeric(5,2), with its typmod (#2082)" \
			"control: a duration file still imports into bigint as its count (#2082)" \
			"a decimal128(10,0) file is refused for bigint (#2082)" \
			"a 16-byte fixed-size binary is refused for bigint (#2082)" \
			"control: an int16 file still imports into smallint (#2082)" \
			"control: an int64 file still imports into timestamptz as microseconds (#2082)" \
			"every Arrow type imports into its documented targets and no other (#2082)" \
			"a list element's nanosecond unit is honoured, not just the top level" \
			"a struct field's nanosecond unit is honoured at child index 1"; do
		check_skip "$_ai_types" \
			"SKIP  $_ai_types (pyarrow not available)" \
			"pyarrow not available"
	done
fi

IXFILE="$PGC_WORKDIR/ix_roundtrip.arrows"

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
psql_run "SELECT pgcolumnar.export_arrow('ix_src', '$IXFILE');"

psql_run "CREATE TABLE ix_tgt (id int, v text) USING pgcolumnar;"
psql_run "CREATE INDEX ix_tgt_id ON ix_tgt (id);"
psql_run "SELECT pgcolumnar.import_arrow('ix_tgt', '$IXFILE');"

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
psql_run "SELECT pgcolumnar.import_arrow('ix_uq', '$IXFILE');"
check "importing the same keys twice raises unique_violation" \
	"$(sqlstate_or_hang "SELECT pgcolumnar.import_arrow('ix_uq', '$IXFILE')")" "23505"
check "the failed second import left the row count alone" \
	"$(q 'SELECT count(*) FROM ix_uq;')" "3000"

# A partial index must receive only the rows its predicate covers.
psql_run "CREATE TABLE ix_part (id int, v text) USING pgcolumnar;"
psql_run "CREATE INDEX ix_part_id ON ix_part (id) WHERE id <= 500;"
psql_run "SELECT pgcolumnar.import_arrow('ix_part', '$IXFILE');"
check "partial index covers its rows after import" \
	"$(q "$IDX_SETUP
	      SELECT count(*) FROM ix_part WHERE id BETWEEN 100 AND 199;" | tail -1)" "100"

# --- #686/#644: import_arrow must refuse a FIFO, not hang the backend ---------
# fopen("rb") on a FIFO blocks in open(2); with SA_RESTART the block survives a
# cancel/statement_timeout. RED (unguarded) is a wall-clock HANG; GREEN is XX001.
echo "-- FIFO refusal"
psql_run "CREATE TABLE ia_fifo (a int) USING pgcolumnar;"
IAFIFO="$PGC_WORKDIR/ia.fifo"; mkfifo "$IAFIFO"
check "import_arrow on a FIFO is refused, not a hang (XX001)" \
	"$(sqlstate_or_hang "SELECT pgcolumnar.import_arrow('ia_fifo', '$IAFIFO')")" \
	"XX001"; fifo_release "$IAFIFO"
check "backend still up after the import_arrow FIFO refusal" "$(q 'SELECT 1')" "1"


# --- #2121: a remote URL goes to the object-store module ------------------------
# import_arrow refused every URL with 0A000 "import_arrow does not read" (#1886,
# #1918), because it opened its path with open(2), and an s3:// URL failed there
# with ENOENT before that. It now reads an object-store URL through the module, as
# the Parquet readers do. This cluster has no AWS_* in its environment (cleared
# above pgc_setup) and the default allow-list, so each URL meets the module's own
# refusal, which names what is missing: an s3:// URL AWS_ENDPOINT_URL, a gs:// URL
# its key, an http(s):// endpoint the allow-list, az:// the scheme. That is the
# evidence the URL reached the module. The reads that succeed are in
# test/arrow_remote.sh, against a SigV4 fixture store. The target's kind is checked
# before the object is fetched, so a heap target gets 42809. The control holds the
# other side: a LOCAL path that carries "s3://" past its first byte is still read.
echo "-- remote URLs go to the object-store module"
remote_error() {	# SQL -> "SQLSTATE message" of its error, or "no error (...)"
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)"
	case "$out" in
		*ERROR:*) sed -n '/^ERROR:/{s/^ERROR: *\([0-9A-Z]\{5\}\): \(.*\)$/\1 \2/p;q;}' <<<"$out";;
		*) printf 'no error (%s)\n' "$out";;
	esac
}
joined_errors() {	# URL... -> remote_error of import_arrow per URL, joined by " ; "
	local u acc=""
	for u in "$@"; do acc="$acc${acc:+ ; }$(remote_error "SELECT pgcolumnar.import_arrow('ia_rem', '$u')")"; done
	printf '%s\n' "$acc"
}
no_endpoint() { printf '28000 columnar: reading "%s" requires AWS_ENDPOINT_URL in the server environment\n' "$1"; }
REMOTE_S3="s3://pgc-test/f1886/m.arrow"
REMOTE_HTTP="http://127.0.0.1:9/f1886/m.arrow"
psql_run "CREATE TABLE ia_rem (a int) USING pgcolumnar;"
psql_run "CREATE TABLE ia_rem_heap (a int) USING heap;"
check "import_arrow takes an s3:// URL to the object-store module, which asks for AWS_ENDPOINT_URL (#2121)" \
	"$(remote_error "SELECT pgcolumnar.import_arrow('ia_rem', '$REMOTE_S3')")" "$(no_endpoint "$REMOTE_S3")"
check "import_arrow takes an http:// URL to the object-store module, whose allow-list refuses the endpoint (#2121)" \
	"$(remote_error "SELECT pgcolumnar.import_arrow('ia_rem', '$REMOTE_HTTP')")" \
	'42501 columnar: endpoint "127.0.0.1:9" is not in pgcolumnar.objstore_allowed_endpoints'
check "import_arrow takes https://, gs:// and S3:// URLs to the module, which refuses az:// as unhandled (#2121)" \
	"$(joined_errors "https://127.0.0.1:9/f1886/m.arrow" "gs://pgc-test/f1886/m.arrow" "az://pgc-test/f1886/m.arrow" "S3://pgc-test/f1886/m.arrow")" \
	'42501 columnar: endpoint "127.0.0.1:9" is not in pgcolumnar.objstore_allowed_endpoints ; 28000 columnar: reading "gs://pgc-test/f1886/m.arrow" requires AWS_ACCESS_KEY_ID in the server environment ; 0A000 columnar: reading "az://pgc-test/f1886/m.arrow" is not supported ; 28000 columnar: reading "S3://pgc-test/f1886/m.arrow" requires AWS_ENDPOINT_URL in the server environment'
check "import_arrow checks the target's kind before it reads a remote URL: a heap target gets 42809 (#2121)" \
	"$(remote_error "SELECT pgcolumnar.import_arrow('ia_rem_heap', '$REMOTE_S3')")" \
	'42809 relation "ia_rem_heap" is not a columnar table'

# "$PGC_WORKDIR/s3:" is a directory, so "$PGC_WORKDIR/s3://ctl.arrows" is a local
# file whose path holds "s3://" past its start.
mkdir -p "$PGC_WORKDIR/s3:"; chmod 777 "$PGC_WORKDIR/s3:"
if [ "$(id -u)" = "0" ]; then chown postgres "$PGC_WORKDIR/s3:"; fi
psql_run "CREATE TABLE ia_ctl_src (a int) USING pgcolumnar;"
psql_run "INSERT INTO ia_ctl_src SELECT g FROM generate_series(1, 300) g;"
psql_run "SELECT pgcolumnar.export_arrow('ia_ctl_src', '$PGC_WORKDIR/s3://ctl.arrows');" >/dev/null
check "control: import_arrow still reads a local path that holds s3:// past its start (#1886)" \
	"$(q "SELECT pgcolumnar.import_arrow('ia_rem', '$PGC_WORKDIR/s3://ctl.arrows')")" 300

# --- #2121: s3a:// and s3n:// are read as s3:// ------------------------------------
# s3a:// and s3n:// are the Hadoop names for S3, and the Parquet and Iceberg readers
# read them as s3:// (#1825, #1930). import_arrow refused them with 0A000 (#1918). It
# now rewrites them too, in any case, so the module's refusal names the s3:// URL.
# The control: a LOCAL path with "s3a://" past its start is still read.
echo "-- s3a:// and s3n:// read as s3://"
H="s3://pgc-test/f1918/m.arrow"
check "import_arrow reads s3a:// and s3n:// URLs as s3:// (#2121)" \
	"$(joined_errors "s3a://pgc-test/f1918/m.arrow" "s3n://pgc-test/f1918/m.arrow")" \
	"$(no_endpoint "$H") ; $(no_endpoint "$H")"
check "import_arrow reads S3A:// and S3n:// URLs as s3:// too: the scheme match ignores case (#2121)" \
	"$(joined_errors "S3A://pgc-test/f1918/m.arrow" "S3n://pgc-test/f1918/m.arrow")" \
	"$(no_endpoint "$H") ; $(no_endpoint "$H")"
mkdir -p "$PGC_WORKDIR/s3a:"; chmod 777 "$PGC_WORKDIR/s3a:"
if [ "$(id -u)" = "0" ]; then chown postgres "$PGC_WORKDIR/s3a:"; fi
psql_run "SELECT pgcolumnar.export_arrow('ia_ctl_src', '$PGC_WORKDIR/s3a://ctl.arrows');" >/dev/null
check "control: import_arrow still reads a local path that holds s3a:// past its start (#1918)" \
	"$(q "SELECT pgcolumnar.import_arrow('ia_rem', '$PGC_WORKDIR/s3a://ctl.arrows')")" 300

# --- #1932: a nested Arrow type the target column cannot hold -----------------
# A list of lists into bigint[] was refused with XX001 "value buffer too small
# for the row count", which says the file is damaged when it is a valid file of
# the wrong type: the schema walk compared a node's tag only with temporal and
# numeric kinds, so the inner List tag under the bigint element was ignored and
# the batch was read with the wrong buffer layout. A large list into bigint[]
# was worse: it IMPORTED, as {} and {1,2} for [[1,2],[3]], because its 64-bit
# offsets were read as 32-bit ones; #1932 refused it, and #2119 reads it with
# its own offsets, so it now stores {1,2} and {3}, and is refused for a scalar
# column. Each wrong shape is refused with 42804, naming the
# column, as import_parquet refuses the same shape (#1917). The controls are a
# list<int64> file and a map file that must still import, and a list<int64>
# file whose last offset runs past its value buffer, which is genuinely damaged
# and must still be XX001: the refusal is by type, not a weaker bounds check.
if [ "$have_pyarrow" = 1 ]; then
	echo "-- #1932: nested types the target cannot hold"
	_ai_nest_hits="$(python3 - "$PGC_WORKDIR" <<'PY'
import os, struct, sys, pyarrow as pa, pyarrow.ipc as ipc
out = sys.argv[1]
def write(name, arr):
    t = pa.table({'l': arr, 'n': pa.array([1, 2], pa.int32())})
    with ipc.new_stream(pa.OSFile(os.path.join(out, name + '.arrows'), 'wb'), t.schema) as w:
        w.write_table(t)
write('nl_lol', pa.array([[[1], [2, 3]], [[4]]], pa.list_(pa.list_(pa.int64()))))
write('nl_lstruct', pa.array([[{'a': 1}, {'a': 2}], [{'a': 3}]], pa.list_(pa.struct([('a', pa.int64())]))))
write('nl_lmap', pa.array([[[('k', 1)]], [[('j', 2), ('i', 3)]]], pa.list_(pa.map_(pa.string(), pa.int64()))))
write('nl_large', pa.array([[1, 2], [3]], pa.large_list(pa.int64())))
write('nl_int', pa.array([5, 6], pa.int64()))
write('nl_list', pa.array([[1, 2], [3]], pa.list_(pa.int64())))
write('nl_map', pa.array([[('k', 1)], [('j', 2), ('i', 3)]], pa.map_(pa.string(), pa.int64())))
# nl_list with its last list offset raised from 3 to 1000: the offsets stay
# non-decreasing, but 1000 elements do not fit the 24-byte value buffer. The
# number of places the offsets [0, 2, 3] were found leads the reading, so a
# builder that patched the wrong bytes, or none, fails the check.
d = open(os.path.join(out, 'nl_list.arrows'), 'rb').read()
pat = struct.pack('<3i', 0, 2, 3)
hits = d.count(pat)
i = d.find(pat)
open(os.path.join(out, 'nl_trunc.arrows'), 'wb').write(d[:i] + struct.pack('<3i', 0, 2, 1000) + d[i + 12:])
print(hits)
PY
)"
	chmod 644 "$PGC_WORKDIR"/nl_*.arrows
	psql_run "CREATE TYPE nl_kv AS (k text, v bigint);"
	nl_import() {	# nl_import FIXTURE PGTYPE [TABLE] -> "<import result or SQLSTATE message>|<rows stored>"
		local t="${3:-nl_t_$1}"
		psql_run "CREATE TABLE $t (l $2, n int) USING pgcolumnar;"
		printf '%s|%s\n' "$(ai_outcome "SELECT pgcolumnar.import_arrow('$t', '$PGC_WORKDIR/$1.arrows')")" \
			"$(q "SELECT count(*) FROM $t;")"
	}
	check "import_arrow refuses a list of lists for a bigint[] column with 42804, naming the column (#1932)" \
		"$(nl_import nl_lol 'bigint[]')" \
		'42804 Arrow column for array "l" is nested 2 lists deep, but pgcolumnar.import_arrow reads one list level into an array|0'
	check "import_arrow refuses a list of structs and a list of maps for a bigint[] column with 42804 (#1932)" \
		"$(nl_import nl_lstruct 'bigint[]') / $(nl_import nl_lmap 'bigint[]')" \
		'42804 Arrow column "l" holds a struct, which pgcolumnar.import_arrow cannot read into type bigint|0 / 42804 Arrow column "l" holds a map, which pgcolumnar.import_arrow cannot read into type bigint|0'
	check "import_arrow reads a large list into a bigint[] column with its values, and refuses it for a bigint column with 42804 (#2119)" \
		"$(nl_import nl_large 'bigint[]')|$(q "SELECT string_agg(l::text, ';' ORDER BY n) FROM nl_t_nl_large;") / $(nl_import nl_large bigint nl_t_nl_large_scalar)" \
		'2|2|{1,2};{3} / 42804 Arrow column "l" holds a large list, which pgcolumnar.import_arrow cannot read into type bigint|0'
	check "import_arrow refuses a plain int64 column for a bigint[] column with 42804 (#1932)" \
		"$(nl_import nl_int 'bigint[]')" \
		'42804 Arrow column "l" holds an integer, which pgcolumnar.import_arrow cannot read into type bigint[]|0'
	check "control: a list<int64> file still imports into a bigint[] column, with its count and sum (#1932)" \
		"$(nl_import nl_list 'bigint[]')|$(q "SELECT sum(e) FROM nl_t_nl_list, unnest(l) e;")" "2|2|6"
	check "control: a map file still imports into an array of a composite (#1932)" \
		"$(nl_import nl_map 'nl_kv[]')|$(q "SELECT string_agg(l::text, ';' ORDER BY n) FROM nl_t_nl_map;")" \
		'2|2|{"(k,1)"};{"(j,2)","(i,3)"}'
	check "a list<int64> file whose last offset runs past its value buffer is still refused as malformed with XX001 (#1932)" \
		"$_ai_nest_hits|$(nl_import nl_trunc 'bigint[]')" \
		"1|XX001 columnar: malformed Arrow IPC file: value buffer too small for the row count|0"
else
	for _ai_nest in \
			"import_arrow refuses a list of lists for a bigint[] column with 42804, naming the column (#1932)" \
			"import_arrow refuses a list of structs and a list of maps for a bigint[] column with 42804 (#1932)" \
			"import_arrow reads a large list into a bigint[] column with its values, and refuses it for a bigint column with 42804 (#2119)" \
			"import_arrow refuses a plain int64 column for a bigint[] column with 42804 (#1932)" \
			"control: a list<int64> file still imports into a bigint[] column, with its count and sum (#1932)" \
			"control: a map file still imports into an array of a composite (#1932)" \
			"a list<int64> file whose last offset runs past its value buffer is still refused as malformed with XX001 (#1932)"; do
		check_skip "$_ai_nest" \
			"SKIP  $_ai_nest (pyarrow not available)" \
			"pyarrow not available"
	done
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
aip_crashes() {	# a number, or nothing when the log can't be read
	local _n
	_n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$_n" in '' | *[!0-9]*) ;; *) echo "$_n" ;; esac
}
aip_case() {	# aip_case OPT PROJ -> "oOPTpPROJ:imported/rows/projection rows"
	local t="aip_o$1p$2" f out got i
	f="$PGC_WORKDIR/$t.arrows"
	psql_run "CREATE TABLE $t (id bigint, c int) USING pgcolumnar;
		INSERT INTO $t SELECT g, g % 10 FROM generate_series(1, 1000) g;"
	[ "$1" = 1 ] && psql_run "SELECT pgcolumnar.set_options('$t', compression => 'zstd');" >/dev/null
	[ "$2" = 1 ] && psql_run "SELECT pgcolumnar.add_projection('$t', 'p', columns => ARRAY['c','id'], sort_key => ARRAY['c']);" >/dev/null
	q "SELECT pgcolumnar.export_arrow('$t', '$f');" >/dev/null
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAtX -v VERBOSITY=verbose -c "SELECT pgcolumnar.import_arrow('$t', '$f');" 2>&1)"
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
psql_run "CREATE TABLE aip_neighbour (id int) USING pgcolumnar;
	SELECT pgcolumnar.set_options('aip_neighbour', compression => 'zstd');" >/dev/null
_aip_c0="$(aip_crashes)"
_aip_got="$(aip_case 0 0) $(aip_case 0 1) $(aip_case 1 0) $(aip_case 1 1)"
_aip_now="$(aip_crashes)"
if [[ "$_aip_c0" =~ ^[0-9]+$ && "$_aip_now" =~ ^[0-9]+$ ]]; then
	_aip_got="$_aip_got | $(( _aip_now - _aip_c0 )) backend crashes"
else
	_aip_got="$_aip_got | crash count unreadable"
fi
check "import_arrow into a table with a projection, with or without set_options, keeps the server up and fills the projection (#2092)" \
	"$_aip_got" \
	"o0p0:1000/2000/- o0p1:1000/2000/2000 o1p0:1000/2000/- o1p1:1000/2000/2000 | 0 backend crashes"

# --- #2097: 64-bit-offset and view layouts of binary and string -------------
# A large_binary column holding b'x' IMPORTED into bytea as an empty value, with
# no error, and a three-row one failed as a malformed file. A large_string file
# ['hi','there'] imported into text as '' and 'hi'. The reader takes every Binary
# and Utf8 offset buffer as 32-bit, so the 64-bit offsets [0, 1] read as 0 and 0.
# The string and binary views have no offset buffer at all and were called
# malformed (XX001). #2097 refused each one with 42804, and #2119 reads each in
# its own layout, so each now stores its values, at any depth. The control is a
# binary and a string file, which must still import with their values.
if [ "$have_pyarrow" = 1 ]; then
	echo "-- #2097: large and view layouts of binary and string"
	python3 - "$PGC_WORKDIR" <<'PY'
import os, sys, pyarrow as pa, pyarrow.ipc as ipc
out = sys.argv[1]
def write(name, arr):
    t = pa.table({'v': arr, 'n': pa.array(range(len(arr)), pa.int32())})
    with ipc.new_stream(pa.OSFile(os.path.join(out, name + '.arrows'), 'wb'), t.schema) as w:
        w.write_table(t)
write('lv_lb1', pa.array([b'x'], pa.large_binary()))
write('lv_lb3', pa.array([b'hello', b'world!', None], pa.large_binary()))
write('lv_ls', pa.array(['hi', 'there'], pa.large_string()))
write('lv_lls', pa.array([['hi'], ['there']], pa.list_(pa.large_string())))
write('lv_sv', pa.array(['hi', 'there'], pa.string_view()))
write('lv_bv', pa.array([b'hi'], pa.binary_view()))
write('lv_bin', pa.array([b'x'], pa.binary()))
write('lv_str', pa.array(['hi', 'there'], pa.string()))
PY
	chmod 644 "$PGC_WORKDIR"/lv_*.arrows
	lv_import() {	# lv_import FIXTURE PGTYPE -> "<import result or SQLSTATE message>|<rows stored>"
		local t="lv_t_$1"
		psql_run "CREATE TABLE $t (v $2, n int) USING pgcolumnar;"
		printf '%s|%s\n' "$(ai_outcome "SELECT pgcolumnar.import_arrow('$t', '$PGC_WORKDIR/$1.arrows')")" \
			"$(q "SELECT count(*) FROM $t;")"
	}
	lv_values() {	# lv_values FIXTURE -> the stored values in n order, NULL as NULL, comma-joined
		q "SELECT string_agg(coalesce(v::text, 'NULL'), ',' ORDER BY n) FROM lv_t_$1;"
	}
	check "import_arrow reads a large binary into a bytea column with its values, not an empty bytea (#2119)" \
		"$(lv_import lv_lb1 bytea)|$(lv_values lv_lb1) / $(lv_import lv_lb3 bytea)|$(lv_values lv_lb3)" \
		'1|1|\x78 / 3|3|\x68656c6c6f,\x776f726c6421,NULL'
	check "import_arrow reads a large string into a text or a text[] column with its values (#2119)" \
		"$(lv_import lv_ls text)|$(lv_values lv_ls) / $(lv_import lv_lls 'text[]')|$(lv_values lv_lls)" \
		'2|2|hi,there / 2|2|{hi},{there}'
	check "import_arrow reads a string view and a binary view into text and bytea with their values, not as a malformed file (#2119)" \
		"$(lv_import lv_sv text)|$(lv_values lv_sv) / $(lv_import lv_bv bytea)|$(lv_values lv_bv)" \
		'2|2|hi,there / 1|1|\x6869'
	check "control: a binary and a string file still import into bytea and text, with their values (#2097)" \
		"$(lv_import lv_bin bytea)|$(q "SELECT v FROM lv_t_lv_bin;") / $(lv_import lv_str text)|$(q "SELECT string_agg(v, ',' ORDER BY n) FROM lv_t_lv_str;")" \
		'1|1|\x78 / 2|2|hi,there'
else
	for _ai_lv in \
			"import_arrow reads a large binary into a bytea column with its values, not an empty bytea (#2119)" \
			"import_arrow reads a large string into a text or a text[] column with its values (#2119)" \
			"import_arrow reads a string view and a binary view into text and bytea with their values, not as a malformed file (#2119)" \
			"control: a binary and a string file still import into bytea and text, with their values (#2097)"; do
		check_skip "$_ai_lv" \
			"SKIP  $_ai_lv (pyarrow not available)" \
			"pyarrow not available"
	done
fi

# --- #2186: a field with a type tag but no type table -------------------------
# The schema walk ran its type checks only when a field had a `type` table. A
# field whose tag said FloatingPoint but whose table was absent passed no check,
# so float64 1.5 and -2.25 imported into a bigint column as 4609434218613702656
# and -4611123068473966592, with no error, at the top level and as a list
# element. pyarrow never writes such a file (its reader refuses one with
# "Unexpected null field Field.type"), so test/arrow_strip_type.py builds each
# fixture from a pyarrow file: it removes one field's type table and keeps its
# tag, and reports both, so a patch that missed fails the check. Now a tag the
# column cannot hold is refused with 42804, table or not. A tag whose table
# carries parameters the reader needs (bit width, unit, scale) is refused as
# malformed with XX001, because without them the reader would guess. The
# controls are tags whose table is empty in Schema.fbs: a string, a binary, a
# boolean, a list and a struct still import with their values. Every file also
# carries an int column `n` that keeps its table, so a patch that stripped a
# shared vtable would break the controls too.
if [ "$have_pyarrow" = 1 ]; then
	echo "-- #2186: a type tag with no type table"
	python3 - "$PGC_WORKDIR" "$PGC_SRCDIR/test/arrow_strip_type.py" <<'PY' >"$PGC_WORKDIR/st_report.txt"
import datetime, decimal, importlib.util, os, sys, pyarrow as pa, pyarrow.ipc as ipc
out = sys.argv[1]
spec = importlib.util.spec_from_file_location("arrow_strip_type", sys.argv[2])
st = importlib.util.module_from_spec(spec)
spec.loader.exec_module(st)
def write(name, arr, path=(0,), slots=(3,)):
    t = pa.table({'v': arr, 'n': pa.array(range(len(arr)), pa.int32())})
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, t.schema) as w:
        w.write_table(t)
    data = st.strip(sink.getvalue().to_pybytes(), list(path), slots)
    open(os.path.join(out, name + '.arrows'), 'wb').write(data)
    print(name, st.describe(data, list(path), 5 in slots))
write('st_f64', pa.array([1.5, -2.25], pa.float64()))
write('st_i64', pa.array([5, 6], pa.int64()))
write('st_ts', pa.array([0, 1000000], pa.timestamp('us')))
write('st_dec', pa.array([decimal.Decimal('1.25'), decimal.Decimal('-3.75')], pa.decimal128(10, 2)))
write('st_d32', pa.array([datetime.date(2000, 1, 1)], pa.date32()))
write('st_t64', pa.array([datetime.time(1, 2, 3)], pa.time64('us')))
write('st_fsb', pa.array([b'0123456789abcdef'], pa.binary(16)))
write('st_dur', pa.array([5, 6], pa.duration('us')))
write('st_map', pa.array([[('k', 1)]], pa.map_(pa.string(), pa.int64())))
write('st_lf64', pa.array([[1.5], [2.5]], pa.list_(pa.float64())), (0, 0))
write('st_li64', pa.array([[1, 2], [3]], pa.list_(pa.int64())), (0, 0))
write('st_utf8', pa.array(['hi', 'there'], pa.string()))
write('st_bin', pa.array([b'x', b'yz'], pa.binary()))
write('st_bool', pa.array([True, False], pa.bool_()))
write('st_list', pa.array([[1, 2], [3]], pa.list_(pa.int64())))
write('st_struct', pa.array([{'a': 1}, {'a': 2}], pa.struct([('a', pa.int64())])))
write('st_null', pa.array([None, None], pa.null()))
# the review of #2224: a field with no tag either, a struct child, a map value,
# a column other than the first, and a list with no children vector
write('st_notag', pa.array([1.5, -2.25], pa.float64()), (0,), (2, 3))
write('st_skid', pa.array([{'a': 1.5}, {'a': -2.25}], pa.struct([('a', pa.float64())])), (0, 0))
write('st_mval', pa.array([[('k', 1.5)]], pa.map_(pa.string(), pa.float64())), (0, 0, 1))
write('st_ncol', pa.array([5, 6], pa.int64()), (1,))
write('st_nokids', pa.array([[1.5], [2.5]], pa.list_(pa.float64())), (0,), (5,))
write('st_nokids_nt', pa.array([[1.5], [2.5]], pa.list_(pa.float64())), (0,), (3, 5))
write('st_snokids', pa.array([{'a': 1.5}, {'a': -2.25}], pa.struct([('a', pa.float64())])), (0,), (5,))
write('st_mnokids', pa.array([[('k', 1.5)], [('j', 2.5)]], pa.map_(pa.string(), pa.float64())), (0,), (5,))
PY
	chmod 644 "$PGC_WORKDIR"/st_*.arrows
	psql_run "CREATE TYPE st_kv AS (k text, v bigint); CREATE TYPE st_s AS (a bigint);"
	st_import() {	# st_import FIXTURE PGTYPE [TABLE] -> "<patch report>|<import result or SQLSTATE message>|<rows stored>"
		local t="${3:-st_t_$1}"
		psql_run "CREATE TABLE $t (v $2, n int) USING pgcolumnar;"
		printf '%s|%s|%s\n' "$(sed -n "s/^$1 //p" "$PGC_WORKDIR/st_report.txt")" \
			"$(ai_outcome "SELECT pgcolumnar.import_arrow('$t', '$PGC_WORKDIR/$1.arrows')")" \
			"$(q "SELECT count(*) FROM $t;")"
	}
	st_vals() {	# st_vals FIXTURE PGTYPE -> st_import's result, then "|<values in n order>"
		printf '%s|%s\n' "$(st_import "$1" "$2")" "$(q "SELECT string_agg(v::text, ';' ORDER BY n) FROM st_t_$1;")"
	}
	st_corrupt() {	# st_corrupt TAG DESC -> the XX001 outcome for a field of tag TAG with no table
		printf 'tag=%s type=absent|XX001 columnar: malformed Arrow IPC file: Arrow column "v" holds %s with no type table|0' "$1" "$2"
	}
	check "import_arrow refuses a float64 field with no type table for a bigint column with 42804, not stored as bit patterns (#2186)" \
		"$(st_import st_f64 bigint)" \
		'tag=3 type=absent|42804 Arrow column "v" holds a float, which pgcolumnar.import_arrow cannot read into type bigint|0'
	check "import_arrow refuses a float64 field with no type table for a float8 column as malformed with XX001 (#2186)" \
		"$(st_import st_f64 float8 st_t_st_f64_f8)" "$(st_corrupt 3 'a float')"
	check "import_arrow refuses an int64 field with no type table as malformed with XX001 (#2186)" \
		"$(st_import st_i64 bigint)" "$(st_corrupt 2 'an integer')"
	check "import_arrow refuses a timestamp field with no type table as malformed with XX001 (#2186)" \
		"$(st_import st_ts timestamp)" "$(st_corrupt 10 'a timestamp')"
	check "import_arrow refuses a decimal field with no type table as malformed with XX001 (#2186)" \
		"$(st_import st_dec 'numeric(10,2)')" "$(st_corrupt 7 'a decimal')"
	check "import_arrow refuses a date, time, fixed-size binary, duration or map field with no type table as malformed with XX001 (#2186)" \
		"$(st_import st_d32 date) / $(st_import st_t64 time) / $(st_import st_fsb uuid) / $(st_import st_dur bigint) / $(st_import st_map 'st_kv[]')" \
		"$(st_corrupt 8 'a date') / $(st_corrupt 9 'a time') / $(st_corrupt 15 'a fixed-size binary') / $(st_corrupt 18 'a duration') / $(st_corrupt 17 'a map')"
	check "import_arrow refuses a list element with no type table: a float64 one with 42804 and an int64 one with XX001 (#2186)" \
		"$(st_import st_lf64 'bigint[]') / $(st_import st_li64 'bigint[]')" \
		"tag=3 type=absent|42804 Arrow column \"v\" holds a float, which pgcolumnar.import_arrow cannot read into type bigint|0 / $(st_corrupt 2 'an integer')"
	check "control: a string, binary, boolean, list or struct field with no type table still imports, with its values (#2186)" \
		"$(st_vals st_utf8 text) / $(st_vals st_bin bytea) / $(st_vals st_bool bool) / $(st_vals st_list 'bigint[]') / $(st_vals st_struct st_s)" \
		'tag=5 type=absent|2|2|hi;there / tag=4 type=absent|2|2|\x78;\x797a / tag=6 type=absent|2|2|true;false / tag=12 type=absent|2|2|{1,2};{3} / tag=13 type=absent|2|2|(1);(2)'
	check "import_arrow refuses a null field with no type table with 42804, as it does with one (#2186)" \
		"$(st_import st_null text)" \
		'tag=1 type=absent|42804 Arrow column "v" holds a null, which pgcolumnar.import_arrow cannot read into type text|0'
	# The review of #2224 found three rewrites of the fix that the checks above
	# all pass, each storing the bit patterns again: tag NONE read as nothing to
	# check, the checks skipped under a struct (which holds a map's value too),
	# and only the first column checked. And a list field with no children
	# vector never had its element checked at all, with or without a type table:
	# list<float64> imported into bigint[] as bit patterns. pyarrow refuses that
	# file ("List must have exactly 1 child field"); so does import_arrow now.
	check "import_arrow refuses a float64 field with neither a type tag nor a type table for a bigint column with 42804 (#2186)" \
		"$(st_import st_notag bigint)" \
		'tag=0 type=absent|42804 Arrow column "v" holds an unknown Arrow type, which pgcolumnar.import_arrow cannot read into type bigint|0'
	check "import_arrow refuses a struct child and a map value with no type table with 42804, not stored as bit patterns (#2186)" \
		"$(st_import st_skid st_s) / $(st_import st_mval 'st_kv[]')" \
		'tag=3 type=absent|42804 Arrow column "v" holds a float, which pgcolumnar.import_arrow cannot read into type bigint|0 / tag=3 type=absent|42804 Arrow column "v" holds a float, which pgcolumnar.import_arrow cannot read into type bigint|0'
	check "import_arrow refuses a second column with no type table as malformed with XX001, naming that column (#2186)" \
		"$(st_import st_ncol bigint)" \
		'tag=2 type=absent|XX001 columnar: malformed Arrow IPC file: Arrow column "n" holds an integer with no type table|0'
	check "import_arrow refuses a list field with no children vector as malformed with XX001, with or without a type table (#2186)" \
		"$(st_import st_nokids 'bigint[]') / $(st_import st_nokids_nt 'bigint[]')" \
		'tag=12 type=present children=absent|XX001 columnar: malformed Arrow IPC file: Arrow column "v" holds a list with no child fields|0 / tag=12 type=absent children=absent|XX001 columnar: malformed Arrow IPC file: Arrow column "v" holds a list with no child fields|0'
	# The review of #2224 at b9747c41: the refusal above held for lists only in
	# the checks, so a rewrite that returned for a struct or a map passed them
	# all, and struct<a float64> imported into (a bigint) as bit patterns again.
	check "import_arrow refuses a struct or map field with no children vector as malformed with XX001, not stored as bit patterns (#2186)" \
		"$(st_import st_snokids st_s) / $(st_import st_mnokids 'st_kv[]')" \
		'tag=13 type=present children=absent|XX001 columnar: malformed Arrow IPC file: Arrow column "v" holds a struct with no child fields|0 / tag=17 type=present children=absent|XX001 columnar: malformed Arrow IPC file: Arrow column "v" holds a map with no child fields|0'
else
	for _ai_st in \
			"import_arrow refuses a float64 field with no type table for a bigint column with 42804, not stored as bit patterns (#2186)" \
			"import_arrow refuses a float64 field with no type table for a float8 column as malformed with XX001 (#2186)" \
			"import_arrow refuses an int64 field with no type table as malformed with XX001 (#2186)" \
			"import_arrow refuses a timestamp field with no type table as malformed with XX001 (#2186)" \
			"import_arrow refuses a decimal field with no type table as malformed with XX001 (#2186)" \
			"import_arrow refuses a date, time, fixed-size binary, duration or map field with no type table as malformed with XX001 (#2186)" \
			"import_arrow refuses a list element with no type table: a float64 one with 42804 and an int64 one with XX001 (#2186)" \
			"control: a string, binary, boolean, list or struct field with no type table still imports, with its values (#2186)" \
			"import_arrow refuses a null field with no type table with 42804, as it does with one (#2186)" \
			"import_arrow refuses a float64 field with neither a type tag nor a type table for a bigint column with 42804 (#2186)" \
			"import_arrow refuses a struct child and a map value with no type table with 42804, not stored as bit patterns (#2186)" \
			"import_arrow refuses a second column with no type table as malformed with XX001, naming that column (#2186)" \
			"import_arrow refuses a list field with no children vector as malformed with XX001, with or without a type table (#2186)" \
			"import_arrow refuses a struct or map field with no children vector as malformed with XX001, not stored as bit patterns (#2186)"; do
		check_skip "$_ai_st" \
			"SKIP  $_ai_st (pyarrow not available)" \
			"pyarrow not available"
	done
fi

pgc_summary
