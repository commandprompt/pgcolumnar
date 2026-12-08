#!/usr/bin/env bash
#
# import_arrow and read_arrow read Arrow files from object storage (#2121).
#
# import_arrow refused every URL with 0A000 (#1886, #1918), although export_arrow
# writes s3:// and the Parquet readers read it. Both now take s3://, gs:// and
# http(s):// URLs, and the s3a:// and s3n:// aliases as s3://, through the
# object-store module, with the Parquet readers' rules: the endpoint and the
# credentials come from the server's environment, the endpoint must be on
# pgcolumnar.objstore_allowed_endpoints, and a missing module is 0A000 with the
# message read_parquet gives. The stream format has no index to read a range
# from, so an object is fetched whole, and one larger than a palloc holds (1 GB)
# is refused 54000 before anything is allocated or any GET is sent.
#
# The store is test/objstore_http_server.py in SigV4 mode: it recomputes every
# request's signature with python's stdlib and refuses a mismatch with 403, so a
# green read also proves the request was signed. Its /hugelen/ path answers HEAD
# with a length of 2^30, so the size bound is reached without a 1 GB file. Each
# read is compared with the local file it was copied from: the table export by
# row set, the pyarrow-written files by the md5 test/arrow_codec_fixtures.py
# computes from pyarrow's own reading. export_arrow's file format is written to
# s3:// and read back with pyarrow.ipc.open_file and read_arrow.
#
# The module-absent arm moves pgcolumnar_objstore.so aside for two reads and puts
# it back, recovering a stash an interrupted run left as objstore_module does.
#
# The pytest twin is test/pytest/test_arrow_remote.py, with the same check names.
#
# Usage:  test/arrow_remote.sh [PG_CONFIG]
# Written fresh for pgColumnar; it does not reuse any upstream test file.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
# The allow-list defaults to deny-all; the fixture is a trusted local endpoint.
export PGC_EXTRA_CONF="pgcolumnar.objstore_allowed_endpoints='127.0.0.1'"
# The no-environment arms want the module's own refusal, so an ambient AWS_* must
# not reach the postmaster.
unset AWS_ENDPOINT_URL AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN \
	AWS_REGION AWS_DEFAULT_REGION
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

python3 -c 'import pyarrow' 2>/dev/null ||
	pgc_skip pyarrow "pyarrow not available; the remote Arrow suite builds its files with it"

S3_PORT="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
S3_LOG="$PGC_WORKDIR/s3.log"
SRV_PID=""
AKID="PGCTESTKEYID"
SECRET="pgctest-secret-shhh"
REGION="pgc-test-1"
TOKEN="pgctest-session-token"
BUCKET="pgc-bucket"

LIBDIR="$("$PGC_PG_CONFIG" --pkglibdir 2>/dev/null)"
MOD="$LIBDIR/pgcolumnar_objstore.so"
mod_valid() { [ -e "$MOD" ] && [ "$(nm -D --defined-only "$MOD" 2>/dev/null | grep -c ' T pgcolumnar_objstore_init')" -ge 1 ]; }
# A stash an interrupted run of this suite or of objstore_module left: debris beside
# a valid module, or the only surviving copy.
restore_module() {
	[ -e "$MOD.away" ] || return 0
	if mod_valid; then rm -f "$MOD.away"; else rm -f "$MOD"; mv "$MOD.away" "$MOD"; fi
}
restore_module
arrow_remote_teardown() {
	restore_module
	[ -n "$SRV_PID" ] && kill "$SRV_PID" 2>/dev/null
	pgc_teardown
}
trap arrow_remote_teardown EXIT INT TERM

wait_up() { for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && return 0; sleep 0.5; done; }
pg_restart_env() {
	wait_up
	pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m fast -w" >/dev/null 2>&1
	pgc_pg "$* pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1
	for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && return 0; sleep 0.5; done
	return 1
}
# refusal_of SQL PHRASE LABEL -> "<SQLSTATE><LABEL>" when SQL raised with PHRASE in its
# message, the bare SQLSTATE when the message lacks it, or "no error (<output>)"
refusal_of() {
	local out state
	wait_up
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -X -qtA -v VERBOSITY=verbose -c "$1" 2>&1)"
	state="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): .*/\1/p' <<<"$out" | head -1)"
	if [ -z "$state" ]; then echo "no error ($(head -1 <<<"$out"))"
	elif grep -qF "$2" <<<"$out"; then echo "$state$3"
	else echo "$state"; fi
}
# message_of SQL -> "SQLSTATE: message" of the error SQL raised, or "no error (...)"
message_of() {
	local out
	wait_up
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -X -qtA -v VERBOSITY=verbose -c "$1" 2>&1)"
	case "$out" in
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}: .*\)$/\1/p' <<<"$out" | head -1;;
		*) echo "no error ($(head -1 <<<"$out"))";;
	esac
}
crashes() {
	local n
	n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$n" in '' | *[!0-9]*) echo "(server log unreadable)";; *) echo "$n";; esac
}
logn() { grep -cE "$1" "$S3_LOG" | tr -d ' '; }

# ---- fixtures -------------------------------------------------------------------
CRASH0="$(crashes)"
mkdir -p "$PGC_WORKDIR/$BUCKET" && chmod 777 "$PGC_WORKDIR/$BUCKET"
FX="$PGC_WORKDIR/codec"
mkdir -p "$FX" && chmod 755 "$FX"
declare -A F_PATH F_COLS F_ROWS F_MD5
while IFS=$'\t' read -r _n _p _c _r _m _f; do
	F_PATH[$_n]="$_p"
	F_COLS[$_n]="$_c"
	F_ROWS[$_n]="$_r"
	F_MD5[$_n]="$_m"
done < <(python3 "$PGC_SRCDIR/test/arrow_codec_fixtures.py" "$FX" 2>"$PGC_WORKDIR/codec_fixtures.err")
cp "${F_PATH[lz4_file]:-/nonexistent}" "$PGC_WORKDIR/$BUCKET/lz4.arrow" 2>/dev/null
cp "${F_PATH[dict_stream]:-/nonexistent}" "$PGC_WORKDIR/$BUCKET/dict.arrows" 2>/dev/null
check "premise: the pyarrow-written files are in the bucket" \
	"$(ls "$PGC_WORKDIR/$BUCKET" | tr '\n' ' ')" "dict.arrows lz4.arrow "
# #2340's over-claims, in a bucket of their own: the 8-column ZSTD stream whose 16
# buffers each claim 2^28 bytes, its LZ4_FRAME twin at 2^20, and an LZ4_FRAME IPC
# file whose 4-row int64 column claims 2^20 bytes
OB="overbkt"
mkdir -p "$PGC_WORKDIR/$OB" && chmod 777 "$PGC_WORKDIR/$OB"
cp "${F_PATH[over_wide]:-/nonexistent}" "$PGC_WORKDIR/$OB/over_wide.arrows" 2>/dev/null
cp "${F_PATH[over_lz4_wide]:-/nonexistent}" "$PGC_WORKDIR/$OB/over_lz4_wide.arrows" 2>/dev/null
cp "${F_PATH[over_file_lz4]:-/nonexistent}" "$PGC_WORKDIR/$OB/over_file_lz4.arrow" 2>/dev/null
# and a 4-row batch carrying one more 2^28-byte ZSTD buffer than its fields read,
# whose import decompressed it before #2340: the peak arm that can go red
cp "${F_PATH[extra_buffer]:-/nonexistent}" "$PGC_WORKDIR/$OB/extra_buffer.arrows" 2>/dev/null
check "premise: the over-claim files are in their own bucket" \
	"$(ls "$PGC_WORKDIR/$OB" | tr '\n' ' ')" "extra_buffer.arrows over_file_lz4.arrow over_lz4_wide.arrows over_wide.arrows "
OVC="claims an uncompressed length of"
# peak_of SQL -> "peak under 64 MB" when the backend that ran SQL grew its peak
# resident memory (VmHWM) by less than 64 MB, the growth in kB otherwise; SQL may fail
peak_of() {
	local hwm out base peak
	hwm="SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\s*(\d+)')"
	wait_up
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -c "$hwm" -c "$1" -c "$hwm" 2>/dev/null | grep -E '^[0-9]+$')"
	# the first and last readings: a successful SQL prints its own number between them
	base="$(head -1 <<<"$out")"; peak="$(tail -1 <<<"$out")"
	if pgc_is_number "$base" && pgc_is_number "$peak"; then
		if [ $((peak - base)) -lt 65536 ]; then echo "peak under 64 MB"; else echo "peak rose $((peak - base)) kB"; fi
	else echo "(no VmHWM: [$out])"; fi
}
psql_run "ALTER DATABASE \"$PGC_DB\" SET datestyle TO ISO;"

psql_run "CREATE TABLE rm_src (id int, s text, a int[]) USING pgcolumnar;
          INSERT INTO rm_src SELECT g, 's' || g, ARRAY[g, NULL] FROM generate_series(1, 3000) g;
          INSERT INTO rm_src (id) VALUES (NULL);"
RM_COLS="id int, s text, a int[]"
# the two-argument export, to a local path inside the bucket: every version has it
q "SELECT pgcolumnar.export_arrow('rm_src', '$PGC_WORKDIR/$BUCKET/rm.arrows')" >/dev/null
check "premise: the table export is in the bucket with its 3001 rows" \
	"$(python3 -c 'import sys, pyarrow.ipc as i; print(i.open_stream(sys.argv[1]).read_all().num_rows)' "$PGC_WORKDIR/$BUCKET/rm.arrows" 2>&1 | tail -1)" \
	"3001"

# fx_md5 FIXTURE TABLE -> "<rows>|<md5>" of TABLE rendered as the generator renders
fx_md5() {
	local cols="${F_COLS[$1]:-}" expr part
	expr=""
	while IFS= read -r part; do
		part="${part# }"
		expr="$expr${expr:+, }coalesce(${part%% *}::text, '\\N')"
	done < <(tr ',' '\n' <<<"$cols")
	q "SELECT count(*) || '|' || md5(string_agg(concat_ws('|', $expr), E'\n' ORDER BY rid)) FROM $2"
}

python3 "$PGC_SRCDIR/test/objstore_http_server.py" \
	--dir "$PGC_WORKDIR" --port "$S3_PORT" --log "$S3_LOG" \
	--sigv4-key "$AKID" --sigv4-secret "$SECRET" --sigv4-region "$REGION" \
	--sigv4-token "$TOKEN" --tamper-bucket "tamperbkt" \
	> "$PGC_WORKDIR/s3_server.out" 2>&1 &
SRV_PID=$!
for _ in $(seq 1 50); do
	grep -q READY "$PGC_WORKDIR/s3_server.out" 2>/dev/null && break
	sleep 0.1
done
check "premise: sigv4 fixture server is up" \
	"$(grep -c READY "$PGC_WORKDIR/s3_server.out" 2>/dev/null)" "1"

psql_run "CREATE TABLE rm_back (LIKE rm_src) USING pgcolumnar;"
psql_run "CREATE TABLE rm_lz4 (${F_COLS[lz4_file]:-rid bigint}) USING pgcolumnar;"
psql_run "CREATE TABLE rm_over (${F_COLS[over_wide]:-rid bigint}) USING pgcolumnar;"
psql_run "CREATE TABLE rm_xb (${F_COLS[extra_buffer]:-rid bigint}) USING pgcolumnar;"

# ---- phase 1: no AWS environment ----------------------------------------------------
check "import_arrow from s3:// with no AWS environment is refused 28000 asking for a region or an endpoint (#2121)" \
	"$(refusal_of "SELECT pgcolumnar.import_arrow('rm_back', 's3://$BUCKET/rm.arrows')" \
		"requires a region or an endpoint" " asking for a region or an endpoint")" \
	"28000 asking for a region or an endpoint"
check "read_arrow from s3:// with no AWS environment is refused 28000 asking for a region or an endpoint (#2121)" \
	"$(refusal_of "SELECT count(*) FROM pgcolumnar.read_arrow('s3://$BUCKET/rm.arrows') AS t($RM_COLS)" \
		"requires a region or an endpoint" " asking for a region or an endpoint")" \
	"28000 asking for a region or an endpoint"

# ---- phase 2: the fixture's endpoint and credentials ------------------------------------
pg_restart_env "AWS_ENDPOINT_URL='http://127.0.0.1:$S3_PORT'" \
	"AWS_ACCESS_KEY_ID='$AKID'" "AWS_SECRET_ACCESS_KEY='$SECRET'" \
	"AWS_REGION='$REGION'" "AWS_SESSION_TOKEN='$TOKEN'" ||
	{ echo "FATAL: cluster did not come back after the environment restart"; exit 1; }

: > "$S3_LOG"
check "import_arrow reads an s3:// stream into the table with the exported rows (#2121)" \
	"$(refusal_of "SELECT pgcolumnar.import_arrow('rm_back', 's3://$BUCKET/rm.arrows')" "" "")|$(pgc_set_hash "SELECT * FROM rm_back")" \
	"no error (3001)|$(pgc_set_hash "SELECT * FROM rm_src")"
SIZE="$(stat -c %s "$PGC_WORKDIR/$BUCKET/rm.arrows" 2>/dev/null || echo '?')"
check "a remote Arrow read is one HEAD and one GET of the whole object (#2121)" \
	"HEAD=$(logn '^HEAD /pgc-bucket/rm.arrows ') GET=$(logn '^GET /pgc-bucket/rm.arrows ') whole=$(logn "^GET /pgc-bucket/rm.arrows [^ ]+ bytes=0-$((SIZE - 1))$")" \
	"HEAD=1 GET=1 whole=1"
check "import_arrow reads pyarrow's LZ4_FRAME IPC file from s3:// with pyarrow's md5 (#2121)" \
	"$(refusal_of "SELECT pgcolumnar.import_arrow('rm_lz4', 's3://$BUCKET/lz4.arrow')" "" "")|$(fx_md5 lz4_file rm_lz4)" \
	"no error (${F_ROWS[lz4_file]:-?})|${F_ROWS[lz4_file]:-?}|${F_MD5[lz4_file]:-?}"
check_text "read_arrow reads an s3:// stream with the exported rows (#2121)" \
	"$(pgc_set_hash "SELECT * FROM pgcolumnar.read_arrow('s3://$BUCKET/rm.arrows') AS t($RM_COLS)")" \
	"$(pgc_set_hash "SELECT * FROM rm_src")"
DICT_EXPR="coalesce(rid::text, '\\N'), coalesce(s::text, '\\N'), coalesce(i::text, '\\N'), coalesce(d::text, '\\N')"
check "read_arrow reads a dictionary-encoded stream from s3:// with pyarrow's md5 (#2121)" \
	"$(q "SELECT count(*) || '|' || md5(string_agg(concat_ws('|', $DICT_EXPR), E'\n' ORDER BY rid))
	      FROM pgcolumnar.read_arrow('s3://$BUCKET/dict.arrows') AS t(${F_COLS[dict_stream]:-rid bigint})")" \
	"${F_ROWS[dict_stream]:-?}|${F_MD5[dict_stream]:-?}"
check "read_arrow reads an s3a:// URL as s3:// (#2121)" \
	"$(q "SELECT count(*) FROM pgcolumnar.read_arrow('s3a://$BUCKET/rm.arrows') AS t($RM_COLS)")" "3001"
psql_run "TRUNCATE rm_back;"
check "import_arrow reads an S3N:// URL as s3:// (#2121)" \
	"$(refusal_of "SELECT pgcolumnar.import_arrow('rm_back', 'S3N://$BUCKET/rm.arrows')" "" "")" "no error (3001)"
check "read_arrow reads a gs:// URL through the configured endpoint (#2121)" \
	"$(q "SELECT count(*) FROM pgcolumnar.read_arrow('gs://$BUCKET/rm.arrows') AS t($RM_COLS)")" "3001"
# #2340's bound holds on the remote path: the object is read whole into memory,
# then decoded as a local file is, and refused before its claims are allocated
check "import_arrow from s3:// refuses a ZSTD stream whose 16 buffers each claim 2^28 bytes with XX001 before allocating, and loads no row (#2340)" \
	"$(refusal_of "SELECT pgcolumnar.import_arrow('rm_over', 's3://$OB/over_wide.arrows')" "compressed buffer 0 $OVC 268435456 bytes, more than its field can use" " at buffer 0")|rows $(q "SELECT count(*) FROM rm_over")|$(peak_of "SELECT pgcolumnar.import_arrow('rm_over', 's3://$OB/over_wide.arrows')")" \
	"XX001 at buffer 0|rows 0|peak under 64 MB"
check "import_arrow from s3:// refuses an LZ4_FRAME stream whose 16 buffers each claim 2^20 bytes with XX001 at its first buffer (#2340)" \
	"$(refusal_of "SELECT pgcolumnar.import_arrow('rm_over', 's3://$OB/over_lz4_wide.arrows')" "compressed buffer 0 $OVC 1048576 bytes, more than its field can use" " at buffer 0")|rows $(q "SELECT count(*) FROM rm_over")" \
	"XX001 at buffer 0|rows 0"
check "read_arrow from s3:// refuses an LZ4_FRAME IPC file whose 4-row int64 column claims 2^20 bytes with XX001 (#2340)" \
	"$(refusal_of "SELECT count(*) FROM pgcolumnar.read_arrow('s3://$OB/over_file_lz4.arrow') AS t(rid bigint, x bigint)" "compressed buffer 3 $OVC 1048576 bytes, more than its field can use" " at buffer 3")" \
	"XX001 at buffer 3"
check "import_arrow from s3:// of a batch carrying a 2^28-byte buffer no field reads loads its 4 rows, its backend's peak memory rising by less than 64 MB (#2340)" \
	"$(refusal_of "SELECT pgcolumnar.import_arrow('rm_xb', 's3://$OB/extra_buffer.arrows')" "" "")|$(peak_of "SELECT pgcolumnar.import_arrow('rm_xb', 's3://$OB/extra_buffer.arrows')")" \
	"no error (4)|peak under 64 MB"

# export_arrow's file format to s3://, read back by pyarrow and by read_arrow
q "SELECT pgcolumnar.export_arrow('rm_src', 's3://$BUCKET/out.arrow', 'file')" >/dev/null
q "SELECT pgcolumnar.export_arrow('rm_src', '$PGC_WORKDIR/local_out.arrow', 'file')" >/dev/null
check "export_arrow writes an IPC file to s3:// that is the local file export, byte for byte (#2121)" \
	"$(cmp -s "$PGC_WORKDIR/$BUCKET/out.arrow" "$PGC_WORKDIR/local_out.arrow" && echo identical || echo "differs ($(stat -c %s "$PGC_WORKDIR/$BUCKET/out.arrow" 2>&1))")|$(python3 -c 'import sys, pyarrow.ipc as i; print(i.open_file(sys.argv[1]).read_all().num_rows)' "$PGC_WORKDIR/$BUCKET/out.arrow" 2>&1 | tail -1)" \
	"identical|3001"
check_text "read_arrow reads back the IPC file export_arrow wrote to s3:// (#2121)" \
	"$(pgc_set_hash "SELECT * FROM pgcolumnar.read_arrow('s3://$BUCKET/out.arrow') AS t($RM_COLS)")" \
	"$(pgc_set_hash "SELECT * FROM rm_src")"

# ---- refusals ---------------------------------------------------------------------------
psql_run "TRUNCATE rm_back;"
check "a missing object is refused 58P01 naming the HTTP 404, and imports no row (#2121)" \
	"import $(refusal_of "SELECT pgcolumnar.import_arrow('rm_back', 's3://$BUCKET/no_such.arrows')" "does not exist (HTTP 404)" " as a 404"), rows $(q "SELECT count(*) FROM rm_back"); read $(refusal_of "SELECT count(*) FROM pgcolumnar.read_arrow('s3://$BUCKET/no_such.arrows') AS t($RM_COLS)" "does not exist (HTTP 404)" " as a 404")" \
	"import 58P01 as a 404, rows 0; read 58P01 as a 404"
check "a signed request the store refuses is 28000 naming the HTTP 403 (#2121)" \
	"$(refusal_of "SELECT count(*) FROM pgcolumnar.read_arrow('s3://tamperbkt/rm.arrows') AS t($RM_COLS)" "was denied (HTTP 403" " as a 403")" \
	"28000 as a 403"
check "an endpoint not on objstore_allowed_endpoints is refused 42501 by the allow-list (#2121)" \
	"import $(refusal_of "SET pgcolumnar.objstore_allowed_endpoints = '192.0.2.1'; SELECT pgcolumnar.import_arrow('rm_back', 's3://$BUCKET/rm.arrows')" "is not in pgcolumnar.objstore_allowed_endpoints" " by the allow-list"); read $(refusal_of "SET pgcolumnar.objstore_allowed_endpoints = '192.0.2.1'; SELECT count(*) FROM pgcolumnar.read_arrow('s3://$BUCKET/rm.arrows') AS t($RM_COLS)" "is not in pgcolumnar.objstore_allowed_endpoints" " by the allow-list")" \
	"import 42501 by the allow-list; read 42501 by the allow-list"
: > "$S3_LOG"
check "an object larger than 1 GB is refused 54000 before any GET (#2121)" \
	"$(refusal_of "SELECT count(*) FROM pgcolumnar.read_arrow('s3://hugelen/$BUCKET/rm.arrows') AS t($RM_COLS)" "is 1073741824 bytes, more than the 1073741823 bytes" " naming the size")|HEAD=$(logn '^HEAD /hugelen/') GET=$(logn '^GET /hugelen/')" \
	"54000 naming the size|HEAD=1 GET=0"
check "an az:// URL, which the module does not handle, is refused 0A000 (#2121)" \
	"$(refusal_of "SELECT pgcolumnar.import_arrow('rm_back', 'az://$BUCKET/rm.arrows')" "is not supported" " as not supported")" \
	"0A000 as not supported"

# ---- the module absent ---------------------------------------------------------------------
# read_parquet's refusal is the reference: the same SQLSTATE and message, with the URL.
absent_state="not moved"
if mod_valid && mv "$MOD" "$MOD.away" 2>/dev/null; then
	absent_state="$([ -e "$MOD" ] && echo present || echo absent)"
	ABS_PQ="$(message_of "SELECT * FROM pgcolumnar.read_parquet('s3://$BUCKET/x.parquet') AS t(a int)")"
	ABS_RD="$(message_of "SELECT * FROM pgcolumnar.read_arrow('s3://$BUCKET/x.parquet') AS t(a int)")"
	ABS_IM="$(message_of "SELECT pgcolumnar.import_arrow('rm_back', 's3://$BUCKET/x.parquet')")"
	mv "$MOD.away" "$MOD" 2>/dev/null
fi
check "premise: the module was absent for those reads and is back" \
	"$absent_state, $(mod_valid && echo back || echo missing)" "absent, back"
check "with the object-store module absent, read_arrow and import_arrow refuse a URL 0A000 as read_parquet does (#2121)" \
	"read_arrow ${ABS_RD:-?}; import_arrow ${ABS_IM:-?}" "read_arrow ${ABS_PQ:-?}; import_arrow ${ABS_PQ:-?}"
check "premise: read_parquet names the missing module" \
	"${ABS_PQ:-?}" "0A000: columnar: reading \"s3://$BUCKET/x.parquet\" requires the object-store module"

# ---- optional: a real S3 implementation (Garage), as the sibling suites (#1798) ----
# The fixture above is one Python handler. These arms put the same files on a real
# S3 implementation under a per-run prefix and read them through the same calls, so
# a request the fixture accepts and a real store refuses (signing, a header, the
# length of a whole-object GET) shows here. They run when PGC_S3_INTEGRATION_ENDPOINT
# names one, with PGC_S3_INTEGRATION_KEY, _SECRET, _REGION (default garage) and
# _BUCKET (default pgcolumnar-test); the virtual-host arm also needs
# PGC_S3_INTEGRATION_VHOST_ENDPOINT, whose bucket subdomain resolves. The objects are
# uploaded and fetched with curl's own SigV4, not through pgcolumnar.
if [ -n "${PGC_S3_INTEGRATION_ENDPOINT:-}" ]; then
	IEP="${PGC_S3_INTEGRATION_ENDPOINT%/}"
	IB="${PGC_S3_INTEGRATION_BUCKET:-pgcolumnar-test}"
	IR="${PGC_S3_INTEGRATION_REGION:-garage}"
	IHOST="$(echo "${IEP#*://}" | cut -d/ -f1 | cut -d: -f1)"
	IP="pgc-arrow-remote-$$-$RANDOM"
	icurl() { curl -sS --aws-sigv4 "aws:amz:$IR:s3" --user "$PGC_S3_INTEGRATION_KEY:$PGC_S3_INTEGRATION_SECRET" "$@"; }
	iput() { icurl -o /dev/null -w '%{http_code}' -T "$1" "$IEP/$IB/$IP/$2" 2>&1; }
	check "integration: the fixtures upload to the real S3 implementation" \
		"$(iput "$PGC_WORKDIR/$BUCKET/rm.arrows" rm.arrows) $(iput "$PGC_WORKDIR/$BUCKET/lz4.arrow" lz4.arrow)" "200 200"
	pgc_pg "echo \"pgcolumnar.objstore_allowed_endpoints='127.0.0.1,$IHOST'\" >> '$PGC_PGDATA/postgresql.conf'"
	if pg_restart_env "AWS_ENDPOINT_URL='$IEP'" \
		"AWS_ACCESS_KEY_ID='$PGC_S3_INTEGRATION_KEY'" \
		"AWS_SECRET_ACCESS_KEY='$PGC_S3_INTEGRATION_SECRET'" "AWS_REGION='$IR'"
	then int_up=yes; else int_up="no (the cluster did not answer SELECT 1 within 15 s of the restart)"; fi
	check "integration: the cluster restarts with the real S3 credentials" "$int_up" "yes"
	psql_run "TRUNCATE rm_back; TRUNCATE rm_lz4;"
	check "integration: import_arrow reads an s3:// stream from a real S3 implementation with the exported rows" \
		"$(refusal_of "SELECT pgcolumnar.import_arrow('rm_back', 's3://$IB/$IP/rm.arrows')" "" "")|$(pgc_set_hash "SELECT * FROM rm_back")" \
		"no error (3001)|$(pgc_set_hash "SELECT * FROM rm_src")"
	check "integration: import_arrow reads pyarrow's LZ4_FRAME IPC file from a real S3 implementation with pyarrow's md5" \
		"$(refusal_of "SELECT pgcolumnar.import_arrow('rm_lz4', 's3://$IB/$IP/lz4.arrow')" "" "")|$(fx_md5 lz4_file rm_lz4)" \
		"no error (${F_ROWS[lz4_file]:-?})|${F_ROWS[lz4_file]:-?}|${F_MD5[lz4_file]:-?}"
	q "SELECT pgcolumnar.export_arrow('rm_src', 's3://$IB/$IP/out.arrow', 'file')" >/dev/null
	icurl -o "$PGC_WORKDIR/int_out.arrow" "$IEP/$IB/$IP/out.arrow" 2>/dev/null
	check "integration: export_arrow writes an IPC file to a real S3 implementation that is the local file export, byte for byte" \
		"$(cmp -s "$PGC_WORKDIR/int_out.arrow" "$PGC_WORKDIR/local_out.arrow" && echo identical || echo "differs ($(stat -c %s "$PGC_WORKDIR/int_out.arrow" 2>&1))")" \
		"identical"
	psql_run "TRUNCATE rm_back;"
	check "integration: the over-claim files upload to the real S3 implementation" \
		"$(iput "$PGC_WORKDIR/$OB/over_wide.arrows" over_wide.arrows) $(iput "$PGC_WORKDIR/$OB/over_file_lz4.arrow" over_file_lz4.arrow) $(iput "$PGC_WORKDIR/$OB/extra_buffer.arrows" extra_buffer.arrows)" "200 200 200"
	psql_run "TRUNCATE rm_over;"
	check "integration: import_arrow from a real S3 implementation refuses the ZSTD stream whose 16 buffers each claim 2^28 bytes with XX001 before allocating, and loads no row" \
		"$(refusal_of "SELECT pgcolumnar.import_arrow('rm_over', 's3://$IB/$IP/over_wide.arrows')" "compressed buffer 0 $OVC 268435456 bytes, more than its field can use" " at buffer 0")|rows $(q "SELECT count(*) FROM rm_over")|$(peak_of "SELECT pgcolumnar.import_arrow('rm_over', 's3://$IB/$IP/over_wide.arrows')")" \
		"XX001 at buffer 0|rows 0|peak under 64 MB"
	check "integration: read_arrow from a real S3 implementation refuses the LZ4_FRAME IPC file whose 4-row int64 column claims 2^20 bytes with XX001" \
		"$(refusal_of "SELECT count(*) FROM pgcolumnar.read_arrow('s3://$IB/$IP/over_file_lz4.arrow') AS t(rid bigint, x bigint)" "compressed buffer 3 $OVC 1048576 bytes, more than its field can use" " at buffer 3")" \
		"XX001 at buffer 3"
	check "integration: import_arrow from a real S3 implementation of a batch carrying a 2^28-byte buffer no field reads loads its 4 rows, its backend's peak memory rising by less than 64 MB" \
		"$(refusal_of "SELECT pgcolumnar.import_arrow('rm_xb', 's3://$IB/$IP/extra_buffer.arrows')" "" "")|$(peak_of "SELECT pgcolumnar.import_arrow('rm_xb', 's3://$IB/$IP/extra_buffer.arrows')")" \
		"no error (4)|peak under 64 MB"
	check "integration: a missing object on a real S3 implementation is refused 58P01 naming the HTTP 404, and imports no row" \
		"$(refusal_of "SELECT pgcolumnar.import_arrow('rm_back', 's3://$IB/$IP/no_such.arrows')" "does not exist (HTTP 404)" " as a 404"), rows $(q "SELECT count(*) FROM rm_back")" \
		"58P01 as a 404, rows 0"
	VEP="${PGC_S3_INTEGRATION_VHOST_ENDPOINT:-}"
	VHOST="$(echo "${VEP#*://}" | cut -d/ -f1 | cut -d: -f1)"
	if [ -n "$VEP" ] && getent hosts "$IB.$VHOST" >/dev/null 2>&1; then
		pgc_pg "echo \"pgcolumnar.objstore_allowed_endpoints='127.0.0.1,$IHOST,$VHOST'\" >> '$PGC_PGDATA/postgresql.conf'"
		if pg_restart_env "AWS_ENDPOINT_URL='$VEP'" \
			"AWS_ACCESS_KEY_ID='$PGC_S3_INTEGRATION_KEY'" \
			"AWS_SECRET_ACCESS_KEY='$PGC_S3_INTEGRATION_SECRET'" "AWS_REGION='$IR'"
		then v_up=yes; else v_up="no (the cluster did not answer SELECT 1 within 15 s of the restart)"; fi
		check "integration: the cluster restarts with the virtual-host endpoint" "$v_up" "yes"
		VSQL="SELECT count(*) || ' ' || sum(id) FROM pgcolumnar.read_arrow('s3://$IB/$IP/rm.arrows') AS t($RM_COLS)"
		check_text "integration: read_arrow reads the same rows from a real S3 implementation with virtual-host addressing as with path-style" \
			"$(q "SET pgcolumnar.objstore_s3_addressing = 'virtual'; $VSQL" | grep -v '^SET$')" \
			"$(q "SET pgcolumnar.objstore_s3_addressing = 'path'; $VSQL" | grep -v '^SET$')"
	else
		echo "note: PGC_S3_INTEGRATION_VHOST_ENDPOINT unset, or $IB.<its host> does not resolve: no virtual-host arm"
	fi
	for o in rm.arrows lz4.arrow out.arrow over_wide.arrows over_file_lz4.arrow extra_buffer.arrows; do icurl -o /dev/null -X DELETE "$IEP/$IB/$IP/$o" 2>/dev/null; done
fi

CRASH1="$(crashes)"
wait_up
check "no remote Arrow read crashed the server (#2121)" \
	"$(pgc_is_number "$CRASH0" && pgc_is_number "$CRASH1" && echo "$((CRASH1 - CRASH0)) crashes, $(q 'SELECT 1;')" || echo "$CRASH0 / $CRASH1")" \
	"0 crashes, 1"

pgc_summary
