#!/usr/bin/env bash
#
# pgColumnar #621: the GCS gs:// scheme and S3 virtual-host addressing.
#
# gs:// is read and written through the interoperable XML API: the module reuses
# the S3 SigV4 signing (an HMAC key maps onto access_key_id/secret_access_key)
# and defaults the endpoint to storage.googleapis.com. Virtual-host addressing
# puts the bucket in the hostname (bucket.endpoint) instead of the first path
# segment, selected by the pgcolumnar.objstore_s3_addressing GUC.
#
# The fixture verifies every request's SigV4 against an independent
# implementation, so a gs:// or virtual-host read that returns data proves the C
# signer signed the exact bytes the endpoint expects. Virtual-host is exercised
# with /etc/hosts names (s3.local and pgc-bucket.s3.local both resolve to
# 127.0.0.1), so the client's connect, Host header, and cert name are the real
# bucket.endpoint with no test-only code path. A prefix or pattern read, and a failed
# parallel export's upload cleanup, list the bucket: under virtual-host that LIST must
# go to the bucket root, "/" (#1783).
#
# Usage:  test/objstore_addressing.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
# The part size goes in the configuration file: the parallel export workers of the
# multipart cleanup arm are background workers and do not inherit a session SET.
export PGC_EXTRA_CONF=$'pgcolumnar.objstore_allowed_endpoints=\'s3.local\'\npgcolumnar.objstore_part_size=262144'
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# ---- the addressing setting takes only path or virtual (#2091) --------------
# A free-form string let a typo through: SET accepted 'virtaul', SHOW echoed it back,
# and every request then went out path-style without a word. These checks need no
# fixture, so they run before the skips below.
set_refusal() {  # set_refusal <value> -> the ERROR line of the SET, or what SHOW says
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtAX -c "SET pgcolumnar.objstore_s3_addressing = '$1'" \
		-c "SHOW pgcolumnar.objstore_s3_addressing" 2>&1 | head -1
}
check "the addressing setting refuses the typo 'virtaul'" "$(set_refusal virtaul)" \
	'ERROR:  invalid value for parameter "pgcolumnar.objstore_s3_addressing": "virtaul"'
check "the addressing setting refuses 'VIRTUAL ' with a trailing space" "$(set_refusal 'VIRTUAL ')" \
	'ERROR:  invalid value for parameter "pgcolumnar.objstore_s3_addressing": "VIRTUAL "'
check "the addressing setting refuses the empty string" "$(set_refusal '')" \
	'ERROR:  invalid value for parameter "pgcolumnar.objstore_s3_addressing": ""'
check "the addressing setting still takes path, virtual and VIRTUAL" \
	"$(echo "$(set_refusal path) $(set_refusal virtual) $(set_refusal VIRTUAL)" | tr A-Z a-z)" \
	"path virtual virtual"

# A role that is not a superuser may set it: the setting is per session (PGC_USERSET).
check "a role that is not a superuser can still set the addressing setting" \
	"$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtAX -c "SET client_min_messages = warning" \
		-c "DROP ROLE IF EXISTS pgc_addr_plain" \
		-c "CREATE ROLE pgc_addr_plain NOSUPERUSER" -c "SET ROLE pgc_addr_plain" \
		-c "SET pgcolumnar.objstore_s3_addressing = 'virtual'" \
		-c "SHOW pgcolumnar.objstore_s3_addressing" -c "RESET ROLE" \
		-c "DROP ROLE pgc_addr_plain" 2>&1 | head -1)" \
	"virtual"

# ALTER SYSTEM writes postgresql.auto.conf, which the server reads at start. It must
# refuse a bad value as SET does, and still write a good one.
alter_system() {  # alter_system <value> -> the ERROR line with its SQLSTATE, or what
	#                 pg_file_settings holds for the setting; the setting is RESET after.
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtAX -v VERBOSITY=verbose \
		-c "ALTER SYSTEM SET pgcolumnar.objstore_s3_addressing = '$1'" \
		-c "SELECT coalesce(string_agg(setting || coalesce(' ' || error, ''), ','), 'no row')
		      FROM pg_file_settings WHERE name = 'pgcolumnar.objstore_s3_addressing'" \
		-c "ALTER SYSTEM RESET pgcolumnar.objstore_s3_addressing" 2>&1 | head -1
}
check "ALTER SYSTEM refuses the typo 'virtaul'" "$(alter_system virtaul)" \
	'ERROR:  22023: invalid value for parameter "pgcolumnar.objstore_s3_addressing": "virtaul"'
check "ALTER SYSTEM still takes virtual" "$(alter_system virtual)" "virtual"

# A typo in postgresql.conf cannot be refused, because the server reads it at start.
# The server warns and uses path, which is what the module did with any such value.
conf_typo() {  # -> what SHOW says after a restart with the typo, and whether the log warned
	local conf="$PGC_PGDATA/postgresql.conf" show warned=silent before newlog
	pgc_pg "cp '$conf' '$conf.addr' && echo \"pgcolumnar.objstore_s3_addressing = 'virtaul'\" >> '$conf'"
	pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m fast -w" >/dev/null 2>&1
	before="$(wc -l < "$PGC_LOGFILE")"
	pgc_pg "pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1
	for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && break; sleep 0.5; done
	show="$(q 'SHOW pgcolumnar.objstore_s3_addressing')"
	newlog="$(tail -n +"$((before + 1))" "$PGC_LOGFILE")"
	grep -qF 'WARNING:  invalid value for parameter "pgcolumnar.objstore_s3_addressing": "virtaul"' \
		<<<"$newlog" && warned=warned
	pgc_pg "mv '$conf.addr' '$conf' && pg_ctl -D '$PGC_PGDATA' stop -m fast -w" >/dev/null 2>&1
	pgc_pg "pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1
	for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && break; sleep 0.5; done
	echo "${show:-no answer} $warned"
}
check "a typo in postgresql.conf draws a WARNING and the server uses path" "$(conf_typo)" \
	"path warned"

python3 -c 'import pyarrow' 2>/dev/null || pgc_skip pyarrow "pyarrow is required to write the fixture"
# Virtual-host needs bucket.endpoint to resolve; skip cleanly where it does not.
getent hosts pgc-bucket.s3.local >/dev/null 2>&1 || \
	pgc_skip vhost "pgc-bucket.s3.local does not resolve; add it to /etc/hosts (-> 127.0.0.1)"

S3_PORT="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
S3_LOG="$PGC_WORKDIR/s3.log"
SRV_PID=""
AKID="PGCTESTKEYID"; SECRET="pgctest-secret"; REGION="pgc-test-1"; BUCKET="pgc-bucket"

addr_teardown() { [ -n "$SRV_PID" ] && kill "$SRV_PID" 2>/dev/null; pgc_teardown; }
trap addr_teardown EXIT INT TERM

pg_restart_env() {
	pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m fast -w" >/dev/null 2>&1
	pgc_pg "$* pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1
	for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && return 0; sleep 0.5; done
	echo "FATAL: cluster did not restart"; exit 1
}
msg_of() {  # msg_of <sql> -> the ERROR message text
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtA -c "$1" 2>&1 | sed -n 's/^ERROR:  //p' | head -1
}
qset() {  # qset <sql...> -- run several -c statements, return the last line
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -Atq "$@" 2>/dev/null | tail -1
}
gets() { grep -oE "GET /[^ ]*" "$S3_LOG" | awk '{print $2}'; }
# lists <list-type=2|uploads> -> "<n> to /, <m> elsewhere": the request paths of the
# logged ListObjectsV2 or ListMultipartUploads calls. Under virtual-host addressing
# every one must go to the bucket root, "/" (#1783).
lists() {
	awk -v want="$1" '$1 == "GET" && ("&" $3 "&") ~ ("&" want "[=&]") {
		if ($2 == "/") root++; else other++ }
		END { printf "%d to /, %d elsewhere\n", root, other }' "$S3_LOG"
}

mkdir -p "$PGC_WORKDIR/$BUCKET"
python3 - "$PGC_WORKDIR/$BUCKET/vh.parquet" <<'PY'
import sys, pyarrow as pa, pyarrow.parquet as pq
pq.write_table(pa.table({"id": pa.array([1, 2, 3, 4], pa.int64())}), sys.argv[1])
PY
# A key a reader must URI-encode: a space, '+' and '='. The fixture decodes the request
# path once to find the file, and verifies SigV4 over the raw path, so a key sent with
# '+' for a space, or with '+'/'=' left bare, either misses the file or shows up in the
# request log below (#621).
ENCKEY="dir sp/a+b=c.parquet"
mkdir -p "$PGC_WORKDIR/$BUCKET/dir sp"
python3 - "$PGC_WORKDIR/$BUCKET/$ENCKEY" <<'PY'
import sys, pyarrow as pa, pyarrow.parquet as pq
pq.write_table(pa.table({"id": pa.array([5, 6, 7], pa.int64())}), sys.argv[1])
PY

# Two objects under one prefix, for the prefix and pattern reads (#1783).
mkdir -p "$PGC_WORKDIR/$BUCKET/pfx"
python3 - "$PGC_WORKDIR/$BUCKET/pfx" <<'PY'
import sys, pyarrow as pa, pyarrow.parquet as pq
pq.write_table(pa.table({"id": pa.array([10, 20], pa.int64())}), sys.argv[1] + "/a.parquet")
pq.write_table(pa.table({"id": pa.array([30], pa.int64())}), sys.argv[1] + "/b.parquet")
PY

python3 "$(dirname "${BASH_SOURCE[0]}")/objstore_http_server.py" \
	--dir "$PGC_WORKDIR" --port "$S3_PORT" --log "$S3_LOG" \
	--sigv4-key "$AKID" --sigv4-secret "$SECRET" --sigv4-region "$REGION" \
	--virtual-host-base s3.local > "$PGC_WORKDIR/s3_server.out" 2>&1 &
SRV_PID=$!
for _ in $(seq 1 50); do grep -q READY "$PGC_WORKDIR/s3_server.out" 2>/dev/null && break; sleep 0.1; done
check "premise: fixture up" "$(grep -c READY "$PGC_WORKDIR/s3_server.out" 2>/dev/null)" "1"

# ---- phase 1: an explicit endpoint (s3.local -> 127.0.0.1) ------------------
pg_restart_env "AWS_ENDPOINT_URL='http://s3.local:$S3_PORT'" \
	"AWS_ACCESS_KEY_ID='$AKID'" "AWS_SECRET_ACCESS_KEY='$SECRET'" "AWS_REGION='$REGION'"

RD="SELECT count(*), sum(id) FROM pgcolumnar.read_parquet"

# path-style s3:// (the default addressing) reads the object, bucket in the path
: > "$S3_LOG"
check "s3:// path-style read" "$(q "$RD('s3://$BUCKET/vh.parquet') AS t(id int8)" | tr '|' ' ')" "4 10"
check "path-style put the bucket in the request path" \
	"$([ "$(gets | grep -c '^/pgc-bucket/vh.parquet$')" -ge 1 ] && echo yes)" "yes"
: > "$S3_LOG"
check "a key with a space, '+' and '=' reads back (path-style)" \
	"$(q "$RD('s3://$BUCKET/$ENCKEY') AS t(id int8)" | tr '|' ' ')" "3 18"
check "and its path-style request path is the key URI-encoded once" \
	"$([ "$(gets | grep -c '^/pgc-bucket/dir%20sp/a%2Bb%3Dc.parquet$')" -ge 1 ] && echo yes)" "yes"

# gs:// round-trips through the interop API against the same overridden endpoint
: > "$S3_LOG"
check "gs:// read round-trips (scheme handled, HMAC creds reused)" \
	"$(q "$RD('gs://$BUCKET/vh.parquet') AS t(id int8)" | tr '|' ' ')" "4 10"
psql_run "CREATE TABLE gct (id int8) USING pgcolumnar; INSERT INTO gct VALUES (5),(6),(7);"
check "gs:// write round-trips" \
	"$(q "SELECT pgcolumnar.export_parquet('gct', 'gs://$BUCKET/out.parquet') > 0")" "t"
check "gs:// read-back of the written object" \
	"$(q "$RD('gs://$BUCKET/out.parquet') AS t(id int8)" | tr '|' ' ')" "3 18"

# ---- virtual-host addressing: the bucket moves into the hostname ------------
: > "$S3_LOG"
check "virtual-host read == path-style read (same object, different addressing)" \
	"$(qset -c "SET pgcolumnar.objstore_s3_addressing='virtual'" \
	        -c "$RD('s3://$BUCKET/vh.parquet') AS t(id int8)" | tr '|' ' ')" "4 10"
check "virtual-host put the KEY ALONE in the path (no bucket segment)" \
	"$([ "$(gets | grep -c '^/vh.parquet$')" -ge 1 ] && [ "$(gets | grep -c '^/pgc-bucket/vh.parquet$')" -eq 0 ] && echo yes)" "yes"
: > "$S3_LOG"
check "a key with a space, '+' and '=' reads back (virtual-host)" \
	"$(qset -c "SET pgcolumnar.objstore_s3_addressing='virtual'" \
	        -c "$RD('s3://$BUCKET/$ENCKEY') AS t(id int8)" | tr '|' ' ')" "3 18"
check "and its virtual-host request path is the key alone, URI-encoded once" \
	"$([ "$(gets | grep -c '^/dir%20sp/a%2Bb%3Dc.parquet$')" -ge 1 ] && echo yes)" "yes"
# A prefix or pattern read lists the bucket (ListObjectsV2). Under virtual-host the
# bucket is in the host name, so the LIST must go to the bucket root, "/". Sent to
# /pgc-bucket, S3 reads it as a GetObject of the key "pgc-bucket" and answers 404,
# and so does the fixture (#1783).
: > "$S3_LOG"
check "s3:// prefix read, path-style" \
	"$(q "$RD('s3://$BUCKET/pfx/') AS t(id int8)" | tr '|' ' ')" "3 60"
check "and its path-style LIST put the bucket in the request path" "$(lists list-type=2)" "0 to /, 1 elsewhere"
: > "$S3_LOG"
check "s3:// prefix read, virtual-host" \
	"$(qset -c "SET pgcolumnar.objstore_s3_addressing='virtual'" \
	        -c "$RD('s3://$BUCKET/pfx/') AS t(id int8)" | tr '|' ' ')" "3 60"
check "and its virtual-host LIST went to the bucket root" "$(lists list-type=2)" "1 to /, 0 elsewhere"
: > "$S3_LOG"
check "s3:// pattern read, virtual-host" \
	"$(qset -c "SET pgcolumnar.objstore_s3_addressing='virtual'" \
	        -c "$RD('s3://$BUCKET/pfx/*.parquet') AS t(id int8)" | tr '|' ' ')" "3 60"
check "and the pattern read's virtual-host LIST went to the bucket root" "$(lists list-type=2)" "1 to /, 0 elsewhere"

# A parallel export whose worker fails makes the dispatcher list the open multipart
# uploads under the prefix (ListMultipartUploads) and abort its own (#1743). The
# dispatcher runs in this session, so a SET reaches its listing; the workers keep
# path-style. Every part from number 2 on fails (__part_status__), and each worker
# writes more than one 256 KiB part, so the export fails in a worker.
psql_run "CREATE TABLE mp_big (id int8, pad text) USING pgcolumnar;
          INSERT INTO mp_big SELECT g, md5(g::text)||md5((g+1)::text)
                             FROM generate_series(1,60000) g;" >/dev/null
: > "$S3_LOG"
echo "500 2" > "$PGC_WORKDIR/__part_status__"
check "premise: the virtual-host export fails in a worker" \
	"$(msg_of "SET pgcolumnar.objstore_s3_addressing='virtual';
	           SELECT pgcolumnar.parallel_export_parquet('mp_big'::regclass, 's3://$BUCKET/mp', 1)" |
	   grep -c 'parallel_export_parquet worker 0 failed')" "1"
rm -f "$PGC_WORKDIR/__part_status__"
check "and its virtual-host upload cleanup listed the uploads at the bucket root" \
	"$(lists uploads)" "1 to /, 0 elsewhere"

# The listing is only the means: the cleanup must abort the upload left open. A worker
# terminated while its CreateMultipartUpload is unanswered (__uploads_delay__) never
# learns the upload id, so only the dispatcher's cleanup can abort that upload. Under
# virtual-host the abort is a DELETE of the key alone, ?uploadId=..., and the fixture
# then drops the upload from __open_uploads__. Before the fix the listing got a 404,
# the cleanup discarded it, and the upload stayed open (#1783).
OPEN="$PGC_WORKDIR/__open_uploads__"
mv_open() { grep -c "^$BUCKET/mv/part-0000\.parquet\$" "$OPEN" 2>/dev/null | tr -d ' '; }
mv_parts() { grep -cE "^PUT /$BUCKET/mv/part-0000\.parquet .*partNumber=" "$S3_LOG" | tr -d ' '; }
mv_aborts() { grep -cE "^DELETE /mv/part-0000\.parquet [^ ]*uploadId=" "$S3_LOG" | tr -d ' '; }
: > "$S3_LOG"
echo 20 > "$PGC_WORKDIR/__uploads_delay__"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
	-c "SET pgcolumnar.objstore_s3_addressing='virtual'" \
	-c "SELECT pgcolumnar.parallel_export_parquet('mp_big'::regclass, 's3://$BUCKET/mv', 1)" \
	> "$PGC_WORKDIR/mv.out" 2>&1 &
mv_pid=$!
for _ in $(seq 1 300); do [ "$(mv_open)" = 1 ] && break; sleep 0.1; done
check "premise: a worker's upload is open and its id unanswered when the worker is terminated" \
	"$(mv_open) open, $(mv_parts) parts" "1 open, 0 parts"
q "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
   WHERE backend_type = 'pgcolumnar parallel_export worker'" >/dev/null
wait "$mv_pid" 2>/dev/null || true
rm -f "$PGC_WORKDIR/__uploads_delay__"
check "and the virtual-host upload cleanup aborted the upload the worker left open" \
	"$(mv_open) open, $(mv_aborts) aborted by DELETE /mv/part-0000.parquet?uploadId=" \
	"0 open, 1 aborted by DELETE /mv/part-0000.parquet?uploadId="

# removal proof of the addressing switch: path-style (default) keeps the bucket
: > "$S3_LOG"
check "removal proof: with addressing=path the bucket is back in the path" \
	"$(qset -c "SET pgcolumnar.objstore_s3_addressing='path'" \
	        -c "$RD('s3://$BUCKET/vh.parquet') AS t(id int8)" | tr '|' ' ')" "4 10"
check "and the request path carried the bucket again" \
	"$([ "$(gets | grep -c '^/pgc-bucket/vh.parquet$')" -ge 1 ] && echo yes)" "yes"

# ---- phase 2: NO endpoint -> gs:// has a default; s3:// derives one from the
# region (#2123), here pgc-test-1, which the allow-list then refuses by name ---
pg_restart_env "AWS_ACCESS_KEY_ID='$AKID'" "AWS_SECRET_ACCESS_KEY='$SECRET'" "AWS_REGION='$REGION'"
check "s3:// with a region and no endpoint goes to s3.<region>.amazonaws.com (the allow-list refuses that host by name)" \
	"$(msg_of "$RD('s3://$BUCKET/vh.parquet') AS t(id int8)" | grep -c 'endpoint "s3.pgc-test-1.amazonaws.com:443" is not in pgcolumnar.objstore_allowed_endpoints')" "1"
# The default is storage.googleapis.com, and this cluster's allow-list holds only
# s3.local, so the read must be refused by the allow-list naming that host, before any
# connection. The old check only wanted the message NOT to name AWS_ENDPOINT_URL, which
# a mistyped default, any other error, or a crash (no message at all) also satisfied.
check "gs:// with no endpoint goes to storage.googleapis.com (the allow-list refuses that host by name)" \
	"$(msg_of "$RD('gs://$BUCKET/vh.parquet') AS t(id int8)" | grep -c 'endpoint "storage.googleapis.com:443" is not in pgcolumnar.objstore_allowed_endpoints')" "1"

pgc_summary
