#!/usr/bin/env bash
#
# pgColumnar objstore: web identity credentials renewed at signing time
# (#2123 Part 3).
#
# Part 2 resolved credentials once per object. Here they are checked before
# every signed request, so a read or a write that outlives its credentials
# renews them partway through. The design was agreed on #2123 (12-06):
#
#   - Inside the 10-minute margin, a request first tries to renew. A failed
#     renewal before the real expiry warns and signs with the current
#     credentials, trying again no sooner than 30 seconds later. At or past the
#     real expiry, renewal is mandatory, and a failure is the error STS raised
#     (28000 for a refusal, 08006 when it cannot be reached).
#   - A request that has started is never re-signed, and the cached signing key
#     is dropped when the secret changes.
#   - A multipart abort signs with the current credentials and never renews.
#   - A handle keeps the allow_ambient answer from when it was opened.
#
# The STS stub issues a new credential on every call and writes it, with its
# real expiry, to a file the S3 fixture reads. The S3 fixture refuses a key
# past its expiry with 403 ExpiredToken, logs which key signed each request,
# and sleeps before each answer so a read outlasts a credential.
#
# Usage:  test/objstore_sts_renewal.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
export PGC_EXTRA_CONF="pgcolumnar.objstore_allowed_endpoints='127.0.0.1'"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

MODDIR="$("$PGC_PG_CONFIG" --pkglibdir)"
[ -f "$MODDIR/pgcolumnar_objstore.so" ] \
	|| pgc_skip objstore "the object-store module is not installed"
command -v openssl >/dev/null || pgc_skip openssl "openssl CLI is required to generate the fixture PKI"

HERE="$(dirname "${BASH_SOURCE[0]}")"
BUCKET="pgc-bucket"
PIDS=""
sr_teardown() { for p in $PIDS; do kill "$p" 2>/dev/null; done; pgc_teardown; }
trap sr_teardown EXIT INT TERM

STS_AKID="ASIARENEW"
STS_SECRET="sts-renew-secret"
STS_TOKEN="pgc-sts-renew-SENTINEL-2123"
WEBID="pgc-webid-renew-SENTINEL-2123-$$"
ROLE_ENV="arn:aws:iam::123456789012:role/pgc-env"
NROWS=400000

# ---- PKI: one CA, one leaf for 127.0.0.1 ------------------------------------
PKI="$PGC_WORKDIR/pki"
mkdir -p "$PKI"
openssl genrsa -out "$PKI/ca.key" 2048 2>/dev/null
openssl req -x509 -new -key "$PKI/ca.key" -subj "/CN=pgc-test-sts-ca" -days 30 -out "$PKI/ca.pem" 2>/dev/null
openssl genrsa -out "$PKI/sts.key" 2048 2>/dev/null
openssl req -new -key "$PKI/sts.key" -subj "/CN=127.0.0.1" -out "$PKI/sts.csr" 2>/dev/null
printf 'subjectAltName=IP:127.0.0.1,DNS:localhost\n' > "$PKI/sts.ext"
openssl x509 -req -in "$PKI/sts.csr" -CA "$PKI/ca.pem" -CAkey "$PKI/ca.key" -CAcreateserial \
	-days 30 -extfile "$PKI/sts.ext" -out "$PKI/sts.pem" 2>/dev/null
chmod 644 "$PKI"/*

mkdir -p "$PGC_WORKDIR/s3data/$BUCKET/web"
chmod -R 777 "$PGC_WORKDIR/s3data"
TOKFILE="$PGC_WORKDIR/webid.token"
printf '%s\n' "$WEBID" > "$TOKFILE"
chmod 644 "$TOKFILE"

# start_s3 NAME DELAY_MS [ARGS...] -> an S3 fixture whose accepted keys are the
# file $PGC_WORKDIR/creds_NAME, which the STS stub of the same NAME appends to.
# S3_NAME holds its endpoint; its key log is $PGC_WORKDIR/keys_NAME.
start_s3() {
	local port name="$1" delay="$2"; shift 2
	: > "$PGC_WORKDIR/creds_$name"; : > "$PGC_WORKDIR/keys_$name"
	chmod 666 "$PGC_WORKDIR/creds_$name" "$PGC_WORKDIR/keys_$name"
	port="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
	python3 "$HERE/objstore_http_server.py" --dir "$PGC_WORKDIR/s3data" --port "$port" \
		--log "$PGC_WORKDIR/s3_$name.log" --sigv4-region us-east-1 \
		--sigv4-creds-file "$PGC_WORKDIR/creds_$name" --keylog "$PGC_WORKDIR/keys_$name" \
		--delay-ms "$delay" "$@" > "$PGC_WORKDIR/s3_$name.out" 2>&1 &
	PIDS="$PIDS $!"
	pgc_await_ready "$PGC_WORKDIR/s3_$name.out" "$!" "S3 fixture $name on port $port"
	printf -v "S3_$name" '%s' "http://127.0.0.1:$port"
}
# start_sts NAME FLAGS... -> an STS stub issuing a new credential per call into
# creds_NAME. STS_NAME holds its URL; its request log is sts_NAME.log.
start_sts() {
	local port name="$1"; shift
	port="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
	python3 "$HERE/sts_stub_server.py" --port "$port" --log "$PGC_WORKDIR/sts_$name.log" \
		--tls-cert "$PKI/sts.pem" --tls-key "$PKI/sts.key" --akid "$STS_AKID" \
		--secret "$STS_SECRET" --token "$STS_TOKEN" --creds-file "$PGC_WORKDIR/creds_$name" \
		"$@" > "$PGC_WORKDIR/sts_$name.out" 2>&1 &
	PIDS="$PIDS $!"
	pgc_await_ready "$PGC_WORKDIR/sts_$name.out" "$!" "STS stub $name on port $port"
	: > "$PGC_WORKDIR/sts_$name.log"
	printf -v "STS_$name" '%s' "https://127.0.0.1:$port"
}
calls() { local n; n="$(grep -c . "$PGC_WORKDIR/sts_$1.log" 2>/dev/null)"; echo "${n:-0}"; }
reqs() { local n; n="$(grep -c . "$PGC_WORKDIR/keys_$1" 2>/dev/null)"; echo "${n:-0}"; }
# keys NAME -> the distinct keys that signed requests, in first-use order
keys() { cut -f1 "$PGC_WORKDIR/keys_$1" | awk '!s[$0]++' | tr '\n' ',' | sed 's/,$//'; }

pg_restart_env() {
	pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m fast -w" >/dev/null 2>&1
	pgc_pg "unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_ENDPOINT_URL AWS_REGION AWS_DEFAULT_REGION AWS_PROFILE AWS_SHARED_CREDENTIALS_FILE AWS_CONFIG_FILE AWS_WEB_IDENTITY_TOKEN_FILE AWS_ROLE_ARN AWS_ROLE_SESSION_NAME AWS_STS_ENDPOINT SSL_CERT_FILE; $* pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1
	for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && return 0; sleep 0.5; done
	echo "FATAL: cluster did not come back after env restart"; exit 1
}
# webid S3_URL STS_URL [VAR=VALUE...] -> restart with web identity in the environment
webid() {
	local s3="$1" sts="$2"; shift 2
	pg_restart_env "SSL_CERT_FILE='$PKI/ca.pem' AWS_ENDPOINT_URL='$s3' AWS_REGION=us-east-1 AWS_WEB_IDENTITY_TOKEN_FILE='$TOKFILE' AWS_ROLE_ARN='$ROLE_ENV' AWS_STS_ENDPOINT='$sts' $*"
}
res() {
	local out st
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtA 2>&1 <<SQLEOF
\\set VERBOSITY verbose
$1;
SQLEOF
)"
	printf '%s\n' "$out" > "$PGC_WORKDIR/last.err"
	st="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): \(.*\)/\1 \2/p' <<<"$out" | head -1)"
	if [ -n "$st" ]; then echo "$st"; else echo "rows=$(tail -1 <<<"$out")"; fi
}
state() { cut -d' ' -f1 <<<"$1"; }
RP="SELECT count(*) FROM pgcolumnar.read_parquet('s3://$BUCKET/web/x.parquet') AS t(id int, v text)"

pg_restart_env
CRASHES_BEFORE="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
CRASHES_BEFORE="${CRASHES_BEFORE:-0}"
q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
q "CREATE TABLE sr_src (id int, v text) USING pgcolumnar;
   INSERT INTO sr_src SELECT g, md5(g::text) FROM generate_series(1, $NROWS) g;
   SELECT pgcolumnar.export_parquet('sr_src', '$PGC_WORKDIR/s3data/$BUCKET/web/x.parquet');" >/dev/null
check "premise: the cluster wrote the object the S3 fixture serves" \
	"$(q "SELECT count(*) FROM pgcolumnar.read_parquet('$PGC_WORKDIR/s3data/$BUCKET/web/x.parquet') AS t(id int, v text)")" "$NROWS"

# ---- the request count a read makes, with no delay ---------------------------
start_s3 base 0
start_sts base
webid "$S3_base" "$STS_base"
r="$(res "$RP")"
NREQ="$(reqs base)"
echo "note: one read of the object is $NREQ signed requests"
check "premise: a read of the object signs at least 4 requests with one credential" \
	"$r $([ "$NREQ" -ge 4 ] && echo 'at least 4' || echo "$NREQ") keys=$(keys base | tr ',' '\n' | grep -c .) sts=$(calls base)" \
	"rows=$NROWS at least 4 keys=1 sts=1"

# ---- renewed mid-object -------------------------------------------------------
# The first credential's margin crosses 2 s after it is issued, and the S3
# fixture accepts it for 1 s past that. Each request takes 500 ms, so the read
# outlasts the crossing by several requests.
start_s3 renew 500
start_sts renew --expires-in 602 --stop-after 3 --later-expires-in 3600
webid "$S3_renew" "$STS_renew"
r="$(res "$RP")"
check "a read that outlasts its credential renews it partway through, and every request signs with an accepted key" \
	"$r sts=$(calls renew) keys=$(keys renew)" "rows=$NROWS sts=2 keys=${STS_AKID}1,${STS_AKID}2"

# ---- the token file is read again at renewal -------------------------------
start_s3 rot 500
start_sts rot --expires-in 602 --stop-after 3 --later-expires-in 3600
webid "$S3_rot" "$STS_rot"
# rewrite the token file once the first STS call has been made
( for _ in $(seq 1 100); do [ "$(calls rot)" -ge 1 ] && break; sleep 0.1; done
  printf '%s\n' "$WEBID-rotated" > "$TOKFILE" ) &
ROT_PID=$!
r="$(res "$RP")"
wait "$ROT_PID"
check "a token rotated during a read is the one the renewal sends" \
	"$r $(python3 -c 'import json,sys; print(",".join("rotated" if l.get("WebIdentityToken","").endswith("-rotated") else "first" for l in map(json.loads, open(sys.argv[1]))))' "$PGC_WORKDIR/sts_rot.log")" \
	"rows=$NROWS first,rotated"
printf '%s\n' "$WEBID" > "$TOKFILE"

# ---- a failed renewal before the real expiry: warn and keep signing -----------
start_s3 adv 500
start_sts adv --expires-in 602 --stop-after 602 --fail-after 1
webid "$S3_adv" "$STS_adv"
r="$(res "$RP")"
check "a renewal that fails while the credential is still valid warns, keeps signing with it, and does not retry within 30 s" \
	"$r warnings=$(grep -c '^WARNING: .*AccessDenied' "$PGC_WORKDIR/last.err") sts=$(calls adv) keys=$(keys adv)" \
	"rows=$NROWS warnings=1 sts=2 keys=${STS_AKID}1"

# ---- a failed renewal at the real expiry is a refusal -------------------------
# The credential is issued already inside the margin, so only the mandatory
# renewal at its real expiry, 4 s in, asks STS again; it fails.
start_s3 mand 500
start_sts mand --expires-in 4 --stop-after 4 --fail-after 1
webid "$S3_mand" "$STS_mand"
r="$(res "$RP")"
check "a renewal that fails at the real expiry refuses the read with the STS code, after its first requests (28000)" \
	"$(state "$r") $(grep -c '^ERROR:.*AccessDenied' "$PGC_WORKDIR/last.err") sts=$(calls mand) $([ "$(reqs mand)" -ge 4 ] && echo 'read first' || echo "only $(reqs mand) requests first")" \
	"28000 1 sts=2 read first"

# ---- a renewal at the real expiry that cannot reach STS -------------------------
# As above, but STS is stopped after its first reply, so the mandatory renewal
# cannot connect. The request fails with what STS raised, a connection failure
# (08006), not 28000 (#2427 second review, N3).
start_s3 mandgone 500
start_sts mandgone --expires-in 4 --stop-after 3600
webid "$S3_mandgone" "$STS_mandgone"
STS_MG_PID="${PIDS##* }"
( for _ in $(seq 1 100); do [ "$(calls mandgone)" -ge 1 ] && break; sleep 0.1; done
  kill "$STS_MG_PID" 2>/dev/null ) &
MG_PID=$!
r="$(res "$RP")"
wait "$MG_PID"
check "a renewal at the real expiry that cannot reach STS refuses the read with a connection failure, after its first requests (08006)" \
	"$(state "$r") sts=$(calls mandgone) $([ "$(reqs mandgone)" -ge 4 ] && echo 'read first' || echo "only $(reqs mandgone) requests first")" \
	"08006 sts=1 read first"

# ---- static keys never ask STS --------------------------------------------------
start_s3 stat 500
printf 'ENVSTATICKEY\tenvstaticsecret\t\t%s\n' "$(( $(date +%s) + 3600 ))" > "$PGC_WORKDIR/creds_stat"
start_sts stat
webid "$S3_stat" "$STS_stat" "AWS_ACCESS_KEY_ID=ENVSTATICKEY AWS_SECRET_ACCESS_KEY=envstaticsecret"
r="$(res "$RP")"
check "control: a slow read with static keys asks STS nothing" \
	"$r sts=$(calls stat) keys=$(keys stat)" "rows=$NROWS sts=0 keys=ENVSTATICKEY"

# ---- an expiry already past is used once, not renewed on every request -------------
# STS answers with an Expiration a minute ago, as a clock behind ours would. The S3
# fixture accepts the key for an hour, so the read can finish. The credential counts
# as having no usable expiry: it signs the read, and the handle asks STS again no
# sooner than 30 s later, which the read does not reach.
start_s3 past 500
start_sts past --expires-in -60 --stop-after 3600
webid "$S3_past" "$STS_past"
r="$(res "$RP")"
check "a credential STS issues already past its expiry signs the read, and STS is not asked again for each request" \
	"$r sts=$(calls past) keys=$(keys past)" "rows=$NROWS sts=1 keys=${STS_AKID}1"

# ---- an expiry thousands of years away is capped at 12 hours -------------------------
# STS's own maximum session is 12 hours, so a later Expiration is not trusted. The
# credential's lifetime is read from the DEBUG1 message that names it.
start_s3 cap 0
start_sts cap --expires-in 249000000000 --stop-after 3600
webid "$S3_cap" "$STS_cap"
r="$(res "SET client_min_messages = debug1; $RP")"
life="$(sed -n 's/.*web identity credentials for role .* expire in \([0-9]*\) s.*/\1/p' "$PGC_WORKDIR/last.err" | head -1)"
check "a credential STS says expires thousands of years away is trusted for at most 12 hours" \
	"$( [ -n "$life" ] && [ "$life" -ge 43100 ] && [ "$life" -le 43200 ] && echo 'at most 12 hours' || echo "lifetime ${life:-not reported}") sts=$(calls cap)" \
	"at most 12 hours sts=1"

# ---- an abort never renews -------------------------------------------------------
# A multipart export's first part is held 9 s by the fixture, and the export is
# cancelled at 8 s. The credential's margin crosses 4 s after it is issued, so
# the abort's DELETE comes after the crossing; the check reports that, from the
# DELETE's arrival and the credential's issue time in the fixture's logs. The
# DELETE signs with the first key and asks STS nothing.
start_s3 abort 0
start_sts abort --expires-in 604 --stop-after 604
webid "$S3_abort" "$STS_abort"
echo 9 > "$PGC_WORKDIR/s3data/__part_delay__"
r="$(res "SET pgcolumnar.objstore_part_size = 1048576; SET statement_timeout = '8s'; SELECT pgcolumnar.export_parquet('sr_src', 's3://$BUCKET/out/abort.parquet')")"
sleep 10
rm -f "$PGC_WORKDIR/s3data/__part_delay__"
late="$(awk -F'\t' 'NR==FNR { if (FNR == 1) issued = $4 - 604; next } END { if ($2 - issued > 4) print "after the crossing"; else print "before the crossing" }' "$PGC_WORKDIR/creds_abort" "$PGC_WORKDIR/keys_abort")"
check "a cancelled export's abort signs with the current credential past the margin and asks STS nothing" \
	"$(state "$r") $late sts=$(calls abort) keys=$(keys abort) open=$(cat "$PGC_WORKDIR/s3data/__open_uploads__" 2>/dev/null | grep -c .) delete=$(grep -c '^DELETE ' "$PGC_WORKDIR/s3_abort.log")" \
	"57014 after the crossing sts=1 keys=${STS_AKID}1 open=0 delete=1"

# ---- an abort before the upload id arrives never renews either -------------------
# The fixture creates the upload at once and holds its answer 9 s, so the export
# is cancelled at 8 s with no upload id. Its cleanup lists the open uploads and
# aborts them through handles it opens then. Those resolve after the crossing,
# and must use the cached credential, not ask STS.
start_s3 unans 0
start_sts unans --expires-in 604 --stop-after 604
webid "$S3_unans" "$STS_unans"
echo 9 > "$PGC_WORKDIR/s3data/__uploads_delay__"
r="$(res "SET pgcolumnar.objstore_part_size = 1048576; SET statement_timeout = '8s'; SELECT pgcolumnar.export_parquet('sr_src', 's3://$BUCKET/out/unans.parquet')")"
sleep 10
rm -f "$PGC_WORKDIR/s3data/__uploads_delay__"
late="$(awk -F'\t' 'NR==FNR { if (FNR == 1) issued = $4 - 604; next } END { if ($2 - issued > 4) print "after the crossing"; else print "before the crossing" }' "$PGC_WORKDIR/creds_unans" "$PGC_WORKDIR/keys_unans")"
check "an export cancelled before its upload id arrives cleans up with the cached credential past the margin and asks STS nothing" \
	"$(state "$r") $late sts=$(calls unans) keys=$(keys unans) open=$(cat "$PGC_WORKDIR/s3data/__open_uploads__" 2>/dev/null | grep -c .) delete=$(grep -c '^DELETE ' "$PGC_WORKDIR/s3_unans.log")" \
	"57014 after the crossing sts=1 keys=${STS_AKID}1 open=0 delete=1"

# ---- a multipart export renews partway through ---------------------------------
# Each part is held 1 s, so the export outlasts the first credential's crossing.
start_s3 mp 0
start_sts mp --expires-in 602 --stop-after 3 --later-expires-in 3600
webid "$S3_mp" "$STS_mp"
echo 1 > "$PGC_WORKDIR/s3data/__part_delay__"
r="$(res "SET pgcolumnar.objstore_part_size = 1048576; SELECT pgcolumnar.export_parquet('sr_src', 's3://$BUCKET/out/mp.parquet')")"
rm -f "$PGC_WORKDIR/s3data/__part_delay__"
check "a multipart export that outlasts its credential renews it between parts, and the object is whole" \
	"$(case "$r" in rows=*) echo ok ;; *) echo "$r" ;; esac) sts=$(calls mp) keys=$(keys mp) parts=$([ "$(grep -c 'partNumber=' "$PGC_WORKDIR/s3_mp.log")" -ge 4 ] && echo 'at least 4' || grep -c 'partNumber=' "$PGC_WORKDIR/s3_mp.log") $(q "SELECT count(*) FROM pgcolumnar.read_parquet('$PGC_WORKDIR/s3data/$BUCKET/out/mp.parquet') AS t(id int, v text)")" \
	"ok sts=2 keys=${STS_AKID}1,${STS_AKID}2 parts=at least 4 $NROWS"

# ---- a handle keeps the allow_ambient answer it opened with (P3) ------------------
# A superuser opens a cursor on a foreign table with no keys, so web identity is
# used. After the margin crosses, the session becomes alice, whose mapping may
# not use the server's identity. The renewal on the next FETCH must not ask
# again: it renews for the role the handle opened with.
start_s3 curs 500
start_sts curs --expires-in 606 --stop-after 8 --later-expires-in 3600
webid "$S3_curs" "$STS_curs"
q "DROP SERVER IF EXISTS srs CASCADE; DROP ROLE IF EXISTS alice;
   CREATE ROLE alice LOGIN;
   CREATE SERVER srs FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS (endpoint '$S3_curs', region 'us-east-1');
   CREATE USER MAPPING FOR PUBLIC SERVER srs;
   CREATE FOREIGN TABLE srft (id int, v text) SERVER srs OPTIONS (path 's3://$BUCKET/web/x.parquet');
   GRANT SELECT ON srft TO alice; GRANT USAGE ON FOREIGN SERVER srs TO alice;
   GRANT pg_read_server_files TO alice;" >/dev/null
check "premise: alice, with pg_read_server_files, may not use the server's identity on her own (28000)" \
	"$(state "$(res "SET ROLE alice; SELECT count(*) FROM srft")")" "28000"
: > "$PGC_WORKDIR/keys_curs"; : > "$PGC_WORKDIR/sts_curs.log"
out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA 2>&1 <<SQLEOF
\\set VERBOSITY verbose
BEGIN;
DECLARE c CURSOR FOR SELECT id FROM srft;
FETCH 1 FROM c;
SELECT 'slept' FROM pg_sleep(5);
SET LOCAL ROLE alice;
FETCH ALL FROM c;
COMMIT;
SQLEOF
)"
printf '%s\n' "$out" > "$PGC_WORKDIR/last.err"
check "a cursor's handle renews for the role it opened with after SET ROLE, and its FETCHes complete" \
	"$(grep -c '^ERROR' <<<"$out") $(grep -cE '^[0-9]+$' <<<"$out") sts=$(calls curs) keys=$(keys curs)" \
	"0 $NROWS sts=2 keys=${STS_AKID}1,${STS_AKID}2"
# The cursor's renewal was for the role it opened with, so it gave alice nothing:
# once the cursor is closed, her own read is still refused, before any STS call.
: > "$PGC_WORKDIR/sts_curs.log"
check "after the cursor closes, alice's own read is still refused, with no STS call (28000)" \
	"$(state "$(res "SET ROLE alice; SELECT count(*) FROM srft")") sts=$(calls curs)" "28000 sts=0"

# ---- a cancel during an advisory renewal is not swallowed -----------------------
# STS answers the first call, then stalls 30 s. The margin crosses 2 s in, so
# the renewal waits on STS when the 6 s statement_timeout fires. The cancel must
# end the read with 57014, and the STS handle must not outlive the statement.
start_s3 tmo 500
start_sts tmo --expires-in 602 --stop-after 3600 --stall 30 --stall-after 1
webid "$S3_tmo" "$STS_tmo"
t0=$SECONDS
r="$(res "SET statement_timeout = '6s'; $RP")"
check "a statement_timeout during an advisory renewal ends the read with 57014, and leaks no handle" \
	"$(state "$r") $([ $((SECONDS - t0)) -le 12 ] && echo 'within 12 s' || echo "$((SECONDS - t0)) s") leaked=$(grep -c 'leaked to commit' "$PGC_WORKDIR/last.err")" \
	"57014 within 12 s leaked=0"

# ---- an advisory renewal that cannot connect frees its handle -------------------
# The STS stub is stopped after its first answer, so the renewal fails to
# connect (class 08). That is downgraded to a WARNING, and the read goes on. The
# connection's handle is freed with the error, not leaked to commit.
start_s3 gone 500
start_sts gone --expires-in 602 --stop-after 3600
webid "$S3_gone" "$STS_gone"
STS_GONE_PID="${PIDS##* }"
( for _ in $(seq 1 100); do [ "$(calls gone)" -ge 1 ] && break; sleep 0.1; done
  kill "$STS_GONE_PID" 2>/dev/null ) &
GONE_PID=$!
r="$(res "$RP")"
wait "$GONE_PID"
check "an advisory renewal that cannot reach STS warns, the read completes, and its handle is not leaked" \
	"$r warnings=$(grep -c '^WARNING: .*could not renew' "$PGC_WORKDIR/last.err") leaked=$(grep -c 'leaked to commit' "$PGC_WORKDIR/last.err")" \
	"rows=$NROWS warnings=1 leaked=0"

# ---- an advisory renewal whose reply is over the size limit warns ---------------
# The first reply is valid and expires in 602 s; every later one carries 70000 bytes
# of padding, past the 64 KB cap. sql-reference promises an oversized reply is a
# warning before the real expiry, so the read completes with the first credential
# (#2427 review B1).
start_s3 big 500
start_sts big --expires-in 602 --stop-after 602 --oversize 70000 --oversize-after 1
webid "$S3_big" "$STS_big"
r="$(res "$RP")"
check "a renewal whose reply is over the size limit warns, and the read completes with the credential it has" \
	"$r warnings=$(grep -c '^WARNING: .*could not renew' "$PGC_WORKDIR/last.err") sts=$(calls big) keys=$(keys big)" \
	"rows=$NROWS warnings=1 sts=2 keys=${STS_AKID}1"

# ---- an advisory failure is tried again after 30 s ----------------------------
# Each request takes 2.5 s, so the read lasts well past 30 s. The margin crosses
# 2 s in. STS refuses every call after the first: the first renewal warns, and
# the second, 30 s later, warns again.
start_s3 retry 2500
start_sts retry --expires-in 602 --stop-after 602 --fail-after 1
webid "$S3_retry" "$STS_retry"
r="$(res "$RP")"
check "a renewal that fails while the credential is valid is tried again after 30 s, and warns again" \
	"$r warnings=$(grep -c '^WARNING: .*AccessDenied' "$PGC_WORKDIR/last.err") sts=$(calls retry)" \
	"rows=$NROWS warnings=2 sts=3"

# ---- a credential renewed inside the margin waits 30 s before the next try -------
# Every credential STS issues expires 4 s later, so each is born inside the
# margin. Each must be renewed at its expiry, and not on every request between.
start_s3 short 500
start_sts short --expires-in 4 --stop-after 4
webid "$S3_short" "$STS_short"
r="$(res "$RP")"
check "a renewal that returns a credential inside the margin is not tried again before that credential expires" \
	"$r $([ "$(calls short)" -le 4 ] && echo 'at most 4 STS calls' || echo "sts=$(calls short)")" \
	"rows=$NROWS at most 4 STS calls"

# ---- the cancelled export's abort past the real expiry -------------------------
# The credential is born inside the margin, so it is never cached, and the
# abort comes after its real expiry. The S3 fixture accepts it for an hour.
# The DELETE must still sign with it, not ask STS.
start_s3 abp 0
start_sts abp --expires-in 4 --stop-after 3600
webid "$S3_abp" "$STS_abp"
echo 9 > "$PGC_WORKDIR/s3data/__part_delay__"
r="$(res "SET pgcolumnar.objstore_part_size = 1048576; SET statement_timeout = '8s'; SELECT pgcolumnar.export_parquet('sr_src', 's3://$BUCKET/out/abp.parquet')")"
sleep 10
rm -f "$PGC_WORKDIR/s3data/__part_delay__"
check "a cancelled export's abort after the real expiry of an uncached credential signs with it and asks STS nothing" \
	"$(state "$r") sts=$(calls abp) keys=$(keys abp) delete=$(grep -c '^DELETE ' "$PGC_WORKDIR/s3_abp.log")" \
	"57014 sts=1 keys=${STS_AKID}1 delete=1"

# ---- cleanup before the upload id, with an uncached credential ------------------
# As the unanswered arm, but the credential is born inside the margin, so it is
# never cached. The listing and the abort must use the sink's own credential.
start_s3 unc 0
start_sts unc --expires-in 30 --stop-after 3600
webid "$S3_unc" "$STS_unc"
echo 9 > "$PGC_WORKDIR/s3data/__uploads_delay__"
r="$(res "SET pgcolumnar.objstore_part_size = 1048576; SET statement_timeout = '8s'; SELECT pgcolumnar.export_parquet('sr_src', 's3://$BUCKET/out/unc.parquet')")"
sleep 10
rm -f "$PGC_WORKDIR/s3data/__uploads_delay__"
check "an export cancelled before its upload id cleans up with the sink's own uncached credential and asks STS nothing" \
	"$(state "$r") sts=$(calls unc) keys=$(keys unc) open=$(cat "$PGC_WORKDIR/s3data/__open_uploads__" 2>/dev/null | grep -c .) delete=$(grep -c '^DELETE ' "$PGC_WORKDIR/s3_unc.log")" \
	"57014 sts=1 keys=${STS_AKID}1 open=0 delete=1"

# ---- that cleanup is bounded even when STS stalls ------------------------------
# STS stalls 40 s after its first call. The cleanup runs with interrupts held,
# so if it asked STS, the statement would last about 48 s.
start_s3 stl 0
start_sts stl --expires-in 30 --stop-after 3600 --stall 40 --stall-after 1
webid "$S3_stl" "$STS_stl"
echo 9 > "$PGC_WORKDIR/s3data/__uploads_delay__"
t0=$SECONDS
r="$(res "SET pgcolumnar.objstore_part_size = 1048576; SET statement_timeout = '8s'; SELECT pgcolumnar.export_parquet('sr_src', 's3://$BUCKET/out/stl.parquet')")"
el=$((SECONDS - t0))
sleep 3
rm -f "$PGC_WORKDIR/s3data/__uploads_delay__"
check "with STS stalled, that cleanup ends within 8 s plus its own 10 s bound, and removes the upload" \
	"$(state "$r") $([ "$el" -le 20 ] && echo 'within 20 s' || echo "$el s") sts=$(calls stl) open=$(cat "$PGC_WORKDIR/s3data/__open_uploads__" 2>/dev/null | grep -c .)" \
	"57014 within 20 s sts=1 open=0"

# ---- renewal comes back on after a cleanup -------------------------------------
# One session: an export cancelled before its upload id, then a read once the
# margin has crossed. The read must renew, so the cleanup's no-renewal state
# must not outlive it.
start_s3 depth 0
start_sts depth --expires-in 604 --stop-after 3600 --later-expires-in 3600
webid "$S3_depth" "$STS_depth"
echo 9 > "$PGC_WORKDIR/s3data/__uploads_delay__"
out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA 2>&1 <<SQLEOF
SET pgcolumnar.objstore_part_size = 1048576;
SET statement_timeout = '8s';
SELECT pgcolumnar.export_parquet('sr_src', 's3://$BUCKET/out/depth.parquet');
RESET statement_timeout;
SELECT pg_sleep(3);
$RP;
SQLEOF
)"
rm -f "$PGC_WORKDIR/s3data/__uploads_delay__"
check "a read after a cancelled export's cleanup, in the same session, renews its credential" \
	"$(grep -c 'canceling statement' <<<"$out") $(tail -1 <<<"$out") sts=$(calls depth)" \
	"1 $NROWS sts=2"

# ---- a backend terminated mid-upload aborts it at exit, without STS ------------
# The first part is held 9 s. The backend is terminated 6 s in, after the
# margin crossed; its exit-time cleanup must sign the DELETE with the current
# credential.
start_s3 term 0
start_sts term --expires-in 604 --stop-after 3600
webid "$S3_term" "$STS_term"
echo 9 > "$PGC_WORKDIR/s3data/__part_delay__"
( env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA \
	-c "SET application_name = 'sr_term'" -c "SET pgcolumnar.objstore_part_size = 1048576" \
	-c "SELECT pgcolumnar.export_parquet('sr_src', 's3://$BUCKET/out/term.parquet')" > "$PGC_WORKDIR/term.out" 2>&1 ) &
TERM_PID=$!
sleep 6
killed="$(q "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = 'sr_term'")"
wait "$TERM_PID"
sleep 5
rm -f "$PGC_WORKDIR/s3data/__part_delay__"
check "a backend terminated mid-upload aborts the upload at exit with the current credential and asks STS nothing" \
	"killed=$killed sts=$(calls term) keys=$(keys term) open=$(cat "$PGC_WORKDIR/s3data/__open_uploads__" 2>/dev/null | grep -c .) delete=$(grep -c '^DELETE ' "$PGC_WORKDIR/s3_term.log")" \
	"killed=1 sts=1 keys=${STS_AKID}1 open=0 delete=1"

# ---- a parallel export calls STS once per backend ----------------------------
# Each worker is a backend of its own, with its own cache, so each calls STS
# once. The dispatcher calls it once too. The check reports the files written,
# one per worker that ran, against the STS calls.
start_s3 par 0
start_sts par --expires-in 3600 --stop-after 3600
webid "$S3_par" "$STS_par"
r="$(res "SELECT pgcolumnar.parallel_export_parquet('sr_src', 's3://$BUCKET/out/par', 4)")"
files="$(ls "$PGC_WORKDIR/s3data/$BUCKET/out/par" 2>/dev/null | grep -c '\.parquet$')"
check "a parallel export calls STS once in the dispatcher and once in each worker" \
	"$r $([ "$(calls par)" = "$((files + 1))" ] && echo 'one call per backend' || echo "sts=$(calls par) files=$files")" \
	"rows=$NROWS one call per backend"

# ---- a cancelled parallel export's upload listing asks STS nothing --------------
# The credential is born inside the margin, so no backend caches it. Each
# worker's PUT is held 30 s, and the export is cancelled at 7 s. Every backend
# has asked STS by 5 s. The dispatcher then deletes each worker's output, one
# handle and so one STS call per DELETE, and lists the open uploads. The
# listing is cleanup, so it may not ask STS: with nothing cached, it is refused
# and logged. Counted when the statement ends, while the workers still wait.
start_s3 parc 0
start_sts parc --expires-in 30 --stop-after 3600
webid "$S3_parc" "$STS_parc"
echo 30 > "$PGC_WORKDIR/s3data/__put_delay__"
( res "SET statement_timeout = '7s'; SELECT pgcolumnar.parallel_export_parquet('sr_src', 's3://$BUCKET/out/parc', 4)" > "$PGC_WORKDIR/parc.res" ) &
PARC_PID=$!
sleep 5
n1="$(calls parc)"
wait "$PARC_PID"
n2="$(calls parc)"
dels="$(grep -c '^DELETE ' "$PGC_WORKDIR/s3_parc.log")"
lists="$(grep -c '^GET .*uploads' "$PGC_WORKDIR/s3_parc.log")"
sleep 25
rm -f "$PGC_WORKDIR/s3data/__put_delay__"
check "a cancelled parallel export's upload listing asks STS nothing" \
	"$(state "$(cat "$PGC_WORKDIR/parc.res")") STS calls beyond the DELETEs=$(( n2 - n1 - dels )) listings=$lists" \
	"57014 STS calls beyond the DELETEs=0 listings=0"

# ---- a later cleanup in the same session never reuses a freed sink handle -------
# One session: an export cancelled before its upload id, whose cleanup takes the
# sink's own credential, then a cancelled parallel export, both uncached. The first
# cleanup's source must be cleared when it ends: the parallel export's listing then
# finds nothing cached and is refused, with no request. A source left set would
# point at the freed sink handle (#2427 review S1). The shell swaps the fixture's
# delays while the session sleeps between the two, and counts only the second
# statement's listings. The part size is reset before the parallel export, so
# each worker sends one PUT, which the fixture holds as in the arm above.
start_s3 sticky 0
start_sts sticky --expires-in 30 --stop-after 3600
webid "$S3_sticky" "$STS_sticky"
echo 9 > "$PGC_WORKDIR/s3data/__uploads_delay__"
( env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA <<SQLEOF > "$PGC_WORKDIR/sticky.out" 2>&1
\\set VERBOSITY verbose
SET pgcolumnar.objstore_part_size = 1048576;
SET statement_timeout = '8s';
SELECT pgcolumnar.export_parquet('sr_src', 's3://$BUCKET/out/sticky1.parquet');
SET statement_timeout = '30s';
SELECT pg_sleep(6);
RESET pgcolumnar.objstore_part_size;
SET statement_timeout = '7s';
SELECT pgcolumnar.parallel_export_parquet('sr_src', 's3://$BUCKET/out/sticky2', 4);
SQLEOF
) &
STICKY_PID=$!
for _ in $(seq 1 300); do grep -q '^ERROR:' "$PGC_WORKDIR/sticky.out" 2>/dev/null && break; sleep 0.1; done
rm -f "$PGC_WORKDIR/s3data/__uploads_delay__"
l1="$(grep -c '^GET .*uploads' "$PGC_WORKDIR/s3_sticky.log")"
echo 30 > "$PGC_WORKDIR/s3data/__put_delay__"
wait "$STICKY_PID"
l2="$(grep -c '^GET .*uploads' "$PGC_WORKDIR/s3_sticky.log")"
sleep 25
rm -f "$PGC_WORKDIR/s3data/__put_delay__"
check "a later cancelled parallel export in the same session lists no uploads: the first cleanup's sink credential is not reused" \
	"$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\):.*/\1/p' "$PGC_WORKDIR/sticky.out" | tr '\n' ' ')listings in the second=$(( l2 - l1 ))" \
	"57014 57014 listings in the second=0"

# ---- a cleanup listing that fails still clears its source (#2436) --------------
# The arm above, but the first cleanup's listing answers 500, so that cleanup ends
# in an error. Its source must be cleared on that path too (the PG_FINALLY in
# os_sink_abort_unanswered): the parallel export's listing then finds nothing
# cached and sends nothing. A source left set points at the freed sink handle,
# and a cassert build traps it (SRCERR, #2427 review). "first listings" counts the
# failed listings, so the arm cannot pass without reaching the error path.
start_s3 srcerr 0
start_sts srcerr --expires-in 30 --stop-after 3600
webid "$S3_srcerr" "$STS_srcerr"
echo 9 > "$PGC_WORKDIR/s3data/__uploads_delay__"
echo 500 > "$PGC_WORKDIR/s3data/__list_uploads_status__"
( env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA <<SQLEOF > "$PGC_WORKDIR/srcerr.out" 2>&1
\\set VERBOSITY verbose
SET pgcolumnar.objstore_part_size = 1048576;
SET statement_timeout = '8s';
SELECT pgcolumnar.export_parquet('sr_src', 's3://$BUCKET/out/srcerr1.parquet');
SET statement_timeout = '30s';
SELECT pg_sleep(6);
RESET pgcolumnar.objstore_part_size;
SET statement_timeout = '7s';
SELECT pgcolumnar.parallel_export_parquet('sr_src', 's3://$BUCKET/out/srcerr2', 4);
SQLEOF
) &
SRCERR_PID=$!
for _ in $(seq 1 300); do grep -q '^ERROR:' "$PGC_WORKDIR/srcerr.out" 2>/dev/null && break; sleep 0.1; done
rm -f "$PGC_WORKDIR/s3data/__uploads_delay__" "$PGC_WORKDIR/s3data/__list_uploads_status__"
l1="$(grep -c '^GET .*uploads' "$PGC_WORKDIR/s3_srcerr.log")"
echo 30 > "$PGC_WORKDIR/s3data/__put_delay__"
wait "$SRCERR_PID"
l2="$(grep -c '^GET .*uploads' "$PGC_WORKDIR/s3_srcerr.log")"
sleep 25
rm -f "$PGC_WORKDIR/s3data/__put_delay__"
check "after a cleanup whose listing failed, a later cancelled parallel export in the same session lists no uploads" \
	"$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\):.*/\1/p' "$PGC_WORKDIR/srcerr.out" | tr '\n' ' ')first listings=$l1 listings in the second=$(( l2 - l1 ))" \
	"57014 57014 first listings=1 listings in the second=0"

check "no backend died in this suite" \
	"$(( $(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null) - CRASHES_BEFORE ))" "0"
pgc_summary
