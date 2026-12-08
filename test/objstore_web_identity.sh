#!/usr/bin/env bash
#
# pgColumnar objstore: S3 credentials from a web identity token through STS
# (#2123 Part 2).
#
# With no static keys, an s3:// read may take its credentials from
# AssumeRoleWithWebIdentity: the postmaster's AWS_WEB_IDENTITY_TOKEN_FILE and
# AWS_ROLE_ARN (how EKS IRSA delivers them), or a role_arn a superuser wrote into
# a user mapping. The design was agreed on #2123 (12-04 and 12-06). Each rule
# below has an arm:
#
#   - The token travels only in a POST body, never in a URL, and appears in no
#     error and nowhere in the server log, even at log_min_messages debug5.
#   - STS is HTTPS only, goes through pgcolumnar.objstore_allowed_endpoints,
#     and defaults to sts.<region>.amazonaws.com (.amazonaws.com.cn for cn-*).
#     AWS_STS_ENDPOINT and the token file come only from the environment.
#   - The reply is read by a size-capped extractor: an error reply, a 500, an
#     oversized reply, a missing element and an entity reference are each
#     refused, and a stalled STS can be cancelled.
#   - Credentials are cached per backend. A reply with no Expiration, or one
#     already inside the 10-minute margin, is used once and not cached.
#   - Order: a mapping's role_arn, then the environment's static keys, then the
#     environment's web identity. A mapping cannot carry both keys and role_arn.
#   - Only a superuser writes role_arn into a user mapping, and it is honoured
#     only where the environment's identity may be used at all (allow_ambient:
#     a superuser, or a mapping a superuser marked credentials_required false).
#     That check runs on every resolve, before the cache is consulted.
#
# The STS endpoint is test/sts_stub_server.py over HTTPS with a test CA, which
# the postmaster trusts through SSL_CERT_FILE. Every request it answers is a line
# in its own log, the token included, so an arm can count requests and read
# what was sent. The S3 endpoint is test/objstore_http_server.py in SigV4 mode,
# which accepts only the stub's keys, with its session token signed.
#
# Usage:  test/objstore_web_identity.sh [PG_CONFIG]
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
wi_teardown() { for p in $PIDS; do kill "$p" 2>/dev/null; done; pgc_teardown; }
trap wi_teardown EXIT INT TERM

# The stub's credentials, and the sentinels no error or server log may carry.
STS_AKID="ASIASTSSTUBKEY"
STS_SECRET="sts-stub-secret"
STS_TOKEN="pgc-sts-session-SENTINEL-2123"
WEBID="pgc-webid-SENTINEL-2123-$$"
ROLE_ENV="arn:aws:iam::123456789012:role/pgc-env"
ROLE_ALICE="arn:aws:iam::123456789012:role/pgc-alice"

# ---- PKI: one CA, one leaf for 127.0.0.1 ------------------------------------
PKI="$PGC_WORKDIR/pki"
mkdir -p "$PKI"
openssl genrsa -out "$PKI/ca.key" 2048 2>/dev/null
openssl req -x509 -new -key "$PKI/ca.key" -subj "/CN=pgc-test-sts-ca" -days 30 -out "$PKI/ca.pem" 2>/dev/null
openssl genrsa -out "$PKI/sts.key" 2048 2>/dev/null
openssl req -new -key "$PKI/sts.key" -subj "/CN=127.0.0.1" -out "$PKI/sts.csr" 2>/dev/null
printf 'subjectAltName=IP:127.0.0.1,DNS:localhost,DNS:sts.us-east-1.amazonaws.com,DNS:sts.cn-north-1.amazonaws.com.cn\n' > "$PKI/sts.ext"
openssl x509 -req -in "$PKI/sts.csr" -CA "$PKI/ca.pem" -CAkey "$PKI/ca.key" -CAcreateserial \
	-days 30 -extfile "$PKI/sts.ext" -out "$PKI/sts.pem" 2>/dev/null
chmod 644 "$PKI"/*

# ---- the object, the S3 fixture and the token files -------------------------
# the object itself is written by the cluster, below, with export_parquet
mkdir -p "$PGC_WORKDIR/s3data/$BUCKET/web"
chmod -R 777 "$PGC_WORKDIR/s3data"
S3_PORT="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
python3 "$HERE/objstore_http_server.py" --dir "$PGC_WORKDIR/s3data" --port "$S3_PORT" \
	--log "$PGC_WORKDIR/s3.log" --sigv4-key "$STS_AKID" --sigv4-secret "$STS_SECRET" \
	--sigv4-region us-east-1 --sigv4-token "$STS_TOKEN" > "$PGC_WORKDIR/s3.out" 2>&1 &
PIDS="$PIDS $!"
pgc_await_ready "$PGC_WORKDIR/s3.out" "$!" "S3 fixture on port $S3_PORT"
S3EP="http://127.0.0.1:$S3_PORT"
TOKFILE="$PGC_WORKDIR/webid.token"
printf '%s\n' "$WEBID" > "$TOKFILE"
: > "$PGC_WORKDIR/empty.token"
chmod 644 "$TOKFILE" "$PGC_WORKDIR/empty.token"

# start_sts NAME FLAGS... -> a stub on its own port; STS_<NAME> holds its URL and
# its log is $PGC_WORKDIR/sts_NAME.log
start_sts() {
	local port name="$1"; shift
	port="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
	python3 "$HERE/sts_stub_server.py" --port "$port" --log "$PGC_WORKDIR/sts_$name.log" \
		--tls-cert "$PKI/sts.pem" --tls-key "$PKI/sts.key" --akid "$STS_AKID" \
		--secret "$STS_SECRET" --token "$STS_TOKEN" "$@" > "$PGC_WORKDIR/sts_$name.out" 2>&1 &
	PIDS="$PIDS $!"
	pgc_await_ready "$PGC_WORKDIR/sts_$name.out" "$!" "STS stub $name on port $port"
	: > "$PGC_WORKDIR/sts_$name.log"
	printf -v "STS_$name" '%s' "https://127.0.0.1:$port"
}
calls() { local n; n="$(grep -c . "$PGC_WORKDIR/sts_$1.log" 2>/dev/null)"; echo "${n:-0}"; }
s3reqs() { local n; n="$(grep -c . "$PGC_WORKDIR/s3.log" 2>/dev/null)"; echo "${n:-0}"; }

pg_restart_env() {
	pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m fast -w" >/dev/null 2>&1
	pgc_pg "unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_ENDPOINT_URL AWS_REGION AWS_DEFAULT_REGION AWS_PROFILE AWS_SHARED_CREDENTIALS_FILE AWS_CONFIG_FILE AWS_WEB_IDENTITY_TOKEN_FILE AWS_ROLE_ARN AWS_ROLE_SESSION_NAME AWS_STS_ENDPOINT SSL_CERT_FILE; $* pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1
	for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && return 0; sleep 0.5; done
	echo "FATAL: cluster did not come back after env restart"; exit 1
}
# webid STS_URL [VAR=VALUE...] -> restart with web identity in the environment
webid() {
	local sts="$1"; shift
	pg_restart_env "SSL_CERT_FILE='$PKI/ca.pem' AWS_ENDPOINT_URL='$S3EP' AWS_REGION=us-east-1 AWS_WEB_IDENTITY_TOKEN_FILE='$TOKFILE' AWS_ROLE_ARN='$ROLE_ENV' AWS_STS_ENDPOINT='$sts' $*"
}

# res SQL [ROLE] -> "rows=N" when it ran, else "SQLSTATE message"; the whole
# error (message, detail, hint, context) is kept in $PGC_WORKDIR/last.err
res() {
	local out st pre=""
	[ -n "${2:-}" ] && pre="SET ROLE $2;"
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtA 2>&1 <<SQLEOF
\\set VERBOSITY verbose
$pre
$1;
SQLEOF
)"
	printf '%s\n' "$out" > "$PGC_WORKDIR/last.err"
	st="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): \(.*\)/\1 \2/p' <<<"$out" | head -1)"
	if [ -n "$st" ]; then echo "$st"; else echo "rows=$(tail -1 <<<"$out")"; fi
}
state() { cut -d' ' -f1 <<<"$1"; }
leak() { grep -cF -e "$WEBID" -e "$STS_TOKEN" -e "$STS_SECRET" "$PGC_WORKDIR/last.err"; }
RP="SELECT count(*) FROM pgcolumnar.read_parquet('s3://$BUCKET/web/x.parquet') AS t(id int)"

pg_restart_env
CRASHES_BEFORE="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
CRASHES_BEFORE="${CRASHES_BEFORE:-0}"
q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
q "CREATE TABLE wi_src (id int) USING pgcolumnar; INSERT INTO wi_src VALUES (1), (2), (3);
   SELECT pgcolumnar.export_parquet('wi_src', '$PGC_WORKDIR/s3data/$BUCKET/web/x.parquet');" >/dev/null
check "premise: the cluster wrote the three-row object the S3 fixture serves" \
	"$(q "SELECT count(*) FROM pgcolumnar.read_parquet('$PGC_WORKDIR/s3data/$BUCKET/web/x.parquet') AS t(id int)")" "3"

# ---- the environment's web identity ----------------------------------------
start_sts ok
webid "$STS_ok"
out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA 2>&1 <<SQLEOF
SET log_min_messages = debug5;
$RP;
SQLEOF
)"
check "web identity from the environment reads the object, signed with the stub's keys and session token" \
	"$(head -1 <<<"$out") sts=$(calls ok) s3=$([ "$(s3reqs)" -gt 0 ] && echo reached || echo none)" "3 sts=1 s3=reached"
b="$(calls ok)"
out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA -c "$RP" -c "$RP" 2>&1 | tr '\n' ' ')"
check "a second read in the same backend uses the cached credentials" \
	"$out new=$(( $(calls ok) - b ))" "3 3  new=1"
check "the STS request is a POST of AssumeRoleWithWebIdentity with the role, a pgcolumnar session name and the token in the body" \
	"$(python3 - "$PGC_WORKDIR/sts_ok.log" "$WEBID" <<'PYEOF'
import json, re, sys
line = open(sys.argv[1]).readline()
if not line:
    print("no-sts-call"); sys.exit()
r = json.loads(line)
print(r["method"], r["path"], r["content_type"], r.get("Action"), r.get("Version"), r.get("RoleArn"),
      "session=" + ("pgcolumnar-N" if re.fullmatch(r"pgcolumnar-[0-9]+", r.get("RoleSessionName", "")) else repr(r.get("RoleSessionName"))),
      "token=" + ("file" if r.get("WebIdentityToken") == sys.argv[2] else repr(r.get("WebIdentityToken"))))
PYEOF
)" "POST / application/x-www-form-urlencoded AssumeRoleWithWebIdentity 2011-06-15 $ROLE_ENV session=pgcolumnar-N token=file"

start_sts sess
webid "$STS_sess" "AWS_ROLE_SESSION_NAME=pgc-sess-1"
r="$(res "$RP")"
check "AWS_ROLE_SESSION_NAME names the session" \
	"$r $(python3 -c 'import json,sys; l=open(sys.argv[1]).readline(); print(json.loads(l).get("RoleSessionName") if l else "no-sts-call")' "$PGC_WORKDIR/sts_sess.log" 2>&1)" "rows=3 pgc-sess-1"
start_sts badsess
webid "$STS_badsess" "AWS_ROLE_SESSION_NAME='bad name!'"
check "an AWS_ROLE_SESSION_NAME outside STS's pattern is refused before any STS call (22023)" \
	"$(state "$(res "$RP")") sts=$(calls badsess)" "22023 sts=0"

start_sts plain
webid "${STS_plain/https:/http:}"
r="$(res "$RP")"
check "an http:// AWS_STS_ENDPOINT is refused, naming it, before any STS call (28000)" \
	"$(state "$r") $(grep -c AWS_STS_ENDPOINT "$PGC_WORKDIR/last.err") sts=$(calls plain)" "28000 1 sts=0"
start_sts offlist
webid "${STS_offlist/127.0.0.1/localhost}"
check "an AWS_STS_ENDPOINT off the allow-list is refused before any STS call (42501)" \
	"$(state "$(res "$RP")") sts=$(calls offlist)" "42501 sts=0"

# Whitespace or a control character would reach the request line (#2420), and
# a userinfo refusal must name the variable, never echo the URL's password.
start_sts ep
TAB=$'\t'
webid "$STS_ep/a b"
r1="$(res "$RP")"
c1="$(grep -c AWS_STS_ENDPOINT "$PGC_WORKDIR/last.err")"
webid "$STS_ep/a${TAB}b"
r2="$(res "$RP")"
c2="$(grep -c AWS_STS_ENDPOINT "$PGC_WORKDIR/last.err")"
webid "$STS_ep/a"$'\x7f'"b"
r3="$(res "$RP")"
c3="$(grep -c AWS_STS_ENDPOINT "$PGC_WORKDIR/last.err")"
check "whitespace or a control character in AWS_STS_ENDPOINT is refused, naming it, before any STS call (22023)" \
	"space=$(state "$r1") $c1 tab=$(state "$r2") $c2 del=$(state "$r3") $c3 sts=$(calls ep)" "space=22023 1 tab=22023 1 del=22023 1 sts=0"
webid "${STS_ep/127.0.0.1/u:secretpw@127.0.0.1}/"
r="$(res "SET log_min_messages = debug5; $RP")"
check "userinfo in AWS_STS_ENDPOINT is refused, naming the variable, and its password appears in no error and no server-log line (22023)" \
	"$(state "$r") $(grep -c AWS_STS_ENDPOINT "$PGC_WORKDIR/last.err") err=$(grep -c secretpw "$PGC_WORKDIR/last.err") log=$(pgc_pg "grep -c secretpw '$PGC_LOGFILE'" 2>/dev/null) sts=$(calls ep)" \
	"22023 1 err=0 log=0 sts=0"
# An '@' in the path is not userinfo: only the authority can carry it (#2423 review).
webid "$STS_ep/a@b"
r="$(res "$RP")"
check "an @ in AWS_STS_ENDPOINT's path is not userinfo: the endpoint is used, and STS is asked" \
	"$(case "$r" in rows=*) echo "$r" ;; *) state "$r" ;; esac) sts=$(calls ep)" "rows=3 sts=1"

pg_restart_env "SSL_CERT_FILE='$PKI/ca.pem' AWS_ENDPOINT_URL='$S3EP' AWS_REGION=us-east-1 AWS_WEB_IDENTITY_TOKEN_FILE='$TOKFILE' AWS_ROLE_ARN='$ROLE_ENV'"
r="$(res "$RP")"
check "with no AWS_STS_ENDPOINT, STS is sts.<region>.amazonaws.com, and the allow-list refuses it by name (42501)" \
	"$(state "$r") $(grep -o 'sts\.[a-z0-9.-]*:443' <<<"$r" | head -1)" "42501 sts.us-east-1.amazonaws.com:443"
pg_restart_env "SSL_CERT_FILE='$PKI/ca.pem' AWS_ENDPOINT_URL='$S3EP' AWS_REGION=cn-north-1 AWS_WEB_IDENTITY_TOKEN_FILE='$TOKFILE' AWS_ROLE_ARN='$ROLE_ENV'"
r="$(res "$RP")"
check "for a cn- region the default STS host is under amazonaws.com.cn (42501)" \
	"$(state "$r") $(grep -o 'sts\.[a-z0-9.-]*:443' <<<"$r" | head -1)" "42501 sts.cn-north-1.amazonaws.com.cn:443"

# The default STS host, end to end: pgcolumnar.objstore_debug_connect_to dials
# the stub for it, one host at a time. Two servers that differ only in region,
# read in one backend, must ask STS twice: the STS endpoint is in the cache key.
start_sts part
pg_restart_env "SSL_CERT_FILE='$PKI/ca.pem' AWS_WEB_IDENTITY_TOKEN_FILE='$TOKFILE' AWS_ROLE_ARN='$ROLE_ENV'"
PORT_part="${STS_part##*:}"
q "CREATE SERVER sus FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS (endpoint '$S3EP', region 'us-east-1');
   CREATE SERVER scn FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS (endpoint '$S3EP', region 'cn-north-1');
   CREATE FOREIGN TABLE fus (id int) SERVER sus OPTIONS (path 's3://$BUCKET/web/x.parquet');
   CREATE FOREIGN TABLE fcn (id int) SERVER scn OPTIONS (path 's3://$BUCKET/web/x.parquet');" >/dev/null 2>&1
out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA 2>&1 <<SQLEOF
\\set VERBOSITY sqlstate
SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1,sts.us-east-1.amazonaws.com,sts.cn-north-1.amazonaws.com.cn';
SET pgcolumnar.objstore_debug_connect_to = 'sts.us-east-1.amazonaws.com:443=127.0.0.1:$PORT_part';
SELECT count(*) FROM fus;
SET pgcolumnar.objstore_debug_connect_to = 'sts.cn-north-1.amazonaws.com.cn:443=127.0.0.1:$PORT_part';
SELECT count(*) FROM fcn;
SQLEOF
)"
check "the default STS host is used, and the STS endpoint is part of the cache key: a cn- server in the same backend asks STS again" \
	"$(tr '\n' ' ' <<<"$out" | sed 's/ *$//') sts=$(calls part)" "3 ERROR:  28000 sts=2"
q "CREATE SERVER sevil FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS (endpoint '$S3EP', region 'evil.example/')" >/dev/null 2>&1
q "CREATE FOREIGN TABLE fevil (id int) SERVER sevil OPTIONS (path 's3://$BUCKET/web/x.parquet')" >/dev/null 2>&1
r="$(res "SELECT count(*) FROM fevil")"
check "a server region outside the AWS grammar is refused before the default STS host is built, and the hint names AWS_STS_ENDPOINT (22023)" \
	"$(state "$r") $(grep -c '^HINT: .*AWS_STS_ENDPOINT' "$PGC_WORKDIR/last.err")" "22023 1"

start_sts err --error "AccessDenied:Not authorized to perform sts:AssumeRoleWithWebIdentity"
webid "$STS_err"
r="$(res "SET log_min_messages = debug5; $RP")"
check "an STS error reply is refused with its code and message, and the token appears in no error (28000)" \
	"$(state "$r") $(grep -o 'AccessDenied' <<<"$r" | head -1) sts=$(calls err) leak=$(leak)" "28000 AccessDenied sts=1 leak=0"
start_sts s500 --status500
webid "$STS_s500"
r="$(res "SET log_min_messages = debug5; $RP")"
check "an STS 500 is refused, and the token appears in no error (28000)" \
	"$(state "$r") sts=$(calls s500) leak=$(leak)" "28000 sts=1 leak=0"
start_sts big --oversize 300000
webid "$STS_big"
r="$(res "SET log_min_messages = debug5; $RP")"
check "an oversized STS reply is refused by the size cap, and the token appears in no error (54000)" \
	"$(state "$r") sts=$(calls big) leak=$(leak)" "54000 sts=1 leak=0"
start_sts nosess --missing SessionToken
webid "$STS_nosess"
check "a reply missing its SessionToken is refused (28000)" \
	"$(state "$(res "$RP")") sts=$(calls nosess)" "28000 sts=1"
start_sts ent --entity
webid "$STS_ent"
s3b="$(s3reqs)"
check "a reply whose access key id is an entity reference is not expanded: refused after asking STS, and nothing reaches S3 (28000)" \
	"$(state "$(res "$RP")") sts=$(calls ent) s3=$(( $(s3reqs) - s3b ))" "28000 sts=1 s3=0"

# ---- the extractor: one Credentials element, outside comments, CDATA and Error (#2420)
# One stub serves a hand-written reply per arm, re-read on every request. No
# reply here carries an Expiration, so none is cached and each read asks STS.
# The SigV4 fixture accepts only the real key, so rows=3 means the real block
# was used; a refusal before S3 leaves the fixture's log untouched.
DYN_BODY="$PGC_WORKDIR/dyn.body"
DYN_STATUS="$PGC_WORKDIR/dyn.status"
: > "$DYN_BODY"
chmod 644 "$DYN_BODY"
start_sts dyn --body-file "$DYN_BODY" --status-file "$DYN_STATUS"
creds() { printf '<Credentials><AccessKeyId>%s</AccessKeyId><SecretAccessKey>%s</SecretAccessKey><SessionToken>%s</SessionToken></Credentials>' "$1" "$2" "$3"; }
REAL="$(creds "$STS_AKID" "$STS_SECRET" "$STS_TOKEN")"
DECOY="$(creds ASIADECOYKEY decoy-secret decoy-session)"
# dyn INNER [STATUS] -> the read's rows or SQLSTATE, then s3=<requests it sent>
dyn() {
	local s3b r
	printf '<?xml version="1.0" encoding="UTF-8"?><AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleWithWebIdentityResult>%s</AssumeRoleWithWebIdentityResult><ResponseMetadata><RequestId>pgc-stub</RequestId></ResponseMetadata></AssumeRoleWithWebIdentityResponse>' "$1" > "$DYN_BODY"
	if [ -n "${2:-}" ]; then echo "$2" > "$DYN_STATUS"; else rm -f "$DYN_STATUS"; fi
	s3b="$(s3reqs)"
	r="$(res "$RP")"
	case "$r" in rows=*) r="${r#rows=}" ;; *) r="$(state "$r")" ;; esac
	echo "$r s3=$(( $(s3reqs) - s3b ))"
}
webid "$STS_dyn"
d1="$(dyn "<!-- $DECOY -->$REAL" | cut -d' ' -f1)"
d2="$(dyn "<![CDATA[$DECOY]]>$REAL" | cut -d' ' -f1)"
d3="$(dyn "<Error><Code>Decoy</Code><Message>$DECOY</Message></Error>$REAL" | cut -d' ' -f1)"
check "a decoy Credentials block in a comment, in CDATA or inside an Error element, ahead of the real one, is passed over and the real one is used" \
	"comment=$d1 cdata=$d2 error=$d3 sts=$(calls dyn)" "comment=3 cdata=3 error=3 sts=3"
check "elements after an empty Credentials element are refused, and nothing reaches S3 (28000)" \
	"$(dyn "<Credentials></Credentials><AccessKeyId>$STS_AKID</AccessKeyId><SecretAccessKey>$STS_SECRET</SecretAccessKey><SessionToken>$STS_TOKEN</SessionToken>")" "28000 s3=0"
check "a Credentials element holding one element twice is refused, and nothing reaches S3 (28000)" \
	"$(dyn "<Credentials><AccessKeyId>$STS_AKID</AccessKeyId><AccessKeyId>ASIADECOYKEY</AccessKeyId><SecretAccessKey>$STS_SECRET</SecretAccessKey><SessionToken>$STS_TOKEN</SessionToken></Credentials>")" "28000 s3=0"
check "a reply with two Credentials elements is refused, and nothing reaches S3 (28000)" \
	"$(dyn "$REAL$DECOY")" "28000 s3=0"
# A comment left open runs to the end of the reply, so nothing in it is used (#2423 review).
check "a comment left open runs to the end of the reply, so a decoy inside it is never used, and nothing reaches S3 (28000)" \
	"$(dyn "<!-- $DECOY")" "28000 s3=0"
# STS may add an element inside Credentials one day: it is ignored, not refused.
check "an element STS may add inside the real Credentials element is ignored, and the read succeeds" \
	"$(dyn "<Credentials><AccessKeyId>$STS_AKID</AccessKeyId><SecretAccessKey>$STS_SECRET</SecretAccessKey><SessionToken>$STS_TOKEN</SessionToken><Extra>x</Extra></Credentials>" | cut -d' ' -f1)" "3"
# A longer name that starts with Credentials is another element.
check "a longer element name that starts with Credentials is not the Credentials element, and the read succeeds" \
	"$(dyn "<CredentialsInfo>x</CredentialsInfo>$REAL" | cut -d' ' -f1)" "3"
check "a reply value holding an escaped ampersand is refused, not decoded, and nothing reaches S3 (28000)" \
	"$(dyn "$(creds "ASIASTS&amp;STUBKEY" "$STS_SECRET" "$STS_TOKEN")")" "28000 s3=0"
st=""
for code in 204 302; do
	r="$(dyn "$REAL" "$code")"
	st="$st$code=$(cut -d' ' -f1 <<<"$r") $(grep -c "HTTP $code" "$PGC_WORKDIR/last.err") $(cut -d' ' -f2 <<<"$r") "
done
check "an STS reply with a 2xx or 3xx status other than 200 is refused, naming the status, and nothing reaches S3 (28000)" \
	"${st% }" "204=28000 1 s3=0 302=28000 1 s3=0"

start_sts noexp --missing Expiration
webid "$STS_noexp"
out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA -c "$RP" -c "$RP" 2>&1 | tr '\n' ' ')"
check "a reply with no Expiration is used and not cached: two reads ask STS twice" \
	"$out sts=$(calls noexp)" "3 3  sts=2"
start_sts short --expires-in 300
webid "$STS_short"
out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA -c "$RP" -c "$RP" 2>&1 | tr '\n' ' ')"
check "a reply already inside the 10-minute margin is used once per read, with no loop: two reads ask STS twice" \
	"$out sts=$(calls short)" "3 3  sts=2"

start_sts tok
pg_restart_env "SSL_CERT_FILE='$PKI/ca.pem' AWS_ENDPOINT_URL='$S3EP' AWS_REGION=us-east-1 AWS_WEB_IDENTITY_TOKEN_FILE='$PGC_WORKDIR/empty.token' AWS_ROLE_ARN='$ROLE_ENV' AWS_STS_ENDPOINT='$STS_tok'"
b="$(calls tok)"
r="$(res "$RP")"
check "an empty token file is refused, naming AWS_WEB_IDENTITY_TOKEN_FILE, before any STS call (28000)" \
	"$(state "$r") $(grep -c AWS_WEB_IDENTITY_TOKEN_FILE "$PGC_WORKDIR/last.err") sts=$(( $(calls tok) - b ))" "28000 1 sts=0"
pg_restart_env "SSL_CERT_FILE='$PKI/ca.pem' AWS_ENDPOINT_URL='$S3EP' AWS_REGION=us-east-1 AWS_WEB_IDENTITY_TOKEN_FILE='$PGC_WORKDIR/no-such.token' AWS_ROLE_ARN='$ROLE_ENV' AWS_STS_ENDPOINT='$STS_tok'"
b="$(calls tok)"
r="$(res "$RP")"
check "a missing token file is refused, naming AWS_WEB_IDENTITY_TOKEN_FILE, before any STS call (28000)" \
	"$(state "$r") $(grep -c AWS_WEB_IDENTITY_TOKEN_FILE "$PGC_WORKDIR/last.err") sts=$(( $(calls tok) - b ))" "28000 1 sts=0"
# A FIFO with no writer would block open(2) for good, past statement_timeout
# and pg_terminate_backend. The read is run under a 15-second bound, and the
# FIFO is then opened for writing so a wedged backend is freed either way.
mkfifo "$PGC_WORKDIR/fifo.token"; chmod 666 "$PGC_WORKDIR/fifo.token"
pg_restart_env "SSL_CERT_FILE='$PKI/ca.pem' AWS_ENDPOINT_URL='$S3EP' AWS_REGION=us-east-1 AWS_WEB_IDENTITY_TOKEN_FILE='$PGC_WORKDIR/fifo.token' AWS_ROLE_ARN='$ROLE_ENV' AWS_STS_ENDPOINT='$STS_tok'"
b="$(calls tok)"
t0="$(date +%s%N)"
r="$(timeout 15 env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA -c "$RP" 2>&1)"
rc=$?
ms=$(( ($(date +%s%N) - t0) / 1000000 ))
timeout 3 bash -c ": > '$PGC_WORKDIR/fifo.token'" 2>/dev/null
fifo="$([ "$rc" = 124 ] && echo hung || sed -n 's/^ERROR:  \(.*\)/\1/p' <<<"$r" | grep -c 'not a regular file')"
pg_restart_env "SSL_CERT_FILE='$PKI/ca.pem' AWS_ENDPOINT_URL='$S3EP' AWS_REGION=us-east-1 AWS_WEB_IDENTITY_TOKEN_FILE='$PGC_WORKDIR' AWS_ROLE_ARN='$ROLE_ENV' AWS_STS_ENDPOINT='$STS_tok'"
r="$(res "$RP")"
check "a token file that is not a regular file, a FIFO or a directory, is refused at once, before any STS call (28000)" \
	"fifo=$fifo $([ "$ms" -lt 10000 ] && echo fast || echo "${ms}ms") dir=$(state "$r") $(grep -c 'not a regular file' "$PGC_WORKDIR/last.err") sts=$(( $(calls tok) - b ))" \
	"fifo=1 fast dir=28000 1 sts=0"
head -c 16385 /dev/zero | tr '\0' a > "$PGC_WORKDIR/big.token"
{ head -c 16384 /dev/zero | tr '\0' a; echo; } > "$PGC_WORKDIR/edge.token"
chmod 644 "$PGC_WORKDIR/big.token" "$PGC_WORKDIR/edge.token"
pg_restart_env "SSL_CERT_FILE='$PKI/ca.pem' AWS_ENDPOINT_URL='$S3EP' AWS_REGION=us-east-1 AWS_WEB_IDENTITY_TOKEN_FILE='$PGC_WORKDIR/big.token' AWS_ROLE_ARN='$ROLE_ENV' AWS_STS_ENDPOINT='$STS_tok'"
b="$(calls tok)"
big="$(state "$(res "$RP")") sts=$(( $(calls tok) - b ))"
pg_restart_env "SSL_CERT_FILE='$PKI/ca.pem' AWS_ENDPOINT_URL='$S3EP' AWS_REGION=us-east-1 AWS_WEB_IDENTITY_TOKEN_FILE='$PGC_WORKDIR/edge.token' AWS_ROLE_ARN='$ROLE_ENV' AWS_STS_ENDPOINT='$STS_tok'"
check "a token over 16 kB is refused before any STS call (28000), and a 16 kB token with a trailing newline is read" \
	"$big edge=$(res "$RP")" "28000 sts=0 edge=rows=3"
printf 'pgc-webid\0tail\n' > "$PGC_WORKDIR/nul.token"
chmod 644 "$PGC_WORKDIR/nul.token"
pg_restart_env "SSL_CERT_FILE='$PKI/ca.pem' AWS_ENDPOINT_URL='$S3EP' AWS_REGION=us-east-1 AWS_WEB_IDENTITY_TOKEN_FILE='$PGC_WORKDIR/nul.token' AWS_ROLE_ARN='$ROLE_ENV' AWS_STS_ENDPOINT='$STS_tok'"
b="$(calls tok)"
r="$(res "$RP")"
check "a token file with an embedded NUL is refused with its own message, not as empty, before any STS call (28000)" \
	"$(state "$r") nul=$(grep -c 'NUL' <<<"$r") empty=$(grep -c 'is empty' <<<"$r") sts=$(( $(calls tok) - b ))" "28000 nul=1 empty=0 sts=0"
pg_restart_env "SSL_CERT_FILE='$PKI/ca.pem' AWS_ENDPOINT_URL='$S3EP' AWS_REGION=us-east-1 AWS_ROLE_ARN='$ROLE_ENV' AWS_STS_ENDPOINT='$STS_tok'"
b="$(calls tok)"
r="$(res "$RP")"
check "control: AWS_ROLE_ARN without a token file is not web identity, and the read is refused for lack of credentials (28000)" \
	"$(state "$r") sts=$(( $(calls tok) - b ))" "28000 sts=0"
webid "$STS_tok" "AWS_ACCESS_KEY_ID=ENVSTATICKEY AWS_SECRET_ACCESS_KEY=envstaticsecret"
b="$(calls tok)"
r="$(res "$RP")"
check "control: the environment's static keys win over its web identity, so the fixture refuses them and STS is not asked" \
	"$(state "$r") $(grep -c 'was denied' <<<"$r") sts=$(( $(calls tok) - b ))" "28000 1 sts=0"

start_sts stall --stall 30
webid "$STS_stall"
t0="$(date +%s%N)"
r="$(state "$(res "SET statement_timeout = '2s'; $RP")")"
ms=$(( ($(date +%s%N) - t0) / 1000000 ))
check "a stalled STS is cancelled by statement_timeout long before the 30-second stall ends (57014, under 10 s)" \
	"$r $([ "$ms" -lt 10000 ] && echo 'under 10 s' || echo "${ms} ms")" "57014 under 10 s"

# ---- user mappings -----------------------------------------------------------
start_sts map
webid "$STS_map" "AWS_ACCESS_KEY_ID=ENVSTATICKEY AWS_SECRET_ACCESS_KEY=envstaticsecret"
# One statement per call, so a refused role_arn (on a build without this
# feature) leaves the roles, the server and the table in place.
for s in "CREATE SERVER wis FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS (region 'us-east-1')" \
	"CREATE FOREIGN TABLE wft (id int) SERVER wis OPTIONS (path 's3://$BUCKET/web/x.parquet')" \
	"CREATE ROLE alice" "CREATE ROLE bob" "CREATE ROLE carol" "CREATE ROLE dave" \
	"GRANT USAGE ON FOREIGN SERVER wis TO alice, bob, carol, dave" \
	"GRANT SELECT ON wft TO alice, bob, carol, dave" \
	"GRANT pg_read_server_files TO alice, bob, carol, dave" \
	"CREATE USER MAPPING FOR alice SERVER wis OPTIONS (role_arn '$ROLE_ALICE', credentials_required 'false')" \
	"CREATE USER MAPPING FOR bob SERVER wis OPTIONS (role_arn '$ROLE_ALICE')" \
	"CREATE USER MAPPING FOR dave SERVER wis"; do
	q "$s" >/dev/null 2>&1
done
check "premise: the server, the table and the four roles exist" \
	"$(q "SELECT (SELECT count(*) FROM pg_foreign_server WHERE srvname = 'wis') || ' ' || (SELECT count(*) FROM pg_class WHERE relname = 'wft') || ' ' || (SELECT count(*) FROM pg_roles WHERE rolname IN ('alice','bob','carol','dave'))")" "1 1 4"
check "a superuser can write role_arn into a user mapping" \
	"$(q "SELECT count(*) FROM pg_user_mappings WHERE srvname = 'wis' AND umoptions::text LIKE '%role_arn%'")" "2"
r="$(res "CREATE USER MAPPING FOR carol SERVER wis OPTIONS (role_arn '$ROLE_ALICE')" carol)"
check "a non-superuser cannot write role_arn into a user mapping at CREATE (42501, naming role_arn)" \
	"$(state "$r") $(grep -c 'superuser may set "role_arn"' <<<"$r")" "42501 1"
# The premise owns its state: drop whatever carol's CREATE above left, even
# under a build that let a non-superuser write role_arn.
q "DROP USER MAPPING IF EXISTS FOR carol SERVER wis" >/dev/null 2>&1
q "CREATE USER MAPPING FOR carol SERVER wis OPTIONS (credentials_required 'false')" >/dev/null 2>&1
r="$(res "ALTER USER MAPPING FOR carol SERVER wis OPTIONS (ADD region 'us-east-1')" carol)"
check "premise: a non-superuser cannot alter a mapping a superuser marked credentials_required false at all (42501)" \
	"$(state "$r") $(grep -c credentials_required <<<"$r")" "42501 1"
q "DROP USER MAPPING FOR carol SERVER wis" >/dev/null 2>&1
q "CREATE USER MAPPING FOR carol SERVER wis" >/dev/null 2>&1
r="$(res "ALTER USER MAPPING FOR carol SERVER wis OPTIONS (ADD role_arn '$ROLE_ALICE')" carol)"
check "a non-superuser cannot ADD role_arn to their own mapping (42501, naming role_arn)" \
	"$(state "$r") $(grep -c 'superuser may set "role_arn"' <<<"$r")" "42501 1"
q "DROP USER MAPPING FOR carol SERVER wis" >/dev/null 2>&1
check "a user mapping with both keys and role_arn is refused at CREATE (22023)" \
	"$(state "$(res "CREATE USER MAPPING FOR carol SERVER wis OPTIONS (access_key_id 'K', secret_access_key 'S', role_arn '$ROLE_ALICE')")")" "22023"
q "CREATE USER MAPPING FOR carol SERVER wis OPTIONS (access_key_id 'K', secret_access_key 'S')" >/dev/null 2>&1
check "a user mapping with both keys and role_arn is refused at ALTER (22023)" \
	"$(state "$(res "ALTER USER MAPPING FOR carol SERVER wis OPTIONS (ADD role_arn '$ROLE_ALICE')")")" "22023"
q "DROP USER MAPPING FOR carol SERVER wis" >/dev/null 2>&1

b="$(calls map)"
r="$(res "SELECT count(*) FROM wft" alice)"
check "a superuser-written role_arn with credentials_required false is used, and wins over the environment's static keys" \
	"$r sts=$(( $(calls map) - b )) $(tail -1 "$PGC_WORKDIR/sts_map.log" | python3 -c 'import json,sys; print(json.loads(sys.stdin.read() or "{}").get("RoleArn"))' 2>&1)" \
	"rows=3 sts=1 $ROLE_ALICE"
b="$(calls map)"
r="$(res "SELECT count(*) FROM wft" bob)"
check "a superuser-written role_arn without credentials_required false is refused, naming credentials_required, before any STS call (28000)" \
	"$(state "$r") $(grep -c credentials_required "$PGC_WORKDIR/last.err") sts=$(( $(calls map) - b )) mapping=$(q "SELECT count(*) FROM pg_user_mappings WHERE usename = 'bob' AND array_to_string(umoptions, ',') LIKE '%role_arn=%'")" "28000 1 sts=0 mapping=1"
b="$(calls map)"
out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA 2>&1 <<SQLEOF
\\set VERBOSITY sqlstate
SET ROLE alice;
SELECT count(*) FROM wft;
RESET ROLE;
SET ROLE bob;
SELECT count(*) FROM wft;
SQLEOF
)"
check "a role whose mapping may not use the environment's identity cannot use a role's cached credentials (28000)" \
	"$(tr '\n' ' ' <<<"$out" | sed 's/ *$//') sts=$(( $(calls map) - b ))" "3 ERROR:  28000 sts=1"

# The validator refuses keys with role_arn, but a superuser's UPDATE of
# pg_user_mapping bypasses it; the reader refuses the pair at read time (#2420).
for s in "CREATE ROLE erin" "GRANT USAGE ON FOREIGN SERVER wis TO erin" "GRANT SELECT ON wft TO erin" "GRANT pg_read_server_files TO erin" \
	"CREATE USER MAPPING FOR erin SERVER wis OPTIONS (role_arn '$ROLE_ALICE', credentials_required 'false')" \
	"UPDATE pg_user_mapping SET umoptions = umoptions || ARRAY['access_key_id=ERINKEY', 'secret_access_key=erinsecret'] WHERE umuser = 'erin'::regrole AND umserver = (SELECT oid FROM pg_foreign_server WHERE srvname = 'wis')"; do
	q "$s" >/dev/null 2>&1
done
b="$(calls map)"
r="$(res "SELECT count(*) FROM wft" erin)"
check "a user mapping a catalog UPDATE gave both keys and role_arn is refused at read time, before any STS call (22023)" \
	"$(state "$r") $(grep -c 'sets both' <<<"$r") sts=$(( $(calls map) - b )) mapping=$(q "SELECT count(*) FROM pg_user_mappings WHERE usename = 'erin' AND umoptions::text LIKE '%access_key_id=%' AND umoptions::text LIKE '%role_arn=%'")" \
	"22023 1 sts=0 mapping=1"

pg_restart_env "SSL_CERT_FILE='$PKI/ca.pem' AWS_ENDPOINT_URL='$S3EP' AWS_REGION=us-east-1 AWS_WEB_IDENTITY_TOKEN_FILE='$TOKFILE' AWS_ROLE_ARN='$ROLE_ENV' AWS_STS_ENDPOINT='$STS_map'"
b="$(calls map)"
check "the superuser with no mapping gets the environment's web identity" \
	"$(res "SELECT count(*) FROM wft") sts=$(( $(calls map) - b ))" "rows=3 sts=1"
b="$(calls map)"
out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA 2>&1 <<SQLEOF
\\set VERBOSITY sqlstate
SET ROLE alice;
SELECT count(*) FROM wft;
RESET ROLE;
SELECT count(*) FROM wft;
SQLEOF
)"
check "the role is part of the cache key: after a mapping's role_arn, the superuser in the same backend asks STS for the environment's role" \
	"$(tr '\n' ' ' <<<"$out" | sed 's/ *$//') sts=$(( $(calls map) - b )) $(tail -n +$((b + 1)) "$PGC_WORKDIR/sts_map.log" | python3 -c 'import json,sys; print(",".join(json.loads(l)["RoleArn"] for l in sys.stdin if l.strip()))' 2>&1)" \
	"3 3 sts=2 $ROLE_ALICE,$ROLE_ENV"
b="$(calls map)"
check "control: a non-superuser with USAGE and no mapping gets no web identity (28000)" \
	"$(state "$(res "SELECT count(*) FROM wft" carol)") sts=$(( $(calls map) - b ))" "28000 sts=0"
b="$(calls map)"
check "control: a non-superuser whose mapping has no keys gets no web identity (28000)" \
	"$(state "$(res "SELECT count(*) FROM wft" dave)") sts=$(( $(calls map) - b ))" "28000 sts=0"

n=0
for opt in sts_endpoint web_identity_token_file token_file; do
	[ "$(state "$(res "CREATE SERVER x_$opt FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS ($opt 'v')")")" = HV00D ] && n=$((n + 1))
	[ "$(state "$(res "CREATE USER MAPPING FOR carol SERVER wis OPTIONS ($opt 'v')")")" = HV00D ] && n=$((n + 1))
	[ "$(state "$(res "CREATE FOREIGN TABLE x_$opt (id int) SERVER wis OPTIONS (path 's3://$BUCKET/web/x.parquet', $opt 'v')")")" = HV00D ] && n=$((n + 1))
done
check "control: sts_endpoint, web_identity_token_file and token_file are refused as server, mapping and table options" \
	"refused=$n" "refused=9"

check "neither the web identity token, the session token nor the secret key appears in the server log, at debug5" \
	"$(pgc_pg "grep -cF -e '$WEBID' -e '$STS_TOKEN' -e '$STS_SECRET' '$PGC_LOGFILE'" 2>/dev/null)" "0"
check "no backend died in this suite" \
	"$(( $(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null) - CRASHES_BEFORE ))" "0"

pgc_summary
