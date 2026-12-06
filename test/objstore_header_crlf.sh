#!/usr/bin/env bash
#
# pgColumnar #2410: a CR or LF in a region, access key id, session token or
# endpoint never reaches an S3 request header.
#
# The S3 signer writes the region, the access key id and the session token into the
# Authorization and x-amz-security-token headers. A value carrying CR/LF split the
# header, and what followed went on the wire as a header of its own. Every source of
# those values now refuses CR and LF, naming the source and never the value, and the
# signer refuses them as well for any path that skipped a source check:
#
#   catalog-vended   s3.region (or client.region), s3.session-token,
#                    s3.access-key-id, s3.endpoint
#   FDW options      server region and endpoint; user mapping access_key_id,
#                    secret_access_key and session_token, at CREATE and at ALTER
#   environment      AWS_REGION, AWS_DEFAULT_REGION, AWS_ACCESS_KEY_ID,
#                    AWS_SESSION_TOKEN, AWS_ENDPOINT_URL
#   the signer       options already in the catalog (written here by UPDATE, as a
#                    mapping created before the validator refused them would be), on
#                    the read signer and on the write signer
#
# THE ENDPOINT IS A CAPTURE, NOT A STORE. test/header_capture_server.py logs the
# head of every request it receives and answers 403. Each arm reads a path of its
# own (s3://pgc-bucket/<arm>/...) and its bad value carries a marker of its own,
# "X-Injected: [<arm>]", so an arm counts its own requests and its own marker bytes.
# A refusal arm passes only with the source's SQLSTATE and message, no request head
# for its path, no marker on the wire, and no marker in the error text: the values
# are credentials, so the error names the option and never echoes it.
#
# A bare CR and a bare LF each have an arm in every layer, so a check for one of the
# two characters alone is caught.
#
# Usage:  test/objstore_header_crlf.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
export PGC_EXTRA_CONF="pgcolumnar.objstore_allowed_endpoints='127.0.0.1'"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

MODDIR="$("$PGC_PG_CONFIG" --pkglibdir)"
[ -f "$MODDIR/pgcolumnar_objstore.so" ] \
	|| pgc_skip objstore "the object-store module is not installed"

HERE="$(dirname "${BASH_SOURCE[0]}")"
BUCKET="pgc-bucket"
PIDS=""
hc_teardown() { for p in $PIDS; do kill "$p" 2>/dev/null; done; pgc_teardown; }
trap hc_teardown EXIT INT TERM

CAP_PORT="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
CAPLOG="$PGC_WORKDIR/capture.log"
python3 "$HERE/header_capture_server.py" --port "$CAP_PORT" --log "$CAPLOG" \
	> "$PGC_WORKDIR/capture.out" 2>&1 &
PIDS="$PIDS $!"
pgc_await_ready "$PGC_WORKDIR/capture.out" "$!" "capture endpoint on port $CAP_PORT"
EP="http://127.0.0.1:$CAP_PORT"

# The marker an arm's bad value carries, and the value itself as SQL.
mk() { echo "X-Injected: [$1]"; }

# wire ARM -> "requests=0" or "reached", then " marker=N": the request heads whose
# request line names the arm's path, and how many times its marker reached the wire.
wire() {
	local r m
	r="$(grep -acE "^(GET|HEAD|PUT|POST|DELETE) [^ ]*/$1/" "$CAPLOG" 2>/dev/null)" || r=0
	m="$(grep -acF "$(mk "$1")" "$CAPLOG" 2>/dev/null)" || m=0
	if [ "${r:-0}" -gt 0 ]; then r=reached; else r="requests=0"; fi
	echo "$r marker=${m:-0}"
}

# refusal SQL PHRASE ARM -> the SQLSTATE when SQL is refused with PHRASE in its message
# and the arm's marker nowhere in the error; "SQLSTATE (echoes the value)" when the
# error carries the marker; "SQLSTATE (another refusal: MESSAGE)"; "no error" when it
# ran; nothing when the server could not be asked.
refusal() {
	local out st msg
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtA 2>&1 <<SQLEOF
\\set VERBOSITY verbose
$1;
SQLEOF
)"
	st="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): .*/\1/p' <<<"$out" | head -1)"
	msg="$(sed -n 's/^ERROR:  [0-9A-Z]\{5\}: //p' <<<"$out" | head -1)"
	if [ -n "$st" ]; then
		if grep -qF "[$3]" <<<"$out"; then echo "$st (echoes the value)"
		else case "$msg" in *"$2"*) echo "$st" ;; *) echo "$st (another refusal: $msg)" ;; esac; fi
	elif grep -q 'could not connect\|server closed the connection\|terminating connection' <<<"$out"; then
		:
	else
		echo "no error"
	fi
}

crashes() {
	local _n
	_n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$_n" in '' | *[!0-9]*) ;; *) echo "$_n" ;; esac
}
pg_restart_env() {
	pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m fast -w" >/dev/null 2>&1
	pgc_pg "unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_ENDPOINT_URL AWS_REGION AWS_DEFAULT_REGION AWS_PROFILE AWS_SHARED_CREDENTIALS_FILE AWS_CONFIG_FILE; $* pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1
	for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && return 0; sleep 0.5; done
	echo "FATAL: cluster did not come back after env restart"; exit 1
}
start_rest() {	# start_rest ARM EXTRA... -> LAST_CAT, a catalog whose table lives under ARM
	local port
	port="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
	python3 "$HERE/iceberg_rest_server.py" --port "$port" --log "$PGC_WORKDIR/rest_$port.log" \
		--namespace db --table t --metadata-location "s3://$BUCKET/$1/metadata.json" \
		"${@:2}" > "$PGC_WORKDIR/rest_$port.out" 2>&1 &
	PIDS="$PIDS $!"
	pgc_await_ready "$PGC_WORKDIR/rest_$port.out" "$!" "REST catalog fixture on port $port"
	LAST_CAT="http://127.0.0.1:$port"
}
scan() { echo "SELECT * FROM pgcolumnar.iceberg_rest_scan('$1','db','t') AS t(id bigint)"; }

# No AWS_* in the postmaster: the catalog and FDW arms sign with what they configure.
pg_restart_env
CRASHES_BEFORE="$(crashes)"
DENIED="was denied (HTTP 403"

# ---- the catalog's vended config ----------------------------------------------
start_rest v0 --vend-key VKEY0 --vend-secret vsecret0 --vend-region us-east-1 \
	--vend-token VTOK0 --vend-endpoint "$EP"
v0="$(refusal "$(scan "$LAST_CAT")" "$DENIED" v0)"
v0s="$(grep -acE 'Credential=VKEY0/[0-9]{8}/us-east-1/s3/aws4_request' "$CAPLOG")"
v0t="$(grep -acF 'x-amz-security-token: VTOK0' "$CAPLOG")"
check "an ordinary vended region, token and key reach the endpoint and sign the request" \
	"$v0; $(wire v0); signed=$([ "${v0s:-0}" -gt 0 ] && [ "${v0t:-0}" -gt 0 ] && echo yes || echo "no (credential lines ${v0s:-?}, token lines ${v0t:-?})")" \
	"28000; reached marker=0; signed=yes"

vend_arm() {	# vend_arm NAME ARM KEY PHRASE ARGS...
	start_rest "$2" "${@:5}"
	check "$1" "$(refusal "$(scan "$LAST_CAT")" "$4" "$2"); $(wire "$2")" "22023; requests=0 marker=0"
	echo "-- $2 wire: $(grep -aF "[$2]" "$CAPLOG" | head -2 | cat -A | tr '\n' ' ')"
}
VOK=(--vend-key VKEY --vend-secret vsecret --vend-region us-east-1 --vend-endpoint "$EP")
vend_arm "a vended s3.region with CR LF is refused before any request (22023)" v1 \
	s3.region 'vended "s3.region" may not contain CR or LF' \
	--vend-key VKEY --vend-secret vsecret --vend-region "us-east-1"$'\r\n'"$(mk v1)" --vend-endpoint "$EP"
vend_arm "a vended s3.session-token with CR LF is refused before any request (22023)" v2 \
	s3.session-token 'vended "s3.session-token" may not contain CR or LF' \
	"${VOK[@]}" --vend-token "VTOK"$'\r\n'"$(mk v2)"
vend_arm "a vended s3.access-key-id with CR LF is refused before any request (22023)" v3 \
	s3.access-key-id 'vended "s3.access-key-id" may not contain CR or LF' \
	--vend-key "VKEY"$'\r\n'"$(mk v3)" --vend-secret vsecret --vend-region us-east-1 --vend-endpoint "$EP"
vend_arm "a vended s3.endpoint with CR LF is refused before any request (22023)" v4 \
	s3.endpoint 'vended "s3.endpoint" may not contain CR or LF' \
	--vend-key VKEY --vend-secret vsecret --vend-region us-east-1 --vend-endpoint "$EP"$'\r\n'"$(mk v4)"
vend_arm "a vended s3.region with a bare CR is refused before any request (22023)" v5 \
	s3.region 'vended "s3.region" may not contain CR or LF' \
	--vend-key VKEY --vend-secret vsecret --vend-region "us-east-1"$'\r'"$(mk v5)" --vend-endpoint "$EP"
vend_arm "a vended s3.session-token with a bare LF is refused before any request (22023)" v6 \
	s3.session-token 'vended "s3.session-token" may not contain CR or LF' \
	"${VOK[@]}" --vend-token "VTOK"$'\n'"$(mk v6)"
# client.region, read when the catalog vends no s3.region
vend_arm "a vended client.region with CR LF is refused before any request (22023)" v7 \
	client.region 'vended "client.region" may not contain CR or LF' \
	"${VOK[@]}" --vend-client-region "us-east-1"$'\r\n'"$(mk v7)"

# ---- the FDW validator ----------------------------------------------------------
# E'...' literals: \r and \n are the characters.
bad() { echo "E'$1\\r\\n$(mk "$2")'"; }
srv() {	# srv NAME [REGION_SQL [ENDPOINT_SQL]] -> CREATE SERVER statement
	echo "CREATE SERVER $1 FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS (endpoint ${3:-'$EP'}, region ${2:-'us-east-1'})"
}
um() {	# um SERVER [AKID_SQL [SECRET_SQL [TOKEN_SQL]]] -> CREATE USER MAPPING statement
	local tok=""
	[ -n "${4:-}" ] && tok=", session_token $4"
	echo "CREATE USER MAPPING FOR postgres SERVER $1 OPTIONS (access_key_id ${2:-'FKEY'}, secret_access_key ${3:-'fsecret'}$tok)"
}
ftread() {	# ftread SERVER ARM -> create a foreign table under ARM's path on SERVER and read it
	q "CREATE FOREIGN TABLE ${2}_t (v int) SERVER $1 OPTIONS (path 's3://$BUCKET/$2/x.parquet')" >/dev/null
	q "SELECT * FROM ${2}_t" >/dev/null
}

q "$(srv f0)" >/dev/null
q "$(um f0 "'FKEY0'" "'fsecret0'" "'FTOK0'")" >/dev/null
check "an ordinary server and user mapping are accepted and their read reaches the endpoint" \
	"$(refusal "CREATE FOREIGN TABLE f0_t (v int) SERVER f0 OPTIONS (path 's3://$BUCKET/f0/x.parquet'); SELECT * FROM f0_t" "$DENIED" f0); $(wire f0)" \
	"28000; reached marker=0"

opt_phrase() { echo "\"$1\" option may not contain CR or LF"; }
create_arm() {	# create_arm NAME ARM OPTION SERVER CREATE_SQL [server]
	# A server arm then maps an ordinary user, so a server CREATE that was accepted
	# is read with credentials and its values reach the wire.
	check "$1" "$(refusal "$5" "$(opt_phrase "$3")" "$2"
		[ "${6:-}" = server ] && q "$(um "$4")" >/dev/null
		ftread "$4" "$2"); $(wire "$2")" \
		"22023; requests=0 marker=0"
}
create_arm "a server region with CR LF is refused at CREATE (22023)" f1 region f1 \
	"$(srv f1 "$(bad us-east-1 f1)")" server
create_arm "a server endpoint with CR LF is refused at CREATE (22023)" f2 endpoint f2 \
	"$(srv f2 "'us-east-1'" "$(bad "$EP" f2)")" server
create_arm "a server region with a bare CR is refused at CREATE (22023)" f3 region f3 \
	"$(srv f3 "E'us-east-1\\r$(mk f3)'")" server
for s in f4 f5 f6 f7; do q "$(srv $s)" >/dev/null; done
create_arm "a user mapping access_key_id with CR LF is refused at CREATE (22023)" f4 access_key_id f4 \
	"$(um f4 "$(bad FKEY f4)")"
create_arm "a user mapping secret_access_key with CR LF is refused at CREATE (22023)" f5 secret_access_key f5 \
	"$(um f5 "'FKEY'" "$(bad fsecret f5)")"
create_arm "a user mapping session_token with CR LF is refused at CREATE (22023)" f6 session_token f6 \
	"$(um f6 "'FKEY'" "'fsecret'" "$(bad FTOK f6)")"
create_arm "a user mapping session_token with a bare LF is refused at CREATE (22023)" f7 session_token f7 \
	"$(um f7 "'FKEY'" "'fsecret'" "E'FTOK\\n$(mk f7)'")"

# ALTER: the object exists with ordinary values, the ALTER is refused, and a read
# afterwards still reaches the endpoint with the ordinary value and no marker.
alter_arm() {	# alter_arm NAME ARM OPTION ALTER_SQL
	local r
	r="$(refusal "$4" "$(opt_phrase "$3")" "$2")"
	ftread "$2" "$2"
	check "$1" "$r; $(wire "$2")" "22023; reached marker=0"
}
for s in f8 f9 f10 f11; do q "$(srv $s)" >/dev/null; q "$(um $s)" >/dev/null; done
q "$(srv f12)" >/dev/null; q "$(um f12)" >/dev/null
alter_arm "a server region with CR LF is refused at ALTER (22023)" f8 region \
	"ALTER SERVER f8 OPTIONS (SET region $(bad us-east-1 f8))"
alter_arm "a server endpoint with CR LF is refused at ALTER (22023)" f9 endpoint \
	"ALTER SERVER f9 OPTIONS (SET endpoint $(bad "$EP" f9))"
alter_arm "a user mapping access_key_id with CR LF is refused at ALTER (22023)" f10 access_key_id \
	"ALTER USER MAPPING FOR postgres SERVER f10 OPTIONS (SET access_key_id $(bad FKEY f10))"
alter_arm "a user mapping secret_access_key with CR LF is refused at ALTER (22023)" f11 secret_access_key \
	"ALTER USER MAPPING FOR postgres SERVER f11 OPTIONS (SET secret_access_key $(bad fsecret f11))"
alter_arm "a user mapping session_token with CR LF is refused at ALTER (22023)" f12 session_token \
	"ALTER USER MAPPING FOR postgres SERVER f12 OPTIONS (ADD session_token $(bad FTOK f12))"

# ---- the signer, for options already in the catalog -------------------------------
# A superuser's UPDATE of the catalog stands in for an option stored before the
# validator refused it. Only the signer stands between it and the wire.
for s in g1 g2 g3; do q "$(srv $s)" >/dev/null; q "$(um $s)" >/dev/null; done
q "UPDATE pg_foreign_server SET srvoptions = ARRAY['endpoint=$EP', 'region=us-east-1' || chr(13) || chr(10) || '$(mk g1)'] WHERE srvname = 'g1'" >/dev/null
q "UPDATE pg_user_mapping SET umoptions = ARRAY['access_key_id=GKEY' || chr(13) || '$(mk g2)', 'secret_access_key=gsecret'] WHERE umserver = (SELECT oid FROM pg_foreign_server WHERE srvname = 'g2')" >/dev/null
q "UPDATE pg_user_mapping SET umoptions = ARRAY['access_key_id=GKEY', 'secret_access_key=gsecret', 'session_token=GTOK' || chr(10) || '$(mk g3)'] WHERE umserver = (SELECT oid FROM pg_foreign_server WHERE srvname = 'g3')" >/dev/null
check "premise: the three catalog rows carry their CR or LF" \
	"$(q "SELECT count(*) FROM pg_options_to_table((SELECT srvoptions FROM pg_foreign_server WHERE srvname = 'g1')) WHERE option_value ~ '[\r\n]'")$(q "SELECT count(*) FROM pg_user_mappings WHERE srvname IN ('g2','g3') AND array_to_string(umoptions, ',') ~ '[\r\n]'")" \
	"12"
q "CREATE FOREIGN TABLE g1_t (v int) SERVER g1 OPTIONS (path 's3://$BUCKET/g1/x.parquet')" >/dev/null
q "CREATE FOREIGN TABLE g2_t (v int) SERVER g2 OPTIONS (path 's3://$BUCKET/g2/x.parquet')" >/dev/null
q "CREATE TABLE g3_src (v int) USING pgcolumnar; INSERT INTO g3_src VALUES (1)" >/dev/null
check "the read signer refuses a stored region with CR LF (22023)" \
	"$(refusal "SELECT * FROM g1_t" "the S3 signing region may not contain CR or LF" g1); $(wire g1)" \
	"22023; requests=0 marker=0"
check "the read signer refuses a stored access key id with a bare CR (22023)" \
	"$(refusal "SELECT * FROM g2_t" "the S3 access key id may not contain CR or LF" g2); $(wire g2)" \
	"22023; requests=0 marker=0"
check "the write signer refuses a stored session token with a bare LF (22023)" \
	"$(refusal "SELECT pgcolumnar.export_parquet('g3_src', 's3://$BUCKET/g3/x.parquet', 'g3')" "the S3 session token may not contain CR or LF" g3); $(wire g3)" \
	"22023; requests=0 marker=0"

# ---- the postmaster environment -------------------------------------------------
ENVOK=("AWS_ENDPOINT_URL='$EP'" "AWS_ACCESS_KEY_ID=EKEY" "AWS_SECRET_ACCESS_KEY=esecret" \
	"AWS_REGION=us-east-1" "AWS_SESSION_TOKEN=ETOK")
rp() { echo "SELECT * FROM pgcolumnar.read_parquet('s3://$BUCKET/$1/x.parquet') AS t(v int)"; }
pg_restart_env "${ENVOK[@]}"
check "an ordinary environment reaches the endpoint" \
	"$(refusal "$(rp e0)" "$DENIED" e0); $(wire e0)" "28000; reached marker=0"
env_arm() {	# env_arm NAME ARM VAR ASSIGNMENTS...
	pg_restart_env "${@:4}"
	check "$1" "$(refusal "$(rp "$2")" "$3 in the server environment may not contain CR or LF" "$2"); $(wire "$2")" \
		"22023; requests=0 marker=0"
}
# $'...' is expanded by the shell that starts the postmaster.
env_arm "AWS_REGION with CR LF is refused before any request (22023)" e1 AWS_REGION \
	"${ENVOK[@]:0:3}" "AWS_SESSION_TOKEN=ETOK" "AWS_REGION=\$'us-east-1\\r\\n$(mk e1)'"
env_arm "AWS_DEFAULT_REGION with a bare CR is refused before any request (22023)" e2 AWS_DEFAULT_REGION \
	"${ENVOK[@]:0:3}" "AWS_DEFAULT_REGION=\$'us-east-1\\r$(mk e2)'"
env_arm "AWS_ACCESS_KEY_ID with CR LF is refused before any request (22023)" e3 AWS_ACCESS_KEY_ID \
	"AWS_ENDPOINT_URL='$EP'" "AWS_ACCESS_KEY_ID=\$'EKEY\\r\\n$(mk e3)'" "${ENVOK[@]:2}"
env_arm "AWS_SESSION_TOKEN with a bare LF is refused before any request (22023)" e4 AWS_SESSION_TOKEN \
	"${ENVOK[@]:0:4}" "AWS_SESSION_TOKEN=\$'ETOK\\n$(mk e4)'"
env_arm "AWS_ENDPOINT_URL with CR LF is refused before any request (22023)" e5 AWS_ENDPOINT_URL \
	"AWS_ENDPOINT_URL=\$'$EP\\r\\n$(mk e5)'" "${ENVOK[@]:1}"

check "no injected header line reached the endpoint in any arm" \
	"$(grep -ac 'X-Injected' "$CAPLOG")" "0"
_now="$(crashes)"
check "backend still up and no backend died during the arms" \
	"$([ "$(q 'SELECT 1')" = 1 ] && [ -n "$_now" ] && [ "$_now" = "$CRASHES_BEFORE" ] && echo yes || echo "no (crashes ${CRASHES_BEFORE:-?} -> ${_now:-?})")" "yes"

pgc_summary
