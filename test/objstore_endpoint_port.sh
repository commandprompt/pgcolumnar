#!/usr/bin/env bash
#
# pgColumnar #2412: an endpoint or URL port with trailing junk is refused, not
# truncated to its leading digits.
#
# The object-store module read every port with a bare atoi, which stops at the first
# non-digit and drops the rest. So `http://host:9000x` connected to 9000 and
# `http://host:8O` (a letter O) to port 8, and nothing said a word. One parser now
# reads every port: a decimal number from 1 to 65535 that runs to the next "/" or to
# the end of the authority, and nothing else. Each source refuses a bad port with
# 22023, naming the source and never echoing a credential:
#
#   the FDW validator   a server's "endpoint" option, at CREATE and at ALTER
#   at read             a server "endpoint" already in the catalog, the catalog's
#                       vended "s3.endpoint", and AWS_ENDPOINT_URL
#   URL authorities     an http(s):// URL read by read_parquet, written by
#                       export_parquet, or named as an Iceberg REST catalog
#
# THE ENDPOINT IS A CAPTURE, NOT A STORE. test/header_capture_server.py logs the head
# of every request it receives and answers 403. Each arm reads a path of its own, so an
# arm counts its own requests. A junk port whose leading digits are the capture's own
# port is the sharp case: before the fix it reached the capture. A refusal arm passes
# only with 22023, the source's message, no request for its path, and no credential
# in the error.
#
# Controls: the capture's own port, with and without a trailing "/", reaches it; and
# ports 443 and 65535, and no port at all, are read as exactly that port. Those three
# use a host outside the allow-list, so the allow-list refusal names the host:port the
# parser produced, and nothing is ever connected.
#
# Usage:  test/objstore_endpoint_port.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
export PGC_EXTRA_CONF="pgcolumnar.objstore_allowed_endpoints='127.0.0.1'"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

MODDIR="$("$PGC_PG_CONFIG" --pkglibdir)"
[ -f "$MODDIR/pgcolumnar_objstore.so" ] \
	|| pgc_skip objstore "the object-store module is not installed"

HERE="$(dirname "${BASH_SOURCE[0]}")"
BUCKET="pgc-bucket"
AKID="AKIDPORT2412"
SECRET="SECRETPORT2412"
PIDS=""
ep_teardown() { for p in $PIDS; do kill "$p" 2>/dev/null; done; pgc_teardown; }
trap ep_teardown EXIT INT TERM

CAP_PORT="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
CAPLOG="$PGC_WORKDIR/capture.log"
python3 "$HERE/header_capture_server.py" --port "$CAP_PORT" --log "$CAPLOG" \
	> "$PGC_WORKDIR/capture.out" 2>&1 &
PIDS="$PIDS $!"
pgc_await_ready "$PGC_WORKDIR/capture.out" "$!" "capture endpoint on port $CAP_PORT"
H="127.0.0.1"
EP="http://$H:$CAP_PORT"

# wire ARM -> "reached" when a request head names the arm's path, else "requests=0"
wire() {
	local r
	r="$(grep -acE "^(GET|HEAD|PUT|POST|DELETE) [^ ]*/$1/" "$CAPLOG" 2>/dev/null)" || r=0
	if [ "${r:-0}" -gt 0 ]; then echo reached; else echo "requests=0"; fi
}

# refusal SQL PHRASE -> the SQLSTATE when SQL is refused with PHRASE in its message
# and no credential in the error; "SQLSTATE (echoes a credential)"; "SQLSTATE
# (another refusal: MESSAGE)"; "no error" when it ran; nothing when the server
# could not be asked.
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
		if grep -qF "PORT2412" <<<"$out"; then echo "$st (echoes a credential)"
		else case "$msg" in *"$2"*) echo "$st" ;; *) echo "$st (another refusal: $msg)" ;; esac; fi
	elif grep -q 'could not connect\|server closed the connection\|terminating connection' <<<"$out"; then
		:
	else
		echo "no error"
	fi
}

# seen SQL -> the host:port the allow-list refusal names, or what happened instead
seen() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtA -c "$1" 2>&1)"
	case "$out" in
		*'is not in pgcolumnar.objstore_allowed_endpoints'*)
			sed -n 's/.*endpoint "\([^"]*\)" is not in pgcolumnar.objstore_allowed_endpoints.*/\1/p' <<<"$out" | head -1 ;;
		*ERROR*) echo "another error: $(grep -m1 ERROR <<<"$out")" ;;
		*) echo "no error" ;;
	esac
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
rp() { echo "SELECT * FROM pgcolumnar.read_parquet('$1') AS t(v int)"; }

# No AWS_* in the postmaster: the FDW and catalog arms sign with what they configure.
pg_restart_env
CRASHES_BEFORE="$(crashes)"
DENIED="was denied (HTTP 403"
# The controls read a host outside the allow-list, so its refusal names the port.
check "premise: the allow-list names 127.0.0.1 alone" \
	"$(q "SELECT current_setting('pgcolumnar.objstore_allowed_endpoints')")" "127.0.0.1"

# ---- the FDW validator ------------------------------------------------------------
srv() {	# srv NAME ENDPOINT -> CREATE SERVER statement
	echo "CREATE SERVER $1 FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS (endpoint '$2', region 'us-east-1')"
}
um() { echo "CREATE USER MAPPING FOR postgres SERVER $1 OPTIONS (access_key_id '$AKID', secret_access_key '$SECRET')"; }
ft() { echo "CREATE FOREIGN TABLE ${2}_t (v int) SERVER $1 OPTIONS (path 's3://$BUCKET/$2/x.parquet')"; }
ftread() { q "$(ft "$1" "$2")" >/dev/null; q "SELECT * FROM ${2}_t" >/dev/null; }
OPT='"endpoint" option has an invalid port'

q "$(srv k0 "$EP")" >/dev/null; q "$(um k0)" >/dev/null
check "an endpoint at the capture's port reaches it" \
	"$(refusal "$(ft k0 k0); SELECT * FROM k0_t" "$DENIED"); $(wire k0)" "28000; reached"
q "$(srv k1 "$EP/")" >/dev/null; q "$(um k1)" >/dev/null
check "an endpoint with a trailing / reaches it" \
	"$(refusal "$(ft k1 k1); SELECT * FROM k1_t" "$DENIED"); $(wire k1)" "28000; reached"
ctl() {	# ctl SERVER ENDPOINT -> "accepted; HOST:PORT the read names"
	local c
	c="$(refusal "$(srv "$1" "$2")" "-")"
	q "$(um "$1")" >/dev/null; q "$(ft "$1" "$1")" >/dev/null
	echo "${c/no error/accepted}; $(seen "SELECT * FROM ${1}_t")"
}
check "an endpoint at port 443 is accepted and read at port 443" \
	"$(ctl k2 "http://ctl.invalid:443")" "accepted; ctl.invalid:443"
check "an endpoint at port 65535 is accepted and read at port 65535" \
	"$(ctl k3 "http://ctl.invalid:65535/")" "accepted; ctl.invalid:65535"
check "an http endpoint with no port is accepted and read at port 80" \
	"$(ctl k4 "http://ctl.invalid")" "accepted; ctl.invalid:80"
# #2407's endpoint derived from the region, https://s3.<region>.amazonaws.com, has no
# port and goes through the same parser, so it is read at 443.
q "CREATE SERVER k5 FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS (region 'us-east-1')" >/dev/null
q "$(um k5)" >/dev/null; q "$(ft k5 k5)" >/dev/null
check "an endpoint derived from the region has no port and is read at port 443" \
	"$(seen "SELECT * FROM k5_t")" "s3.us-east-1.amazonaws.com:443"
# A leading zero is decimal: base 10, so :010 is port 10 and never octal 8.
check "an endpoint port with a leading zero is read in decimal" \
	"$(ctl k6 "http://ctl.invalid:010")" "accepted; ctl.invalid:10"

create_arm() {	# create_arm NAME ARM ENDPOINT
	# An accepted CREATE is then mapped and read, so a value that slipped through
	# shows where it went.
	check "$1" "$(refusal "$(srv "$2" "$3")" "$OPT"
		q "$(um "$2")" >/dev/null; ftread "$2" "$2"); $(wire "$2")" \
		"22023; requests=0"
}
create_arm "a server endpoint port with trailing junk is refused at CREATE (22023)" c1 "${EP}junk"
create_arm "a server endpoint port with a letter O for a zero is refused at CREATE (22023)" c2 "http://$H:8O"
create_arm "a server endpoint port 0 is refused at CREATE (22023)" c3 "http://$H:0"
create_arm "a server endpoint port 65536 is refused at CREATE (22023)" c4 "http://$H:65536"
create_arm "a server endpoint port with a sign is refused at CREATE (22023)" c5 "http://$H:+$CAP_PORT"
create_arm "a server endpoint port with a non-letter tail is refused at CREATE (22023)" c6 "${EP}.0/"
create_arm "a server endpoint with an empty port is refused at CREATE (22023)" c7 "http://$H:/"
# The validator leaves userinfo to the read-time guard only when the '@' is in the
# AUTHORITY. One in the path does not switch the port check off.
create_arm "a server endpoint port with trailing junk and an @ only in its path is refused at CREATE (22023)" c8 "${EP}junk/a@b"
# Hex is not a port: base 10 only, so 0x<capture port> never reaches the capture.
HEXCAP="0x$(printf '%x' "$CAP_PORT")"
create_arm "a server endpoint port written in hex is refused at CREATE (22023)" c9 "http://$H:$HEXCAP"

# ALTER: the server exists with the capture's endpoint, the ALTER is refused, and a
# read afterwards still reaches the capture through the endpoint it kept.
alter_arm() {	# alter_arm NAME ARM ENDPOINT
	local r
	q "$(srv "$2" "$EP")" >/dev/null; q "$(um "$2")" >/dev/null
	r="$(refusal "ALTER SERVER $2 OPTIONS (SET endpoint '$3')" "$OPT")"
	ftread "$2" "$2"
	check "$1" "$r; $(wire "$2")" "22023; reached"
}
alter_arm "a server endpoint port with trailing junk is refused at ALTER (22023)" a1 "${EP}junk"
alter_arm "a server endpoint port with a letter O for a zero is refused at ALTER (22023)" a2 "http://$H:8O"
alter_arm "a server endpoint port 0 is refused at ALTER (22023)" a3 "http://$H:0"

# ---- a server endpoint already in the catalog --------------------------------------
# A superuser's UPDATE stands in for an endpoint stored before the validator checked
# its port. Only the read-time parse stands between it and the wire.
q "$(srv g1 "$EP")" >/dev/null; q "$(um g1)" >/dev/null
q "UPDATE pg_foreign_server SET srvoptions = ARRAY['endpoint=${EP}junk', 'region=us-east-1'] WHERE srvname = 'g1'" >/dev/null
q "$(ft g1 g1)" >/dev/null
check "a stored server endpoint port with trailing junk is refused at read (22023)" \
	"$(refusal "SELECT * FROM g1_t" "the server's \"endpoint\" option has an invalid port"); $(wire g1)" \
	"22023; requests=0"

# ---- the catalog's vended s3.endpoint -----------------------------------------------
VEND=(--vend-key "$AKID" --vend-secret "$SECRET" --vend-region us-east-1)
start_rest vd0 "${VEND[@]}" --vend-endpoint "$EP"
check "a vended s3.endpoint at the capture's port reaches it" \
	"$(refusal "$(scan "$LAST_CAT")" "$DENIED"); $(wire vd0)" "28000; reached"
vend_arm() {	# vend_arm NAME ARM ENDPOINT
	start_rest "$2" "${VEND[@]}" --vend-endpoint "$3"
	check "$1" "$(refusal "$(scan "$LAST_CAT")" "the catalog's vended \"s3.endpoint\" has an invalid port"); $(wire "$2")" \
		"22023; requests=0"
}
vend_arm "a vended s3.endpoint port with trailing junk is refused at read (22023)" vd1 "${EP}junk"
vend_arm "a vended s3.endpoint port with a letter O for a zero is refused at read (22023)" vd2 "http://$H:8O"
vend_arm "a vended s3.endpoint port 0 is refused at read (22023)" vd3 "http://$H:0"

# ---- the URL authorities ----------------------------------------------------------
URLP='has an invalid port'
q "CREATE TABLE src (v int) USING pgcolumnar; INSERT INTO src VALUES (1)" >/dev/null
xp() { echo "SELECT pgcolumnar.export_parquet('src', '$1')"; }
check "a read_parquet URL at the capture's port reaches it" \
	"$(refusal "$(rp "$EP/u0/x.parquet")" "$DENIED"); $(wire u0)" "28000; reached"
check "an export_parquet URL at the capture's port reaches it" \
	"$(refusal "$(xp "$EP/x0/x.parquet")" "$DENIED"); $(wire x0)" "28000; reached"
check "an Iceberg REST catalog URI at the capture's port reaches it" \
	"$(refusal "$(scan "$EP/r0")" "the REST catalog refused the request"); $(wire r0)" "28000; reached"
url_arm() {	# url_arm NAME ARM SQL
	check "$1" "$(refusal "$3" "$URLP"); $(wire "$2")" "22023; requests=0"
}
url_arm "a read_parquet URL port with trailing junk is refused (22023)" u1 "$(rp "${EP}junk/u1/x.parquet")"
url_arm "a read_parquet URL port 65536 is refused (22023)" u2 "$(rp "http://$H:65536/u2/x.parquet")"
url_arm "a read_parquet URL port 0 is refused (22023)" u3 "$(rp "http://$H:0/u3/x.parquet")"
url_arm "a read_parquet URL port written in hex is refused (22023)" u4 "$(rp "http://$H:$HEXCAP/u4/x.parquet")"
url_arm "an export_parquet URL port with trailing junk is refused (22023)" x1 "$(xp "${EP}junk/x1/x.parquet")"
url_arm "an export_parquet URL port with a letter O for a zero is refused (22023)" x2 "$(xp "http://$H:8O/x2/x.parquet")"
url_arm "an Iceberg REST catalog URI port with trailing junk is refused (22023)" r1 "$(scan "${EP}junk/r1")"
url_arm "an Iceberg REST catalog URI port 0 is refused (22023)" r2 "$(scan "http://$H:0/r2")"

# ---- the postmaster environment ---------------------------------------------------
ENVC=("AWS_ACCESS_KEY_ID=$AKID" "AWS_SECRET_ACCESS_KEY=$SECRET" "AWS_REGION=us-east-1")
pg_restart_env "AWS_ENDPOINT_URL='$EP'" "${ENVC[@]}"
check "an AWS_ENDPOINT_URL at the capture's port reaches it" \
	"$(refusal "$(rp "s3://$BUCKET/e0/x.parquet")" "$DENIED"); $(wire e0)" "28000; reached"
env_arm() {	# env_arm NAME ARM ENDPOINT
	pg_restart_env "AWS_ENDPOINT_URL='$3'" "${ENVC[@]}"
	check "$1" "$(refusal "$(rp "s3://$BUCKET/$2/x.parquet")" "AWS_ENDPOINT_URL in the server environment has an invalid port"); $(wire "$2")" \
		"22023; requests=0"
}
env_arm "an AWS_ENDPOINT_URL port with trailing junk is refused at read (22023)" e1 "${EP}junk"
env_arm "an AWS_ENDPOINT_URL port with a letter O for a zero is refused at read (22023)" e2 "http://$H:8O"
env_arm "an AWS_ENDPOINT_URL port 0 is refused at read (22023)" e3 "http://$H:0"
env_arm "an AWS_ENDPOINT_URL port 65536 is refused at read (22023)" e4 "http://$H:65536/"
# The port is refused before the region and the credentials are resolved, so a bad
# port is named even when neither is set (not 28000 asking for a region).
pg_restart_env "AWS_ENDPOINT_URL='${EP}junk'"
check "an AWS_ENDPOINT_URL port with trailing junk is refused before the missing region and credentials (22023)" \
	"$(refusal "$(rp "s3://$BUCKET/e6/x.parquet")" "AWS_ENDPOINT_URL in the server environment has an invalid port"); $(wire e6)" \
	"22023; requests=0"
# IPv6 literals are not supported (#1785). The bracket's first colon reads as the
# port, so the endpoint was refused at read before this change, and still is.
pg_restart_env "AWS_ENDPOINT_URL='http://[::1]:$CAP_PORT'" "${ENVC[@]}"
check "an IPv6 literal AWS_ENDPOINT_URL is still refused before any request (22023)" \
	"$(refusal "$(rp "s3://$BUCKET/e5/x.parquet")" "invalid"); $(wire e5)" "22023; requests=0"

_now="$(crashes)"
check "backend still up and no backend died during the arms" \
	"$([ "$(q 'SELECT 1')" = 1 ] && [ -n "$_now" ] && [ "$_now" = "$CRASHES_BEFORE" ] && echo yes || echo "no (crashes ${CRASHES_BEFORE:-?} -> ${_now:-?})")" "yes"

pgc_summary
