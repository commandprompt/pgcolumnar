#!/usr/bin/env bash
# S3 endpoint derived from the region (#2123 Part 1).
#
# A server with a region and no endpoint (no `endpoint` option, no
# AWS_ENDPOINT_URL) reads from https://s3.<region>.amazonaws.com, or
# .amazonaws.com.cn for cn-*. Only the aws, aws-cn and aws-us-gov partitions are
# derived; a region of another partition is refused by name (0A000), and a region
# that is not a region at all is refused before any host is built (22023).
#
# The derived host cannot be reached from a test, so the developer option
# pgcolumnar.objstore_debug_connect_to = 'HOST:PORT=ADDR:PORT' changes the address
# dialled, and nothing else: the allow-list, the Host header, SNI, certificate
# verification and the SigV4 scope all still use the derived host. The fixture
# serves a test-CA certificate for the derived names and logs, per signed request,
# the Host header, the SNI name and the scope's region (--hostlog). The arms below
# pin each of the hook's five conditions agreed on #2123:
#   1. the allow-list runs on the derived host before the hook (H1);
#   2. TLS verifies the derived name, not ADDR (H2);
#   3. exact match only, and a strict value parser (H3);
#   4. the scope region comes from the region, not the host (A7);
#   5. unset changes nothing, and only a superuser may set it (H5).
set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

python3 -c 'import pyarrow' 2>/dev/null || pgc_skip pyarrow "pyarrow is required to write the fixture"
command -v openssl >/dev/null || pgc_skip openssl "openssl CLI is required to generate the fixture PKI"

PKI="$PGC_WORKDIR/pki"
LOG="$PGC_WORKDIR/req.log"
HOSTLOG="$PGC_WORKDIR/host.log"
BUCKET="pgc-bucket"
AKID="PGCTESTKEYID"
SECRET="pgctest-secret-shhh"
SRV_PIDS=()

region_teardown() {
	local p
	for p in "${SRV_PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null; done
	pgc_teardown
}
trap region_teardown EXIT INT TERM

# ---- PKI: one CA; "aws" names every derived host (and 127.0.0.1 for the
# configured-endpoint arms); "nosan" names 127.0.0.1 only, so a client that
# verified ADDR instead of the derived name would accept it (H2) -------------
mkdir -p "$PKI"
openssl genrsa -out "$PKI/ca.key" 2048 2>/dev/null
openssl req -x509 -new -key "$PKI/ca.key" -subj "/CN=pgc-test-region-ca" \
	-days 30 -out "$PKI/ca.pem" 2>/dev/null
leaf() {  # leaf <name> <subjectAltName>
	openssl genrsa -out "$PKI/$1.key" 2048 2>/dev/null
	openssl req -new -key "$PKI/$1.key" -subj "/CN=$1" -out "$PKI/$1.csr" 2>/dev/null
	printf 'subjectAltName=%s\n' "$2" > "$PKI/$1.ext"
	openssl x509 -req -in "$PKI/$1.csr" -CA "$PKI/ca.pem" -CAkey "$PKI/ca.key" \
		-CAcreateserial -days 30 -extfile "$PKI/$1.ext" -out "$PKI/$1.pem" 2>/dev/null
}
leaf aws "DNS:s3.us-east-1.amazonaws.com,DNS:s3.eu-west-1.amazonaws.com,DNS:s3.cn-north-1.amazonaws.com.cn,DNS:s3.us-gov-west-1.amazonaws.com,DNS:$BUCKET.s3.us-east-1.amazonaws.com,IP:127.0.0.1"
leaf nosan "IP:127.0.0.1"
for f in ca aws nosan; do
	[ -s "$PKI/$f.pem" ] || { echo "FATAL: PKI generation failed for $f"; exit 1; }
done
check "premise: the aws certificate names the derived hosts and the nosan one does not" \
	"$(openssl x509 -in "$PKI/aws.pem" -noout -ext subjectAltName 2>/dev/null | grep -c 's3.us-east-1.amazonaws.com') $(openssl x509 -in "$PKI/nosan.pem" -noout -ext subjectAltName 2>/dev/null | grep -c 'amazonaws')" \
	"1 0"

# ---- the object: three rows -------------------------------------------------
mkdir -p "$PGC_WORKDIR/$BUCKET"
python3 - "$PGC_WORKDIR/$BUCKET/f.parquet" <<'PYEOF'
import sys
import pyarrow as pa, pyarrow.parquet as pq
pq.write_table(pa.table({"a": pa.array([1, 2, 3], pa.int64())}), sys.argv[1])
PYEOF
mkdir -p "$PGC_WORKDIR/my.bucket"
cp "$PGC_WORKDIR/$BUCKET/f.parquet" "$PGC_WORKDIR/my.bucket/f.parquet"

declare -A PORT
start_srv() {  # start_srv <name> <cert> [extra server args...]
	local name="$1" cert="$2"; shift 2
	PORT[$name]="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI" $((RANDOM)))"
	python3 "$(dirname "${BASH_SOURCE[0]}")/objstore_http_server.py" \
		--dir "$PGC_WORKDIR" --port "${PORT[$name]}" --log "$LOG" \
		--tls-cert "$PKI/$cert.pem" --tls-key "$PKI/$cert.key" \
		--sigv4-key "$AKID" --sigv4-secret "$SECRET" --sigv4-region ANY \
		--hostlog "$HOSTLOG" "$@" > "$PGC_WORKDIR/srv_$name.out" 2>&1 &
	SRV_PIDS+=($!)
	for _ in $(seq 1 50); do
		grep -q READY "$PGC_WORKDIR/srv_$name.out" 2>/dev/null && return 0
		sleep 0.1
	done
	echo "FATAL: server $name did not start"; exit 1
}
start_srv aws aws --virtual-host-base "s3.us-east-1.amazonaws.com"
start_srv nosan nosan
check_num "premise: both TLS servers are up" "${#SRV_PIDS[@]}" "2"
A="${PORT[aws]}"; N="${PORT[nosan]}"

# The postmaster's environment: the CA, and keys; no AWS_ENDPOINT_URL and no
# region, so each arm names its region on its server. env_restart sets the
# environment of the four precedence phases (A4).
env_restart() {  # env_restart [VAR=value ...]
	pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m fast -w" >/dev/null 2>&1
	pgc_pg "env -u AWS_ENDPOINT_URL -u AWS_REGION -u AWS_DEFAULT_REGION \
SSL_CERT_FILE='$PKI/ca.pem' AWS_ACCESS_KEY_ID='$AKID' AWS_SECRET_ACCESS_KEY='$SECRET' $* \
pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1
	for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && break; sleep 0.5; done
}
env_restart
CRASHES_BEFORE="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"

# 35 characters and grammatical, so only the 32-character cap refuses it (#2407 B1)
LONG35="us-$(printf 'a%.0s' $(seq 1 30))-1"
# the cap's boundary: 33 characters refused, 32 accepted (#2407)
LONG33="us-$(printf 'a%.0s' $(seq 1 28))-1"
LONG32="us-$(printf 'a%.0s' $(seq 1 27))-1"
psql_run "CREATE SERVER s_none FOREIGN DATA WRAPPER pgcolumnar_parquet;"
mk() {  # mk <table> <server options> [path]
	psql_run "CREATE SERVER s_$1 FOREIGN DATA WRAPPER pgcolumnar_parquet${2:+ OPTIONS ($2)};"
	psql_run "CREATE FOREIGN TABLE $1 (a int8) SERVER s_$1 OPTIONS (path '${3:-s3://$BUCKET/f.parquet}');"
}
mk use1  "region 'us-east-1'"
mk cnn1  "region 'cn-north-1'"
mk gov   "region 'us-gov-west-1'"
mk iso   "region 'us-iso-east-1'"
mk eusc  "region 'eusc-de-east-1'"
mk isob  "region 'us-isob-east-1'"
mk isof  "region 'us-isof-south-1'"
mk isoe  "region 'eu-isoe-west-1'"
mk nowhere "region 'us-east-1', endpoint 'https://pgc-nowhere.invalid'"
mk cfgep "region 'us-east-1', endpoint 'https://127.0.0.1:$A'"
mk scope "region 'eu-west-1', endpoint 'https://s3.us-east-1.amazonaws.com'"
mk dotted "region 'us-east-1'" "s3://my.bucket/f.parquet"
mk dotcfg "region 'us-east-1', endpoint 'https://s3.us-east-1.amazonaws.com'" "s3://my.bucket/f.parquet"
mk bad_host  "region 'x.evil.example/'"
mk bad_dot   "region 'us-east-1.evil'"
mk bad_upper "region 'US-EAST-1'"
mk bad_space "region 'us-east-1 '"
mk bad_az    "region 'us-east-1a'"
mk bad_long  "region '$LONG35'"
mk bad_long33 "region '$LONG33'"
mk ok_long32 "region '$LONG32'"
mk ok_d2     "region 'us-east-12'"
mk bad_d3    "region 'us-east-123'"
mk bad_f1    "region 'u-east-1'"
mk bad_f5    "region 'abcde-east-1'"
mk bad_n1    "region 'us-1'"
psql_run "CREATE FOREIGN TABLE envtab (a int8) SERVER s_none OPTIONS (path 's3://$BUCKET/f.parquet');"

# ---- helpers -----------------------------------------------------------------
# run "<SET lines>" "<query>": the session's settings, then the query, verbose.
run() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtA -v ON_ERROR_STOP=1 2>&1 <<SQLEOF
\\set VERBOSITY verbose
$1
$2;
SQLEOF
}
# ON_ERROR_STOP: a SET that fails (the hook unknown on a build without it, or a
# value refused) stops the session before the read, so no arm can fall through
# to the real host the hook was meant to redirect.
allow() { printf "SET pgcolumnar.objstore_allowed_endpoints = '%s';\n" "$1"; }
hook() { printf "SET pgcolumnar.objstore_debug_connect_to = '%s';\n" "$1"; }
# outcome: "<SQLSTATE> <message>" of the query's first error, or "rows:<value>".
outcome() {
	local out="$1" st msg
	st="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | tail -1)"
	if [ -n "$st" ]; then
		msg="$(sed -n 's/^ERROR:  [0-9A-Z]\{5\}: //p' <<<"$out" | tail -1)"
		echo "$st $msg"
	else
		echo "rows:$(grep -E '^[0-9]+$' <<<"$out" | tail -1)"
	fi
}
handshakes() { grep -c '^HANDSHAKE' "$LOG" 2>/dev/null | tr -d ' '; }
wait_up() { for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && return; sleep 0.5; done; }
H_USE1="s3.us-east-1.amazonaws.com"
H_CNN1="s3.cn-north-1.amazonaws.com.cn"
H_GOV="s3.us-gov-west-1.amazonaws.com"
H_EUW1="s3.eu-west-1.amazonaws.com"
to_aws() { printf '%s:443=127.0.0.1:%s' "$1" "$A"; }
# arm "<SET lines>" <table>: outcome, with the request log's handshakes before
# and after and the host log's last line, each read for this arm alone.
arm() {
	local hs0 out
	: > "$HOSTLOG"; hs0="$(handshakes)"
	out="$(run "$1" "SELECT sum(a) FROM $2")"
	wait_up
	ARM_OUT="$(outcome "$out")"
	ARM_HS=$(( $(handshakes) - hs0 ))
	ARM_HOST="$(tail -1 "$HOSTLOG" 2>/dev/null)"
}

# ---- A1: a region alone names the derived endpoint (main: 28000) ------------
arm "$(allow 127.0.0.1)" use1
check "A1: a server with only region 'us-east-1' is refused by the allow-list, naming s3.us-east-1.amazonaws.com:443" \
	"$ARM_OUT" "42501 columnar: endpoint \"$H_USE1:443\" is not in pgcolumnar.objstore_allowed_endpoints"

# ---- H1: the allow-list runs on the derived host before the hook -------------
arm "$(allow 127.0.0.1)$(hook "$(to_aws $H_USE1)")" use1
check "H1: with the hook set and the derived host not listed, the refusal still names the derived host, and nothing is dialled" \
	"$ARM_OUT hs:$ARM_HS" "42501 columnar: endpoint \"$H_USE1:443\" is not in pgcolumnar.objstore_allowed_endpoints hs:0"

# ---- A2: listed, the read reaches the fixture as s3.us-east-1 ----------------
arm "$(allow $H_USE1)$(hook "$(to_aws $H_USE1)")" use1
check "A2: listed and redirected, the read returns the rows" "$ARM_OUT" "rows:6"
check "A2: the fixture saw Host s3.us-east-1.amazonaws.com, SNI s3.us-east-1.amazonaws.com and a scope signed for us-east-1" \
	"$ARM_HOST" "HOST $H_USE1:443 SNI $H_USE1 SCOPE us-east-1"

# ---- A3: the cn and us-gov partitions; other partitions refused by name -------
arm "$(allow $H_CNN1)$(hook "$(to_aws $H_CNN1)")" cnn1
check "A3: cn-north-1 reads from s3.cn-north-1.amazonaws.com.cn, signed for cn-north-1" \
	"$ARM_OUT $ARM_HOST" "rows:6 HOST $H_CNN1:443 SNI $H_CNN1 SCOPE cn-north-1"
arm "$(allow $H_GOV)$(hook "$(to_aws $H_GOV)")" gov
check "A3: us-gov-west-1 reads from s3.us-gov-west-1.amazonaws.com, signed for us-gov-west-1" \
	"$ARM_OUT $ARM_HOST" "rows:6 HOST $H_GOV:443 SNI $H_GOV SCOPE us-gov-west-1"
for r in iso:us-iso-east-1 isob:us-isob-east-1 isof:us-isof-south-1 isoe:eu-isoe-west-1 eusc:eusc-de-east-1; do
	arm "$(allow 127.0.0.1)" "${r%%:*}"
	check "A3: region ${r#*:}, of a partition with no derived endpoint, is refused 0A000 by name, and nothing is dialled" \
		"$ARM_OUT hs:$ARM_HS" "0A000 columnar: no S3 endpoint can be derived for region \"${r#*:}\" hs:0"
done

# ---- A5: a string that is not a region builds no host ------------------------
for t in bad_host:'x.evil.example/' bad_dot:'us-east-1.evil' bad_upper:'US-EAST-1' \
		bad_space:'us-east-1 ' bad_az:'us-east-1a' bad_long:"$LONG35" bad_long33:"$LONG33" \
		bad_d3:'us-east-123' bad_f1:'u-east-1' bad_f5:'abcde-east-1' bad_n1:'us-1'; do
	arm "$(allow 127.0.0.1)" "${t%%:*}"
	check "A5: region '${t#*:}' is refused 22023 before any host is built" \
		"$ARM_OUT hs:$ARM_HS" "22023 columnar: \"${t#*:}\" is not an AWS region hs:0"
done

# ---- A5: the grammar's upper bounds are accepted -----------------------------
arm "$(allow 127.0.0.1)" ok_long32
check "A5: a 32-character region passes the grammar: the allow-list refuses s3.<it>.amazonaws.com:443" \
	"$ARM_OUT hs:$ARM_HS" "42501 columnar: endpoint \"s3.$LONG32.amazonaws.com:443\" is not in pgcolumnar.objstore_allowed_endpoints hs:0"
arm "$(allow 127.0.0.1)" ok_d2
check "A5: a two-digit region number passes the grammar: the allow-list refuses s3.us-east-12.amazonaws.com:443" \
	"$ARM_OUT hs:$ARM_HS" "42501 columnar: endpoint \"s3.us-east-12.amazonaws.com:443\" is not in pgcolumnar.objstore_allowed_endpoints hs:0"

# ---- A6: virtual-host addressing on a derived endpoint ------------------------
arm "SET pgcolumnar.objstore_s3_addressing = 'virtual';
$(allow $H_USE1)$(hook "$(to_aws "$BUCKET.$H_USE1")")" use1
check "A6: virtual-host addressing on the derived endpoint matches the allow-list entry s3.us-east-1.amazonaws.com and reads the rows from pgc-bucket.s3.us-east-1.amazonaws.com" \
	"$ARM_OUT $ARM_HOST" "rows:6 HOST $BUCKET.$H_USE1:443 SNI $BUCKET.$H_USE1 SCOPE us-east-1"
arm "SET pgcolumnar.objstore_s3_addressing = 'virtual';
$(allow $H_USE1)$(hook "$(to_aws "my.bucket.$H_USE1")")" dotted
check "A6: under virtual-host addressing a bucket with a dot is refused 22023 on a derived endpoint, and nothing is dialled" \
	"$ARM_OUT hs:$ARM_HS" "22023 columnar: bucket \"my.bucket\" has a dot, which virtual-host addressing on a derived endpoint cannot verify over TLS hs:0"
# Only virtual-host addressing on a DERIVED endpoint is refused (#2407 B2): under
# path addressing the bucket stays in the path, which the refusal's hint names, and
# a configured endpoint is the operator's, so the read goes on to TLS there.
arm "SET pgcolumnar.objstore_s3_addressing = 'path';
$(allow $H_USE1)$(hook "$(to_aws $H_USE1)")" dotted
check "A6: under path addressing a bucket with a dot reads on a derived endpoint" \
	"$ARM_OUT $ARM_HOST" "rows:6 HOST $H_USE1:443 SNI $H_USE1 SCOPE us-east-1"
arm "SET pgcolumnar.objstore_s3_addressing = 'virtual';
$(allow $H_USE1)$(hook "$(to_aws "my.bucket.$H_USE1")")" dotcfg
check "A6: under virtual-host addressing a bucket with a dot on a configured endpoint is not refused: it goes on to TLS, which the fixture's certificate fails" \
	"$(cut -d' ' -f1 <<<"$ARM_OUT") hs:$ARM_HS" "08006 hs:1"
# The refusal must not leak (#2407 N1): raised while TopMemoryContext was current,
# each one left the bucket name and host behind, about 100 bytes, for good.
N1_GROWTH="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
	-d "$PGC_DB" -qtA -v ON_ERROR_STOP=1 2>&1 <<'SQLEOF'
SET pgcolumnar.objstore_s3_addressing = 'virtual';
SET pgcolumnar.objstore_allowed_endpoints = 's3.us-east-1.amazonaws.com';
CREATE TEMP TABLE n1 (b bigint);
DO $$ BEGIN FOR i IN 1..50 LOOP BEGIN PERFORM sum(a) FROM dotted;
	EXCEPTION WHEN invalid_parameter_value THEN NULL; END; END LOOP; END $$;
INSERT INTO n1 SELECT total_bytes FROM pg_backend_memory_contexts WHERE name = 'TopMemoryContext';
DO $$ BEGIN FOR i IN 1..5000 LOOP BEGIN PERFORM sum(a) FROM dotted;
	EXCEPTION WHEN invalid_parameter_value THEN NULL; END; END LOOP; END $$;
SELECT (SELECT total_bytes FROM pg_backend_memory_contexts WHERE name = 'TopMemoryContext') - b FROM n1;
SQLEOF
)"
check "A6: 5000 refused dotted-bucket reads grow TopMemoryContext by less than 64 kB" \
	"$([ "$N1_GROWTH" -lt 65536 ] 2>/dev/null && echo yes || echo "no (grew [$N1_GROWTH] bytes)")" "yes"

# ---- A7: the scope region is the region, whatever the host --------------------
arm "$(allow $H_USE1)$(hook "$(to_aws $H_USE1)")" scope
check "A7: endpoint s3.us-east-1.amazonaws.com with region eu-west-1 is signed for eu-west-1" \
	"$ARM_OUT $ARM_HOST" "rows:6 HOST $H_USE1:443 SNI $H_USE1 SCOPE eu-west-1"

# ---- H2: TLS verifies the derived name, not the address dialled ---------------
arm "$(allow $H_USE1)$(hook "$H_USE1:443=127.0.0.1:$N")" use1
check "H2: redirected to a certificate that names 127.0.0.1 but not the derived host, the read fails verification" \
	"$(cut -d' ' -f1 <<<"$ARM_OUT") hs:$ARM_HS" "08006 hs:1"

# ---- H3: exact match only -------------------------------------------------------
# The endpoint is under .invalid, which never resolves (RFC 2606), so a hook that
# does not match leaves the read to fail at the resolver, with nothing dialled,
# and no arm can reach a real host. The control: the hook that does match.
arm "$(allow pgc-nowhere.invalid)$(hook "pgc-nowhere.invalid:443=127.0.0.1:$A")" nowhere
check "H3: control: the hook 'pgc-nowhere.invalid:443' matches and redirects the read, which fails verification there" \
	"$(cut -d' ' -f1 <<<"$ARM_OUT") hs:$ARM_HS" "08006 hs:1"
for v in "pgc-nowhere.invalid:4430=127.0.0.1:$A" \
		"PGC-NOWHERE.INVALID:443=127.0.0.1:$A" \
		"pgc-nowhere.inval:443=127.0.0.1:$A"; do
	arm "$(allow pgc-nowhere.invalid)$(hook "$v")" nowhere
	check "H3: hook '${v%%=*}' does not match pgc-nowhere.invalid:443, so the read is not redirected and fails to resolve" \
		"$(sed 's/": .*/"/' <<<"$ARM_OUT") hs:$ARM_HS" "08006 columnar: could not resolve \"pgc-nowhere.invalid\" hs:0"
done
for v in 'a:1' 'a=b:1' 'a:1=b' 'a:1=b:1,c:2=d:2' 'a:x=b:1' 'a:1=b:1 ' 'a:70000=b:1'; do
	got="$(run "" "SET pgcolumnar.objstore_debug_connect_to = '$v'" | sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): \(.*\)/\1 \2/p' | head -1)"
	check "H3: the hook value '$v' is refused 22023" \
		"$got" "22023 invalid value for parameter \"pgcolumnar.objstore_debug_connect_to\": \"$v\""
done

# ---- H5: unset changes nothing ---------------------------------------------------
check "H5: the hook is empty by default and hidden from SHOW ALL" \
	"$(q "SELECT current_setting('pgcolumnar.objstore_debug_connect_to') = '' AND NOT EXISTS (SELECT FROM pg_settings WHERE name = 'pgcolumnar.objstore_debug_connect_to')")" "t"
psql_run "CREATE ROLE region_plain LOGIN;" >/dev/null 2>&1
check "H5: a role that is not a superuser cannot set the hook" \
	"$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U region_plain -d "$PGC_DB" -qtA \
		-c "\\set VERBOSITY sqlstate" -c "SET pgcolumnar.objstore_debug_connect_to = 'a:1=b:2'" 2>&1 | sed -n 's/^ERROR:  //p' | head -1)" "42501"

# ---- A4: precedence, one arm per step (each phase restarts with its environment)
# Endpoint: server option > AWS_ENDPOINT_URL > derived. Region: server option >
# AWS_REGION > AWS_DEFAULT_REGION.
arm "$(allow 127.0.0.1)" cfgep
check "A4: a server endpoint wins over the derived one" \
	"$ARM_OUT $ARM_HOST" "rows:6 HOST 127.0.0.1:$A SNI - SCOPE us-east-1"
env_restart "AWS_ENDPOINT_URL='https://127.0.0.1:$A'" "AWS_REGION='us-east-1'"
arm "$(allow 127.0.0.1)$(hook "$(to_aws $H_USE1)")" envtab
check "A4: AWS_ENDPOINT_URL wins over the derived endpoint" \
	"$ARM_OUT $ARM_HOST" "rows:6 HOST 127.0.0.1:$A SNI - SCOPE us-east-1"
env_restart "AWS_REGION='eu-west-1'" "AWS_DEFAULT_REGION='us-gov-west-1'"
arm "$(allow $H_USE1)$(hook "$(to_aws $H_USE1)")" use1
check "A4: the server's region wins over AWS_REGION" \
	"$ARM_OUT $ARM_HOST" "rows:6 HOST $H_USE1:443 SNI $H_USE1 SCOPE us-east-1"
arm "$(allow $H_EUW1)$(hook "$(to_aws $H_EUW1)")" envtab
check "A4: AWS_REGION wins over AWS_DEFAULT_REGION" \
	"$ARM_OUT $ARM_HOST" "rows:6 HOST $H_EUW1:443 SNI $H_EUW1 SCOPE eu-west-1"
env_restart "AWS_DEFAULT_REGION='us-gov-west-1'"
arm "$(allow $H_GOV)$(hook "$(to_aws $H_GOV)")" envtab
check "A4: AWS_DEFAULT_REGION alone derives the endpoint" \
	"$ARM_OUT $ARM_HOST" "rows:6 HOST $H_GOV:443 SNI $H_GOV SCOPE us-gov-west-1"
env_restart
arm "$(allow 127.0.0.1)" envtab
check "A4: with no endpoint and no region, the read is refused 28000 asking for either" \
	"$ARM_OUT" "28000 columnar: reading \"s3://$BUCKET/f.parquet\" requires a region or an endpoint"
check "A4: and its hint names the region option, AWS_REGION, AWS_DEFAULT_REGION, the endpoint option and AWS_ENDPOINT_URL" \
	"$(run "$(allow 127.0.0.1)" "SELECT sum(a) FROM envtab" | sed -n 's/^HINT:  //p' | head -1)" \
	"To read from AWS S3, set the server's region option, or AWS_REGION or AWS_DEFAULT_REGION in the server environment. For any other S3 service, set its endpoint option, or AWS_ENDPOINT_URL."

# ---- A4: a CR or LF in the region's environment is refused by name (#2410) ----
# The derivation reads AWS_REGION and AWS_DEFAULT_REGION itself, so it refuses a
# CR or LF there the way the signer's reads do: naming the variable, never the value.
env_restart "AWS_REGION='us-east-1"$'\r\n'"X-Injected: [d1]'"
arm "$(allow 127.0.0.1)" envtab
ECHO="$(run "$(allow 127.0.0.1)" "SELECT sum(a) FROM envtab" | grep -c 'X-Injected')"
check "A4: AWS_REGION with CR LF on a derived endpoint is refused by name before any host is built, and its value is not echoed" \
	"$ARM_OUT hs:$ARM_HS echo:$ECHO" "22023 columnar: AWS_REGION in the server environment may not contain CR or LF hs:0 echo:0"
env_restart "AWS_DEFAULT_REGION='us-east-1"$'\r'"X-Injected: [d2]'"
arm "$(allow 127.0.0.1)" envtab
ECHO="$(run "$(allow 127.0.0.1)" "SELECT sum(a) FROM envtab" | grep -c 'X-Injected')"
check "A4: AWS_DEFAULT_REGION with a bare CR on a derived endpoint is refused by name before any host is built, and its value is not echoed" \
	"$ARM_OUT hs:$ARM_HS echo:$ECHO" "22023 columnar: AWS_DEFAULT_REGION in the server environment may not contain CR or LF hs:0 echo:0"
# ---- A4: userinfo in the endpoint is refused by its source, never echoed (#2424)
# The guard used to quote the endpoint, password included. AWS_ENDPOINT_URL is the
# server's environment, which a role that is not a superuser cannot otherwise read,
# so the refusal names where the endpoint came from and never its text. The read
# runs as such a role, through SET ROLE, and the guard fires before the allow-list.
psql_run "CREATE ROLE ep_reader;"
psql_run "GRANT USAGE ON FOREIGN SERVER s_none TO ep_reader;"
psql_run "GRANT SELECT ON envtab TO ep_reader;"
psql_run "GRANT pg_read_server_files TO ep_reader;"
psql_run "CREATE SERVER s_cfgui FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS (endpoint 'http://u:secretpw@127.0.0.1:1');"
psql_run "CREATE FOREIGN TABLE cfgui (a int8) SERVER s_cfgui OPTIONS (path 's3://$BUCKET/f.parquet');"
env_restart "AWS_ENDPOINT_URL='http://u:secretpw@127.0.0.1:1'" "AWS_REGION='us-east-1'"
UI_ENV="$(run "SET ROLE ep_reader;" "SELECT sum(a) FROM envtab")"
UI_CFG="$(run "" "SELECT sum(a) FROM cfgui")"
check "A4: userinfo in AWS_ENDPOINT_URL is refused naming the variable, to a role that is not a superuser" \
	"$(outcome "$UI_ENV")" "22023 columnar: the object-store endpoint from AWS_ENDPOINT_URL in the server environment carries userinfo, which is not supported"
check "A4: userinfo in the server's endpoint option is refused naming the option" \
	"$(outcome "$UI_CFG")" "22023 columnar: the object-store endpoint from the server's \"endpoint\" option carries userinfo, which is not supported"
check "A4: and the endpoint's password is in no part of either error, nor in the server log" \
	"client:$(cat <<<"$UI_ENV$UI_CFG" | grep -c secretpw) log:$(pgc_pg "grep -c secretpw '$PGC_LOGFILE'" 2>/dev/null)" "client:0 log:0"
env_restart

check "no backend died in this suite" \
	"$(( $(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null) - CRASHES_BEFORE ))" "0"

pgc_summary
