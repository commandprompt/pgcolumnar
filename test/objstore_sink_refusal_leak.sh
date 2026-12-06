#!/usr/bin/env bash
#
# pgColumnar objstore: a remote export refused while its target is resolved
# leaves nothing behind in TopMemoryContext (#2414).
#
# objstore_sink_create allocated the sink in TopMemoryContext (the struct, two
# StringInfo buffers, and a copy of the config with its endpoint, region, access
# key id, secret and token) and only then resolved the write handle. A refusal
# there (userinfo, no object path, a bad port, an s3:// target with no region or
# endpoint) raised with nothing pointing at the sink, so about 4 kB stayed for
# the life of the session, credentials included. The handle itself was freed by
# the module's resource-release callback.
#
# Each arm runs one kind of refused export 1000 times in one backend, after 50
# warm-up calls, and reads TopMemoryContext's used_bytes from
# pg_backend_memory_contexts before and after. used_bytes, not total_bytes:
# the context grows in doubling blocks, so once one block is big enough a
# leak fits in its free space and total_bytes stands still. Each arm reports
# the SQLSTATE of the last refusal, so it proves it measured the refusal it
# names, and whether the growth stayed under 16 kB, which is 16 bytes a call.
# The leak grew it by about 2.2 MB, and the fixed code by 0 bytes.
#
# No object-store server is needed: every refusal here fires before any
# network I/O. The control is the endpoint allow-list (42501), which refuses
# after the handle is resolved and never leaked.
#
# Removal proof: in TESTS.md.
#
# Usage:  test/objstore_sink_refusal_leak.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
export PGC_EXTRA_CONF="pgcolumnar.objstore_allowed_endpoints='127.0.0.1'"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

CRASHES_BEFORE="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
CRASHES_BEFORE="${CRASHES_BEFORE:-0}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
q "CREATE TABLE ex (id int, v text) USING pgcolumnar;
   INSERT INTO ex SELECT g, 'v'||g FROM generate_series(1,10) g;" >/dev/null
# A server whose endpoint names port 0, with a user mapping that carries
# credentials, so the server arm's leaked sink held a secret copy. The FDW
# validator refuses port 0 at CREATE (#2412), so the port is stored by a
# catalog UPDATE, as an endpoint stored before that check existed would be.
q "CREATE SERVER s0 FOREIGN DATA WRAPPER pgcolumnar_parquet
     OPTIONS (endpoint 'http://127.0.0.1:9', region 'us-east-1');
   CREATE USER MAPPING FOR postgres SERVER s0
     OPTIONS (access_key_id 'PGCTESTKEYID', secret_access_key 'pgctest-secret-shhh');
   UPDATE pg_foreign_server SET srvoptions = ARRAY['endpoint=http://127.0.0.1:0', 'region=us-east-1']
     WHERE srvname = 's0';" >/dev/null

# growth CALL -> "<sqlstate of the last refusal> <yes|no (grew [N] bytes)>"
# CALL is a PERFORM target, run in a PL/pgSQL loop that catches each error.
growth() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtA -v ON_ERROR_STOP=1 2>&1 <<SQLEOF | tail -1
CREATE TEMP TABLE m (b bigint, st text);
CREATE FUNCTION pg_temp.loop(n int) RETURNS text LANGUAGE plpgsql AS \$f\$
DECLARE st text := 'none';
BEGIN
	FOR i IN 1..n LOOP
		BEGIN PERFORM $1;
		EXCEPTION WHEN OTHERS THEN st := SQLSTATE; END;
	END LOOP;
	RETURN st;
END \$f\$;
SELECT pg_temp.loop(50) \gset
INSERT INTO m SELECT used_bytes, NULL FROM pg_backend_memory_contexts WHERE name = 'TopMemoryContext';
UPDATE m SET st = pg_temp.loop(1000);
SELECT st || ' ' || CASE WHEN g < 16384 THEN 'yes' ELSE 'no (grew [' || g || '] bytes)' END
  FROM (SELECT st, (SELECT used_bytes FROM pg_backend_memory_contexts
                     WHERE name = 'TopMemoryContext') - b AS g FROM m) s;
SQLEOF
}

xp() { echo "pgcolumnar.export_parquet('ex', '$1')"; }
xa() { echo "pgcolumnar.export_arrow('ex', '$1')"; }

check "1000 export_parquet calls refused for userinfo grow TopMemoryContext by less than 16 kB (22023)" \
	"$(growth "$(xp 'http://u@127.0.0.1:9/a/x.parquet')")" "22023 yes"
check "1000 export_parquet calls refused for no object path grow TopMemoryContext by less than 16 kB (22023)" \
	"$(growth "$(xp 'http://127.0.0.1:9')")" "22023 yes"
check "1000 export_parquet calls refused for port 0 grow TopMemoryContext by less than 16 kB (22023)" \
	"$(growth "$(xp 'http://127.0.0.1:0/a/x.parquet')")" "22023 yes"
check "1000 export_parquet calls to s3:// refused for no region or endpoint grow TopMemoryContext by less than 16 kB (28000)" \
	"$(growth "$(xp 's3://b/k.parquet')")" "28000 yes"
check "1000 export_parquet calls through a server with credentials, refused for its port 0, grow TopMemoryContext by less than 16 kB (22023)" \
	"$(growth "pgcolumnar.export_parquet('ex', 's3://b/k.parquet', 's0')")" "22023 yes"
check "1000 export_arrow calls refused for userinfo grow TopMemoryContext by less than 16 kB (22023)" \
	"$(growth "$(xa 'http://u@127.0.0.1:9/a/x.arrow')")" "22023 yes"
check "control: 1000 export_parquet calls refused by the allow-list, after the handle is resolved, grow TopMemoryContext by less than 16 kB (42501)" \
	"$(growth "$(xp 'http://10.255.255.1:9/a/x.parquet')")" "42501 yes"

check "no backend died in this suite" \
	"$(( $(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null) - CRASHES_BEFORE ))" "0"

pgc_summary
