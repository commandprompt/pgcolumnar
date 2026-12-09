#!/usr/bin/env bash
#
# Columnar as a logical replication APPLY TARGET (#435).
#
# test/replication.sh covers physical replication and columnar as a publisher. This is the
# other direction, and it is the shape most likely to bring users: a heap OLTP table on the
# publisher, a columnar mirror on the subscriber for analytics.
#
# Two facts are pinned here:
#
#  1. An INSERT-only publication works end to end. Initial sync and streamed INSERTs use
#     COPY and table_tuple_insert, neither of which takes a tuple lock.
#
#  2. A publication that carries UPDATE and DELETE applies them. Core takes a tuple lock
#     for every applied UPDATE and DELETE. Before row locks (#2095) that raised an error,
#     and the apply worker retried the same transaction forever. test/row_locking_apply.sh
#     covers the apply paths in depth; this file keeps the end-to-end round trip.
#
# Usage:  test/logical_subscriber.sh [PG_CONFIG]
# Written fresh for pgColumnar.
set -uo pipefail
# The publisher needs logical decoding. Real newlines, not a literal \n: lib.sh appends
# PGC_EXTRA_CONF with printf '%s\n', so an escaped one lands as a single broken line.
PGC_EXTRA_CONF="${PGC_EXTRA_CONF:-}wal_level=logical
max_wal_senders=10
max_replication_slots=10
max_locks_per_transaction=256"
export PGC_EXTRA_CONF
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

check "premise: the publisher has logical decoding on" "$(q 'SHOW wal_level')" "logical"

# The subscriber needs a cluster and a port of its own. Same reasoning as
# replication.sh's picker: probe, then bind, and treat "no free port" as a visible SKIP
# rather than a silent pass.
SUB_DIR="$PGC_WORKDIR/subscriber"
SUB_LOG="$PGC_WORKDIR/subscriber.log"
pick_port() {
	local c
	for _ in $(seq 1 40); do
		c=$(( PGC_PORT_LO + RANDOM % (PGC_PORT_HI - PGC_PORT_LO) ))
		[ "$c" = "$PGC_PORT" ] && continue
		(exec 3<>"/dev/tcp/127.0.0.1/$c") 2>/dev/null || { echo "$c"; return; }
	done
	echo 0
}
SUB_PORT="$(pick_port)"
if [ "$SUB_PORT" = 0 ]; then
	check_skip "the logical subscriber round trip" "SKIP  no free port for the subscriber cluster" "no free port for the subscriber cluster"
	pgc_summary; exit 0
fi

# -U postgres, as lib.sh's own initdb (#1341): every SUB call connects as postgres,
# and without it the bootstrap role is the OS user, so a run under any other user
# failed every subscriber reading with "role postgres does not exist".
pgc_pg "initdb -U postgres -D '$SUB_DIR' -A trust" >/dev/null 2>&1
{ echo "port=$SUB_PORT"; echo "listen_addresses='127.0.0.1'"; echo "wal_level=logical";
  echo "max_locks_per_transaction=256";
  echo "shared_preload_libraries='pgcolumnar'"; } >> "$SUB_DIR/postgresql.conf" 2>/dev/null ||
  pgc_pg "printf 'port=%s\nlisten_addresses=%s\nwal_level=logical\nmax_locks_per_transaction=256\nshared_preload_libraries=%s\n' \
	'$SUB_PORT' \"'127.0.0.1'\" \"'pgcolumnar'\" >> '$SUB_DIR/postgresql.conf'"
pgc_pg "pg_ctl -D '$SUB_DIR' -l '$SUB_LOG' start -w" >/dev/null 2>&1
# Ends in pgc_teardown, which is not optional. pgc_setup installs
# `trap pgc_teardown EXIT`, and a second `trap ... EXIT` REPLACES it rather than
# adding to it, so this used to stop the subscriber and leave the publisher
# cluster running: measured at one orphaned postmaster per run, from a box with
# none. Orphans hold ports, the band is finite, and a suite that cannot get one
# fails after 8 start attempts with "could not create any TCP/IP sockets" -- a red
# that is indistinguishable from a real one and lands on whichever suite drew that
# port. replication.sh's sb_teardown has always chained this way (#470).
sub_cleanup() {
	pgc_pg "pg_ctl -D '$SUB_DIR' -m immediate stop" >/dev/null 2>&1 || true
	pgc_teardown
}
trap sub_cleanup EXIT

SUB() { env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$SUB_PORT" -U postgres \
	-d postgres -At -q -c "$1" 2>&1; }

check "premise: the subscriber cluster answers" \
	"$(SUB 'SELECT 1')" "1"
check "premise: the subscriber loaded pgcolumnar" \
	"$(SUB "CREATE EXTENSION IF NOT EXISTS pgcolumnar; SELECT count(*) FROM pg_extension WHERE extname='pgcolumnar'" | tail -1)" "1"

# ---- 1. the working pattern: publish inserts only ---------------------------
psql_run "CREATE TABLE src (id int PRIMARY KEY, v text);
	INSERT INTO src SELECT g, 'v'||g FROM generate_series(1,10) g;
	CREATE PUBLICATION p_ins FOR TABLE src WITH (publish = 'insert');" >/dev/null 2>&1
SUB "CREATE TABLE src (id int PRIMARY KEY, v text) USING pgcolumnar;" >/dev/null 2>&1
SUB "CREATE SUBSCRIPTION s_ins CONNECTION 'host=127.0.0.1 port=$PGC_PORT user=postgres dbname=$PGC_DB' PUBLICATION p_ins;" >/dev/null 2>&1
for _ in $(seq 1 30); do [ "$(SUB 'SELECT count(*) FROM src')" = "10" ] && break; sleep 1; done
check "insert-only: initial sync copied every row" "$(SUB 'SELECT count(*) FROM src')" "10"

psql_run "INSERT INTO src SELECT g, 'v'||g FROM generate_series(11,15) g;" >/dev/null 2>&1
for _ in $(seq 1 30); do [ "$(SUB 'SELECT count(*) FROM src')" = "15" ] && break; sleep 1; done
check "insert-only: streamed INSERTs applied" "$(SUB 'SELECT count(*) FROM src')" "15"

# An INSERT committed after the UPDATE: once it has arrived, the UPDATE before it in the
# stream has been processed. A fixed sleep proved nothing. With the subscription disabled
# before the UPDATE, or with streamed INSERTs failing, both checks below used to pass:
# nothing had been applied, so nothing had been applied wrongly.
psql_run "UPDATE src SET v = 'changed' WHERE id = 1;" >/dev/null 2>&1
psql_run "INSERT INTO src VALUES (16, 'after the update');" >/dev/null 2>&1
for _ in $(seq 1 30); do [ "$(SUB 'SELECT count(*) FROM src WHERE id = 16')" = "1" ] && break; sleep 1; done
SENTINEL="$(SUB 'SELECT count(*) FROM src WHERE id = 16')"
after_sentinel() {	# reading -> the reading, or "no reading" when the sentinel never arrived
	if [ "$SENTINEL" = "1" ]; then echo "$1"
	else echo "no reading (the INSERT after the UPDATE never arrived: [$SENTINEL]; reading [$1])"; fi
}
check "insert-only: the UPDATE is skipped by design, not applied" \
	"$(after_sentinel "$(SUB "SELECT v FROM src WHERE id = 1")")" "v1"
check "insert-only: no apply errors" \
	"$(after_sentinel "$(SUB "SELECT coalesce(sum(apply_error_count),0)::text FROM pg_stat_subscription_stats" | tail -1)")" "0"

# ---- 1b. the apply worker's xmin (#2101) -------------------------------------
# One publication carries two tables. On the subscriber, xh is heap and xc is
# columnar. Each remote transaction writes both, and the apply worker replays it
# as one local transaction, so each columnar row must carry the xmin of the heap
# row applied with it. Both tables start empty: the initial sync copies each
# table in its own transaction, and that would compare nothing.
psql_run "CREATE TABLE xh (id int PRIMARY KEY, v text);
	CREATE TABLE xc (id int PRIMARY KEY, v text);
	CREATE PUBLICATION p_x FOR TABLE xh, xc WITH (publish = 'insert');" >/dev/null 2>&1
SUB "CREATE TABLE xh (id int PRIMARY KEY, v text);
	CREATE TABLE xc (id int PRIMARY KEY, v text) USING pgcolumnar;" >/dev/null 2>&1
SUB "CREATE SUBSCRIPTION s_x CONNECTION 'host=127.0.0.1 port=$PGC_PORT user=postgres dbname=$PGC_DB' PUBLICATION p_x;" >/dev/null 2>&1
for _ in $(seq 1 30); do [ "$(SUB "SELECT count(*) FROM pg_subscription_rel WHERE srsubstate <> 'r'")" = "0" ] && break; sleep 1; done
psql_run "BEGIN; INSERT INTO xh VALUES (1, 'a'), (2, 'b'); INSERT INTO xc VALUES (1, 'a'), (2, 'b'); COMMIT;" >/dev/null 2>&1
psql_run "BEGIN; INSERT INTO xh VALUES (3, 'c'); INSERT INTO xc VALUES (3, 'c'); COMMIT;" >/dev/null 2>&1
for _ in $(seq 1 30); do [ "$(SUB 'SELECT count(*) FROM xc')" = "3" ] && [ "$(SUB 'SELECT count(*) FROM xh')" = "3" ] && break; sleep 1; done
check "premise: on the subscriber, heap rows from two remote transactions carry two xmins, one per transaction" \
	"$(SUB "SELECT count(*) || '|' || count(DISTINCT xmin::text) || '|' || (count(DISTINCT xmin::text) FILTER (WHERE id <= 2) = 1) FROM xh")" "3|2|true"
check "on the subscriber, a columnar row applied by logical replication carries the xmin of the heap row applied with it" \
	"$(SUB "SELECT string_agg(c.id || ':' || (c.xmin::text = h.xmin::text), ',' ORDER BY c.id) FROM xc c JOIN xh h USING (id)")" "1:true,2:true,3:true"
SUB "DROP SUBSCRIPTION s_x;" >/dev/null 2>&1

# ---- 2. a publication carrying UPDATE and DELETE ----------------------------
psql_run "CREATE TABLE upd (id int PRIMARY KEY, v text);
	INSERT INTO upd SELECT g, 'v'||g FROM generate_series(1,5) g;
	CREATE PUBLICATION p_all FOR TABLE upd;" >/dev/null 2>&1
SUB "CREATE TABLE upd (id int PRIMARY KEY, v text) USING pgcolumnar;" >/dev/null 2>&1
SUB "CREATE SUBSCRIPTION s_all CONNECTION 'host=127.0.0.1 port=$PGC_PORT user=postgres dbname=$PGC_DB' PUBLICATION p_all;" >/dev/null 2>&1
for _ in $(seq 1 30); do [ "$(SUB 'SELECT count(*) FROM upd')" = "5" ] && break; sleep 1; done
check "the second subscription synced before the UPDATE" \
	"$(SUB 'SELECT count(*) FROM upd')" "5"

psql_run "UPDATE upd SET v = 'changed' WHERE id = 1;" >/dev/null 2>&1
for _ in $(seq 1 30); do [ "$(SUB "SELECT v FROM upd WHERE id = 1")" = "changed" ] && break; sleep 1; done
# Read as "publisher -> subscriber", so an UPDATE never sent cannot pass.
check "an UPDATE carried by the publication applies on the columnar subscriber" \
	"$(q "SELECT v FROM upd WHERE id = 1") -> $(SUB "SELECT v FROM upd WHERE id = 1")" "changed -> changed"
psql_run "DELETE FROM upd WHERE id = 2;" >/dev/null 2>&1
for _ in $(seq 1 30); do [ "$(SUB 'SELECT count(*) FROM upd')" = "4" ] && break; sleep 1; done
check "a DELETE carried by the publication applies on the columnar subscriber" \
	"$(q "SELECT count(*) FROM upd") -> $(SUB "SELECT count(*) FROM upd")" "4 -> 4"
log_has() { pgc_pg "grep -c '$1' '$SUB_LOG' 2>/dev/null || echo 0" | tail -1; }
# Read only once both applied: with nothing applied, an empty log used to pass.
check "the subscriber's log holds no row-locking or apply refusal" \
	"$(if [ "$(SUB "SELECT count(*) FILTER (WHERE v = 'changed') || ':' || count(*) FROM upd")" != "1:4" ]; then
		echo "no reading (the UPDATE and DELETE did not both apply)"
	   else echo "$(log_has 'row locking is not supported'):$(log_has 'logical replication cannot apply')"; fi)" "0:0"

# ---- 3. an ordinary row lock -----------------------------------------------
# On a COLUMNAR table, which src on the publisher is not: it is the heap source.
psql_run "CREATE TABLE lk (id int primary key, v text) USING pgcolumnar;
	INSERT INTO lk VALUES (1, 'a');" >/dev/null 2>&1
check "premise: the lock fixture really is columnar" \
	"$(q "SELECT amname FROM pg_class c JOIN pg_am a ON a.oid=c.relam WHERE c.relname='lk'")" "pgcolumnar"
# lk_said MODE -> the row, or the error, an ordinary SELECT ... MODE gave. Unrolled so each
# check's name is a literal the twin grader can read.
lk_said() { psql_run "SELECT id || '|' || v FROM lk WHERE id = 1 $1" 2>&1 | sed -n 's/^ *\([0-9]\+|[a-z]\+\)$/\1/p; /ERROR/p' | head -1; }
check "an ordinary SELECT ... FOR UPDATE on a columnar table returns the row" "$(lk_said 'FOR UPDATE')" "1|a"
check "an ordinary SELECT ... FOR SHARE on a columnar table returns the row" "$(lk_said 'FOR SHARE')" "1|a"
check "an ordinary SELECT ... FOR NO KEY UPDATE on a columnar table returns the row" "$(lk_said 'FOR NO KEY UPDATE')" "1|a"

SUB "DROP SUBSCRIPTION s_ins;" >/dev/null 2>&1
SUB "DROP SUBSCRIPTION s_all;" >/dev/null 2>&1
pgc_summary
