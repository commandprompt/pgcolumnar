#!/usr/bin/env bash
# #2095 batch 3: logical replication applies UPDATE and DELETE to a columnar table.
#
# The apply worker locks the row it updates or deletes (table_tuple_lock), and on main
# pgcolumnar refuses every row lock, so a subscription that carries UPDATE or DELETE
# wedges (logical_subscriber.sh pins today's message). With row locks, it must apply them
# as it does to a heap table.
#
# A publisher holds heap tables in pairs, NAME_h and NAME_c, and runs the same DML on
# both in one transaction. The subscriber has NAME_h as heap, the control, and NAME_c as
# pgcolumnar in row groups of 1000. Two subscriptions carry them, one for each access
# method, so a columnar apply that wedges cannot stall the heap controls. A check reads
# the subscriber's table as the same rows as the publisher's (an md5 of every row), or as
# the arm says.
#
# Usage:  test/row_locking_apply.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is test/pytest/test_row_locking_apply.py,
# with the same check names.

set -uo pipefail
PGC_EXTRA_CONF="${PGC_EXTRA_CONF:-}wal_level=logical
max_wal_senders=30
max_replication_slots=30
max_locks_per_transaction=256"
export PGC_EXTRA_CONF
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

check "premise: the publisher has logical decoding on" "$(q 'SHOW wal_level')" "logical"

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
	check_skip "the logical apply arms" "SKIP  no free port for the subscriber cluster" "no free port for the subscriber cluster"
	pgc_summary; exit 0
fi
pgc_pg "initdb -U postgres -D '$SUB_DIR' -A trust" >/dev/null 2>&1
# Each subscription and each tablesync worker takes a replication origin. The limit
# is max_replication_slots up to PG 17 and max_active_replication_origins from PG 18,
# 10 by default against 9 subscriptions here (#2095 review N2).
SUB_ORIGIN_GUC=max_replication_slots
[ "${PGC_MAJOR:-0}" -ge 18 ] && SUB_ORIGIN_GUC=max_active_replication_origins
pgc_pg "printf 'port=%s\nlisten_addresses=%s\nwal_level=logical\nmax_locks_per_transaction=256\nshared_preload_libraries=%s\nmax_logical_replication_workers=20\nmax_worker_processes=32\nwal_retrieve_retry_interval=1s\nmax_replication_slots=30\ntrack_commit_timestamp=on\n' \
	'$SUB_PORT' \"'127.0.0.1'\" \"'pgcolumnar'\" >> '$SUB_DIR/postgresql.conf'"
[ "$SUB_ORIGIN_GUC" = max_replication_slots ] || pgc_pg "echo '$SUB_ORIGIN_GUC=30' >> '$SUB_DIR/postgresql.conf'"
pgc_pg "pg_ctl -D '$SUB_DIR' -l '$SUB_LOG' start -w" >/dev/null 2>&1
sub_cleanup() {
	pgc_pg "pg_ctl -D '$SUB_DIR' -m immediate stop" >/dev/null 2>&1 || true
	pgc_teardown
}
trap sub_cleanup EXIT
SUB() { env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$SUB_PORT" -U postgres \
	-d postgres -At -q -c "$1" 2>&1; }
check "premise: the subscriber cluster answers, with pgcolumnar loaded" \
	"$(SUB "CREATE EXTENSION IF NOT EXISTS pgcolumnar; SELECT count(*) FROM pg_extension WHERE extname='pgcolumnar'" | tail -1)" "1"
check "premise: the subscriber allows 30 replication origins, for every subscription and its tablesync workers" \
	"$(SUB "SHOW $SUB_ORIGIN_GUC")" "30"

# ---- the tables -------------------------------------------------------------------------
# full: REPLICA IDENTITY FULL and no index on the subscriber, so the apply worker finds the
# row by a sequential scan, not by its primary key
ARMS="upd del key two full lock cache miss"
psql_run "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null 2>&1
for a in $ARMS; do
	for s in h c; do
		if [ "$a" = full ]; then
			psql_run "CREATE TABLE ${a}_$s (id int NOT NULL, v int); ALTER TABLE ${a}_$s REPLICA IDENTITY FULL;" >/dev/null
			SUB "CREATE TABLE ${a}_$s (id int NOT NULL, v int) USING $([ $s = h ] && echo heap || echo pgcolumnar);" >/dev/null
		else
			psql_run "CREATE TABLE ${a}_$s (id int PRIMARY KEY, v int);" >/dev/null
			SUB "CREATE TABLE ${a}_$s (id int PRIMARY KEY, v int) USING $([ $s = h ] && echo heap || echo pgcolumnar);" >/dev/null
		fi
		[ $s = c ] && SUB "SELECT pgcolumnar.set_options('${a}_c', stripe_row_limit => 1000);" >/dev/null
		psql_run "INSERT INTO ${a}_$s SELECT g, 0 FROM generate_series(1, 3000) g;" >/dev/null
	done
done
# The heap tables share one subscription. Each columnar table has its own, so an arm
# whose apply stops cannot stall the arms after it: each arm is red for its own reason
# (#2095 review C7).
psql_run "CREATE PUBLICATION p_h FOR TABLE $(for a in $ARMS; do printf '%s_h,' "$a"; done | sed 's/,$//');" >/dev/null
for a in $ARMS; do psql_run "CREATE PUBLICATION p_c_$a FOR TABLE ${a}_c;" >/dev/null; done
CONN="host=127.0.0.1 port=$PGC_PORT user=postgres dbname=$PGC_DB"
SUB "CREATE SUBSCRIPTION s_h CONNECTION '$CONN' PUBLICATION p_h;" >/dev/null
for a in $ARMS; do SUB "CREATE SUBSCRIPTION s_c_$a CONNECTION '$CONN' PUBLICATION p_c_$a;" >/dev/null; done
synced() {	# synced -> how many of the 16 tables hold their 3000 rows
	SUB "SELECT ($(for a in $ARMS; do for s in h c; do printf "(SELECT (count(*) = 3000)::int FROM %s_%s)+" "$a" "$s"; done; done) 0)"
}
for _ in $(seq 1 60); do [ "$(synced)" = 16 ] && break; sleep 1; done
check "premise: the initial sync copied 3000 rows into every table, heap and columnar" "$(synced)" "16"
# Each of the 8 storages by name, so a table with no row group counts against it.
check "premise: each of the 8 columnar tables on the subscriber holds three row groups" \
	"$(SUB "SELECT count(*) FILTER (WHERE n = 3) || ' of ' || count(*) FROM (SELECT (SELECT count(*) FROM pgcolumnar.row_group g WHERE g.storage_id = pgcolumnar.get_storage_id(t)) AS n FROM unnest(ARRAY[$(for a in $ARMS; do printf "'%s_c'," "$a"; done | sed 's/,$//')]::regclass[]) t) s")" "8 of 8"

HASH="SELECT coalesce(md5(string_agg(id || ':' || v, ',' ORDER BY id, v)), 'empty') FROM %s"
# same T -> yes once the subscriber's T holds the publisher's rows, else the counts
same() {
	local p s i
	p="$(q "$(printf "$HASH" "$1")")"
	for i in $(seq 1 40); do
		s="$(SUB "$(printf "$HASH" "$1")")"
		[ "$s" = "$p" ] && { echo yes; return; }
		sleep 0.5
	done
	echo "no: publisher $(q "SELECT count(*) FROM $1") rows, subscriber $(SUB "SELECT count(*) FROM $1") rows"
}
# pub ARM SQL: SQL with %s for the table, on both tables of the pair, in one
# transaction. A failure is counted, so it cannot pass as "both sides agree".
PUBFAIL=0
pub() { psql_run "BEGIN; ${2//%s/${1}_h} ${2//%s/${1}_c} COMMIT;" >/dev/null 2>&1 || PUBFAIL=$((PUBFAIL + 1)); }
pair() {	# pair NAME ARM: the heap control, then the columnar check
	check "heap control: $1" "$(same "${2}_h")" "yes"
	check "$1" "$(same "${2}_c")" "yes"
}

pub upd "UPDATE %s SET v = 5 WHERE id = 1; UPDATE %s SET v = 6 WHERE id BETWEEN 1500 AND 1600;"
pair "an applied non-key UPDATE of rows in two row groups reaches the subscriber" upd
pub del "DELETE FROM %s WHERE id = 2; DELETE FROM %s WHERE id BETWEEN 2500 AND 2550;"
pair "an applied DELETE of rows in two row groups reaches the subscriber" del
pub key "UPDATE %s SET id = 9001 WHERE id = 3;"
pair "an applied key UPDATE reaches the subscriber" key
pub two "UPDATE %s SET v = 1 WHERE id = 4; UPDATE %s SET v = 2 WHERE id = 4;"
pair "two UPDATEs of one row in one transaction reach the subscriber" two
pub full "UPDATE %s SET v = 7 WHERE id = 5; DELETE FROM %s WHERE id = 6;"
pair "with REPLICA IDENTITY FULL and no index, an applied UPDATE and DELETE reach the subscriber" full

# lock: a subscriber session holds FOR UPDATE on row 5 of both tables for 4 s while the
# publisher updates it. The apply worker must wait, then apply once the session ends.
lockarm() {	# lockarm T SUB -> "<row held while locked>|<SUB's apply worker waited>|<same>"
	local t="$1" sub="$2" pid held waited
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$SUB_PORT" -U postgres -d postgres -qAtX \
		-c "BEGIN; SELECT v FROM $t WHERE id = 5 FOR UPDATE; SELECT pg_sleep(4); ROLLBACK;" >"$PGC_WORKDIR/lk_$t.out" 2>&1 &
	pid=$!
	sleep 0.5
	# lockarm runs inside $(...), so a count kept in PUBFAIL here would be lost with
	# the subshell; the file carries it out (#2095 review N1)
	psql_run "UPDATE $t SET v = 8 WHERE id = 5;" >/dev/null 2>&1 || echo "$t" >> "$PGC_WORKDIR/pubfail_lock"
	sleep 2
	held="$(SUB "SELECT v FROM $t WHERE id = 5")"
	waited="$(SUB "SELECT count(*) FROM pg_locks l WHERE NOT l.granted
	               AND l.pid IN (SELECT pid FROM pg_stat_subscription WHERE subname = '$sub' AND pid IS NOT NULL)")"
	wait "$pid"
	grep -q '^ERROR' "$PGC_WORKDIR/lk_$t.out" && held="the local lock failed: $(sed -n 's/^ERROR: *//p' "$PGC_WORKDIR/lk_$t.out" | head -1)"
	echo "$([ "$held" = 0 ] && echo held || echo "$held")|$([ "${waited:-0}" -gt 0 ] && echo waited || echo "did not wait")|$(same "$t")"
}
check "heap control: the apply worker waits for a subscriber session's FOR UPDATE, then applies the UPDATE" "$(lockarm lock_h s_h)" "held|waited|yes"
check "the apply worker waits for a subscriber session's FOR UPDATE, then applies the UPDATE" "$(lockarm lock_c s_c_lock)" "held|waited|yes"

# cache: the publisher updates row 1, truncates and reloads, so the same row number on
# the subscriber's new storage holds key 2, then moves key 2 to 1. This pins that the
# applied key UPDATE changes the right row after a reload. It does not kill the cache
# mutant from the batch 1 review: the apply path never calls tuple_fetch_row_version,
# where the design fills its key cache, and a stale hit would change only the lock mode
# and key_updated, which no data check sees (#2095 review C4). That killer comes with
# the code, in batch 4.
pub cache "UPDATE %s SET v = 9 WHERE id = 1;"
same cache_c >/dev/null
pub cache "TRUNCATE %s; INSERT INTO %s SELECT g, 0 FROM generate_series(2, 3001) g;"
pub cache "UPDATE %s SET id = 1 WHERE id = 2;"
pair "after TRUNCATE and a reload, an applied key UPDATE changes the right row" cache

# miss: the subscriber deleted row 7 itself; the publisher updates row 7, then inserts row
# 9999. The UPDATE finds no row, so it is skipped, as on heap, and the INSERT arrives.
SUB "DELETE FROM miss_h WHERE id = 7; DELETE FROM miss_c WHERE id = 7;" >/dev/null
pub miss "UPDATE %s SET v = 3 WHERE id = 7;"
pub miss "INSERT INTO %s VALUES (9999, 1);"
# missarm T -> "<rows with id 7>:<rows with id 9999>|<every other row matches>": the
# whole table must equal the publisher's without row 7, so an UPDATE applied to the
# wrong row fails too (#2095 review C8).
missarm() {
	local i r p s
	for i in $(seq 1 40); do
		r="$(SUB "SELECT count(*) FILTER (WHERE id = 7) || ':' || count(*) FILTER (WHERE id = 9999) FROM $1")"
		[ "$r" = "0:1" ] && break
		sleep 0.5
	done
	p="$(q "$(printf "$HASH" "$1 WHERE id <> 7")")"
	s="$(SUB "$(printf "$HASH" "$1")")"
	echo "$r|$([ "$s" = "$p" ] && echo 'the rest match' || echo 'the rest differ')"
}
check "heap control: an applied UPDATE of a row the subscriber deleted is skipped, and the next INSERT arrives" "$(missarm miss_h)" "0:1|the rest match"
check "an applied UPDATE of a row the subscriber deleted is skipped, and the next INSERT arrives" "$(missarm miss_c)" "0:1|the rest match"

# ---- G4: conflict detection (PG 18) -----------------------------------------------------
# The apply worker reads the local row's xmin through the slot, then its commit
# timestamp's origin (GetTupleTransactionInfo). A row the subscriber updated itself
# has the local origin, so a remote UPDATE of it is update_origin_differs.
if [ "${PGC_MAJOR:-0}" -ge 18 ]; then
	for s in h c; do
		psql_run "CREATE TABLE orig_$s (id int PRIMARY KEY, v int); INSERT INTO orig_$s SELECT g, 0 FROM generate_series(1, 10) g;
		          CREATE PUBLICATION p_o_$s FOR TABLE orig_$s;" >/dev/null
		SUB "CREATE TABLE orig_$s (id int PRIMARY KEY, v int) USING $([ $s = h ] && echo heap || echo pgcolumnar);" >/dev/null
	done
	SUB "CREATE SUBSCRIPTION s_o_h CONNECTION '$CONN' PUBLICATION p_o_h;" >/dev/null
	SUB "CREATE SUBSCRIPTION s_c_orig CONNECTION '$CONN' PUBLICATION p_o_c;" >/dev/null
	for _ in $(seq 1 60); do [ "$(SUB "SELECT (SELECT count(*) FROM orig_h) + (SELECT count(*) FROM orig_c)")" = 20 ] && break; sleep 1; done
	SUB "UPDATE orig_h SET v = 100 WHERE id = 5; UPDATE orig_c SET v = 100 WHERE id = 5;" >/dev/null
	psql_run "UPDATE orig_h SET v = 7 WHERE id = 5; UPDATE orig_c SET v = 7 WHERE id = 5;" >/dev/null 2>&1 || PUBFAIL=$((PUBFAIL + 1))
	# origarm T -> "<row 5's value>|<update_origin_differs lines for T>"
	origarm() {
		local r
		for _ in $(seq 1 40); do
			r="$(SUB "SELECT v FROM $1 WHERE id = 5")"
			[ "$r" = 7 ] && break
			sleep 0.5
		done
		echo "$r|$(pgc_pg "grep -c 'conflict detected on relation \"public.$1\": conflict=update_origin_differs' '$SUB_LOG'" 2>/dev/null | head -1)"
	}
	check "heap control: G4: a remote UPDATE of a row the subscriber changed locally logs update_origin_differs and applies" "$(origarm orig_h)" "7|1"
	check "G4: a remote UPDATE of a row the subscriber changed locally logs update_origin_differs and applies, as on heap" "$(origarm orig_c)" "7|1"
	SUB "DROP SUBSCRIPTION s_o_h;" >/dev/null 2>&1
	SUB "ALTER SUBSCRIPTION s_c_orig DISABLE; ALTER SUBSCRIPTION s_c_orig SET (slot_name = NONE); DROP SUBSCRIPTION s_c_orig;" >/dev/null 2>&1
else
	for arm in "heap control: G4: a remote UPDATE of a row the subscriber changed locally logs update_origin_differs and applies" "G4: a remote UPDATE of a row the subscriber changed locally logs update_origin_differs and applies, as on heap"; do
		check_skip "$arm" "SKIP  $arm (conflict logging needs PostgreSQL 18; this server is $PGC_MAJOR)" \
			"conflict logging needs PG18+"
	done
fi

# apply_error_count counts every apply error, whatever its text (#2095 review C6).
APPLYERR="SELECT coalesce(sum(apply_error_count), 0) FROM pg_stat_subscription_stats WHERE subname"
[ -f "$PGC_WORKDIR/pubfail_lock" ] && PUBFAIL=$((PUBFAIL + $(grep -c . "$PGC_WORKDIR/pubfail_lock")))
check "premise: every change the publisher made committed" "$PUBFAIL failed" "0 failed"
check "heap control: the heap subscription had no apply error" "$(SUB "$APPLYERR = 's_h'")" "0"
check "the columnar subscriptions had no apply error" "$(SUB "$APPLYERR LIKE 's\_c\_%'")" "0"
check "no backend was terminated by a signal on the subscriber" \
	"$(pgc_pg "grep -c 'terminated by signal' '$SUB_LOG'" 2>/dev/null | head -1)" "0"

SUB "DROP SUBSCRIPTION s_h;" >/dev/null 2>&1
for a in $ARMS; do SUB "ALTER SUBSCRIPTION s_c_$a DISABLE; ALTER SUBSCRIPTION s_c_$a SET (slot_name = NONE); DROP SUBSCRIPTION s_c_$a;" >/dev/null 2>&1; done
pgc_summary
