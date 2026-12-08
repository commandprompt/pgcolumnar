#!/usr/bin/env bash
#
# pgColumnar physical reclaim (Phase F) across 2^31 transactions (#2445).
#
# A freed byte range keeps the xid of the transaction that freed it, in
# pgcolumnar.free_space.freed_xid. Reuse (PgColumnarAllocateFreeSpace) and end
# truncation (PgColumnarTrailingFreeSpaceSafe) both require that xid to be behind
# the horizon. Before #2445 it was the 32-bit xid, compared in circular order, and
# nothing froze it. So once 2^31 transactions passed after the free, it read as
# being in the future: the range was never reused again, and a range in the tail
# stopped end truncation for good. It is now the full 64-bit xid.
#
# THE CLUSTER IS A PRIVATE ONE, moved forward with pg_resetwal in two jumps, because
# one jump cannot do it. The ranges are freed at xid ~760. The second jump puts the
# next xid at 0x80010000, 2^31 + 65536: more than 2^31 past the free. But every
# database's datfrozenxid must then be less than 2^31 - 40M behind, or the server
# warns on every xid and soon stops assigning them. So the first jump goes to
# 0x7D000000 (2^31 - 50M, still less than 2^31 after the free, so the frees' rows
# stay visible), and there every HEAP relation in every database is frozen,
# template0 included. Each jump lands on the first xid of a commit-log page, which
# the server zeroes itself.
#
# THE COLUMNAR TABLES ARE NOT VACUUMED, on purpose. Core's anti-wraparound
# autovacuum never picks them: their relfrozenxid is 0, which a premise asserts. So
# this is what a table nobody vacuums by hand looks like after 2^31 transactions,
# and a fix that freezes freed_xid only when VACUUM visits the table does not pass.
#
# The arms assert the healthy outcome and were red before #2445: a recluster
# reuses the range freed before the jumps, and truncate drops the tail range freed
# before them. Truncating a tail that holds one range freed before the jumps and
# one after must log the NEWER one as the standby conflict horizon (#2440), which a
# 32-bit circular maximum gets wrong. The controls free ranges after the jumps, in
# the same cluster, and show reuse and truncation working there; heap reuses space
# freed before the jumps.
#
# THEN THE EPOCH. pg_resetwal -e 1 moves the cluster into epoch 1, where a full xid
# and its low 32 bits are different numbers, so a range freed there must record a
# value of at least 2^32. A 32-bit freed_xid written there by a build from before
# the 1.0-alpha5 tag (which shares its version string, so no upgrade script runs)
# must be widened when read: raw, it is an epoch-0 xid about 2^32 old, and its
# range would be reused while a snapshot older than its free is still open.
#
# Usage:  test/native_reclaim_wraparound.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

JUMP1=0x7D000000	# 2^31 - 50331648, the first xid of a commit-log page
JUMP2=0x80010000	# 2^31 + 65536, the first xid of a commit-log page

WRAP_DIR="$PGC_WORKDIR/wrap"
WRAP_LOG="$PGC_WORKDIR/wrap.log"
wrap_port() {
	local c i
	for i in $(seq 1 50); do
		c=$(( PGC_PORT_LO + RANDOM % (PGC_PORT_HI - PGC_PORT_LO) ))
		[ "$c" = "$PGC_PORT" ] && continue
		(exec 3<>"/dev/tcp/127.0.0.1/$c") 2>/dev/null || { echo "$c"; return; }
	done
	echo 0
}
HOLDER_PID=
wrap_cleanup() {
	local rc=$?
	[ -n "$HOLDER_PID" ] && kill "$HOLDER_PID" 2>/dev/null
	pgc_pg "pg_ctl -D '$WRAP_DIR' -m immediate stop" >/dev/null 2>&1 || true
	(exit "$rc")
	pgc_on_exit
}
WRAP_PORT="$(wrap_port)"
WQ() { env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$WRAP_PORT" -U postgres -d "${2:-postgres}" -XAtq -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$1" 2>&1; }
wsize() { WQ "SELECT pg_relation_size('$1')"; }
wstart() { pgc_pg "pg_ctl -D '$WRAP_DIR' -l '$WRAP_LOG' start -w" >/dev/null 2>&1; }
wstop() { pgc_pg "pg_ctl -D '$WRAP_DIR' -m fast stop -w" >/dev/null 2>&1; }
# the free ranges of a table: one "offset+length@freed_xid" per range, in offset order
franges() { WQ "SELECT coalesce(string_agg(file_offset || '+' || byte_length || '@' || freed_xid, ' ' ORDER BY file_offset), 'none')
                  FROM pgcolumnar.free_space WHERE storage_id = pgcolumnar.get_storage_id('$1')"; }
# wait, for up to 60 s, until no other backend holds a snapshot (an autovacuum the
# jump forced, for instance), so the controls' horizon is this session's own
wquiet() {
	local i
	for i in $(seq 1 240); do
		[ "$(WQ "SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND (backend_xmin IS NOT NULL OR backend_xid IS NOT NULL OR backend_type = 'autovacuum worker')")" = 0 ] && return
		sleep 0.25
	done
}
# truncate TABLE with end truncation on -> "returned|size before|size after"
wtruncate() {
	local before out
	before="$(wsize "$1")"
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$WRAP_PORT" -U postgres -d postgres -XAtq -v VERBOSITY=sqlstate \
		-c "SET pgcolumnar.enable_end_truncation = on" -c "SELECT pgcolumnar.truncate('$1')" 2>&1)"
	echo "$out|$before|$(wsize "$1")"
}
# six groups of 1000 rows
wtable() {
	WQ "CREATE TABLE $1 (id int, v int, p text) USING pgcolumnar WITH (autovacuum_enabled = false)" >/dev/null
	WQ "SELECT pgcolumnar.set_options('$1', stripe_row_limit => 1000, chunk_group_row_limit => 1000)" >/dev/null
	WQ "INSERT INTO $1 SELECT g, -g, md5(g::text) FROM generate_series(1, 6000) g" >/dev/null
}
# after recluster by id reused (or did not reuse) the range BEFORE: "groups|verdict"
reuse_verdict() {	# reuse_verdict TABLE RANGE_BEFORE SIZE_BEFORE GROUPS
	local now size
	now="$(franges "$1")"
	size="$(wsize "$1")"
	if [ "$size" = "$3" ] && ! grep -qF -- "$2" <<<"$now"; then
		echo "$4|yes"
	else
		echo "$4|no (size $3 -> $size, free ranges before: $2, after: $now)"
	fi
}
trunc_verdict() {	# trunc_verdict "returned|before|after"
	local ret before after
	IFS='|' read -r ret before after <<<"$1"
	if [ "$ret" -gt 0 ] 2>/dev/null && [ "$after" -lt "$before" ] 2>/dev/null; then echo yes; else echo "no (returned $ret, size $before -> $after)"; fi
}

if [ "$WRAP_PORT" = 0 ]; then
	check_skip "across 2^31 transactions" "SKIP  no free port for the private cluster" "no free port for the private cluster"
	pgc_summary
	exit
fi
trap wrap_cleanup EXIT
pgc_pg "initdb -D '$WRAP_DIR' -U postgres -A trust" >/dev/null 2>&1
printf "port=%s\nlisten_addresses='127.0.0.1'\nshared_preload_libraries='pgcolumnar'\nautovacuum=off\nlc_messages='C'\n" "$WRAP_PORT" >> "$WRAP_DIR/postgresql.conf"
wstart
# template0 too must be frozen at the first jump, or its datfrozenxid stops the server at the second
WQ "UPDATE pg_database SET datallowconn = true WHERE datname = 'template0'" >/dev/null
WQ "CREATE EXTENSION pgcolumnar" >/dev/null

# n: recluster rewrites all six groups and frees one range, below the new groups.
wtable n
WQ "SELECT pgcolumnar.recluster('n', 'v')" >/dev/null
# t: compact retires the three deleted groups at the end of the file: a tail range.
wtable t
WQ "DELETE FROM t WHERE id > 3000" >/dev/null
WQ "SELECT pgcolumnar.compact('t')" >/dev/null
# g: the same tail range; after the jumps a second one is freed above it
wtable g
WQ "DELETE FROM g WHERE id > 3000" >/dev/null
WQ "SELECT pgcolumnar.compact('g')" >/dev/null
# hh: heap's equivalent, its dead rows vacuumed before the jumps.
WQ "CREATE TABLE hh (id int, v int, p text) WITH (autovacuum_enabled = false)" >/dev/null
WQ "INSERT INTO hh SELECT g, -g, md5(g::text) FROM generate_series(1, 6000) g" >/dev/null
# every other row, so the free space is inside pages VACUUM keeps, not a tail it truncates
WQ "DELETE FROM hh WHERE id % 2 = 0" >/dev/null
WQ "VACUUM hh" >/dev/null
n_ranges="$(franges n)"
t_ranges="$(franges t)"
check "premise: before the jumps, recluster freed one range of n and compact freed one tail range of t" \
	"$(WQ "SELECT count(*) FILTER (WHERE storage_id = pgcolumnar.get_storage_id('n')) || '|' ||
	              count(*) FILTER (WHERE storage_id = pgcolumnar.get_storage_id('t')) FROM pgcolumnar.free_space")" "1|1"

# Jump 1, then freeze every heap relation of every database. Not n or t.
wstop
pgc_pg "pg_resetwal -x $JUMP1 -D '$WRAP_DIR'" >/dev/null 2>&1
wstart
for db in template0 template1 postgres; do
	rels="$(WQ "SELECT string_agg(c.oid::regclass::text, ', ') FROM pg_class c JOIN pg_am a ON a.oid = c.relam
	            WHERE c.relkind IN ('r', 'm') AND a.amname = 'heap'" "$db")"
	WQ "VACUUM (FREEZE) $rels" "$db" >/dev/null
done
wstop
pgc_pg "pg_resetwal -x $JUMP2 -D '$WRAP_DIR'" >/dev/null 2>&1
wstart
wquiet

check "premise: core's anti-wraparound VACUUM never picks n or t: their relfrozenxid is 0" \
	"$(WQ "SELECT string_agg(relfrozenxid::text, '|' ORDER BY relname) FROM pg_class WHERE relname IN ('n', 't')")" "0|0"
check "premise: the cluster is more than 2^31 transactions past both frees and still reads n and t" \
	"$(WQ "SELECT (txid_current() - (SELECT max(freed_xid) FROM pgcolumnar.free_space) > 2147483648)::text
	              || '|' || (SELECT count(*) FROM n) || '|' || (SELECT count(*) FROM t)")" "true|6000|3000"
check "premise: the ranges freed before the jumps are still recorded as they were" \
	"$(franges n)|$(franges t)" "$n_ranges|$t_ranges"

# ---- the arms: ranges freed more than 2^31 transactions ago ------------------------------

n_size="$(wsize n)"
n_groups="$(WQ "SELECT pgcolumnar.recluster('n', 'id')")"
check "after 2^31 transactions, a recluster reuses the range freed before them, so the file does not grow" \
	"$(reuse_verdict n "$n_ranges" "$n_size" "$n_groups")" "6|yes"
check "n reads all its rows after that recluster" \
	"$(WQ "SELECT count(*) || '|' || sum(id) || '|' || sum(length(p)) FROM n")" "6000|18003000|192000"

check "after 2^31 transactions, truncate drops the tail range freed before them" \
	"$(trunc_verdict "$(wtruncate t)")" "yes"
check "t reads all its rows after that truncate" \
	"$(WQ "SELECT count(*) || '|' || sum(id) FROM t")" "3000|4501500"

# ---- the controls: the same steps on ranges freed after the jumps -------------------------

wtable c
WQ "SELECT pgcolumnar.recluster('c', 'v')" >/dev/null
c_ranges="$(franges c)"
wquiet
c_size="$(wsize c)"
c_groups="$(WQ "SELECT pgcolumnar.recluster('c', 'id')")"
check "control: a recluster reuses a range freed after the jumps, so the file does not grow" \
	"$(reuse_verdict c "$c_ranges" "$c_size" "$c_groups")" "6|yes"

wtable u
WQ "DELETE FROM u WHERE id > 3000" >/dev/null
WQ "SELECT pgcolumnar.compact('u')" >/dev/null
wquiet
check "control: truncate drops a tail range freed after the jumps" \
	"$(trunc_verdict "$(wtruncate u)")" "yes"

hh_size="$(wsize hh)"
WQ "INSERT INTO hh SELECT g, -g, md5(g::text) FROM generate_series(2, 6000, 2) g" >/dev/null
check "heap control: an insert after 2^31 transactions reuses the space heap freed before them" \
	"$(s="$(wsize hh)"; [ "$s" = "$hh_size" ] && echo yes || echo "no (size $hh_size -> $s)")" "yes"

# ---- the standby horizon of a tail freed on both sides of the jumps ----------------------
# g's tail holds the range compact freed before the jumps. Two groups appended now
# and retired free a second range above it. Truncate drops both and must log the
# newer free as the conflict horizon: in 32-bit circular order the old xid ~760
# "follows" the new one, more than 2^31 ahead of it.
WQ "INSERT INTO g SELECT g, -g, md5(g::text) FROM generate_series(6001, 8000) g" >/dev/null
WQ "DELETE FROM g WHERE id > 6000" >/dev/null
WQ "SELECT pgcolumnar.compact('g')" >/dev/null
wquiet
g_newest="$(WQ "SELECT (max(freed_xid) >> 32) || ':' || (max(freed_xid) & 4294967295) || '|' || count(*)
                  FROM pgcolumnar.free_space WHERE storage_id = pgcolumnar.get_storage_id('g')")"
g_node="$(WQ "SELECT pg_relation_filenode('g')")"
g_lsn0="$(WQ "SELECT pg_current_wal_lsn()")"
g_trunc="$(trunc_verdict "$(wtruncate g)")"
g_lsn1="$(WQ "SELECT pg_current_wal_lsn()")"
g_horizon="$(pgc_pg "pg_waldump -r Btree -s '$g_lsn0' -e '$g_lsn1' -p '$WRAP_DIR/pg_wal'" 2>/dev/null \
	| grep 'REUSE_PAGE' | grep -E "/${g_node}[;,]" \
	| sed -nE 's/.*(latestRemovedXid|snapshotConflictHorizon:) ([0-9]+:[0-9]+).*/\2/p' | tr '\n' ' ')"
check "after 2^31 transactions, truncating a tail freed on both sides of them logs the newer free as the standby conflict horizon" \
	"$([ "$g_trunc" = yes ] && [ "${g_newest#*|}" = 2 ] && [ "$g_horizon" = "${g_newest%|*} " ] && echo yes \
		|| echo "no (truncated: $g_trunc, newest free|ranges: $g_newest, logged horizons: ${g_horizon:-none})")" "yes"

# ---- epoch 1 -------------------------------------------------------------------------------
wstop
pgc_pg "pg_resetwal -e 1 -D '$WRAP_DIR'" >/dev/null 2>&1
wstart
wquiet
check "premise: after pg_resetwal -e 1 the cluster is in epoch 1" \
	"$(WQ "SELECT pg_current_xact_id()::text::bigint >> 32")" "1"

wtable e
WQ "SELECT pgcolumnar.recluster('e', 'v')" >/dev/null
check "in epoch 1, a newly freed range records its full xid, at least 2^32" \
	"$(WQ "SELECT count(*) || '|' || coalesce(bool_and(freed_xid >= 4294967296)::text, 'none')
	         FROM pgcolumnar.free_space WHERE storage_id = pgcolumnar.get_storage_id('e')")" "1|true"

# narrow TABLE: what a build from before the 1.0-alpha5 tag stored, the low 32 bits
wnarrow() { WQ "UPDATE pgcolumnar.free_space SET freed_xid = freed_xid % 4294967296
                 WHERE storage_id = pgcolumnar.get_storage_id('$1')" >/dev/null; }

wtable b2
WQ "SELECT pgcolumnar.recluster('b2', 'v')" >/dev/null
wnarrow b2
b2_ranges="$(franges b2)"
wquiet
b2_size="$(wsize b2)"
b2_groups="$(WQ "SELECT pgcolumnar.recluster('b2', 'id')")"
check "control: in epoch 1, with no older snapshot open, a recluster reuses a range whose freed_xid is 32 bits" \
	"$(reuse_verdict b2 "$b2_ranges" "$b2_size" "$b2_groups")" "6|yes"

# A snapshot older than b's free stays open across the narrowing and the recluster.
wtable b
env PGAPPNAME=wrap_holder PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$WRAP_PORT" -U postgres -d postgres -XAtq \
	-c "BEGIN ISOLATION LEVEL REPEATABLE READ" -c "SELECT count(*) FROM pg_class" -c "SELECT pg_sleep(300)" >/dev/null 2>&1 &
HOLDER_PID=$!
for _ in $(seq 1 80); do
	[ "$(WQ "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'wrap_holder' AND backend_xmin IS NOT NULL AND wait_event = 'PgSleep'")" = 1 ] && break
	sleep 0.25
done
WQ "SELECT pgcolumnar.recluster('b', 'v')" >/dev/null
b_free="$(WQ "SELECT max(freed_xid) FROM pgcolumnar.free_space WHERE storage_id = pgcolumnar.get_storage_id('b')")"
wnarrow b
b_ranges="$(franges b)"
check "premise: the range of b now records 32 bits, and a snapshot older than its free is open" \
	"$(WQ "SELECT (SELECT bool_and(freed_xid = $b_free % 4294967296 AND freed_xid < 4294967296)::text
	                 FROM pgcolumnar.free_space WHERE storage_id = pgcolumnar.get_storage_id('b'))
	         || '|' || (SELECT count(*) FROM pg_stat_activity WHERE application_name = 'wrap_holder'
	                     AND backend_xmin::text::bigint <= $b_free % 4294967296)")" "true|1"
b_size="$(wsize b)"
b_groups="$(WQ "SELECT pgcolumnar.recluster('b', 'id')")"
check "in epoch 1, a recluster does not reuse a range whose freed_xid is 32 bits while a snapshot older than its free is open" \
	"$(now="$(franges b)"; s="$(wsize b)"
	   if [ "$s" -gt "$b_size" ] && grep -qF -- "$b_ranges" <<<"$now"; then echo "$b_groups|kept"
	   else echo "$b_groups|reused (size $b_size -> $s, free ranges before: $b_ranges, after: $now)"; fi)" "6|kept"
WQ "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'wrap_holder'" >/dev/null
wait "$HOLDER_PID" 2>/dev/null
HOLDER_PID=
check "b reads all its rows after those reclusters" \
	"$(WQ "SELECT count(*) || '|' || sum(id) || '|' || sum(length(p)) FROM b")" "6000|18003000|192000"

check_num "no backend of the private cluster was terminated by a signal" \
	"$(grep -c 'terminated by signal' "$WRAP_LOG")" "0"

pgc_summary
