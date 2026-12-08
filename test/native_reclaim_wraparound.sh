#!/usr/bin/env bash
#
# pgColumnar physical reclaim (Phase F) across 2^31 transactions (#2445).
#
# A freed byte range keeps the 32-bit xid of the transaction that freed it, in
# pgcolumnar.free_space.freed_xid. Reuse (PgColumnarAllocateFreeSpace) and end
# truncation (PgColumnarTrailingFreeSpaceSafe) both require that xid to precede the
# oldest xmin, compared in circular order. Nothing freezes it. So once 2^31
# transactions pass after the free, the xid reads as being in the future: the range
# is never reused again, and a range in the tail stops end truncation for good.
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
# The arms assert the healthy outcome and are red on main: a recluster reuses the
# range freed before the jumps, and truncate drops the tail range freed before them.
# The controls free ranges after the jumps, in the same cluster, and show reuse and
# truncation working there; heap reuses space freed before the jumps.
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
wrap_cleanup() {
	local rc=$?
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

check_num "no backend of the private cluster was terminated by a signal" \
	"$(grep -c 'terminated by signal' "$WRAP_LOG")" "0"

pgc_summary
