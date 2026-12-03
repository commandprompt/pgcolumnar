#!/usr/bin/env bash
#
# pgColumnar: cluster, cluster_hilbert, recluster and recluster_hilbert accept
# text, uuid and numeric keys (#2111).
#
# The Z-order and Hilbert curves interleave the bits of one order-preserving 64-bit
# value per key column (cluster_type_ordinal). Integers, floats, date/time and
# boolean had one; text, uuid and numeric were refused with 0A000. Now:
#   - uuid: its first 8 bytes, big-endian. uuids compare bytewise, so it's exact;
#   - numeric: numeric_float8_no_overflow, then the float transform. A value past
#     float8's range clamps to +/-Infinity instead of aborting the cluster;
#   - text, varchar, bpchar: the first 8 bytes (bpchar without its trailing
#     spaces). Exact under the C collation, a locality heuristic under any other.
# Clustering only places rows, so an inexact ordinal costs zone-map tightness,
# never a row. Every arm here checks that every row is kept.
#
# Usage:  test/cluster_key_types.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

sqlstate_of() {	# sqlstate_of SQL -> "ok", or the SQLSTATE of the first error
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$1" 2>&1)
	case "$out" in
		*"psql: error"*|*"could not connect"*) echo connfail ;;
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1 ;;
		*) echo ok ;;
	esac
}
digest() { q "SELECT count(*) || ':' || md5(string_agg(id::text, ',' ORDER BY id)) FROM $1"; }

# Chunk groups a query opens, from EXPLAIN ANALYZE's own counter. Empty when absent.
groups_read() {	# groups_read SQL
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -XAt \
		-c "SET max_parallel_workers_per_gather = 0" \
		-c "EXPLAIN (ANALYZE, TIMING OFF, COSTS OFF) $1" 2>&1 |
		sed -n 's/.*Columnar Chunk Groups Read: \([0-9]*\).*/\1/p' | head -1
}

# 20000 rows arriving shuffled (x = g * 7919 mod 20000), in 1000-row row groups (20 of them).
# Each key column is a monotone function of x; i is independent of it.
#   t: 'k' plus 7 digits, so its first 8 bytes carry all of x
#   u: x in the uuid's first 4 bytes, where the ordinal reads
#   n: x / 7, with a fraction
fixture() {	# fixture NAME
	psql_run "DROP TABLE IF EXISTS $1;
	          CREATE TABLE $1 (id int, t text, u uuid, n numeric, i int) USING pgcolumnar;" >/dev/null
	psql_run "SELECT pgcolumnar.set_options('$1', stripe_row_limit => 1000, chunk_group_row_limit => 1000);" >/dev/null
	psql_run "INSERT INTO $1
	          SELECT g, 'k' || lpad(x::text, 7, '0'),
	                 (lpad(to_hex(x), 8, '0') || '000000000000000000000000')::uuid,
	                 x / 7.0, (g * 31) % 1000
	          FROM (SELECT g, (g * 7919) % 20000 AS x FROM generate_series(1, 20000) g) s;" >/dev/null
}
# A range covering 1000 of the 20000 values of x on each key column.
range_sql() {	# range_sql TABLE KEY
	case "$2" in
		t) echo "SELECT count(*) FROM $1 WHERE t BETWEEN 'k0005000' AND 'k0005999'" ;;
		u) echo "SELECT count(*) FROM $1 WHERE u BETWEEN '00001388-0000-0000-0000-000000000000' AND '0000176f-0000-0000-0000-000000000000'" ;;
		n) echo "SELECT count(*) FROM $1 WHERE n BETWEEN 5000 / 7.0 AND 5999 / 7.0" ;;
	esac
}

fixture ck_base
base_digest="$(digest ck_base)"
for key in t u n; do
	b="$(groups_read "$(range_sql ck_base $key)")"
	eval "before_$key=\$b"
	check "premise: unclustered, a 5% range on $key opens most of the 20 row groups" \
		"$([ -n "$b" ] && [ "$b" -ge 15 ] && echo yes || echo "no ($b)")" "yes"
done

# ---- each verb accepts each new key type, keeps every row, and tightens that column ----

for verb in cluster cluster_hilbert recluster recluster_hilbert; do
	for key in t u n; do
		tbl="ck_${verb}_$key"
		fixture "$tbl"
		case $key in t) kname=text ;; u) kname=uuid ;; n) kname=numeric ;; esac
		check "$verb accepts a $kname key beside an int key" \
			"$(sqlstate_of "SELECT pgcolumnar.$verb('$tbl', '$key', 'i')")" "ok"
		check "$verb on the $key key keeps every row" "$(digest "$tbl")" "$base_digest"
		after="$(groups_read "$(range_sql "$tbl" $key)")"
		eval "b=\$before_$key"
		echo "      $verb, key $key: $after of ${b} row groups opened by the 5% range"
		check "after $verb, a 5% range on $key opens at most half the row groups it did unclustered" \
			"$([ -n "$after" ] && [ -n "$b" ] && [ $((after * 2)) -le "$b" ] && echo yes || echo "no ($after of $b)")" "yes"
	done
done

# ---- edges: every row kept ----

psql_run "DROP TABLE IF EXISTS ce;
          CREATE TABLE ce (id int, n numeric, t text, b char(4), i int) USING pgcolumnar;
          INSERT INTO ce VALUES
            (1, 'NaN', '', 'a', 1), (2, 'Infinity', 'zz', 'a   ', 2), (3, '-Infinity', NULL, 'a ', 3),
            (4, 1e400, 'a', NULL, 4), (5, -1e400, 'b', 'b', 5), (6, 1e-400, 'c', 'c', 6),
            (7, NULL, 'd', 'd', 7), (8, 0, 'e', 'e', 8), (9, -3.5, 'f', 'f', 9);" >/dev/null
ce_digest="$(digest ce)"
check "numeric keys past float8's range (1e400, -1e400, 1e-400), NaN and both infinities cluster without an error" \
	"$(sqlstate_of "SELECT pgcolumnar.cluster('ce', 'n', 'i')")" "ok"
check "and every row is kept" "$(digest ce)" "$ce_digest"
check "and each numeric comes back unchanged" \
	"$(q "SELECT string_agg(id || '=' || coalesce(n::text, 'null'), ',' ORDER BY id) FROM ce")" \
	"1=NaN,2=Infinity,3=-Infinity,4=$(q "SELECT 1e400::text"),5=$(q "SELECT (-1e400)::text"),6=$(q "SELECT 1e-400::text"),7=null,8=0,9=-3.5"
check "an empty string and NULL among text keys cluster, keeping every row" \
	"$(sqlstate_of "SELECT pgcolumnar.cluster('ce', 't', 'i')")|$(digest ce)" "ok|$ce_digest"
check "char(4) keys that differ only in trailing spaces cluster, keeping every row" \
	"$(sqlstate_of "SELECT pgcolumnar.recluster('ce', 'b', 'i')")|$(digest ce)" "ok|$ce_digest"

psql_run "DROP TABLE IF EXISTS cd; DROP DOMAIN IF EXISTS cd_code;
          CREATE DOMAIN cd_code AS varchar(16);
          CREATE TABLE cd (id int, c cd_code, z text, i int) USING pgcolumnar;
          INSERT INTO cd SELECT g, 'c' || lpad(((g * 7919) % 2000)::text, 5, '0'), NULL, g % 97 FROM generate_series(1, 2000) g;" >/dev/null
cd_digest="$(digest cd)"
check "a varchar domain key clusters through its base type, keeping every row" \
	"$(sqlstate_of "SELECT pgcolumnar.cluster_hilbert('cd', 'c', 'i')")|$(digest cd)" "ok|$cd_digest"
check "an all-NULL text key clusters, keeping every row" \
	"$(sqlstate_of "SELECT pgcolumnar.cluster('cd', 'z', 'i')")|$(digest cd)" "ok|$cd_digest"

# A nondeterministic ICU collation compares 'A' and 'a' equal; the byte prefix
# orders them apart. That's locality only. Skipped without ICU (CI's beta build).
if [ "$(q "SELECT count(*) FROM pg_collation WHERE collprovider = 'i'")" -gt 0 ]; then
	psql_run "DROP TABLE IF EXISTS cn; DROP COLLATION IF EXISTS ci_nd;
	          CREATE COLLATION ci_nd (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
	          CREATE TABLE cn (id int, t text COLLATE ci_nd, i int) USING pgcolumnar;
	          INSERT INTO cn SELECT g, CASE WHEN g % 2 = 0 THEN upper(w) ELSE w END, g % 97
	          FROM (SELECT g, 'w' || lpad(((g * 7919) % 1000)::text, 4, '0') AS w FROM generate_series(1, 2000) g) s;" >/dev/null
	cn_digest="$(digest cn)"
	check "a text key under a nondeterministic ICU collation clusters, keeping every row" \
		"$(sqlstate_of "SELECT pgcolumnar.cluster('cn', 't', 'i')")|$(digest cn)" "ok|$cn_digest"
else
	check_skip "a text key under a nondeterministic ICU collation clusters, keeping every row" \
		"SKIP  no ICU collation in this build" "no ICU collation in this build"
fi

# ---- unsupported types are still refused, with the new list in the hint ----

psql_run "DROP TABLE IF EXISTS cj; CREATE TABLE cj (id int, j jsonb, i int) USING pgcolumnar;
          INSERT INTO cj VALUES (1, '{}', 1);" >/dev/null
check "a jsonb key is still refused (0A000)" "$(sqlstate_of "SELECT pgcolumnar.cluster('cj', 'j', 'i')")" "0A000"

pgc_summary
