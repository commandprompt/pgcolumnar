#!/usr/bin/env bash
#
# Incremental rollups over a partitioned table whose leaves are columnar (#2112).
#
# WRITTEN BEFORE THE CODE, against the design agreed on #2112: a recorded row
# group belongs to a (storage id, group number) pair, so each columnar leaf's
# groups are tracked apart; a source the rollup cannot track is refused before
# anything is created, with SQLSTATE 0A000 and a hint.
#
# THE ORACLE, as in rollup.sh, is a full recompute of the same GROUP BY over the
# source, every time.
#
# Usage:  test/rollup_partitioned.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

errparts() {	# errparts SQL -> SQLSTATE|hint:yes/no|inner-insert:yes/no, or ok
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1 >/dev/null)
	[ -z "$out" ] && { echo ok; return; }
	printf '%s|hint:%s|inner-insert:%s\n' \
		"$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1)" \
		"$(grep -q '^HINT:' <<<"$out" && echo yes || echo no)" \
		"$(grep -q 'INSERT INTO pgcolumnar.rollup' <<<"$out" && echo yes || echo no)"
}
errline() {	# errline SQL -> the ERROR and HINT lines, joined
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -c "$1" 2>&1 >/dev/null | grep '^ERROR:\|^HINT:' | tr '\n' ' '
}
at_least_1() { read -r n; [ "${n:-0}" -ge 1 ] && echo 1 || echo "${n:-0}"; }
CR="'2026-01-01 00:00:00+00', group_by => '{dev}', agg_functions => '{count,sum}', agg_columns => '{*,v}'"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null

# ---- sources the rollup cannot track are refused up front ----------------
q "CREATE TABLE h (ts timestamptz, dev int, v bigint);
   INSERT INTO h SELECT '2026-01-01'::timestamptz + g * interval '1 min', g % 3, g FROM generate_series(1, 100) g;
   CREATE TABLE ph (ts timestamptz NOT NULL, dev int, v bigint) PARTITION BY RANGE (ts);
   CREATE TABLE ph_col PARTITION OF ph FOR VALUES FROM ('2026-01-01') TO ('2026-01-02') USING pgcolumnar;
   CREATE TABLE ph_heap PARTITION OF ph FOR VALUES FROM ('2026-01-02') TO ('2026-01-03') USING heap;
   INSERT INTO ph SELECT '2026-01-01'::timestamptz + g * interval '30 min', g % 3, g FROM generate_series(0, 95) g;" >/dev/null
check_num "premise: the heap-leaf source has a columnar leaf and a heap leaf, each holding rows" \
	"$(q "SELECT count(*) FROM (SELECT tableoid FROM ph GROUP BY 1 HAVING count(*) > 0) s;")" "2"

check "a heap source is refused up front: 0A000, a hint, and not from the catalog insert" \
	"$(errparts "SELECT pgcolumnar.create_rollup('h_r', 'h', 'ts', '1 hour', $CR);")" "0A000|hint:yes|inner-insert:no"
check "a partitioned source with a heap leaf is refused up front: 0A000, a hint, and not from the catalog insert" \
	"$(errparts "SELECT pgcolumnar.create_rollup('ph_r', 'ph', 'ts', '1 hour', $CR);")" "0A000|hint:yes|inner-insert:no"
check "and the refusal names the heap leaf" \
	"$(errline "SELECT pgcolumnar.create_rollup('ph_r', 'ph', 'ts', '1 hour', $CR);" | grep -o 'ph_heap' | head -1)" "ph_heap"
check_num "a refused source leaves no rollup behind: no catalog row, no view, no partials table" \
	"$(q "SELECT (SELECT count(*) FROM pgcolumnar.rollup)
	           + (SELECT count(*) FROM pg_class WHERE relname IN ('h_r', 'h_r__partials', 'ph_r', 'ph_r__partials'));")" "0"

# ---- a partitioned source with columnar leaves (#2112 points 1 and 2) ----
# Three daily columnar partitions. Each leaf numbers its own row groups, so the
# leaves' group numbers collide: the premise below makes that sure, since only
# then can a refresh that keys groups by number alone go wrong (#2112 point 4).
PORIGIN="2026-02-01 00:00:00+00"
q "CREATE TABLE m (ts timestamptz NOT NULL, dev int, v bigint) PARTITION BY RANGE (ts);
   CREATE TABLE m_d1 PARTITION OF m FOR VALUES FROM ('2026-02-01') TO ('2026-02-02') USING pgcolumnar;
   CREATE TABLE m_d2 PARTITION OF m FOR VALUES FROM ('2026-02-02') TO ('2026-02-03') USING pgcolumnar;
   CREATE TABLE m_d3 PARTITION OF m FOR VALUES FROM ('2026-02-03') TO ('2026-02-04') USING pgcolumnar;" >/dev/null
for l in m_d1 m_d2 m_d3; do q "SELECT pgcolumnar.set_options('$l', stripe_row_limit => 1000);" >/dev/null; done
mload() {	# mload FROM TO: rows g in [FROM, TO], 20 s apart from the origin, across the three days
	q "INSERT INTO m SELECT '$PORIGIN'::timestamptz + g * interval '20 s', g % 5, (g * 7919) % 100003
	   FROM generate_series($1::bigint, $2) g;" >/dev/null
}
mload 0 9999
MRECOMPUTE="SELECT date_bin('1 hour', ts, '$PORIGIN') AS bucket, dev, count(*) AS count,
            sum(v)::numeric AS sum_v, min(v) AS min_v, max(v) AS max_v FROM m GROUP BY 1, 2"
mexact() { q "SELECT count(*) || '|' || md5(string_agg(concat_ws(',', bucket, coalesce(dev::text, '~'), count,
              sum_v, min_v, max_v), ';' ORDER BY bucket, dev NULLS FIRST)) FROM ($1) x;"; }
mmatch() { mexact "SELECT bucket, dev, count, sum_v, min_v, max_v FROM m_hourly"; }
moracle() { mexact "$MRECOMPUTE"; }
check_num "premise: every leaf holds rows in more than one row group" \
	"$(q "SELECT count(*) FROM (SELECT tableoid FROM m GROUP BY 1 HAVING count(*) > 1000) s;")" "3"
check_num "premise: the leaves' row group numbers collide" \
	"$(q "SELECT count(*) FROM (SELECT g.group_number FROM pgcolumnar.row_group g
	      WHERE g.storage_id IN (SELECT pgcolumnar.get_storage_id(l) FROM unnest('{m_d1,m_d2,m_d3}'::regclass[]) l)
	      GROUP BY 1 HAVING count(*) = 3) s;" | at_least_1)" "1"

check "create_rollup accepts a partitioned table whose partitions are columnar" \
	"$(errparts "SELECT pgcolumnar.create_rollup('m_hourly', 'm', 'ts', '1 hour', '$PORIGIN', '{dev}',
	             '{count,sum,min,max}', '{*,v,v,v}');")" "ok"
check_num "the first refresh of the partitioned rollup folds every row of every leaf" \
	"$(q "SELECT pgcolumnar.refresh_rollup('m_hourly');")" "10000"
check "and the partitioned rollup equals a full recompute over the parent" "$(mmatch)" "$(moracle)"
check_num "a second refresh with nothing new folds nothing" "$(q "SELECT pgcolumnar.refresh_rollup('m_hourly');")" "0"
mload 10000 12000
check_num "a refresh after appends to the old leaves folds exactly the appended rows" \
	"$(q "SELECT pgcolumnar.refresh_rollup('m_hourly');")" "2001"
check "and the partitioned rollup still equals a full recompute" "$(mmatch)" "$(moracle)"
q "CREATE TABLE m_d4 PARTITION OF m FOR VALUES FROM ('2026-02-04') TO ('2026-02-05') USING pgcolumnar;" >/dev/null
mload 12960 13680
check_num "premise: the partition created after the rollup holds the 721 new rows" "$(q "SELECT count(*) FROM m_d4;")" "721"
check_num "a refresh folds the rows of a partition created after the rollup" \
	"$(q "SELECT pgcolumnar.refresh_rollup('m_hourly');")" "721"
check "and the rollup with the new partition equals a full recompute" "$(mmatch)" "$(moracle)"
q "DELETE FROM m_d2 WHERE dev = 3;" >/dev/null
# Every group of m_d2 holds dev = 3 rows, so every one changed, and its hourly
# buckets lie inside m_d2's day: the refresh recomputes exactly m_d2's live rows.
# The other leaves' groups share m_d2's group numbers, so a refresh that matched
# groups by number alone would recompute them too, and return more.
check_num "after deletes in one leaf, a refresh recomputes that leaf's rows and no other leaf's" \
	"$(q "SELECT pgcolumnar.refresh_rollup('m_hourly');")" "$(q "SELECT count(*) FROM m_d2;")"
check "after deletes in one leaf, a refresh brings the rollup back to a full recompute" "$(mmatch)" "$(moracle)"

# ---- the partition tree changes (#2112 point 3) ----------------------------
# A day's buckets in the rollup, hashed, so a kept day can be compared with
# itself before the change.
dayhash() { q "SELECT count(*) || '|' || md5(string_agg(concat_ws(',', bucket, dev, count, sum_v, min_v, max_v), ';'
               ORDER BY bucket, dev)) FROM m_hourly WHERE bucket >= '$1'::timestamptz AND bucket < '$1'::timestamptz + interval '1 day';"; }
# The rollup and a recompute over the parent, both limited to the days still attached.
from_day() { mexact "SELECT bucket, dev, count, sum_v, min_v, max_v FROM ($1) x WHERE bucket >= '$2'::timestamptz"; }

q "CREATE TABLE m_d5 PARTITION OF m FOR VALUES FROM ('2026-02-05') TO ('2026-02-07') PARTITION BY RANGE (ts);
   CREATE TABLE m_d5a PARTITION OF m_d5 FOR VALUES FROM ('2026-02-05') TO ('2026-02-06') USING pgcolumnar;
   CREATE TABLE m_d5b PARTITION OF m_d5 FOR VALUES FROM ('2026-02-06') TO ('2026-02-07') USING pgcolumnar;
   CREATE TABLE m_def PARTITION OF m DEFAULT USING pgcolumnar;" >/dev/null
mload 17280 25919
mload 40000 40100
check_num "premise: both sub-partitions and the default partition hold rows" \
	"$(q "SELECT (SELECT count(*) FROM m_d5a) + (SELECT count(*) FROM m_d5b) + (SELECT count(*) FROM m_def);")" "8741"
check_num "a refresh folds the rows of a sub-partitioned partition's leaves and of the default partition" \
	"$(q "SELECT pgcolumnar.refresh_rollup('m_hourly');")" "8741"
check "and with sub-partitions and a default partition the rollup equals a full recompute" "$(mmatch)" "$(moracle)"

d1="$(dayhash 2026-02-01)"
q "ALTER TABLE m DETACH PARTITION m_d1;" >/dev/null
check_num "after a partition is detached, a refresh recomputes nothing" "$(q "SELECT pgcolumnar.refresh_rollup('m_hourly');")" "0"
check "and the detached day's buckets are kept as history" "$(dayhash 2026-02-01)" "$d1"
check "and the days still attached equal a recompute" \
	"$(from_day "SELECT * FROM m_hourly" 2026-02-02)" "$(from_day "$MRECOMPUTE" 2026-02-02)"
check "re-attaching a partition whose buckets are history is refused, with the rebase hint" \
	"$(q "ALTER TABLE m ATTACH PARTITION m_d1 FOR VALUES FROM ('2026-02-01') TO ('2026-02-02');" >/dev/null; errparts "SELECT pgcolumnar.refresh_rollup('m_hourly');")|$(errline "SELECT pgcolumnar.refresh_rollup('m_hourly');" | grep -o 'rebase_rollup' | head -1)" \
	"55000|hint:yes|inner-insert:no|rebase_rollup"
q "ALTER TABLE m DETACH PARTITION m_d1;" >/dev/null

d3="$(dayhash 2026-02-03)"
q "DROP TABLE m_d3;" >/dev/null
check_num "after a partition is dropped, a refresh recomputes nothing" "$(q "SELECT pgcolumnar.refresh_rollup('m_hourly');")" "0"
check "and the dropped day's buckets are kept as history" "$(dayhash 2026-02-03)" "$d3"

s2="$(q "SELECT pgcolumnar.get_storage_id('m_d2');")"
q "VACUUM FULL m_d2;" >/dev/null
check "premise: VACUUM FULL gives the partition a new storage id" \
	"$([ "$(q "SELECT pgcolumnar.get_storage_id('m_d2');")" != "$s2" ] && echo new || echo same)" "new"
check "a refresh after a partition was rewritten is refused, naming the partition" \
	"$(errparts "SELECT pgcolumnar.refresh_rollup('m_hourly');")|$(errline "SELECT pgcolumnar.refresh_rollup('m_hourly');" | grep -o 'm_d2' | head -1)" \
	"55000|hint:yes|inner-insert:no|m_d2"
q "SELECT pgcolumnar.rebase_rollup('m_hourly');" >/dev/null
check_num "and after rebase_rollup a refresh folds nothing" "$(q "SELECT pgcolumnar.refresh_rollup('m_hourly');")" "0"
# m_d1 was retired above, and the rebase ran while it was out of the tree. Its
# buckets are still history, so a rebase must not forget that it was retired, or
# re-attaching it would fold its rows a second time (review of #2339, B3).
check "after rebase_rollup, re-attaching a partition whose buckets are history is still refused, naming it" \
	"$(q "ALTER TABLE m ATTACH PARTITION m_d1 FOR VALUES FROM ('2026-02-01') TO ('2026-02-02');" >/dev/null; errparts "SELECT pgcolumnar.refresh_rollup('m_hourly');")|$(errline "SELECT pgcolumnar.refresh_rollup('m_hourly');" | grep -o 'm_d1' | head -1)" \
	"55000|hint:yes|inner-insert:no|m_d1"
q "ALTER TABLE m DETACH PARTITION m_d1;" >/dev/null

q "CREATE TABLE m_heap (ts timestamptz NOT NULL, dev int, v bigint) USING heap;
   ALTER TABLE m ATTACH PARTITION m_heap FOR VALUES FROM ('2026-02-20') TO ('2026-02-21');" >/dev/null
check "a refresh after a heap partition is attached is refused, naming it" \
	"$(errparts "SELECT pgcolumnar.refresh_rollup('m_hourly');")|$(errline "SELECT pgcolumnar.refresh_rollup('m_hourly');" | grep -o 'm_heap' | head -1)" \
	"0A000|hint:yes|inner-insert:no|m_heap"
q "ALTER TABLE m DETACH PARTITION m_heap;" >/dev/null

PQ="$PGC_WORKDIR/rp_direct.parquet"
q "CREATE TABLE m_src (ts timestamptz NOT NULL, dev int, v bigint) USING pgcolumnar;
   INSERT INTO m_src SELECT '2026-02-21'::timestamptz + g * interval '1 min', 1, g FROM generate_series(1, 50) g;
   SELECT pgcolumnar.export_parquet('m_src', '$PQ');
   CREATE SERVER rp_srv FOREIGN DATA WRAPPER pgcolumnar_parquet;
   CREATE FOREIGN TABLE m_pq (ts timestamptz NOT NULL, dev int, v bigint) SERVER rp_srv OPTIONS (path '$PQ');
   ALTER TABLE m ATTACH PARTITION m_pq FOR VALUES FROM ('2026-02-21') TO ('2026-02-22');" >/dev/null
check_num "premise: the Parquet partition attached directly holds rows" "$(q "SELECT count(*) FROM m_pq;")" "50"
check "a refresh after a Parquet partition the rollup never tracked is attached is refused, naming it" \
	"$(errparts "SELECT pgcolumnar.refresh_rollup('m_hourly');")|$(errline "SELECT pgcolumnar.refresh_rollup('m_hourly');" | grep -o 'm_pq' | head -1)" \
	"0A000|hint:yes|inner-insert:no|m_pq"
q "ALTER TABLE m DETACH PARTITION m_pq;" >/dev/null

d4="$(dayhash 2026-02-04)"
check_num "premise: tier_partition moves a tracked partition to Parquet" \
	"$(q "SELECT pgcolumnar.tier_partition('m_d4', 'rp_srv', '$PGC_WORKDIR/rp_d4.parquet');")" "721"
check_num "after a tracked partition is tiered to Parquet, a refresh recomputes nothing" \
	"$(q "SELECT pgcolumnar.refresh_rollup('m_hourly');")" "0"
check "and the tiered day's buckets are kept" "$(dayhash 2026-02-04)" "$d4"
mload 30000 30010
check_num "and a later append to another partition still folds" "$(q "SELECT pgcolumnar.refresh_rollup('m_hourly');")" "11"

# ---- partition DDL beside a refresh (#2112 point 1) ----------------------
# A refresh holds its source's partition set with LOCK TABLE ONLY ... SHARE
# UPDATE EXCLUSIVE. pgcolumnar.rollup_pause holds the refresh's statement open
# 2 s after it has listed the leaves; the DDL starts during it and must wait for
# the refresh to commit, and neither may deadlock (40P01).
paused_refresh_beside() {	# paused_refresh_beside ROLLUP DDL -> refresh result|DDL result|DDL waited
	local out="$PGC_WORKDIR/rp_pause.out"
	( env PGOPTIONS="-c pgcolumnar.rollup_pause=on" PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" -X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate \
		-c "SELECT pgcolumnar.refresh_rollup('$1');" > "$out" 2>&1 ) &
	local bg=$! t0 t1 ddl
	sleep 0.7
	t0=$(date +%s%N)
	ddl=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$2" 2>&1 | tr '\n' ' ')
	t1=$(date +%s%N)
	wait "$bg"
	printf '%s|%s|%s\n' "$(grep -q 'ERROR' "$out" && sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' "$out" | head -1 || echo ok)" \
		"$(grep -q 'ERROR' <<<"$ddl" && sed -n 's/.*ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' <<<"$ddl" | head -1 || echo ok)" \
		"$([ $(( (t1 - t0) / 1000000 )) -ge 900 ] && echo waited || echo "did not wait ($(( (t1 - t0) / 1000000 )) ms)")"
}
mload 41000 41100
check "a DROP of a tracked partition during a paused refresh waits for it, and neither deadlocks" \
	"$(paused_refresh_beside m_hourly "DROP TABLE m_d5b;")" "ok|ok|waited"
check "and the next refresh keeps the dropped partition's buckets, recomputing nothing" \
	"$(q "SELECT pgcolumnar.refresh_rollup('m_hourly');")|$(q "SELECT count(*) FROM m_hourly WHERE bucket >= '2026-02-06' AND bucket < '2026-02-07';")" "0|120"

# ---- a sub-partitioned partition beside a refresh (review of #2339, B2) ----
# An ATTACH into, or a DETACH CONCURRENTLY out of, m_d5 locks m_d5, not m. So
# the root's lock alone does not hold them off: a refresh and rebase_rollup must
# hold every partitioned member of the tree. Read from pg_locks inside the
# function's own transaction, then rolled back: no timing.
check "premise: m_d5 is a partitioned member of the source, not a leaf" \
	"$(q "SELECT NOT isleaf FROM pg_partition_tree('m') WHERE relid = 'm_d5'::regclass;")" "t"
held_by() {	# held_by SQL -> the partitioned members of m this session holds SHARE UPDATE EXCLUSIVE on after SQL
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At -v ON_ERROR_STOP=1 \
		-c "BEGIN" -c "$1" \
		-c "SELECT 'held:' || coalesce(string_agg(l.relation::regclass::text, ',' ORDER BY l.relation::regclass::text), '')
		      FROM pg_locks l WHERE l.pid = pg_backend_pid() AND l.locktype = 'relation'
		       AND l.mode = 'ShareUpdateExclusiveLock'
		       AND l.relation IN (SELECT relid FROM pg_partition_tree('m') WHERE NOT isleaf);" \
		-c "ROLLBACK" 2>&1 | sed -n 's/^held://p'
}
check "a refresh holds every partitioned member of its source until commit, the sub-partitioned one too" \
	"$(held_by "SELECT pgcolumnar.refresh_rollup('m_hourly');")" "m,m_d5"
check "and so does rebase_rollup" "$(held_by "SELECT pgcolumnar.rebase_rollup('m_hourly');")" "m,m_d5"

# The paused refresh sleeps only when it has rows to fold, so each arm below
# first appends to the default partition, which is outside m_d5.
q "CREATE TABLE m_d5c (ts timestamptz NOT NULL, dev int, v bigint) USING pgcolumnar;
   INSERT INTO m_d5c SELECT '2026-02-06'::timestamptz + g * interval '1 min', g % 5, g FROM generate_series(0, 59) g;" >/dev/null
mload 41200 41210
check "an ATTACH into a sub-partitioned partition during a paused refresh waits for it, and neither deadlocks" \
	"$(paused_refresh_beside m_hourly "ALTER TABLE m_d5 ATTACH PARTITION m_d5c FOR VALUES FROM ('2026-02-06') TO ('2026-02-07');")" "ok|ok|waited"
check_num "and the next refresh folds the rows of the partition attached one level down" \
	"$(q "SELECT pgcolumnar.refresh_rollup('m_hourly');")" "60"
d6="$(dayhash 2026-02-06)"
mload 41300 41310
check "a DETACH CONCURRENTLY out of a sub-partitioned partition during a paused refresh waits for it, and neither deadlocks" \
	"$(paused_refresh_beside m_hourly "ALTER TABLE m_d5 DETACH PARTITION m_d5c CONCURRENTLY;")" "ok|ok|waited"
check "and the next refresh keeps its buckets as history, recomputing nothing" \
	"$(q "SELECT pgcolumnar.refresh_rollup('m_hourly');")|$(dayhash 2026-02-06)" "0|$d6"

# A member attached under m_d5 while the refresh waits for m_d5's lock was not
# in the list the refresh started from: the ATTACH holds m_d5 open, the refresh
# lists the tree, locks m and waits on m_d5, and the ATTACH then commits. So the
# refresh lists the tree again until it has locked every member.
q "CREATE TABLE m_d5x (ts timestamptz NOT NULL, dev int, v bigint) PARTITION BY RANGE (ts);" >/dev/null
( env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At -v ON_ERROR_STOP=1 \
	-c "BEGIN" -c "ALTER TABLE m_d5 ATTACH PARTITION m_d5x FOR VALUES FROM ('2026-02-06') TO ('2026-02-07');" \
	-c "SELECT pg_sleep(2);" -c "COMMIT" >/dev/null 2>&1 ) &
att=$!
sleep 0.7
t0=$(date +%s%N)
relisted="$(held_by "SELECT pgcolumnar.refresh_rollup('m_hourly');")"
t1=$(date +%s%N)
wait "$att"
check "a refresh waits for an ATTACH under m_d5 that took m_d5's lock first" \
	"$([ $(( (t1 - t0) / 1000000 )) -ge 900 ] && echo waited || echo "did not wait ($(( (t1 - t0) / 1000000 )) ms)")" "waited"
check "a partitioned partition attached under a parent while the refresh waits for that parent is locked too" \
	"$relisted" "m,m_d5,m_d5x"
q "ALTER TABLE m_d5 DETACH PARTITION m_d5x;" >/dev/null
# rebase_rollup lists the tree again the same way: its leaves are read by several
# statements and must be the same in each (OffgridwithJD, review of #2339, B8).
( env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At -v ON_ERROR_STOP=1 \
	-c "BEGIN" -c "ALTER TABLE m_d5 ATTACH PARTITION m_d5x FOR VALUES FROM ('2026-02-06') TO ('2026-02-07');" \
	-c "SELECT pg_sleep(2);" -c "COMMIT" >/dev/null 2>&1 ) &
att=$!
sleep 0.7
t0=$(date +%s%N)
relisted="$(held_by "SELECT pgcolumnar.rebase_rollup('m_hourly');")"
t1=$(date +%s%N)
wait "$att"
check "rebase_rollup waits for an ATTACH under m_d5 that took m_d5's lock first" \
	"$([ $(( (t1 - t0) / 1000000 )) -ge 900 ] && echo waited || echo "did not wait ($(( (t1 - t0) / 1000000 )) ms)")" "waited"
check "a partitioned partition attached under a parent while rebase_rollup waits for that parent is locked too" \
	"$relisted" "m,m_d5,m_d5x"
q "ALTER TABLE m_d5 DETACH PARTITION m_d5x;" >/dev/null

# Two refreshes over overlapping trees: m_hourly over m, and a second rollup
# over the sub-tree m_d5. Each locks its own root first and goes down, so both
# take m_d5 after anything above it: whichever comes second waits, and neither
# deadlocks (40P01) nor crashes. Rows in m_d5a give both refreshes groups to
# fold, so the paused one sleeps.
crashes() { grep -c 'terminated by signal' "$PGC_LOGFILE"; }
q "SELECT pgcolumnar.create_rollup('m5_hourly', 'm_d5', 'ts', '1 hour', '$PORIGIN', '{dev}', '{count}', '{*}');" >/dev/null
check_num "premise: a second rollup, over the sub-tree m_d5, folds its leaf's rows" \
	"$(q "SELECT pgcolumnar.refresh_rollup('m5_hourly');" | at_least_1)" "1"
c0="$(crashes)"
mload 17300 17305
check "a paused refresh over m and a refresh over its sub-tree m_d5 beside it: the second waits, and neither deadlocks" \
	"$(paused_refresh_beside m_hourly "SELECT pgcolumnar.refresh_rollup('m5_hourly');")" "ok|ok|waited"
mload 17306 17310
check "and the other way round: a paused refresh over m_d5 and a refresh over m beside it" \
	"$(paused_refresh_beside m5_hourly "SELECT pgcolumnar.refresh_rollup('m_hourly');")" "ok|ok|waited"
check_num "and no backend was terminated by a signal during the overlapping refreshes" "$(( $(crashes) - c0 ))" "0"
# ---- what the tree lock leaves open, and the order it takes (review of #2339, B4) ----
# ONLY: the refresh locks the partitioned members, never the leaves, so VACUUM
# of a leaf runs beside a long refresh. A session holding the paused refresh's
# locks is read from pg_locks by its application_name, then the leaf is vacuumed
# under a short lock_timeout: it must not wait at all.
check "premise: m_d2 is a leaf of m" \
	"$(q "SELECT isleaf FROM pg_partition_tree('m') WHERE relid = 'm_d2'::regclass;")" "t"
mload 17311 17315
( env PGAPPNAME=rp_paused PGOPTIONS="-c pgcolumnar.rollup_pause=on" PATH="$PGC_BINDIR:$PATH" \
	psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At -v ON_ERROR_STOP=1 \
	-c "SELECT pgcolumnar.refresh_rollup('m_hourly');" > "$PGC_WORKDIR/rp_vac.out" 2>&1 ) &
bg=$!
sleep 0.7
held="$(q "SELECT coalesce(string_agg(l.relation::regclass::text, ',' ORDER BY l.relation::regclass::text), '')
           FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
           WHERE a.application_name = 'rp_paused' AND l.locktype = 'relation' AND l.granted
             AND l.mode = 'ShareUpdateExclusiveLock'
             AND l.relation IN (SELECT relid FROM pg_partition_tree('m'));")"
vac="$(env PGOPTIONS="-c lock_timeout=300" PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
	-d "$PGC_DB" -X -At -v VERBOSITY=sqlstate -c "VACUUM m_d2;" 2>&1 | sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' | head -1)"
wait "$bg"
check "the paused refresh holds the partitioned members of m and no leaf" "$held" "m,m_d5"
check "a VACUUM of a leaf during a paused refresh runs at once (no lock_timeout, 55P03)" "${vac:-ok}" "ok"
check "and the paused refresh beside it succeeds" "$(grep -c ERROR "$PGC_WORKDIR/rp_vac.out")" "0"

# Root first, each parent before its children, as core's DDL takes them. A
# session holds m, the refresh waits for m, then the session asks for m_d5. With
# the refresh still waiting on m, it holds nothing below m, so the session gets
# m_d5 and neither side deadlocks (40P01). The session asks only once the
# refresh is seen waiting on m, so the order is fixed, not timed.
# tree_order ROOT SUB CALL -> "seen:<yes|no>|session:<granted|SQLSTATE>|call:<ok|SQLSTATE>"
# A session holds ROOT; CALL (refresh_rollup, rebase_rollup or create_rollup, each of
# which locks the tree root first) starts and waits for ROOT; once the session sees
# it waiting (seen), it asks for SUB, a partitioned member below ROOT.
tree_order() {
	local root=$1 sub=$2 call=$3
	local sess="$PGC_WORKDIR/rp_order_sess.out" ref="$PGC_WORKDIR/rp_order_ref.out" sp rp
	( env PGOPTIONS="-c deadlock_timeout=200ms" PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" -X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate > "$sess" 2>&1 <<SQL
BEGIN;
LOCK TABLE ONLY $root IN SHARE UPDATE EXCLUSIVE MODE;
DO \$\$BEGIN
  FOR i IN 1..200 LOOP
    PERFORM 1 FROM pg_locks WHERE locktype = 'relation' AND relation = '$root'::regclass
       AND NOT granted AND pid <> pg_backend_pid();
    IF FOUND THEN PERFORM set_config('rp.seen', 'yes', false); EXIT; END IF;
    PERFORM pg_sleep(0.05);
  END LOOP;
END\$\$;
SELECT 'seen:' || coalesce(current_setting('rp.seen', true), 'no');
LOCK TABLE ONLY $sub IN SHARE UPDATE EXCLUSIVE MODE;
SELECT 'granted';
SELECT pg_sleep(0.5);
COMMIT;
SQL
	) &
	sp=$!
	sleep 0.3
	env PGOPTIONS="-c deadlock_timeout=200ms" PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" -X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate \
		-c "$call" > "$ref" 2>&1
	wait "$sp"
	printf 'seen:%s|session:%s|call:%s\n' "$(grep -q '^seen:yes$' "$sess" && echo yes || echo no)" \
		"$(grep -q '^granted$' "$sess" && echo granted || sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' "$sess" | head -1)" \
		"$(grep -q ERROR "$ref" && sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' "$ref" | head -1 || echo ok)"
}
to="$(tree_order m m_d5 "SELECT pgcolumnar.refresh_rollup('m_hourly');")"
check "premise: the session holding m saw the refresh waiting for m before it asked for m_d5" "${to%%|*}" "seen:yes"
check "a session holding m, then asking for m_d5 while a refresh waits for m, gets it, and neither deadlocks (40P01)" \
	"${to#*|}" "session:granted|call:ok"
# B5: root first must not rest on OIDs. In the stage-then-ATTACH workflow a
# partitioned member is created before its parent, so it has the lower OID; a
# tree lock ordered by relid alone would take it before the root and deadlock.
# B7: nor on names. n_old sorts before o, so ordering by relid::text, as
# rollup_source_leaves orders, would take it first too.
q "CREATE TABLE n_old (ts timestamptz NOT NULL, dev int, v bigint) PARTITION BY RANGE (ts);
   CREATE TABLE n_old1 PARTITION OF n_old FOR VALUES FROM ('2026-02-01') TO ('2026-02-03') USING pgcolumnar;
   CREATE TABLE o (ts timestamptz NOT NULL, dev int, v bigint) PARTITION BY RANGE (ts);
   ALTER TABLE o ATTACH PARTITION n_old FOR VALUES FROM ('2026-02-01') TO ('2026-02-03');
   INSERT INTO o SELECT '$PORIGIN'::timestamptz + g * interval '20 s', g % 5, g FROM generate_series(0, 999) g;" >/dev/null
q "SELECT pgcolumnar.create_rollup('o_hourly', 'o', 'ts', '1 hour', '$PORIGIN', '{dev}', '{count}', '{*}');" >/dev/null
q "INSERT INTO o SELECT '$PORIGIN'::timestamptz + g * interval '20 s', g % 5, g FROM generate_series(1000, 1099) g;" >/dev/null
check "premise: n_old, a partitioned member of o, is older than o (a lower OID) and its name sorts before o's, as a table staged and then attached may" \
	"$(q "SELECT 'n_old'::regclass::oid < 'o'::regclass::oid AND 'n_old'::regclass::text < 'o'::regclass::text AND (SELECT parentrelid FROM pg_partition_tree('o') WHERE relid = 'n_old'::regclass) = 'o'::regclass;")" "t"
to="$(tree_order o n_old "SELECT pgcolumnar.refresh_rollup('o_hourly');")"
check "premise: the session holding o saw the refresh waiting for o before it asked for n_old" "${to%%|*}" "seen:yes"
check "a session holding o, then asking for n_old, a member older than o whose name sorts first, while a refresh waits for o, gets it, and neither deadlocks (40P01)" \
	"${to#*|}" "session:granted|call:ok"
# B6: rebase_rollup and create_rollup take the tree's locks in the same loop as
# refresh_rollup, each its own copy, so each gets the same handshake.
to="$(tree_order o n_old "SELECT pgcolumnar.rebase_rollup('o_hourly');")"
check "premise: the session holding o saw rebase_rollup waiting for o before it asked for n_old" "${to%%|*}" "seen:yes"
check "a session holding o, then asking for n_old while rebase_rollup waits for o, gets it, and neither deadlocks (40P01)" \
	"${to#*|}" "session:granted|call:ok"
to="$(tree_order o n_old "SELECT pgcolumnar.create_rollup('o2_hourly', 'o', 'ts', '1 hour', '$PORIGIN', '{dev}', '{count}', '{*}');")"
check "premise: the session holding o saw create_rollup waiting for o before it asked for n_old" "${to%%|*}" "seen:yes"
check "a session holding o, then asking for n_old while create_rollup of a second rollup over o waits for o, gets it, and neither deadlocks (40P01)" \
	"${to#*|}" "session:granted|call:ok"
# ---- a source of 500 partitions (#2112 point 2) ---------------------------
# One UNION ALL arm per leaf with new row groups, not per leaf: the refresh's
# DEBUG line counts them, deterministically, where a timing would not be.
q "CREATE TABLE big (ts timestamptz NOT NULL, v bigint) PARTITION BY RANGE (ts);
   DO \$\$ BEGIN FOR i IN 0 .. 499 LOOP
     EXECUTE format('CREATE TABLE big_%s PARTITION OF big FOR VALUES FROM (%L) TO (%L) USING pgcolumnar', i,
                    '2025-01-01'::timestamptz + i * interval '1 day', '2025-01-01'::timestamptz + (i + 1) * interval '1 day');
   END LOOP; END \$\$;
   INSERT INTO big SELECT '2025-01-01'::timestamptz + i * interval '1 day' + interval '1 hour', i FROM generate_series(0, 499) i;" >/dev/null
# apart from the tables: one implicit transaction would roll them back with a
# refused create_rollup, and the premise below must hold without the feature
q "SELECT pgcolumnar.create_rollup('big_daily', 'big', 'ts', '1 day', '2025-01-01 00:00:00+00', '{}', '{count,sum}', '{*,v}');" >/dev/null
check_num "premise: the 500-partition source has 500 columnar leaves" \
	"$(q "SELECT count(*) FROM pg_partition_tree('big') WHERE isleaf;")" "500"
check_num "the first refresh of the 500-partition rollup folds a row from every leaf" "$(q "SELECT pgcolumnar.refresh_rollup('big_daily');")" "500"
q "INSERT INTO big VALUES ('2025-03-01 05:00+00', 1), ('2025-09-01 05:00+00', 2);" >/dev/null
arms_line() { env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At \
	-c "SET client_min_messages = debug1" -c "SELECT pgcolumnar.refresh_rollup('big_daily');" 2>&1 \
	| sed -n 's/.*refresh_rollup [^:]*: \([0-9]*\) leaves with new row groups.*/\1/p' | head -1; }
check_num "with new rows in 2 of 500 partitions, a refresh reads 2 leaves, not 500" "$(arms_line)" "2"
check "and the 500-partition rollup equals a full recompute" \
	"$(q "SELECT md5(string_agg(bucket || ':' || count || ':' || sum_v, ',' ORDER BY bucket)) FROM big_daily;")" \
	"$(q "SELECT md5(string_agg(b || ':' || c || ':' || s, ',' ORDER BY b)) FROM (SELECT date_bin('1 day', ts, '2025-01-01 00:00:00+00') b, count(*) c, sum(v)::numeric s FROM big GROUP BY 1) x;")"

# An ATTACH to a source with no default partition touches no leaf the refresh
# reads, so only the refresh's own lock on the parent makes it wait: m above has
# a default partition, whose validation lock would make it wait regardless.
q "CREATE TABLE big_new (ts timestamptz NOT NULL, v bigint) USING pgcolumnar;
   INSERT INTO big_new SELECT '2026-06-01'::timestamptz + g * interval '1 hour', g FROM generate_series(0, 9) g;
   INSERT INTO big VALUES ('2025-04-01 05:00+00', 3);" >/dev/null
check "an ATTACH to a source with no default partition, during a paused refresh, waits for it, and neither deadlocks" \
	"$(paused_refresh_beside big_daily "ALTER TABLE big ATTACH PARTITION big_new FOR VALUES FROM ('2026-06-01') TO ('2026-06-02');")" "ok|ok|waited"
check_num "and the next refresh folds the attached partition's rows" "$(q "SELECT pgcolumnar.refresh_rollup('big_daily');")" "10"

# ---- who may list a source's leaves (#2112) --------------------------------
# rollup_source_leaves takes a relation, so it carries the bar its siblings
# rollup_source_groups and rollup_source_retired do: the caller must be able to
# SELECT the source (entry_point_privilege.sh's BAR_ASSERTED_IN names this suite).
q "CREATE ROLE rpl_a; CREATE ROLE rpl_b; GRANT USAGE, CREATE ON SCHEMA public TO rpl_a, rpl_b;
   GRANT USAGE ON SCHEMA pgcolumnar TO rpl_a, rpl_b;" >/dev/null
lrole() { env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At \
	-v VERBOSITY=sqlstate -c "SET ROLE $1" -c "$2" 2>&1 | grep -v '^SET$' | tail -1 \
	| sed 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/'; }
lrole rpl_a "CREATE TABLE lp (ts timestamptz NOT NULL, v int) PARTITION BY RANGE (ts);
             CREATE TABLE lp_1 PARTITION OF lp FOR VALUES FROM ('2026-01-01') TO ('2026-01-02') USING pgcolumnar;" >/dev/null
check_num "the source's owner, not a superuser, can list its leaves" \
	"$(lrole rpl_a "SELECT count(*) FROM pgcolumnar.rollup_source_leaves('lp')")" "1"
check "another role cannot list them through rollup_source_leaves (42501)" \
	"$(lrole rpl_b "SELECT count(*) FROM pgcolumnar.rollup_source_leaves('public.lp')")" "42501"

# ---- who may create a partitioned rollup (review of #2339, point 1) --------
# A refresh locks the source's partition set, which takes UPDATE, DELETE,
# TRUNCATE or MAINTAIN, not SELECT. A rollup the creator could never refresh is
# refused when it is created, with a hint, instead of at every refresh.
rolerr() {	# rolerr ROLE SQL -> SQLSTATE|hint:yes/no, or ok|<last value>
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At \
		-v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "SET ROLE $1" -c "$2" 2>&1)
	if grep -q '^ERROR:' <<<"$out"; then
		printf '%s|hint:%s\n' "$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1)" \
			"$(grep -q '^HINT:' <<<"$out" && echo yes || echo no)"
	else
		printf 'ok|%s\n' "$(grep -v '^SET$' <<<"$out" | tail -1)"
	fi
}
lrole rpl_a "INSERT INTO lp SELECT '2026-01-01'::timestamptz + g * interval '1 min', g FROM generate_series(0, 59) g;
             CREATE TABLE ls (ts timestamptz NOT NULL, v int) USING pgcolumnar;
             INSERT INTO ls SELECT '2026-01-01'::timestamptz + g * interval '1 min', g FROM generate_series(0, 59) g;
             GRANT SELECT ON lp, lp_1, ls TO rpl_b;" >/dev/null
check "a role that may only SELECT a columnar table creates and refreshes a rollup over it" \
	"$(rolerr rpl_b "SELECT pgcolumnar.create_rollup('ls_r', 'public.ls', 'ts', '1 hour', '2026-01-01 00:00:00+00', '{}', '{count}', '{*}')" >/dev/null; rolerr rpl_b "SELECT pgcolumnar.refresh_rollup('ls_r')")" \
	"ok|60"
check "a role that may only SELECT a partitioned source is refused by create_rollup up front (42501, with a hint)" \
	"$(rolerr rpl_b "SELECT pgcolumnar.create_rollup('lp_r', 'public.lp', 'ts', '1 hour', '2026-01-01 00:00:00+00', '{}', '{count}', '{*}')")" \
	"42501|hint:yes"
check_num "and the refused partitioned rollup leaves nothing behind" \
	"$(q "SELECT (SELECT count(*) FROM pgcolumnar.rollup WHERE rollup::text LIKE '%lp_r%')
	           + (SELECT count(*) FROM pg_class WHERE relname IN ('lp_r', 'lp_r__partials'));")" "0"
check_num "and the source's owner creates and refreshes it" \
	"$(lrole rpl_a "SELECT pgcolumnar.create_rollup('lp_r', 'public.lp', 'ts', '1 hour', '2026-01-01 00:00:00+00', '{}', '{count}', '{*}')" >/dev/null; lrole rpl_a "SELECT pgcolumnar.refresh_rollup('lp_r')")" "60"

# A refresh also reads each partition's row groups, which takes SELECT on the
# partition itself; a column grant is not enough (OffgridwithJD, review of #2339, B9). UPDATE on the parent passes
# the lock above; with nothing on lp_1 the rollup could never be refreshed.
q "CREATE ROLE rpl_c; CREATE ROLE rpl_d; GRANT USAGE, CREATE ON SCHEMA public TO rpl_c, rpl_d;
   GRANT USAGE ON SCHEMA pgcolumnar TO rpl_c, rpl_d;" >/dev/null
lrole rpl_a "GRANT SELECT, UPDATE ON lp TO rpl_c, rpl_d; GRANT SELECT (ts) ON lp_1 TO rpl_d;" >/dev/null
check "a role with SELECT and UPDATE on a partitioned source but no SELECT on its partition is refused by create_rollup up front (42501, with a hint)" \
	"$(rolerr rpl_c "SELECT pgcolumnar.create_rollup('lc_r', 'public.lp', 'ts', '1 hour', '2026-01-01 00:00:00+00', '{}', '{count}', '{*}')")" \
	"42501|hint:yes"
lrole rpl_a "GRANT SELECT ON lp_1 TO rpl_c;" >/dev/null
check "and once granted SELECT on the partition it creates and refreshes the rollup" \
	"$(rolerr rpl_c "SELECT pgcolumnar.create_rollup('lc_r', 'public.lp', 'ts', '1 hour', '2026-01-01 00:00:00+00', '{}', '{count}', '{*}')" >/dev/null; rolerr rpl_c "SELECT pgcolumnar.refresh_rollup('lc_r')")" \
	"ok|60"
check "a role granted SELECT only on the partition's column the rollup reads is refused up front too: a refresh reads the partition's row groups, which takes SELECT on the table (42501, with a hint)" \
	"$(rolerr rpl_d "SELECT pgcolumnar.create_rollup('ld_r', 'public.lp', 'ts', '1 hour', '2026-01-01 00:00:00+00', '{}', '{count}', '{*}')")" \
	"42501|hint:yes"

# The check must visit every partition, at every level (OffgridwithJD, review of
# #2339, B10): lp has one partition, so checking only the first, or only those
# directly under the source, passed every arm above. lq has two, the second a
# partitioned table holding lq_2a, and the role lacks SELECT only on lq_2a.
rolerrp() {	# rolerrp ROLE SQL -> SQLSTATE|hint:yes/no|the partition the message names, or ok|<last value>
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At \
		-v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "SET ROLE $1" -c "$2" 2>&1)
	if grep -q '^ERROR:' <<<"$out"; then
		printf '%s|hint:%s|%s\n' "$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1)" \
			"$(grep -q '^HINT:' <<<"$out" && echo yes || echo no)" \
			"$(sed -n 's/^ERROR: *[0-9A-Z]\{5\}: permission denied for partition \([^ ]*\) of .*/\1/p' <<<"$out" | head -1)"
	else
		printf 'ok|%s\n' "$(grep -v '^SET$' <<<"$out" | tail -1)"
	fi
}
q "CREATE ROLE rpl_e; CREATE ROLE rpl_f; GRANT USAGE, CREATE ON SCHEMA public TO rpl_e;
   GRANT USAGE ON SCHEMA pgcolumnar TO rpl_e;" >/dev/null
lrole rpl_a "CREATE TABLE lq (ts timestamptz NOT NULL, v int) PARTITION BY RANGE (ts);
             CREATE TABLE lq_1 PARTITION OF lq FOR VALUES FROM ('2026-01-01') TO ('2026-01-02') USING pgcolumnar;
             CREATE TABLE lq_2 PARTITION OF lq FOR VALUES FROM ('2026-01-02') TO ('2026-01-03') PARTITION BY RANGE (ts);
             CREATE TABLE lq_2a PARTITION OF lq_2 FOR VALUES FROM ('2026-01-02') TO ('2026-01-03') USING pgcolumnar;
             INSERT INTO lq SELECT '2026-01-01'::timestamptz + g * interval '1 min', g FROM generate_series(0, 29) g;
             INSERT INTO lq SELECT '2026-01-02'::timestamptz + g * interval '1 min', g FROM generate_series(0, 29) g;
             GRANT SELECT, UPDATE ON lq, lq_2 TO rpl_e; GRANT SELECT ON lq_1 TO rpl_e;" >/dev/null
LQ="SELECT pgcolumnar.create_rollup('%s', 'public.lq', 'ts', '1 hour', '2026-01-01 00:00:00+00', '{}', '{count}', '{*}')"
check "premise: lq has two partitions, the second one level down, each holding rows" \
	"$(q "SELECT string_agg(t.relid::regclass || ':' || t.level || ':' || (SELECT count(*) FROM pgcolumnar.rollup_source_leaves('lq') l WHERE l.leaf = t.relid), ',' ORDER BY t.relid::regclass::text)
	      FROM pg_partition_tree('lq') t WHERE t.isleaf")|$(q "SELECT (SELECT count(*) FROM lq_1) || ',' || (SELECT count(*) FROM lq_2a)")" \
	"lq_1:1:1,lq_2a:2:1|30,30"
check "a role with every grant but SELECT on the source's later partition one level down is refused by create_rollup up front, naming that partition (42501, with a hint)" \
	"$(rolerrp rpl_e "$(printf "$LQ" le_r)")" "42501|hint:yes|public.lq_2a"
lrole rpl_a "GRANT SELECT ON lq_2a TO rpl_e;" >/dev/null
check "and once granted SELECT on that partition too it creates and refreshes the rollup" \
	"$(rolerrp rpl_e "$(printf "$LQ" le_r)" >/dev/null; rolerrp rpl_e "SELECT pgcolumnar.refresh_rollup('le_r')")" "ok|60"
q "ALTER TABLE lq_2a OWNER TO rpl_f;" >/dev/null
check "the source's owner is refused up front too when another role owns that partition and grants it no SELECT (42501, with a hint)" \
	"$(rolerrp rpl_a "$(printf "$LQ" lo_r)")" "42501|hint:yes|public.lq_2a"

pgc_summary
