#!/usr/bin/env bash
#
# pgColumnar: INSERT ... ON CONFLICT DO NOTHING at REPEATABLE READ and SERIALIZABLE
# does not fail for a row an online rewrite moved (#2166).
#
# compact_rewrite and recluster run beside readers and writers. They copy live rows
# to new row numbers, in row groups their own transaction writes. A snapshot taken
# before the rewrite committed cannot see those groups. So the conflicting row of a
# DO NOTHING read as changed by another transaction, and core raised 40001 although
# the row had not changed. Heap does not fail here: VACUUM moves no row.
#
# The fix records, on each row group a rewrite writes, the newest xmin among the rows
# it copied (row_group.source_xmin). pgcolumnar_tuple_satisfies_snapshot answers
# "visible" for a moved row only when that xmin precedes the snapshot, the group's
# own xmin is the only reason the row is not visible, and the snapshot is MVCC.
# Scans do not use that callback, so they still read the old group under the old
# snapshot and return each row once.
#
# The arms answer OffgridwithJD's challenges on #2166: a row committed after the
# snapshot still fails; a row moved twice; the stale index entry, present or
# reindexed away; SERIALIZABLE, behind a barrier, three times; frozen sources; the
# rewrite's own inserts; a copy deleted after the rewrite; and the cost.
#
# Usage:  test/moved_row_conflict.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

wait_for_app() {	# wait_for_app APPLICATION_NAME -> its pid, once it has named itself
	local i pid=""
	for i in $(seq 1 300); do
		pid="$(q "SELECT pid FROM pg_stat_activity WHERE application_name = '$1'")"
		[ -n "$pid" ] && break
		sleep 0.1
	done
	echo "$pid"
}

# race TABLE ISOLATION RACER_SQL BETWEEN_SQL
#   The racer takes its snapshot with a statement that opens no table, so it holds no
#   lock that REINDEX would wait for, then waits on an advisory lock
#   that a gate session holds. While it waits, BETWEEN_SQL runs in its own session(s),
#   one psql call per ';;'-separated part. Then the gate is released and the racer
#   runs RACER_SQL and commits. Prints the racer's last output line, or the SQLSTATE
#   of its first error.
race() {
	local tbl="$1" iso="$2" racer_sql="$3" between="$4" key=2166 out="$PGC_WORKDIR/race_$1.out"
	local gate gate_pid snap_pid racer rc part got
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-c "SELECT pg_advisory_lock($key); SET application_name = 'mrc_gate'; SELECT pg_sleep(600);" >/dev/null 2>&1 &
	gate=$!
	gate_pid="$(wait_for_app mrc_gate)"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate \
		-c "BEGIN ISOLATION LEVEL $iso; SELECT 1; SET application_name = 'mrc_snap';
		    SELECT pg_advisory_lock_shared($key); $racer_sql; COMMIT;" > "$out" 2>&1 &
	racer=$!
	snap_pid="$(wait_for_app mrc_snap)"
	while IFS= read -r part; do
		[ -n "${part// /}" ] && psql_run "$part" >/dev/null
	done < <(sed 's/;;/\n/g' <<<"$between")
	q "SELECT pg_terminate_backend(${gate_pid:-0})" >/dev/null
	wait "$gate" 2>/dev/null
	wait "$racer"; rc=$?
	if [ -z "$gate_pid" ] || [ -z "$snap_pid" ]; then
		echo "no session (gate ${gate_pid:-none}, racer ${snap_pid:-none})"
		return
	fi
	got="$(sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' "$out" | head -1)"
	[ -z "$got" ] && [ "$rc" -ne 0 ] && got="psql rc=$rc"	# a crash prints no SQLSTATE
	[ -z "$got" ] && got="$(grep -v '^\(BEGIN\|COMMIT\|SET\|INSERT 0 [0-9]*\)$' "$out" | tail -1)"
	echo "${got:-ok}"
}

fresh() {	# fresh NAME AM: 100 rows, then 40 deleted, so compact_rewrite moves the group
	psql_run "DROP TABLE IF EXISTS $1; CREATE TABLE $1 (id int PRIMARY KEY, v int) USING $2;
	          INSERT INTO $1 SELECT g, g FROM generate_series(1, 100) g; DELETE FROM $1 WHERE id > 60;"
}
rewrite_of() {	# rewrite_of AM VERB TABLE -> the SQL that moves the rows (VACUUM for heap)
	case "$1:$2" in
		heap:*) echo "VACUUM $3" ;;
		*:compact) echo "SELECT pgcolumnar.compact_rewrite('$3', 0.2)" ;;
		*:recluster) echo "SELECT pgcolumnar.recluster('$3', 'v')" ;;
	esac
}
ctid5() { q "SELECT ctid FROM $1 WHERE id = 5"; }
DO5="INSERT INTO %s VALUES (5, 50) ON CONFLICT DO NOTHING"
row5() { q "SELECT count(*) || ':' || min(v) FROM $1 WHERE id = 5"; }

# ---- the headline: a moved row no longer fails DO NOTHING ---------------------------

for iso in "REPEATABLE READ" SERIALIZABLE; do
	tag="${iso%% *}"; tag="${tag,,}"
	fresh mh_$tag heap
	check "heap control ($iso): a concurrent VACUUM does not make DO NOTHING fail" \
		"$(race mh_$tag "$iso" "$(printf "$DO5" mh_$tag)" "VACUUM mh_$tag")|$(row5 mh_$tag)" "ok|1:5"
	for verb in compact recluster; do
		t="m${verb:0:1}_$tag"
		fresh "$t" pgcolumnar
		c0="$(ctid5 "$t")"
		got="$(race "$t" "$iso" "$(printf "$DO5" "$t")" "$(rewrite_of pgcolumnar $verb "$t")")"
		check "premise ($iso): $verb moved row 5 to a new row number" "$([ -n "$c0" ] && [ "$(ctid5 "$t")" != "$c0" ] && echo moved || echo "not moved: $c0")" "moved"
		check "$iso: DO NOTHING on a row a concurrent $verb moved skips, as heap does" "$got|$(row5 "$t")" "ok|1:5"
	done
done

# ---- SERIALIZABLE, three times behind the barrier, both outcomes ---------------------

for i in 1 2 3; do
	fresh ms$i pgcolumnar
	check "SERIALIZABLE run $i: DO NOTHING on a row compact_rewrite moved skips" \
		"$(race ms$i SERIALIZABLE "$(printf "$DO5" ms$i)" "$(rewrite_of pgcolumnar compact ms$i)")" "ok"
done

# ---- a row committed after the snapshot still fails, on heap and on columnar ----------
#
# The new row 70 and a deleted row 71 share a group, so compact_rewrite moves that
# group too: the merged copy's newest source is a transaction the snapshot cannot see.

late() {	# late NAME AM ISOLATION -> the racer's outcome on key 70
	fresh "$1" "$2"
	race "$1" "$3" "INSERT INTO $1 VALUES (70, 700) ON CONFLICT DO NOTHING" \
		"INSERT INTO $1 VALUES (70, 70), (71, 71);;DELETE FROM $1 WHERE id = 71;;$(rewrite_of "$2" compact "$1")"
}
check "heap control: a row committed after the snapshot fails DO NOTHING (40001)" "$(late lh heap 'REPEATABLE READ')" "40001"
check "a row committed after the snapshot and then moved still fails DO NOTHING (40001), not skipped" \
	"$(late lc pgcolumnar 'REPEATABLE READ')|$(q "SELECT count(*) || ':' || min(v) FROM lc WHERE id = 70")" "40001|1:70"
for i in 1 2 3; do
	check "SERIALIZABLE run $i: a row committed after the snapshot and then moved still fails (40001)" \
		"$(late ls$i pgcolumnar SERIALIZABLE)" "40001"
done

# recluster writes rows from every group into each group it writes. A row committed
# after the snapshot then makes every new group's newest source too new, so the
# answer stays 40001 for the new row, and, conservatively, for an old one beside it.
lr() {	# lr NAME KEY -> the racer's outcome on KEY after recluster moved a late row with the rest
	fresh "$1" pgcolumnar
	race "$1" 'REPEATABLE READ' "INSERT INTO $1 VALUES ($2, 700) ON CONFLICT DO NOTHING" \
		"INSERT INTO $1 VALUES (70, 70);;$(rewrite_of pgcolumnar recluster "$1")"
}
check "a row committed after the snapshot and moved by recluster with older rows still fails (40001)" "$(lr lr70 70)" "40001"
check "an old row recluster moved beside a row committed after the snapshot fails too (40001), conservatively" "$(lr lr5 5)" "40001"

# ---- a kept flush's rows: the source is the writer, not the flush's block (#2360) ------
#
# An AFTER INSERT trigger whose EXCEPTION block counts the table flushes the writer's
# buffer under the block (#1360), so the group's catalog row is the block's. Writer W
# takes its id, then O takes one and stays open, then W inserts: the block's id is
# newer than O's. A snapshot taken while O runs has xmin O, so W precedes it and the
# block does not. compact_rewrite then moves the group. The moved rows' source must
# be W, as heap gives: a source taken from the block's id raised a false 40001 on
# main before #2354 (OffgridwithJD's S8 on #2354).
psql_run "CREATE TABLE kf_note (sx text);
CREATE FUNCTION kf_count() RETURNS trigger LANGUAGE plpgsql AS \$f\$
DECLARE n bigint;
BEGIN
  BEGIN
    EXECUTE format('SELECT count(*) FROM %I', TG_TABLE_NAME) INTO n;
  EXCEPTION WHEN raise_exception THEN NULL;
  END;
  RETURN NEW;
END \$f\$;" >/dev/null
xid_of() { q "SELECT backend_xid FROM pg_stat_activity WHERE pid = ${1:-0}"; }
kept() {	# kept NAME AM -> "racer outcome|row 302's count:min(v)"; sets kf_w kf_o kf_blk kf_sx kf_c0
	local t=$1 am=$2 gate gate_pid w w_pid o o_pid
	fresh "$t" "$am"
	psql_run "CREATE TRIGGER kf AFTER INSERT ON $t FOR EACH ROW EXECUTE FUNCTION kf_count(); TRUNCATE kf_note;" >/dev/null
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-c "SELECT pg_advisory_lock(2360); SET application_name = 'kf_gate'; SELECT pg_sleep(600);" >/dev/null 2>&1 &
	gate=$!
	gate_pid="$(wait_for_app kf_gate)"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq -v ON_ERROR_STOP=1 \
		-c "BEGIN; SELECT txid_current(); SET application_name = 'kf_w'; SELECT pg_advisory_lock_shared(2360);
		    INSERT INTO $t SELECT g, g FROM generate_series(301, 310) g; COMMIT;" >/dev/null 2>&1 &
	w=$!
	w_pid="$(wait_for_app kf_w)"; kf_w="$(xid_of "$w_pid")"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-c "BEGIN; SELECT txid_current(); SET application_name = 'kf_o'; SELECT pg_sleep(600);" >/dev/null 2>&1 &
	o=$!
	o_pid="$(wait_for_app kf_o)"; kf_o="$(xid_of "$o_pid")"
	q "SELECT pg_terminate_backend(${gate_pid:-0})" >/dev/null
	wait "$gate" 2>/dev/null
	wait "$w"
	kf_blk=""
	[ "$am" = pgcolumnar ] && kf_blk="$(q "SELECT max(xmin::text::bigint) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('$t')")"
	psql_run "DELETE FROM $t WHERE id BETWEEN 305 AND 310;" >/dev/null
	kf_c0="$(q "SELECT ctid FROM $t WHERE id = 302")"
	echo "$(race "$t" 'REPEATABLE READ' "INSERT INTO $t VALUES (302, 0) ON CONFLICT DO NOTHING" \
		"INSERT INTO kf_note SELECT backend_xmin FROM pg_stat_activity WHERE application_name = 'mrc_snap';;$(rewrite_of "$am" compact "$t")")|$(q "SELECT count(*) || ':' || min(v) FROM $t WHERE id = 302")" > "$PGC_WORKDIR/kept_$t.out"
	kf_sx="$(q "SELECT sx FROM kf_note")"
	q "SELECT pg_terminate_backend(${o_pid:-0})" >/dev/null
	wait "$o" 2>/dev/null
}
kept kh heap; kh_got="$(cat "$PGC_WORKDIR/kept_kh.out")"
check "heap control (kept flush): a concurrent VACUUM does not make DO NOTHING on a row from a kept flush fail" "$kh_got" "ok|1:302"
kept kc pgcolumnar; kc_got="$(cat "$PGC_WORKDIR/kept_kc.out")"
check "premise (kept flush): the writer took its id before a transaction still running at the snapshot, and the flush's block took a newer one (writer < snapshot xmin <= that transaction < block)" \
	"$(if [ -n "$kf_w" ] && [ -n "$kf_sx" ] && [ -n "$kf_o" ] && [ -n "$kf_blk" ] \
		&& [ "$kf_w" -lt "$kf_sx" ] && [ "$kf_sx" -le "$kf_o" ] && [ "$kf_o" -lt "$kf_blk" ]; then echo ordered
		else echo "writer [$kf_w], snapshot xmin [$kf_sx], open [$kf_o], block [$kf_blk]"; fi)" "ordered"
check "premise (kept flush): compact_rewrite moved row 302 to a new row number" \
	"$([ -n "$kf_c0" ] && [ "$(q "SELECT ctid FROM kc WHERE id = 302")" != "$kf_c0" ] && echo moved || echo "not moved: $kf_c0")" "moved"
check "REPEATABLE READ: DO NOTHING on a row from a kept flush that compact_rewrite moved skips, as heap does, though the flush's block took its id after the snapshot's xmin" \
	"$kc_got" "ok|1:302"

# ---- merge_small_groups moves rows too (#2254) -------------------------------------------
#
# 600 autocommit single-row INSERTs make 600 small groups; VACUUM marks them
# all-visible, so merge_small_groups merges them into one run, online.

psql_run "DROP TABLE IF EXISTS sg; CREATE TABLE sg (id int PRIMARY KEY, v int) USING pgcolumnar;" >/dev/null
psql_run "SELECT pgcolumnar.set_options('sg', stripe_row_limit => 1000);" >/dev/null
psql_run "DO \$\$ BEGIN FOR i IN 1..600 LOOP INSERT INTO sg VALUES (i, i); COMMIT; END LOOP; END \$\$;" >/dev/null
for i in $(seq 1 100); do [ "$(q "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND backend_xmin IS NOT NULL AND pid <> pg_backend_pid()")" = 0 ] && break; sleep 0.1; done
psql_run "VACUUM sg;" >/dev/null
c0="$(ctid5 sg)"
got="$(race sg 'REPEATABLE READ' "$(printf "$DO5" sg)" "SELECT pgcolumnar.merge_small_groups('sg')")"
check "premise: merge_small_groups moved row 5 to a new row number" "$([ -n "$c0" ] && [ "$(ctid5 sg)" != "$c0" ] && echo moved || echo "not moved: $c0")" "moved"
check "DO NOTHING on a row a concurrent merge_small_groups moved skips, as heap does" "$got|$(row5 sg)" "ok|1:5"

# ---- moved twice ------------------------------------------------------------------

fresh mt pgcolumnar
check "a row moved twice (compact_rewrite, then recluster) before the insert skips" \
	"$(race mt 'REPEATABLE READ' "$(printf "$DO5" mt)" "$(rewrite_of pgcolumnar compact mt);;$(rewrite_of pgcolumnar recluster mt)")|$(row5 mt)" "ok|1:5"

# ---- scans under the old snapshot still return each row once ---------------------------

fresh sc pgcolumnar
want="$(q "SELECT count(*) || ':' || md5(string_agg(id || '/' || v, ',' ORDER BY id)) FROM sc")"
check "a scan under the old snapshot returns each row once after the rewrite" \
	"$(race sc 'REPEATABLE READ' "SET LOCAL pgcolumnar.enable_custom_scan = off; SELECT count(*) || ':' || md5(string_agg(id || '/' || v, ',' ORDER BY id)) FROM sc" "$(rewrite_of pgcolumnar compact sc)")" "$want"

# ---- the stale index entry: present, and reindexed away ---------------------------------

fresh ri pgcolumnar
got="$(race ri 'REPEATABLE READ' "$(printf "$DO5" ri)" "$(rewrite_of pgcolumnar compact ri);;REINDEX TABLE ri")"
check "premise: REINDEX left one index entry per live row (the moved rows' old entries are gone)" \
	"$(q "SELECT reltuples::int FROM pg_class WHERE relname = 'ri_pkey'")" "60"
check "with the old entries reindexed away, DO NOTHING on the moved row still skips" "$got|$(row5 ri)" "ok|1:5"

# ---- the rewrite's own transaction inserted the key -------------------------------------

fresh ow pgcolumnar
check "a key the rewrite's own transaction inserted and moved fails another snapshot's DO NOTHING (40001)" \
	"$(race ow 'REPEATABLE READ' "INSERT INTO ow VALUES (70, 700) ON CONFLICT DO NOTHING" \
		"BEGIN; INSERT INTO ow VALUES (70, 70), (71, 71); DELETE FROM ow WHERE id = 71; SELECT pgcolumnar.compact_rewrite('ow', 0.2); COMMIT;")" "40001"

# ---- a write after the rewrite, in the rewrite's own transaction --------------------------
#
# The stamp is cleared once the rewrite has written its groups. A row the same
# transaction inserts afterwards is new to an older snapshot, as on heap, and must
# not inherit the moved rows' source_xmin (OffgridwithJD's review of #2323).

after_write() {	# after_write AM -> the racer's outcome on key 80 | key 80's count:min(v)
	local t="oa_$1" work
	fresh "$t" "$1"
	if [ "$1" = heap ]; then work="SELECT 1"; else work="$(rewrite_of pgcolumnar compact "$t")"; fi
	echo "$(race "$t" 'REPEATABLE READ' "INSERT INTO $t VALUES (80, 800) ON CONFLICT DO NOTHING" \
		"BEGIN; $work; INSERT INTO $t VALUES (80, 80); COMMIT;")|$(q "SELECT count(*) || ':' || min(v) FROM $t WHERE id = 80")"
}
oa_heap="$(after_write heap)"
oa_pgcolumnar="$(after_write pgcolumnar)"
check "heap control: a key inserted in a transaction after its other work fails an older snapshot's DO NOTHING (40001)" "$oa_heap" "40001|1:80"
check "a key the rewrite's own transaction inserts after the rewrite fails an older snapshot's DO NOTHING (40001), as on heap" "$oa_pgcolumnar" "40001|1:80"

# ---- frozen sources ---------------------------------------------------------------------

fresh fz pgcolumnar
psql_run "VACUUM (FREEZE) pgcolumnar.row_group;" >/dev/null
check "premise: VACUUM (FREEZE) froze the source group's catalog row (its xmin precedes relfrozenxid)" \
	"$(q "SELECT bool_and(age(r.xmin) > age(c.relfrozenxid))::text FROM pgcolumnar.row_group r, pg_class c
	      WHERE r.storage_id = pgcolumnar.get_storage_id('fz') AND c.oid = 'pgcolumnar.row_group'::regclass")" "true"
check "DO NOTHING on a moved row whose sources are frozen skips" \
	"$(race fz 'REPEATABLE READ' "$(printf "$DO5" fz)" "$(rewrite_of pgcolumnar compact fz)")|$(row5 fz)" "ok|1:5"

# ---- the copy deleted after the rewrite: as heap ----------------------------------------

for am in heap pgcolumnar; do
	fresh dl_$am $am
	got="$(race dl_$am 'REPEATABLE READ' "$(printf "$DO5" dl_$am)" "$(rewrite_of $am compact dl_$am);;DELETE FROM dl_$am WHERE id = 5")"
	eval "dl_$am=\"\$got|\$(row5 dl_$am)\""
done
check "a row deleted after the rewrite: DO NOTHING ends as on heap" "$dl_pgcolumnar" "$dl_heap"

# ---- across the xid wraparound: source_xmin is compared with its epoch ----------------
#
# A private cluster starts 32768 xids before the 32-bit xid wraps: frozen first, so
# initdb's rows stay visible, then pg_resetwal -x 0xFFFF8000, the first xid of the
# last commit-log page, which the server zeroes itself. The table is written in epoch
# 0, the snapshot and the rewrite run in epoch 1. Compared without the epoch, the
# source (just below 2^32) does not precede the snapshot (a small xid), and the
# moved row fails again. Autovacuum is off, so no freeze hides the source's xmin.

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
	pgc_pg "pg_ctl -D '$WRAP_DIR' -m immediate stop" >/dev/null 2>&1 || true
	pgc_teardown
}
WRAP_PORT="$(wrap_port)"
WQ() { env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$WRAP_PORT" -U postgres -d postgres -XAtq -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$1" 2>&1; }
if [ "$WRAP_PORT" = 0 ]; then
	check_skip "across the xid wraparound" "SKIP  no free port for the wraparound cluster" "no free port for the wraparound cluster"
else
	trap wrap_cleanup EXIT
	pgc_pg "initdb -D '$WRAP_DIR' -U postgres -A trust" >/dev/null 2>&1
	printf "port=%s\nlisten_addresses='127.0.0.1'\nshared_preload_libraries='pgcolumnar'\nautovacuum=off\n" "$WRAP_PORT" >> "$WRAP_DIR/postgresql.conf"
	pgc_pg "pg_ctl -D '$WRAP_DIR' -l '$WRAP_LOG' start -w" >/dev/null 2>&1
	pgc_pg "vacuumdb -h 127.0.0.1 -p $WRAP_PORT -U postgres --all --freeze -q" >/dev/null 2>&1
	pgc_pg "pg_ctl -D '$WRAP_DIR' -m fast stop -w" >/dev/null 2>&1
	pgc_pg "pg_resetwal -x 0xFFFF8000 -D '$WRAP_DIR'" >/dev/null 2>&1
	pgc_pg "pg_ctl -D '$WRAP_DIR' -l '$WRAP_LOG' start -w" >/dev/null 2>&1
	WQ "CREATE EXTENSION pgcolumnar" >/dev/null
	WQ "CREATE TABLE w (id int PRIMARY KEY, v int) USING pgcolumnar; INSERT INTO w SELECT g, g FROM generate_series(1, 100) g; DELETE FROM w WHERE id > 60;" >/dev/null
	check "premise: the wraparound cluster wrote the table in epoch 0, just below 2^32" \
		"$(WQ "SELECT (txid_current() >> 32)::text || ':' || (max(xmin::text::bigint) > 4294900000)::text FROM pgcolumnar.row_group")" "0:true"
	WQ "DO \$\$ BEGIN FOR i IN 1..33000 LOOP PERFORM txid_current(); COMMIT; END LOOP; END \$\$" >/dev/null
	check "premise: the wraparound cluster is in epoch 1 and still reads the table" "$(WQ "SELECT (txid_current() >> 32) || ':' || (SELECT count(*) FROM w)")" "1:60"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$WRAP_PORT" -U postgres -d postgres -Atq \
		-c "SELECT pg_advisory_lock(2166); SET application_name = 'wrap_gate'; SELECT pg_sleep(600);" >/dev/null 2>&1 &
	wgate=$!
	for i in $(seq 1 300); do [ -n "$(WQ "SELECT 1 FROM pg_stat_activity WHERE application_name = 'wrap_gate'")" ] && break; sleep 0.1; done
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$WRAP_PORT" -U postgres -d postgres -Atq -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate \
		-c "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1; SET application_name = 'wrap_snap'; SELECT pg_advisory_lock_shared(2166);
		    INSERT INTO w VALUES (5, 50) ON CONFLICT DO NOTHING; COMMIT;" > "$PGC_WORKDIR/wrap_race.out" 2>&1 &
	wracer=$!
	for i in $(seq 1 300); do [ -n "$(WQ "SELECT 1 FROM pg_stat_activity WHERE application_name = 'wrap_snap'")" ] && break; sleep 0.1; done
	wmoved="$(WQ "SELECT pgcolumnar.compact_rewrite('w', 0.2)")"
	WQ "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'wrap_gate'" >/dev/null
	wait "$wgate" 2>/dev/null; wait "$wracer"
	wgot="$(sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' "$PGC_WORKDIR/wrap_race.out" | head -1)"
	check "across the xid wraparound, DO NOTHING on a row moved from an epoch-0 group skips" \
		"${wgot:-ok}|$wmoved|$(WQ "SELECT count(*) || ':' || min(v) FROM w WHERE id = 5")" "ok|1|1:5"
fi

# ---- cost: no catalog read on the path that does not fail -------------------------------

fresh co pgcolumnar
cost="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -XAtq -v ON_ERROR_STOP=1 2>&1 <<'SQL' | tail -1
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT count(*) FROM co \g /dev/null
SELECT idx_scan AS b FROM pg_stat_xact_all_tables WHERE schemaname = 'pgcolumnar' AND relname = 'row_group' \gset
INSERT INTO co VALUES (5, 50) ON CONFLICT DO NOTHING;
SELECT idx_scan - :b FROM pg_stat_xact_all_tables WHERE schemaname = 'pgcolumnar' AND relname = 'row_group';
COMMIT;
SQL
)"
check "DO NOTHING on an unmoved conflicting row reads row_group's index no more than before (4 scans, as on main 3aa257d3)" "$cost" "4"

pgc_summary
