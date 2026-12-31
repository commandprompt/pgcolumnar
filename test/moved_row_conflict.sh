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
# An UPDATE of a moved row on a table with a unique index fails with 40001, not 23505
# (#2441), and a row the writer's own transaction wrote is not mistaken for one.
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
# another session's snapshot, such as autovacuum's ANALYZE, stops the freeze: repeat it (#2643)
for i in $(seq 1 100); do
	psql_run "VACUUM (FREEZE) pgcolumnar.row_group;" >/dev/null
	frozen="$(q "SELECT bool_and(age(r.xmin) > age(c.relfrozenxid))::text FROM pgcolumnar.row_group r, pg_class c
	      WHERE r.storage_id = pgcolumnar.get_storage_id('fz') AND c.oid = 'pgcolumnar.row_group'::regclass")"
	[ "$frozen" = true ] && break
	sleep 0.1
done
check "premise: VACUUM (FREEZE) froze the source group's catalog row (its xmin precedes relfrozenxid)" "$frozen" "true"
check "DO NOTHING on a moved row whose sources are frozen skips" \
	"$(race fz 'REPEATABLE READ' "$(printf "$DO5" fz)" "$(rewrite_of pgcolumnar compact fz)")|$(row5 fz)" "ok|1:5"

# ---- the copy deleted after the rewrite: as heap ----------------------------------------

for am in heap pgcolumnar; do
	fresh dl_$am $am
	got="$(race dl_$am 'REPEATABLE READ' "$(printf "$DO5" dl_$am)" "$(rewrite_of $am compact dl_$am);;DELETE FROM dl_$am WHERE id = 5")"
	eval "dl_$am=\"\$got|\$(row5 dl_$am)\""
done
check "a row deleted after the rewrite: DO NOTHING ends as on heap" "$dl_pgcolumnar" "$dl_heap"

# ---- an UPDATE or DELETE of a row a concurrent rewrite moved (#2441) -------------------
#
# The writer's statement takes its snapshot, then waits at a gate INSIDE the statement:
# an InitPlan that takes a shared advisory lock a gate session holds. While it waits,
# the rewrite runs in another session and commits, so even at READ COMMITTED the writer
# then reaches the row through its retired group. On a table with a unique index the
# UPDATE's per-row probe (PgColumnarSerializeRowNow) looked the row's group up in the
# latest state, found none, and reported no conflict. The new version's unique check
# then met the rewrite's committed copy of the key and raised 23505, which applications
# treat as permanent, where a DELETE or an UPDATE without a unique index gets the
# flush's retryable 40001 "row group was compacted concurrently". The probe now raises
# that 40001 itself.
#
# The single-session arms after them hold that the probe does not raise for a row whose
# group the writer's own transaction wrote: in the statement before, in the same command
# (a trigger's UPDATE of the row its INSERT buffered), under a released savepoint, or by
# its own compact_rewrite.

GATE="(SELECT pg_advisory_lock_shared(2441)) IS NOT NULL"
UG_WAITS="$PGC_WORKDIR/ugated.waits"
: > "$UG_WAITS"
ugated() {	# ugated ISOLATION RACER_SQL BETWEEN_SQL -> "ok" or the racer's SQLSTATE
	local iso="$1" racer_sql="$2" between="$3" out="$PGC_WORKDIR/ugated.out"
	local gate gate_pid racer waited=0 i part rc got
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-c "SELECT pg_advisory_lock(2441); SET application_name = 'ug_gate'; SELECT pg_sleep(600);" >/dev/null 2>&1 &
	gate=$!
	gate_pid="$(wait_for_app ug_gate)"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate \
		-c "SET application_name = 'ug_racer'; BEGIN ISOLATION LEVEL $iso; $racer_sql; COMMIT;" > "$out" 2>&1 &
	racer=$!
	for i in $(seq 1 300); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		        WHERE a.application_name = 'ug_racer' AND l.locktype = 'advisory' AND NOT l.granted")" = 1 ] && { waited=1; break; }
		sleep 0.1
	done
	echo "$waited" >> "$UG_WAITS"
	while IFS= read -r part; do
		[ -n "${part// /}" ] && psql_run "$part" >/dev/null
	done < <(sed 's/;;/\n/g' <<<"$between")
	q "SELECT pg_terminate_backend(${gate_pid:-0})" >/dev/null
	wait "$gate" 2>/dev/null
	wait "$racer"; rc=$?
	got="$(sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' "$out" | head -1)"
	[ -z "$got" ] && [ "$rc" -ne 0 ] && got="psql rc=$rc"	# a crash prints no SQLSTATE
	echo "${got:-ok}"
}
txn_of() {	# txn_of SQL -> "ok" or the SQLSTATE of its first error
	local out rc got
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$1" 2>&1)"; rc=$?
	got="$(sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' <<<"$out" | head -1)"
	[ -z "$got" ] && [ "$rc" -ne 0 ] && got="psql rc=$rc"
	echo "${got:-ok}"
}
rowk() { q "SELECT count(*) || ':' || min(v) FROM $1 WHERE id = $2"; }
# sqlstate_of SQL -> ok, or the SQLSTATE the statement fails with
sqlstate_of() {
	local got
	got="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-v VERBOSITY=sqlstate -c "$1" 2>&1 | sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' | head -1)"
	echo "${got:-ok}"
}
plain() {	# plain NAME: fresh's rows under a non-unique index
	psql_run "DROP TABLE IF EXISTS $1; CREATE TABLE $1 (id int, v int) USING pgcolumnar; CREATE INDEX ON $1 (id);
	          INSERT INTO $1 SELECT g, g FROM generate_series(1, 100) g; DELETE FROM $1 WHERE id > 60;"
}
UPD7="UPDATE %s SET v = v + 1 WHERE id = 7 AND $GATE"

for iso in "READ COMMITTED" "REPEATABLE READ" SERIALIZABLE; do
	t="uu_${iso%% *}"; t="${t,,}"
	fresh "$t" pgcolumnar
	c0="$(q "SELECT ctid FROM $t WHERE id = 7")"
	got="$(ugated "$iso" "$(printf "$UPD7" "$t")" "$(rewrite_of pgcolumnar compact "$t")")"
	if [ "$iso" = "REPEATABLE READ" ]; then
		check "premise (#2441): compact_rewrite moved row 7 of the unique-indexed table to a new row number" \
			"$([ -n "$c0" ] && [ "$(q "SELECT ctid FROM $t WHERE id = 7")" != "$c0" ] && echo moved || echo "not moved: $c0")" "moved"
	fi
	if [ "$iso" = "READ COMMITTED" ]; then	# #2425 M: it follows the rewrite's map, as heap follows t_ctid
		check "READ COMMITTED: an UPDATE of a row a concurrent compact_rewrite moved updates the moved row, as on heap, on a table with a unique index" "$got|$(rowk "$t" 7)" "ok|1:8"
	else
		check "$iso: an UPDATE of a row a concurrent compact_rewrite moved fails with 40001, not 23505, on a table with a unique index" \
			"$got|$(rowk "$t" 7)" "40001|1:7"
	fi
done
fresh uu_rl pgcolumnar
check "REPEATABLE READ: an UPDATE of a row a concurrent recluster moved fails with 40001, not 23505, on a table with a unique index" \
	"$(ugated 'REPEATABLE READ' "$(printf "$UPD7" uu_rl)" "$(rewrite_of pgcolumnar recluster uu_rl)")|$(rowk uu_rl 7)" "40001|1:7"
fresh ud pgcolumnar
check "REPEATABLE READ: a DELETE of a row a concurrent compact_rewrite moved fails with 40001 on a table with a unique index" \
	"$(ugated 'REPEATABLE READ' "DELETE FROM ud WHERE id = 7 AND $GATE" "$(rewrite_of pgcolumnar compact ud)")|$(rowk ud 7)" "40001|1:7"
plain un
check "REPEATABLE READ: an UPDATE of a row a concurrent compact_rewrite moved fails with 40001 on a table with a non-unique index" \
	"$(ugated 'REPEATABLE READ' "$(printf "$UPD7" un)" "$(rewrite_of pgcolumnar compact un)")|$(rowk un 7)" "40001|1:7"
psql_run "DROP TABLE IF EXISTS up; CREATE TABLE up (k int, id int, v int, PRIMARY KEY (k, id)) PARTITION BY LIST (k);
          CREATE TABLE up1 PARTITION OF up FOR VALUES IN (1) USING pgcolumnar;
          CREATE TABLE up2 PARTITION OF up FOR VALUES IN (2) USING pgcolumnar;
          INSERT INTO up SELECT 1, g, g FROM generate_series(1, 100) g; DELETE FROM up WHERE id > 60;" >/dev/null
check "REPEATABLE READ: an UPDATE moving a row a concurrent compact_rewrite moved to another partition fails with 40001" \
	"$(ugated 'REPEATABLE READ' "UPDATE up SET k = 2 WHERE id = 7 AND $GATE" "$(rewrite_of pgcolumnar compact up1)")|$(q "SELECT string_agg(k || '/' || id, ',') FROM up WHERE id = 7")" "40001|1/7"
fresh u0 pgcolumnar
check "REPEATABLE READ: with no rewrite while it waited, an UPDATE on a table with a unique index commits" \
	"$(ugated 'REPEATABLE READ' "$(printf "$UPD7" u0)" "SELECT 1")|$(rowk u0 7)" "ok|1:8"
check "premise (#2441): each racing writer above waited at its gate, inside its statement, while the other session ran" \
	"$(grep -c '^1$' "$UG_WAITS")/$(grep -c . "$UG_WAITS")" "8/8"

fresh n1 pgcolumnar
check "an UPDATE of a row its own transaction inserted in the statement before commits on a table with a unique index" \
	"$(txn_of "BEGIN; INSERT INTO n1 VALUES (500, 1); UPDATE n1 SET v = 2 WHERE id = 500; COMMIT;")|$(rowk n1 500)" "ok|1:2"
fresh n2 pgcolumnar
check "a second UPDATE of one row in one transaction commits on a table with a unique index" \
	"$(txn_of "BEGIN; UPDATE n2 SET v = v + 1 WHERE id = 7; UPDATE n2 SET v = v + 1 WHERE id = 7; COMMIT;")|$(rowk n2 7)" "ok|1:9"
fresh n3 pgcolumnar
check "an UPDATE of a row its own transaction's compact_rewrite moved commits on a table with a unique index" \
	"$(txn_of "BEGIN; $(rewrite_of pgcolumnar compact n3); UPDATE n3 SET v = v + 1 WHERE id = 7; COMMIT;")|$(rowk n3 7)" "ok|1:8"
fresh n4 pgcolumnar
# Through an index scan, which reads the row from the INSERT's buffer: a scan's
# scan_begin would flush it first, and then the probe would not be the code that does.
N4_PLAN="SET pgcolumnar.enable_custom_scan = off SET enable_seqscan = off SET enable_bitmapscan = off"
psql_run "CREATE FUNCTION n4_bump() RETURNS trigger LANGUAGE plpgsql $N4_PLAN AS \$f\$
          BEGIN UPDATE n4 SET v = v + 1000 WHERE id = NEW.id; RETURN NEW; END \$f\$;
          CREATE TRIGGER n4_bump AFTER INSERT ON n4 FOR EACH ROW WHEN (NEW.id = 600) EXECUTE FUNCTION n4_bump();" >/dev/null
check "premise (#2441): under the trigger function's settings, its UPDATE reaches the row through an index scan" \
	"$(q "SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; SET enable_bitmapscan = off;
	      EXPLAIN (COSTS OFF) UPDATE n4 SET v = v + 1000 WHERE id = 600" | grep -c 'Index Scan using n4_pkey')" "1"
check "an AFTER INSERT trigger's UPDATE of its own new row, still buffered, commits on a table with a unique index" \
	"$(txn_of "INSERT INTO n4 VALUES (600, 1);")|$(rowk n4 600)" "ok|1:1001"
fresh n5 pgcolumnar
check "an UPDATE of a row inserted under a released savepoint commits on a table with a unique index" \
	"$(txn_of "BEGIN; SAVEPOINT s; INSERT INTO n5 VALUES (700, 1); RELEASE s; UPDATE n5 SET v = 2 WHERE id = 700; COMMIT;")|$(rowk n5 700)" "ok|1:2"
fresh n6 pgcolumnar
psql_run "$(rewrite_of pgcolumnar compact n6)" >/dev/null
check "READ COMMITTED: an UPDATE that starts after a concurrent compact_rewrite committed updates the moved row" \
	"$(txn_of "UPDATE n6 SET v = v + 1 WHERE id = 7;")|$(rowk n6 7)" "ok|1:8"

# ---- an UPDATE that reaches a row while the rewrite is still open (#2446) ---------------
#
# Session R runs the rewrite in an open transaction, then waits at a gate (an advisory
# lock a gate session holds) with the rewrite done and uncommitted. Session W then
# updates row 7. It reaches the row through its old group, which is still there, so the
# probe finds no conflict; the new version's unique check meets the rewrite's
# uncommitted copy of key 7 and waits on R's transaction. Then the gate opens and R
# commits, or rolls back. Committed, the copy is a live duplicate and the check raised
# 23505, where the committed-rewrite case (#2441, above) gets 40001. Rolled back, the
# copy is gone and W commits.

OR_WAITS="$PGC_WORKDIR/oprw.waits"
: > "$OR_WAITS"
oprw() {	# oprw ISOLATION VERB COMMIT|ROLLBACK TABLE [WRITER_SQL PRE_SQL R_SQL] -> "W's outcome|row 7's count:min(v)"
	# R_SQL replaces R's rewrite. W's error, with its DETAIL, stays in $PGC_WORKDIR/oprw_w.out.
	local iso="$1" verb="$2" fin="$3" t="$4" wsql="${5:-UPDATE $4 SET v = v + 1 WHERE id = 7}"
	local rsql="${7:-$(rewrite_of pgcolumnar "$2" "$4")}"
	local gate gate_pid rw rw_pid rw_xid w w_pid waited=0 i rc got out="$PGC_WORKDIR/oprw_w.out"
	fresh "$t" pgcolumnar
	[ -n "${6:-}" ] && psql_run "$6" >/dev/null
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-c "SELECT pg_advisory_lock(2446); SET application_name = 'or_gate'; SELECT pg_sleep(600);" >/dev/null 2>&1 &
	gate=$!
	gate_pid="$(wait_for_app or_gate)"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq -v ON_ERROR_STOP=1 \
		-c "BEGIN; $rsql; SET application_name = 'or_rw';
		    SELECT pg_advisory_lock(2446); $fin;" >/dev/null 2>&1 &
	rw=$!
	rw_pid="$(wait_for_app or_rw)"
	for i in $(seq 1 300); do	# the rewrite is done and waits at the gate
		[ "$(q "SELECT count(*) FROM pg_locks WHERE pid = ${rw_pid:-0} AND locktype = 'advisory' AND NOT granted")" = 1 ] && break
		sleep 0.1
	done
	rw_xid="$(q "SELECT backend_xid FROM pg_stat_activity WHERE pid = ${rw_pid:-0}")"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-v ON_ERROR_STOP=1 -v VERBOSITY=verbose \
		-c "SET application_name = 'or_w'; BEGIN ISOLATION LEVEL $iso; $wsql; COMMIT;" > "$out" 2>&1 &
	w=$!
	w_pid="$(wait_for_app or_w)"
	if [ -n "${5:-}" ]; then	# a writer that meets a committed key need not wait for R: let it finish, or block
		for i in $(seq 1 300); do
			kill -0 "$w" 2>/dev/null || break
			[ "$(q "SELECT ${rw_pid:-0} = ANY (pg_blocking_pids(${w_pid:-0}))")" = t ] && break
			sleep 0.1
		done
	fi
	[ -z "${5:-}" ] && for i in $(seq 1 300); do	# W waits for R (on its xid on main)
		[ -n "$rw_xid" ] && [ "$(q "SELECT ${rw_pid:-0} = ANY (pg_blocking_pids(${w_pid:-0}))")" = t ] && { waited=1; break; }
		sleep 0.1
	done
	[ -z "${5:-}" ] && echo "$waited" >> "$OR_WAITS"
	q "SELECT pg_terminate_backend(${gate_pid:-0})" >/dev/null
	wait "$gate" 2>/dev/null
	wait "$rw"
	wait "$w"; rc=$?
	got="$(sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' "$out" | head -1)"
	[ -z "$got" ] && [ "$rc" -ne 0 ] && got="psql rc=$rc"	# a crash prints no SQLSTATE
	echo "${got:-ok}|$(rowk "$t" 7)"
}

for verb in compact recluster; do
	vn=compact_rewrite; [ "$verb" = recluster ] && vn=recluster
	for iso in "READ COMMITTED" "REPEATABLE READ"; do
		t="or${verb:0:1}_${iso%% *}"; t="${t,,}"
		if [ "$iso" = "READ COMMITTED" ]; then	# #2425 M
			check "READ COMMITTED: an UPDATE that reaches a row while a concurrent $vn is still open updates the moved row once the rewrite commits, as on heap, on a table with a unique index" \
				"$(oprw "$iso" $verb COMMIT "${t}_c")" "ok|1:8"
		else
			check "$iso: an UPDATE that reaches a row while a concurrent $vn is still open fails with 40001, not 23505, once the rewrite commits, on a table with a unique index" \
				"$(oprw "$iso" $verb COMMIT "${t}_c")" "40001|1:7"
		fi
		check "$iso: an UPDATE that waited on a still-open $vn commits once the rewrite rolls back, on a table with a unique index" \
			"$(oprw "$iso" $verb ROLLBACK "${t}_r")" "ok|1:8"
	done
done
# A genuine duplicate while the rewrite is open. A concurrent INSERT cannot run then (it
# waits for the rewrite's storage-row lock), so the other key is committed before the
# rewrite starts, and the UPDATE moves row 7 onto it while the rewrite is open. Since
# #2095 the UPDATE's mark finds the rewrite's flushed mark of row 7 and waits for the
# rewrite first, as heap_update waits for a row's updater before any unique check, so
# it gets 40001 once the rewrite commits. Main checks the key first: 23505. This is
# not #2441's false 23505 coming back: the retry, once the rewrite has committed,
# gets the genuine 23505, and the arm asserts it. NOFLUSHWAIT restores main's order.
for iso in "READ COMMITTED" "REPEATABLE READ"; do
	t="ord_${iso%% *}"; t="${t,,}"
	got="$(oprw "$iso" compact COMMIT "$t" "UPDATE $t SET id = 200 WHERE id = 7" "INSERT INTO $t VALUES (200, 0)")|$(rowk "$t" 200)|retry:$(sqlstate_of "UPDATE $t SET id = 200 WHERE id = 7")"
	if [ "$iso" = "READ COMMITTED" ]; then	# #2425 M: it follows row 7 and meets key 200 at once
		check "READ COMMITTED: an UPDATE that sets row 7's key to a key a committed transaction inserted fails with 23505 once a concurrent compact_rewrite that moved row 7 commits, as on heap" "$got" "23505|1:7|1:0|retry:23505"
	else
		check "$iso: an UPDATE that sets row 7's key to a key a committed transaction inserted fails with 40001 while a concurrent compact_rewrite is open, and with 23505 on retry once the rewrite commits" \
			"$got" "40001|1:7|1:0|retry:23505"
	fi
done

# Deferrable unique constraints. The index insert only notes a possible conflict
# (UNIQUE_CHECK_PARTIAL) and core rechecks the key later, with a SnapshotSelf fetch of
# the new row first: at the end of the statement for INITIALLY IMMEDIATE, at commit for
# INITIALLY DEFERRED. A two-row UPDATE rechecks its first row after its second row's
# update, so the memo of the first row has to survive the second.
for iso in "READ COMMITTED" "REPEATABLE READ"; do
	t="ori_${iso%% *}"; t="${t,,}"
	got="$(oprw "$iso" compact COMMIT "$t" "UPDATE $t SET v = v + 1 WHERE id IN (7, 8)" \
			"DROP TABLE $t; CREATE TABLE $t (id int PRIMARY KEY DEFERRABLE INITIALLY IMMEDIATE, v int) USING pgcolumnar;
			 INSERT INTO $t SELECT g, g FROM generate_series(1, 100) g; DELETE FROM $t WHERE id > 60;")|$(rowk "$t" 8)"
	if [ "$iso" = "READ COMMITTED" ]; then	# #2425 M
		check "READ COMMITTED: a two-row UPDATE whose rows a still-open compact_rewrite moved updates the moved rows once the rewrite commits, not 23505, under a DEFERRABLE INITIALLY IMMEDIATE unique constraint" "$got" "ok|1:8|1:9"
	else
		check "$iso: a two-row UPDATE whose rows a still-open compact_rewrite moved fails with 40001, not 23505, once the rewrite commits, under a DEFERRABLE INITIALLY IMMEDIATE unique constraint" \
			"$got" "40001|1:7|1:8"
	fi
done
check "READ COMMITTED: a two-row UPDATE whose rows a still-open compact_rewrite moved updates the moved rows once the rewrite commits, not 23505, under a DEFERRABLE INITIALLY DEFERRED unique constraint" \
	"$(oprw "READ COMMITTED" compact COMMIT ord_def "UPDATE ord_def SET v = v + 1 WHERE id IN (7, 8)" \
		"DROP TABLE ord_def; CREATE TABLE ord_def (id int PRIMARY KEY DEFERRABLE INITIALLY DEFERRED, v int) USING pgcolumnar;
		 INSERT INTO ord_def SELECT g, g FROM generate_series(1, 100) g; DELETE FROM ord_def WHERE id > 60;")|$(rowk ord_def 8)" "ok|1:8|1:9"

# A foreign key on the updated table. Its check (ri_triggers.c) asks whether the new row
# is live with SnapshotSelf through tuple_satisfies_snapshot, not the index fetch, so it
# must not raise. An UPDATE of a referencing columnar row's key fails before that check
# (0A000), so the row moves to another partition instead, where the check runs on the
# insert. Its new key is free, so the unique check meets nothing, and an AFTER INSERT
# trigger that sorts before the foreign key's waits for R to commit. It spins on
# pg_try_advisory_xact_lock_shared in plpgsql simple expressions: a PERFORM would run
# the executor, whose end flushes the delete and raises 40001 before the foreign key
# check, so a hook in tuple_satisfies_snapshot would go unseen. The foreign key check
# then runs with row 7's group gone, and its liveness test answers yes. Since #2425
# phase M the UPDATE follows the rewrite's map to row 7's new place, so the move and
# the foreign key check both pass, as on heap, with no DETAIL.
check "READ COMMITTED: an UPDATE moving a referencing row whose group a still-open compact_rewrite moved follows the moved row once the rewrite commits, and the foreign key check passes" \
	"$(oprw "READ COMMITTED" compact COMMIT orf "UPDATE orf SET id = 1500 WHERE id = 7" \
		"DROP TABLE orf; CREATE TABLE orf_p (pid int PRIMARY KEY); INSERT INTO orf_p VALUES (1);
		 CREATE TABLE orf (id int PRIMARY KEY, v int, pid int REFERENCES orf_p) PARTITION BY RANGE (id);
		 CREATE TABLE orf_a PARTITION OF orf FOR VALUES FROM (1) TO (1000) USING pgcolumnar;
		 CREATE TABLE orf_b PARTITION OF orf FOR VALUES FROM (1000) TO (2000) USING pgcolumnar;
		 INSERT INTO orf SELECT g, g, 1 FROM generate_series(1, 100) g; INSERT INTO orf SELECT g, g, 1 FROM generate_series(1001, 1100) g;
		 DELETE FROM orf WHERE id % 1000 > 60;
		 CREATE FUNCTION orf_wait() RETURNS trigger LANGUAGE plpgsql AS \$f\$
		 BEGIN WHILE NOT pg_try_advisory_xact_lock_shared(2447) LOOP END LOOP; RETURN NULL; END \$f\$;
		 CREATE TRIGGER \"A_wait\" AFTER INSERT ON orf FOR EACH ROW EXECUTE FUNCTION orf_wait();" \
		"SELECT pg_advisory_xact_lock(2447); $(rewrite_of pgcolumnar compact orf_a); $(rewrite_of pgcolumnar compact orf_b)")|$(grep -c '^DETAIL:' "$PGC_WORKDIR/oprw_w.out")|$(rowk orf 1500)" "ok||0|1:7"

# A row moving to another partition: the moving delete knows the old row, the insert
# into the destination the new one. R rewrites both partitions, and the destination key
# is a committed row of the other partition that R moved too.
for iso in "READ COMMITTED" "REPEATABLE READ"; do
	t="orp_${iso%% *}"; t="${t,,}"
	want="40001|1:7|1:1007" name="$iso: an UPDATE moving a row to another partition, both rewritten by a still-open compact_rewrite, fails with 40001, not 23505, once the rewrite commits"
	[ "$iso" = "READ COMMITTED" ] && want="23505|1:7|1:1007" name="READ COMMITTED: an UPDATE moving a row to another partition, both rewritten by a still-open compact_rewrite, fails with 23505 on the moved destination key once the rewrite commits, as on heap"	# #2425 M
	check "$name" \
		"$(oprw "$iso" compact COMMIT "$t" "UPDATE $t SET id = 1007 WHERE id = 7" \
			"DROP TABLE $t; CREATE TABLE $t (id int PRIMARY KEY, v int) PARTITION BY RANGE (id);
			 CREATE TABLE ${t}_a PARTITION OF $t FOR VALUES FROM (1) TO (1000) USING pgcolumnar;
			 CREATE TABLE ${t}_b PARTITION OF $t FOR VALUES FROM (1000) TO (2000) USING pgcolumnar;
			 INSERT INTO $t SELECT g, g FROM generate_series(1, 100) g; INSERT INTO $t SELECT g, g FROM generate_series(1001, 1100) g;
			 DELETE FROM $t WHERE id % 1000 > 60;" \
			"$(rewrite_of pgcolumnar compact "${t}_a"); $(rewrite_of pgcolumnar compact "${t}_b")")|$(rowk "$t" 1007)" "$want"
done

# The same move with a BEFORE INSERT trigger on the destination that catches an error.
# The trigger runs between the move's delete and its insert, and its EXCEPTION block
# is a subtransaction that rolls back. That rollback must not forget the pending move,
# whose delete it didn't undo, or the insert writes no memo and the check gives 23505.
for iso in "READ COMMITTED" "REPEATABLE READ"; do
	t="orx_${iso%% *}"; t="${t,,}"
	want="40001|1:7|1:1007" name="$iso: an UPDATE moving a row to another partition, both rewritten by a still-open compact_rewrite, fails with 40001, not 23505, when the destination's BEFORE INSERT trigger catches an error"
	[ "$iso" = "READ COMMITTED" ] && want="23505|1:7|1:1007" name="READ COMMITTED: an UPDATE moving a row to another partition, both rewritten by a still-open compact_rewrite, fails with 23505 on the moved destination key, as on heap, when the destination's BEFORE INSERT trigger catches an error"	# #2425 M
	check "$name" \
		"$(oprw "$iso" compact COMMIT "$t" "UPDATE $t SET id = 1007 WHERE id = 7" \
			"DROP TABLE $t; CREATE TABLE $t (id int PRIMARY KEY, v int) PARTITION BY RANGE (id);
			 CREATE TABLE ${t}_a PARTITION OF $t FOR VALUES FROM (1) TO (1000) USING pgcolumnar;
			 CREATE TABLE ${t}_b PARTITION OF $t FOR VALUES FROM (1000) TO (2000) USING pgcolumnar;
			 INSERT INTO $t SELECT g, g FROM generate_series(1, 100) g; INSERT INTO $t SELECT g, g FROM generate_series(1001, 1100) g;
			 DELETE FROM $t WHERE id % 1000 > 60;
			 CREATE FUNCTION ${t}_catch() RETURNS trigger LANGUAGE plpgsql AS \$f\$
			 BEGIN BEGIN PERFORM 1 / 0; EXCEPTION WHEN division_by_zero THEN NULL; END; RETURN NEW; END \$f\$;
			 CREATE TRIGGER catch BEFORE INSERT ON ${t}_b FOR EACH ROW EXECUTE FUNCTION ${t}_catch();" \
			"$(rewrite_of pgcolumnar compact "${t}_a"); $(rewrite_of pgcolumnar compact "${t}_b")")|$(rowk "$t" 1007)" "$want"
done

# The moved second key: W sets row 7's key to key 50, a committed row R also moved.
# W's check waits for R, and once R commits row 7's group is gone, so W gets 40001
# where main gave 23505. Accepted: a retry gets the 23505 (docs/limitations.md). At
# READ COMMITTED W follows row 7 to its new place since #2425 phase M, and gets the
# 23505 at once, as on heap.
for iso in "READ COMMITTED" "REPEATABLE READ"; do
	t="orm_${iso%% *}"; t="${t,,}"
	want="40001|1:7|1:50" name="$iso: an UPDATE that sets row 7's key to a key the still-open compact_rewrite also moved fails with 40001 once the rewrite commits (accepted, a retry gets 23505)"
	[ "$iso" = "READ COMMITTED" ] && want="23505|1:7|1:50" name="READ COMMITTED: an UPDATE that sets row 7's key to a key the still-open compact_rewrite also moved fails with 23505 once the rewrite commits, as on heap"	# #2425 M
	check "$name" "$(oprw "$iso" compact COMMIT "$t" "UPDATE $t SET id = 50 WHERE id = 7")|$(rowk "$t" 50)" "$want"
done

# The memos are keyed on the storage, not the relation. TRUNCATE gives the table a new
# storage, which numbers its rows from 1 again, so the duplicate this INSERT writes
# lands on the row number the UPDATE gave row 7's new version. No rewrite runs.
fresh ort pgcolumnar
check "an INSERT of a duplicate key after an UPDATE and a TRUNCATE in the same transaction fails with 23505, its new row on the row number of the UPDATE's new version" \
	"$(txn_of "BEGIN; DO \$\$ DECLARE c tid; n bigint; BEGIN
	             UPDATE ort SET v = v + 1 WHERE id = 7;
	             SELECT ctid INTO c FROM ort WHERE id = 7;
	             n := (c::text::point)[0]::bigint * 291 + (c::text::point)[1]::bigint - 1;
	             IF pgcolumnar.row_tid(n) <> c THEN RAISE EXCEPTION 'row number of % not found', c USING ERRCODE = 'XX000'; END IF;
	             TRUNCATE ort;
	             INSERT INTO ort SELECT g, g FROM generate_series(1, n - 1) g UNION ALL SELECT 1, 0;
	           END \$\$; COMMIT;")|$(rowk ort 7)" "23505|1:7"

# The memo set lives in the transaction's memory. A session's next transaction that
# updates a unique-indexed table must start a set of its own, not reuse the freed one.
fresh orx pgcolumnar
check "a session's second transaction that updates a row of a table with a unique index commits, as its first did" \
	"$(txn_of "BEGIN; UPDATE orx SET v = v + 1 WHERE id = 7; COMMIT; BEGIN; UPDATE orx SET v = v + 1 WHERE id = 8; COMMIT; UPDATE orx SET v = v + 1 WHERE id IN (9, 10);")|$(rowk orx 7)|$(rowk orx 8)|$(rowk orx 10)" "ok|1:8|1:9|1:11"

check "premise (#2446): each UPDATE above waited for the open rewrite's session before it ended" \
	"$(grep -c '^1$' "$OR_WAITS")/$(grep -c . "$OR_WAITS")" "8/8"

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
check "DO NOTHING on an unmoved conflicting row reads row_group's index no more than before (3 scans since #2712, 4 before)" "$cost" "3"

pgc_summary
