#!/usr/bin/env bash
#
# An index entry of a row that is dead to every transaction is marked, so later
# scans skip it (#2645).
#
# Each UPDATE leaves an index entry for the old version of the row. On heap, the
# first scan that finds the version dead to everyone marks the entry. Columnar
# never did, so each lookup of a key, and each unique check, went through every
# old version of the row, with catalog reads for each: after 3,000 updates a lookup
# took 19 ms, and heap's took 0.2 ms.
#
# A marked entry is gone for good: nbtree removes it from the page. So the mark
# must wait until no snapshot can see the row, and the removal must tell a standby
# which snapshots it conflicts with. Each arm runs on heap too, as the control.
#
# Usage:  test/dead_index_entries.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

UPDATES=800
PSQL() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -AtqX "$@" 2>&1
}
VIA="SET enable_seqscan=off; SET enable_bitmapscan=off; SET enable_indexonlyscan=off; SET pgcolumnar.enable_custom_scan=off;"

# the index on v keeps heap's updates from being HOT, so heap leaves entries too
past_half() {	# past_half AM TABLE -> the SQL that moves a columnar table's next row number past half
	# of all of them, where a TRUNCATE in place starts the numbers again at 1 (#2714)
	[ "$1" = heap ] || echo "DO \$\$ BEGIN PERFORM pgcolumnar.reserve_row_numbers_test('$2', 624917741424); END \$\$;"
}
fresh() {	# fresh NAME AM
	psql_run "DROP TABLE IF EXISTS $1; CREATE TABLE $1 (id int PRIMARY KEY, v int) USING $2;
	          INSERT INTO $1 SELECT g, 0 FROM generate_series(1, 100) g; CREATE INDEX ON $1 (v);" >/dev/null
}
# many NAME: UPDATES transactions, each a new version of row 7
many() {
	PSQL -c "DO \$\$ BEGIN FOR i IN 1..$UPDATES LOOP UPDATE $1 SET v = v + 1 WHERE id = 7; COMMIT; END LOOP; END \$\$" >/dev/null
}
# look NAME ID: "id=v" of the row by its key, through the index
look() { PSQL -c "$VIA" -c "SELECT coalesce((SELECT id || '=' || v FROM $1 WHERE id = $2), 'no row')" | tail -1; }
# the first Buffers line of a plan, which is the whole query's, as one number
sumbufs() {
	awk '/Buffers: shared/ && !d { n = 0; for (i = 1; i <= NF; i++) if ($i ~ /^(hit|read)=/) { split($i, a, "="); n += a[2] } print n; d = 1 }'
}
# bufs NAME ID: the buffers one lookup of the key reads
bufs() {
	PSQL -c "$VIA" -c "SELECT v FROM $1 WHERE id = $2" -c "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT v FROM $1 WHERE id = $2" | sumbufs
}

# ---- sessions over fifos ------------------------------------------------------------
W="$PGC_WORKDIR/die"
mkdir -p "$W" && chmod 777 "$W"
declare -A SFD SPID
sess_open() {
	local fd
	mkfifo "$W/$1.in"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAtX <"$W/$1.in" >"$W/$1.out" 2>&1 &
	SPID[$1]=$!
	exec {fd}>"$W/$1.in"
	SFD[$1]=$fd
	printf '%s\n' "$VIA" >&"$fd"
}
# say NAME TAG SQL: run SQL in session NAME and wait for it; prints its output
say() {
	local i
	printf '%s\n' "$3" "\\echo <<$2>>" >&"${SFD[$1]}"
	for i in $(seq 1 600); do
		if [ "$(grep -c "^<<$2>>\$" "$W/$1.out" 2>/dev/null)" -gt 0 ]; then
			awk -v t="<<$2>>" '$0 == t { print buf; exit } /^<</ { buf = ""; next } { buf = (buf == "" ? $0 : buf " " $0) }' "$W/$1.out"
			return
		fi
		sleep 0.1
	done
	echo timeout
}
sess_open a
sess_open c

# removal NAME AM: update one row in many transactions. R_row is the row afterwards, and
# R_horizon says if the removal of its index entries logged a conflict horizon.
# Each update is one transaction, so a removal of n entries in all covers a deleter
# numbered at least x0 + n. PostgreSQL may prune a heap page first. The table's PRUNE record
# has the horizon then, and the index's record says 0 (#2746).
removal() {
	local t="$1" node heap=none lsn0 lsn1 x0
	node="$(q "SELECT pg_relation_filenode('${t}_pkey')")"
	[ "$2" = heap ] && heap="$(q "SELECT pg_relation_filenode('$t')")"
	lsn0="$(q "SELECT pg_current_wal_insert_lsn()")"
	x0="$(q "SELECT pg_current_xact_id()::text")"
	many "$t"
	R_row="$(look "$t" 7)"
	lsn1="$(q "SELECT pg_current_wal_insert_lsn()")"
	psql_run "SELECT pg_switch_wal();" >/dev/null
	R_horizon="$(pgc_pg "pg_waldump -s '$lsn0' -e '$lsn1' -p '$PGC_PGDATA/pg_wal'" 2>/dev/null \
		| grep -E "desc: PRUNE.*/${heap}[ ;,]|rmgr: Btree.*desc: DELETE .*/${node}[ ;,]" \
		| sed -nE -e 's/.*desc: PRUNE.*(latestRemovedXid|snapshotConflictHorizon:?) ([0-9]+).*/P \2 0/p' \
			-e 's/.*desc: DELETE .*(latestRemovedXid|snapshotConflictHorizon:?) ([0-9]+).*ndeleted:? ([0-9]+).*/D \2 \3/p' \
		| awk -v x="$x0" -v heap="$heap" '{ if (heap == "none" || $2 + 0 > top) top = $2 + 0 }
			$1 == "D" { seen++; n += $3; if (top < x + n) bad = bad " " top "<" x + n }
			END { print !seen ? "no removal" : bad == "" ? "yes" : "too old:" bad }')"
}

# arms NAME AM: every reading for one access method, in the R_* variables
arms() {
	local t="$1" i seen every again
	fresh "$t" "$2"

	# the removal's WAL record, and what lookups cost afterwards. Another session's snapshot
	# can delay the removal past the last update: do them again
	for i in $(seq 1 20); do
		removal "$t" "$2"
		[ "$R_horizon" = "no removal" ] || break
		fresh "$t" "$2"
	done
	# another session's snapshot, such as autovacuum's, delays the marks: ask again
	for i in $(seq 1 100); do
		R_touched="$(bufs "$t" 7)"
		R_plain="$(bufs "$t" 8)"
		[ -n "$R_touched" ] && [ -n "$R_plain" ] && [ "$R_touched" -le $((R_plain + 20)) ] && break
		sleep 0.1
	done
	echo "-- $2: buffers of a lookup: updated key ${R_touched:-none}, other key ${R_plain:-none}; removal $R_horizon"

	# an older snapshot still sees the first version
	fresh "$t" "$2"
	say a "snap$t" "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM $t WHERE id = 1;" >/dev/null
	many "$t"
	look "$t" 7 >/dev/null
	psql_run "INSERT INTO $t VALUES (7, 0) ON CONFLICT (id) DO NOTHING;" >/dev/null
	R_old="$(say a "old$t" "SELECT coalesce((SELECT id || '=' || v FROM $t WHERE id = 7), 'no row');"), new $(look "$t" 7)"
	say a "end$t" "COMMIT;" >/dev/null

	# a delete that is rolled back, after its own transaction looked for the row
	PSQL -c "$VIA" -c "BEGIN" -c "DELETE FROM $t WHERE id = 9" -c "SELECT v FROM $t WHERE id = 9" -c "ROLLBACK" >/dev/null
	R_back="$(look "$t" 9)"

	# a row that is not committed yet when another session looks for it
	say a "ins$t" "BEGIN; INSERT INTO $t VALUES (500, 5);" >/dev/null
	R_new="before $(look "$t" 500)"
	say a "com$t" "COMMIT;" >/dev/null
	R_new="$R_new, after $(look "$t" 500)"

	# one session reads the group's marks, then more of its rows are deleted. A scan
	# that finds another session's snapshot in the way is asked again, up to 20 times,
	# after a transaction id is used: a kept answer holds until then
	fresh "$t" "$2"
	every="SELECT count(v) FROM $t WHERE id <= 100"
	again=()
	for i in $(seq 1 20); do
		again+=(-c "$every" -c "SELECT 'bufs'" -c "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) $every" -c "SELECT pg_sleep(0.05), pg_current_xact_id()")
	done
	# the last plan is the live rows alone, in the same session: a new one reads more
	again+=(-c "SELECT 'live'" -c "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(v) FROM $t WHERE id BETWEEN 91 AND 100")
	read -r R_every R_live <<<"$(PSQL -c "$VIA" -c "DELETE FROM $t WHERE id <= 40" -c "$every" -c "DELETE FROM $t WHERE id BETWEEN 41 AND 90" "${again[@]}" \
		| awk '/^(bufs|live)$/ { d = 0; w = $0; next }
		       /Buffers: shared/ && !d { n = 0; for (i = 1; i <= NF; i++) if ($i ~ /^(hit|read)=/) { split($i, a, "="); n += a[2] }
		                                 if (w == "live") live = n; else if (best == "" || n < best) best = n; d = 1 }
		       END { print best, live }')"
	echo "-- $2: buffers of a scan over 90 deleted rows and 10 live ones: ${R_every:-none}, over the live ones ${R_live:-none}"

	# a lookup in a temporary table, whose horizon passes the other sessions' running
	# transactions. With the system indexes off, its catalog scans read their rows too
	fresh "$t" "$2"
	say c "ta$t" "BEGIN; INSERT INTO $t SELECT g, 0 FROM generate_series(101, 200) g; DELETE FROM $t WHERE id <= 10;" >/dev/null
	env PGOPTIONS="-c ignore_system_indexes=on" PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX -c "$VIA" \
		-c "CREATE TEMP TABLE tt (id int PRIMARY KEY, v int) USING $2; INSERT INTO tt SELECT g, 0 FROM generate_series(1, 30) g" \
		-c "DELETE FROM tt WHERE id = 2" -c "SELECT count(v) FROM tt WHERE id = 2" >"$W/tt.$t" 2>&1
	say c "tb$t" "COMMIT;" >/dev/null
	R_temp="temporary table $(tail -1 "$W/tt.$t"), $(q "SELECT count(*) FROM $t") rows"

	# one transaction updates a row many times (#2647). Its old versions are not dead to
	# others, so no entry is marked, but the transaction knows its own delete marks
	fresh "$t" "$2"
	R_own="$(PSQL -c "$VIA" -c "BEGIN" -c "DECLARE c CURSOR FOR SELECT id || '=' || v FROM $t WHERE id = 7" \
		-c "DO \$\$ BEGIN FOR i IN 1..300 LOOP UPDATE $t SET v = v + 1 WHERE id = 7; END LOOP; END \$\$" \
		-c "SELECT 'old'" -c "FETCH ALL FROM c" \
		-c "SELECT 'new'" -c "SELECT id || '=' || v FROM $t WHERE id = 7" \
		-c "SELECT 'touched'" -c "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT v FROM $t WHERE id = 7" \
		-c "SELECT 'plain'" -c "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT v FROM $t WHERE id = 8" \
		-c "SAVEPOINT s" -c "UPDATE $t SET v = v + 1 WHERE id IN (7, 8)" -c "UPDATE $t SET v = v + 1 WHERE id IN (7, 8)" \
		-c "SELECT count(v) FROM $t WHERE id = 7" -c "ROLLBACK TO s" \
		-c "SELECT 'undone'" -c "SELECT id || '=' || v FROM $t WHERE id IN (7, 8) ORDER BY id" -c "ROLLBACK" \
		| awk '/^(old|new|touched|plain|undone)/ { w = $1; sub(/[|].*/, "", w); d = 0; next }
		       /^[0-9]+=/ { v[w] = v[w] (v[w] == "" ? "" : ",") $0 }
		       /Buffers: shared/ && !d { n = 0; for (i = 1; i <= NF; i++) if ($i ~ /^(hit|read)=/) { split($i, a, "="); n += a[2] } v[w] = n; d = 1 }
		       END { split("old new touched plain undone", k); for (i = 1; i <= 5; i++) printf "%s ", (v[k[i]] == "" ? "none" : v[k[i]]) }')"
	read -r R_ownold R_ownnew R_owntouched R_ownplain R_ownundone <<<"$R_own"
	echo "-- $2: one transaction, 300 updates: $R_own"

	# versions that were rolled back (#2658). They have no row group, like a row that a
	# running transaction has not written yet. A session tells them apart once every
	# transaction that ran at its first look has ended, so it looks more than once
	# the table is large enough for the live row to share a posting list with undone
	# versions. The index can never mark that list, so the session has to remember them
	fresh "ud$t" "$2"
	psql_run "INSERT INTO ud$t SELECT g, 0 FROM generate_series(101, 2000) g;" >/dev/null
	PSQL -c "BEGIN" -c "DO \$\$ BEGIN FOR i IN 1..400 LOOP UPDATE ud$t SET v = v + 1 WHERE id = 7; END LOOP; END \$\$" -c "ROLLBACK" >/dev/null
	again=()
	for i in $(seq 1 20); do
		again+=(-c "SELECT v FROM ud$t WHERE id = 7" -c "SELECT 'bufs'" -c "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT v FROM ud$t WHERE id = 7" -c "SELECT pg_sleep(0.05), pg_current_xact_id()")
	done
	again+=(-c "SELECT 'live'" -c "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT v FROM ud$t WHERE id = 8")
	read -r R_undone R_undoneplain <<<"$(PSQL -c "$VIA" -c "SELECT v FROM ud$t WHERE id = 8" "${again[@]}" \
		| awk '/^(bufs|live)$/ { d = 0; w = $0; next }
		       /Buffers: shared/ && !d { n = 0; for (i = 1; i <= NF; i++) if ($i ~ /^(hit|read)=/) { split($i, a, "="); n += a[2] }
		                                 if (w == "live") live = n; else if (best == "" || n < best) best = n; d = 1 }
		       END { print best, live }')"
	R_undonerow="$(look "ud$t" 7)"
	echo "-- $2: buffers of a lookup after 400 rolled-back updates: ${R_undone:-none}, another key ${R_undoneplain:-none}"

	# a table of more row groups than a session keeps hints for. Session e first learns that
	# the writer of higher numbers has ended. Then it looks for a deleted row that an older
	# snapshot of session a still sees
	PSQL -c "CREATE TABLE bg$t (id int, v int) USING $2" >/dev/null
	PSQL -c "DO \$\$ BEGIN FOR i IN 1..66000 LOOP INSERT INTO bg$t VALUES (i, 0); IF i % 500 = 0 THEN COMMIT; END IF; END LOOP; END \$\$" >/dev/null
	PSQL -c "CREATE INDEX ON bg$t (id)" -c "BEGIN" -c "INSERT INTO bg$t SELECT CASE WHEN g < 401 THEN 9 ELSE 99600 + g END, 0 FROM generate_series(1, 405) g" -c "ROLLBACK" >/dev/null
	sess_open e
	for i in 1 2 3; do say e "bga$i$t" "SELECT count(v) FROM bg$t WHERE id > 100000; SELECT count(v) FROM bg$t WHERE id = 9; SELECT pg_current_xact_id();" >/dev/null; done
	R_bigcost="$(say e "bgx$t" "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT v FROM bg$t WHERE id = 9;" | sumbufs)"
	R_bigplain="$(say e "bgy$t" "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT v FROM bg$t WHERE id = 10;" | sumbufs)"
	echo "-- $2: 66000 row groups, buffers of a lookup of a key with 400 rolled-back rows: ${R_bigcost:-none}, another key ${R_bigplain:-none}"
	say a "bgb$t" "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM pg_class;" >/dev/null
	PSQL -c "DELETE FROM bg$t WHERE id = 7" >/dev/null
	R_big="$(say e "bgc$t" "SELECT 'new ' || count(v) FROM bg$t WHERE id = 7;")"
	R_big="$R_big, $(say a "bgd$t" "SELECT 'old ' || count(v) FROM bg$t WHERE id = 7;")"
	say a "bge$t" "COMMIT;" >/dev/null
	PSQL -c "DROP TABLE bg$t" >/dev/null

	# the session meets the rolled-back rows once, and reads the row groups at the next
	# look. Its snapshot is older than the rewrite, so the retired group must be in the list
	PSQL -c "CREATE TABLE rg$t (id int, v int) USING $2" -c "CREATE INDEX ON rg$t (id)" \
		-c "INSERT INTO rg$t SELECT g, g FROM generate_series(1, 100) g" \
		-c "INSERT INTO rg$t SELECT g, g FROM generate_series(101, 200) g" \
		-c "INSERT INTO rg$t SELECT g, g FROM generate_series(201, 300) g" \
		-c "BEGIN" -c "INSERT INTO rg$t SELECT g, g FROM generate_series(1001, 1100) g" -c "ROLLBACK" >/dev/null
	say a "rga$t" "SELECT count(v) FROM rg$t WHERE id BETWEEN 1001 AND 1100;" >/dev/null
	PSQL -c "SELECT pg_current_xact_id()" >/dev/null
	say a "rgb$t" "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT v FROM rg$t WHERE id = 1;" >/dev/null
	PSQL -c "DELETE FROM rg$t WHERE id BETWEEN 101 AND 150" >/dev/null
	[ "$2" = heap ] || PSQL -c "SELECT pgcolumnar.compact_rewrite('rg$t', 0.0)" >/dev/null
	say a "rgc$t" "SELECT count(v) FROM rg$t WHERE id BETWEEN 1001 AND 1100;" >/dev/null
	R_retired="old $(say a "rgd$t" "SELECT count(*) FROM generate_series(101, 200) g WHERE (SELECT v FROM rg$t WHERE id = g) = g;")"
	say a "rge$t" "COMMIT;" >/dev/null
	R_retired="$R_retired, new $(say a "rgf$t" "SELECT count(*) FROM generate_series(101, 200) g WHERE (SELECT v FROM rg$t WHERE id = g) = g;")"
	PSQL -c "DROP TABLE rg$t" >/dev/null

	# DROP EXTENSION and CREATE EXTENSION start the storage ids again. What the session knows
	# of the first table's rolled-back rows must not answer for the second table, which
	# another session fills
	PSQL -c "CREATE DATABASE die_reuse" >/dev/null
	R_reuse="$(PGC_DB=die_reuse PSQL -v VERBOSITY=sqlstate -v am="$2" -v fill="env PATH='$PGC_BINDIR:$PATH' psql -h 127.0.0.1 -p $PGC_PORT -U postgres -d die_reuse -XAtq -c 'INSERT INTO b SELECT g, g FROM generate_series(1, 3000) g'" <<-'SQL'
		SET enable_seqscan = off; SET enable_bitmapscan = off;
		CREATE EXTENSION pgcolumnar;
		SET pgcolumnar.enable_custom_scan = off;
		CREATE TABLE a (id int PRIMARY KEY, v int) USING :am;
		INSERT INTO a SELECT g, g FROM generate_series(1, 10) g;
		SELECT :'am' = 'pgcolumnar' AS col \gset
		\if :col
		SELECT pgcolumnar.get_storage_id('a') AS ida \gset
		\endif
		BEGIN; INSERT INTO a SELECT g, g FROM generate_series(11, 5000) g; ROLLBACK;
		SELECT count(v) FROM a WHERE id > 10 \g /dev/null
		SELECT pg_current_xact_id() \g /dev/null
		SELECT count(v) FROM a WHERE id > 10 \g /dev/null
		DROP TABLE a;
		DROP EXTENSION pgcolumnar CASCADE;
		CREATE EXTENSION pgcolumnar;
		CREATE TABLE b (id int PRIMARY KEY, v int) USING :am;
		\if :col
		SELECT CASE WHEN pgcolumnar.get_storage_id('b') = :ida THEN 'same id' ELSE 'other id' END;
		\endif
		\setenv FILL :fill
		\! eval "$FILL"
		SELECT 'missed ' || count(*) FROM generate_series(50, 3000, 50) g WHERE (SELECT v FROM b WHERE id = g) IS NULL;
		INSERT INTO b VALUES (50, 0);
	SQL
	)"
	R_reuse="$(grep -E '^(same|other|missed|ERROR)' <<<"$R_reuse" | tr -s ' \n' ' ')"
	PSQL -c "DROP DATABASE die_reuse" >/dev/null

	# a transaction that has inserted a row runs on while another session looks for it
	# again and again, and transactions come and go. The row is in no row group yet
	say a "run$t" "BEGIN; INSERT INTO $t VALUES (600, 6);" >/dev/null
	again=()
	for i in $(seq 1 10); do again+=(-c "SELECT count(v) FROM $t WHERE id = 600" -c "SELECT pg_current_xact_id()"); done
	R_running="during $(PSQL -c "$VIA" "${again[@]}" | awk 'NR % 2 { n += $1 } END { print n + 0 }')"
	say a "ran$t" "COMMIT;" >/dev/null
	R_running="$R_running, after $(look "$t" 600)"

	# a writer reserves many row numbers, and gives back at the end of its statement those
	# it did not use, so the next transaction's row has a number that was once reserved.
	# Session e looks while the first statement still runs: a lock of e's holds it there
	say e "ga$t" "SELECT pg_advisory_lock(2658);" >/dev/null
	printf '%s\n' "INSERT INTO $t SELECT g, 7 FROM generate_series(700, 701) g WHERE g = 700 OR pg_advisory_lock_shared(2658) IS NOT NULL;" >&"${SFD[a]}"
	for i in $(seq 1 100); do
		[ "$(q "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted")" = 1 ] && break
		sleep 0.1
	done
	R_reused="$(say e "gb$t" "SELECT count(v) FROM $t WHERE id = 700;")"
	R_reused="$([ "$i" -lt 100 ] && echo "held" || echo "not held"), first ${R_reused##* }"
	say e "gc$t" "SELECT pg_advisory_unlock(2658);" >/dev/null
	say a "gd$t" "SELECT pg_advisory_unlock_shared(2658);" >/dev/null
	say a "tak$t" "BEGIN; INSERT INTO $t VALUES (702, 8);" >/dev/null
	R_reused="$R_reused, second $(say e "ge$t" "SELECT count(v) FROM $t WHERE id = 702;")"
	say a "tkn$t" "COMMIT;" >/dev/null
	R_reused="$R_reused, after $(look "$t" 700) $(look "$t" 702)"

	# session e sees the numbers of 1000 rolled-back rows in a table it has just created.
	# TRUNCATE past half then starts the numbers again, and session a's row gets one of them
	say e "gf$t" "BEGIN; CREATE TABLE rn$t (id int PRIMARY KEY, v int) USING $2; SAVEPOINT s; INSERT INTO rn$t SELECT g, 0 FROM generate_series(1, 1000) g; ROLLBACK TO s; RELEASE s;" >/dev/null
	say e "gg$t" "SELECT count(v) FROM rn$t WHERE id BETWEEN 990 AND 1000; $(past_half "$2" "rn$t") TRUNCATE rn$t; INSERT INTO rn$t VALUES (1, 1); COMMIT;" >/dev/null
	say a "rna$t" "BEGIN; INSERT INTO rn$t VALUES (2, 2);" >/dev/null
	R_again="during $(say e "gh$t" "SELECT count(v) FROM rn$t WHERE id = 2;")"
	say a "rnb$t" "COMMIT;" >/dev/null
	R_again="$R_again, after $(look "rn$t" 2)"

	# sessions a and c take turns, so a transaction is always running, and the horizon
	# never reaches the newest one. Session e rolls back 25 updates in each round, and looks
	say a "tu0$t" "BEGIN; SELECT pg_current_xact_id();" >/dev/null
	for i in $(seq 1 12); do
		if [ $((i % 2)) = 1 ]; then on=c; off=a; else on=a; off=c; fi
		say e "tr$i$t" "BEGIN; DO \$\$ BEGIN FOR i IN 1..25 LOOP UPDATE $t SET v = v + 1 WHERE id = 8; END LOOP; END \$\$; ROLLBACK;" >/dev/null
		say $on "to$i$t" "BEGIN; SELECT pg_current_xact_id();" >/dev/null
		say e "tl$i$t" "SELECT v FROM $t WHERE id = 8;" >/dev/null
		say $off "tf$i$t" "COMMIT;" >/dev/null
	done
	R_busy="$(say e "tb$t" "SELECT v FROM $t WHERE id = 8;"), $(PSQL -c "$VIA" -c "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT v FROM $t WHERE id = 8" | sumbufs)"
	say a "tue$t" "COMMIT;" >/dev/null
	echo "-- $2: row and buffers of a lookup after 12 rounds of 25 rolled-back updates: $R_busy"
	printf '%s\n' "\\q" >&"${SFD[e]}"; eval "exec ${SFD[e]}>&-"; wait "${SPID[e]}" 2>/dev/null; rm -f "$W/e.in"

	# TRUNCATE empties a table that this transaction created in place, and past half of the
	# row numbers columnar starts them again. The marks of the old rows must not answer for
	# the new ones
	R_trunc="$(PSQL -v VERBOSITY=sqlstate -c "$VIA" -c "BEGIN" -c "CREATE TABLE tr$t (id int PRIMARY KEY, v int) USING $2" \
		-c "INSERT INTO tr$t SELECT g, 0 FROM generate_series(1, 20) g" -c "DELETE FROM tr$t WHERE id <= 5" -c "$(past_half "$2" "tr$t")" -c "TRUNCATE tr$t" \
		-c "INSERT INTO tr$t SELECT g, 1 FROM generate_series(1, 20) g" -c "SELECT 'found ' || count(v) FROM tr$t WHERE id BETWEEN 1 AND 8" \
		-c "INSERT INTO tr$t VALUES (3, 9)" -c "ROLLBACK" 2>&1 | grep -oE 'found .*|ERROR: .*' | tr -s ' \n' ' ')"

	# deleted rows that an older snapshot keeps: each scan asks about every one again
	seen="SELECT count(v) FROM $t WHERE id BETWEEN 1001 AND 3000"
	# the keys are spread over 20 row groups, more than a session keeps the marks of
	psql_run "DO \$\$ BEGIN FOR i IN 0..19 LOOP INSERT INTO $t SELECT g, 1 FROM generate_series(1001 + i, 3000, 20) g; COMMIT; END LOOP; END \$\$" >/dev/null
	say a "scn$t" "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM $t WHERE id = 1;" >/dev/null
	psql_run "DELETE FROM $t WHERE id BETWEEN 1001 AND 2500;" >/dev/null
	R_scan="$(PSQL -c "$VIA" -c "$seen" | tail -1) and $(say a "rd$t" "$seen;") rows"
	R_scanbufs="$(PSQL -c "$VIA" -c "$seen" -c "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) $seen" | sumbufs)"
	say a "ec$t" "COMMIT;" >/dev/null
	echo "-- $2: buffers of a scan over 1500 deleted rows that an older snapshot sees: ${R_scanbufs:-none}"
}

later() {
	[ -n "$R_every" ] && [ -n "$R_live" ] && [ "$R_every" -le $((R_live + 20)) ] && echo yes \
		|| echo "no (${R_every:-none} buffers, the live rows alone ${R_live:-none})"
}
cheap() {
	[ -n "$R_touched" ] && [ -n "$R_plain" ] && [ "$R_touched" -le $((R_plain + 20)) ] && echo yes \
		|| echo "no (${R_touched:-none} buffers, another key ${R_plain:-none})"
}

ownlookup() {
	[ "${R_ownplain:-none}" != none ] && [ "${R_owntouched:-none}" != none ] && [ "$R_owntouched" -le $((R_ownplain + 20)) ] && echo yes \
		|| echo "no (${R_owntouched:-none} buffers, another key ${R_ownplain:-none})"
}

busy() {
	local n="${R_busy##*, }"
	[ -n "$n" ] && [ "$n" -lt 800 ] && echo "${R_busy%%, *}, yes" || echo "${R_busy%%, *}, no (${n:-none} buffers)"
}

undone() {
	[ "${R_undone:-none}" != none ] && [ "${R_undoneplain:-none}" != none ] && [ "$R_undone" -le $((R_undoneplain + 20)) ] && echo yes \
		|| echo "no (${R_undone:-none} buffers, another key ${R_undoneplain:-none})"
}

arms dc pgcolumnar
check "premise: the lookup goes through the index" \
	"$(PSQL -c "$VIA" -c "EXPLAIN (COSTS OFF) SELECT v FROM dc WHERE id = 7" | grep -c 'Index Scan using dc_pkey')" "1"
check "after 800 transactions updated one row, a lookup of its key reads about as many buffers as a lookup of another key" \
	"$R_row, $(cheap)" "7=$UPDATES, yes"
check "the removal of the marked entries logs a standby conflict horizon as new as the newest version it removes" "$R_horizon" "yes"
check "a snapshot older than the updates still finds its version through the index" "$R_old" "7=0, new 7=$UPDATES"
check "a row is found through the index after a DELETE that looked for it rolled back" "$R_back" "9=0"
check "a row that another session looked for before it was committed is found after the commit" "$R_new" "before no row, after 500=5"
check "a session that has read a row group's delete marks also marks the entries of rows deleted later" "$(later)" "yes"
check "a scan over 1500 deleted rows in 20 row groups that an older snapshot still sees reads fewer than 12000 buffers" \
	"$R_scan, $([ -n "$R_scanbufs" ] && [ "$R_scanbufs" -lt 12000 ] && echo yes || echo "no (${R_scanbufs:-none} buffers)")" "500 and 2000 rows, yes"
check "a lookup in a temporary table leaves another session's uncommitted rows alone" "$R_temp" "temporary table 0, 190 rows"
check "after one transaction updated a row 300 times, its own lookup of the key reads about as many buffers as a lookup of another key" \
	"$R_ownnew, $(ownlookup)" "7=300, yes"
check "a cursor opened before a transaction updated the row still finds the first version through the index" "$R_ownold" "7=0"
check "after ROLLBACK TO SAVEPOINT a transaction finds the versions its undone updates replaced through the index" "$R_ownundone" "7=300,8=0"
check "after a transaction that updated a row 400 times rolled back, a lookup of its key reads about as many buffers as a lookup of another key" \
	"$R_undonerow, $(undone)" "7=0, yes"
check "a row that another session kept looking for while its transaction ran is found after the commit" "$R_running" "during 0, after 600=6"
check "a row whose number an earlier transaction reserved and gave back is found after another session looked for it before the commit" "$R_reused" "held, first 0, second 0, after 700=7 702=8"
check "a deleted row that an older snapshot sees is found through the index of a table of 66000 row groups, after another session looked for it" "$R_big" "new 0, old 1"
check "in a table of 66000 row groups, a lookup of a key with 400 rolled-back rows reads about as many buffers as a lookup of another key" \
	"$(awk -v a="${R_bigcost:-none}" -v b="${R_bigplain:-none}" 'BEGIN { print (a + 0 > 0 && a <= b + 20) ? "yes" : "no (" a " buffers, another key " b ")" }')" "yes"
check "premise: after DROP and CREATE EXTENSION a new table has the storage id of a dropped one" "${R_reuse%% id*}" "same"
check "after DROP and CREATE EXTENSION a session finds the rows of a new table through the index, and a duplicate key is refused" \
	"${R_reuse#*id }" "missed 0 ERROR: 23505 "
check "after another session retired a row group, an older snapshot finds its rows through the index, in a session that knows of rolled-back rows" "$R_retired" "old 100, new 50"
check "while there is always a transaction running, the entries of rolled-back versions are still marked" "$(busy)" "0, yes"
check "after a TRUNCATE in the transaction that created a table, a row of a running transaction is still found after its commit" "$R_again" "during 0, after 2=2"
check "after a TRUNCATE in the transaction that created a table, its new rows are found through the index and a duplicate key is refused" "$R_trunc" "found 8 ERROR: 23505 "

arms dh heap
check "heap control: after 800 transactions updated one row, a lookup of its key reads about as many buffers as a lookup of another key" \
	"$R_row, $(cheap)" "7=$UPDATES, yes"
check "heap control: the removal of the marked entries logs a standby conflict horizon as new as the newest version it removes" "$R_horizon" "yes"
check "heap control: a snapshot older than the updates still finds its version through the index" "$R_old" "7=0, new 7=$UPDATES"
check "heap control: a row is found through the index after a DELETE that looked for it rolled back" "$R_back" "9=0"
check "heap control: a row that another session looked for before it was committed is found after the commit" "$R_new" "before no row, after 500=5"
check "heap control: a session that has read a row group's delete marks also marks the entries of rows deleted later" "$(later)" "yes"
check "heap control: after one transaction updated a row 300 times, its own lookup of the key reads about as many buffers as a lookup of another key" \
	"$R_ownnew, $(ownlookup)" "7=300, yes"
check "heap control: a cursor opened before a transaction updated the row still finds the first version through the index" "$R_ownold" "7=0"
check "heap control: after ROLLBACK TO SAVEPOINT a transaction finds the versions its undone updates replaced through the index" "$R_ownundone" "7=300,8=0"
check "heap control: after a transaction that updated a row 400 times rolled back, a lookup of its key reads about as many buffers as a lookup of another key" \
	"$R_undonerow, $(undone)" "7=0, yes"
check "heap control: a row that another session kept looking for while its transaction ran is found after the commit" "$R_running" "during 0, after 600=6"
check "heap control: a row whose number an earlier transaction reserved and gave back is found after another session looked for it before the commit" "$R_reused" "held, first 0, second 0, after 700=7 702=8"
check "heap control: a deleted row that an older snapshot sees is found through the index of a table of 66000 row groups, after another session looked for it" "$R_big" "new 0, old 1"
check "heap control: in a table of 66000 row groups, a lookup of a key with 400 rolled-back rows reads about as many buffers as a lookup of another key" \
	"$(awk -v a="${R_bigcost:-none}" -v b="${R_bigplain:-none}" 'BEGIN { print (a + 0 > 0 && a <= b + 20) ? "yes" : "no (" a " buffers, another key " b ")" }')" "yes"
check "heap control: after DROP and CREATE EXTENSION a session finds the rows of a new table through the index, and a duplicate key is refused" \
	"${R_reuse#*id }" "missed 0 ERROR: 23505 "
check "heap control: after another session retired a row group, an older snapshot finds its rows through the index, in a session that knows of rolled-back rows" "$R_retired" "old 100, new 50"
check "heap control: while there is always a transaction running, the entries of rolled-back versions are still marked" "$(busy)" "0, yes"
check "heap control: after a TRUNCATE in the transaction that created a table, a row of a running transaction is still found after its commit" "$R_again" "during 0, after 2=2"
check "heap control: after a TRUNCATE in the transaction that created a table, its new rows are found through the index and a duplicate key is refused" "$R_trunc" "found 8 ERROR: 23505 "

check "heap control: a lookup in a temporary table leaves another session's uncommitted rows alone" "$R_temp" "temporary table 0, 190 rows"

# The delete marks that a session keeps belong to one table. DROP and CREATE EXTENSION
# start the storage ids again, so a new table gets the id of the dropped one (#2668). The
# session looks for rows that another transaction has not committed yet. If the old
# table's marks call them dead, their index entries are lost for good.
reused() {	# reused AM -> "ID the same or not, rows found by a new session"
	local db="die_reuse_$1" drop="DROP TABLE t;" id="SELECT 'id=0';" ext="" out
	if [ "$1" = pgcolumnar ]; then
		ext="CREATE EXTENSION pgcolumnar;"
		drop="DROP EXTENSION pgcolumnar CASCADE; CREATE EXTENSION pgcolumnar;"
		id="SELECT 'id=' || pgcolumnar.get_storage_id('t');"
	fi
	psql_run "CREATE DATABASE $db" >/dev/null
	local other="env PATH=$PGC_BINDIR:$PATH psql -h 127.0.0.1 -p $PGC_PORT -U postgres -d $db -qAtX"
	out="$($other 2>&1 <<SQL
SET client_min_messages = warning;
$ext
$VIA
CREATE TABLE t (id int PRIMARY KEY, v int) USING $1;
$id
INSERT INTO t SELECT g, 0 FROM generate_series(1, 2000) g;
DELETE FROM t WHERE id <= 1000;
\\! $other -c "CREATE TABLE bump (x int)"
SELECT 'x' || v FROM t WHERE id = 1;
SELECT 'x' || v FROM t WHERE id = 2;
$drop
CREATE TABLE t (id int PRIMARY KEY, v int) USING $1;
$id
SELECT pg_advisory_lock(2668);
\\! $other -c "BEGIN" -c "INSERT INTO t SELECT g, g FROM generate_series(1, 2000) g" -c "SELECT pg_advisory_xact_lock(2668)" -c "COMMIT" >/dev/null 2>&1 &
DO \$\$ BEGIN FOR i IN 1..300 LOOP
	EXIT WHEN EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND objid = 2668 AND NOT granted);
	PERFORM pg_sleep(0.1); END LOOP; END \$\$;
SELECT 'early=' || count(l.v) FROM generate_series(1, 20) g, LATERAL (SELECT v FROM t WHERE id = g OFFSET 0) l;
SELECT pg_advisory_unlock(2668);
SELECT pg_advisory_lock(2668);
SQL
)"
	out="$(grep -oE '^(id|early)=[0-9]+' <<<"$out" | tr '\n' ' ')"
	set -- $out
	echo "$([ "${1:-a}" = "${2:-b}" ] && echo "same id" || echo "other id"), ${3:-no answer}, $($other -c "$VIA" \
		-c "SELECT 'found ' || count(l.v) FROM generate_series(1, 20) g, LATERAL (SELECT v FROM t WHERE id = g OFFSET 0) l" 2>&1 | tail -1)"
	psql_run "DROP DATABASE $db WITH (FORCE)" >/dev/null
}
check "heap control: rows that a session looked for before their commit are found after it, in a table that has a dropped table's storage id" "$(reused heap)" "same id, early=0, found 20"
check "rows that a session looked for before their commit are found after it, in a table that has a dropped table's storage id" "$(reused pgcolumnar)" "same id, early=0, found 20"

# A SERIALIZABLE transaction looks for a row deleted since an older snapshot. Core's
# conflict checks assert that a snapshot is the transaction's own. Last, because a crash
# ends every session, and columnar after heap.
serializable() {	# serializable NAME AM
	fresh "$1" "$2"
	psql_run "DELETE FROM $1 WHERE id = 1;" >/dev/null
	say a "sa$1" "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM $1 WHERE id = 5;" >/dev/null
	psql_run "DELETE FROM $1 WHERE id = 2;" >/dev/null
	R_ser="$(PSQL -c "$VIA" -c "BEGIN ISOLATION LEVEL SERIALIZABLE" -c "SELECT 'found ' || count(v) FROM $1 WHERE id = 2" -c "COMMIT" 2>&1 | grep -oE 'found .*|server closed.*' | head -1)"
}
serializable dh heap
check "heap control: a SERIALIZABLE lookup of a row that was deleted after an older snapshot finds nothing" "$R_ser" "found 0"
say a "sbdh" "COMMIT;" >/dev/null
serializable dc pgcolumnar
check "a SERIALIZABLE lookup of a row that was deleted after an older snapshot finds nothing" "$R_ser" "found 0"

for s in a c; do
	( printf '%s\n' "\\q" >&"${SFD[$s]}" ) 2>/dev/null	# a session that a crash ended takes a SIGPIPE there
	eval "exec ${SFD[$s]}>&-"
	wait "${SPID[$s]}" 2>/dev/null
done
for i in $(seq 1 60); do [ "$(q "SELECT 1" 2>/dev/null)" = 1 ] && break; sleep 0.5; done
check "no backend was terminated by a signal" "$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)" "0"

pgc_summary
