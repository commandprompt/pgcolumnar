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

# arms NAME AM: every reading for one access method, in the R_* variables
arms() {
	local t="$1" i node lsn0 lsn1 x0 seen every again
	fresh "$t" "$2"

	# the removal's WAL record, and what lookups cost afterwards
	node="$(q "SELECT pg_relation_filenode('${t}_pkey')")"
	lsn0="$(q "SELECT pg_current_wal_insert_lsn()")"
	x0="$(q "SELECT pg_current_xact_id()::text")"
	many "$t"
	R_row="$(look "$t" 7)"
	lsn1="$(q "SELECT pg_current_wal_insert_lsn()")"
	psql_run "SELECT pg_switch_wal();" >/dev/null
	# each update is one transaction, so a removal of n entries in all covers a
	# deleter numbered at least x0 + n
	R_horizon="$(pgc_pg "pg_waldump -r Btree -s '$lsn0' -e '$lsn1' -p '$PGC_PGDATA/pg_wal'" 2>/dev/null \
		| grep 'desc: DELETE ' | grep -E "/${node}[ ;,]" \
		| sed -nE 's/.*(latestRemovedXid|snapshotConflictHorizon:?) ([0-9]+).*ndeleted:? ([0-9]+).*/\2 \3/p' \
		| awk -v x="$x0" '{ n += $2; if ($1 + 0 < x + n) bad = bad " " $1 "<" x + n } END { print NR == 0 ? "no removal" : bad == "" ? "yes" : "too old:" bad }')"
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

	# TRUNCATE empties a table that this transaction created in place, and columnar starts
	# its row numbers again. The marks of the old rows must not answer for the new ones
	R_trunc="$(PSQL -v VERBOSITY=sqlstate -c "$VIA" -c "BEGIN" -c "CREATE TABLE tr$t (id int PRIMARY KEY, v int) USING $2" \
		-c "INSERT INTO tr$t SELECT g, 0 FROM generate_series(1, 20) g" -c "DELETE FROM tr$t WHERE id <= 5" -c "TRUNCATE tr$t" \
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
