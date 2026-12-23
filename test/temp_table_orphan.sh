#!/usr/bin/env bash
#
# pgColumnar: another backend's columnar temp table can be dropped (#2497).
#
# The drop hook read the relation's metapage for the storage id that keys its
# pgcolumnar.* rows. PostgreSQL refuses to read another backend's temp relation
# through the buffer manager, so the drop failed with "cannot access temporary
# tables of other sessions". That hit three callers:
#
#   - autovacuum, dropping a temp table a crash orphaned. It failed every
#     naptime, before it reached any other table of that database;
#   - a superuser's DROP TABLE pg_temp_N.t or DROP SCHEMA pg_temp_N CASCADE,
#     for an orphan or for a live session's table;
#   - the next backend given that temp namespace, which empties it first, so it
#     could not create a temp table at all.
#
# The hook now finds the storage ids of such a relation in pgcolumnar.storage,
# by relation_oid, and deletes their rows as before. So each arm checks two
# things: the drop succeeds, as heap's does, and no catalog row is left for the
# table's storage ids or its oid. The tables carry real metadata: an index,
# several row groups, deleted rows and an options row. The orphan autovacuum
# drops has a projection too, so the drop must delete two storage ids.
#
# THE CLUSTER IS A PRIVATE ONE, because it is crashed with pg_ctl -m immediate,
# twice, and runs autovacuum with a one-second naptime for one phase.
#
# Usage:  test/temp_table_orphan.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

TT_DIR="$PGC_WORKDIR/tto"
TT_LOG="$PGC_WORKDIR/tto.log"
tt_port() {
	local c i
	for i in $(seq 1 50); do
		c=$(( PGC_PORT_LO + RANDOM % (PGC_PORT_HI - PGC_PORT_LO) ))
		[ "$c" = "$PGC_PORT" ] && continue
		(exec 3<>"/dev/tcp/127.0.0.1/$c") 2>/dev/null || { echo "$c"; return; }
	done
	echo 0
}
DB=postgres
HOLDERS=""
REUSE_PIDS=()
tt_cleanup() {
	local rc=$? p
	exec 9>&- 2>/dev/null || true
	for p in $HOLDERS "${REUSE_PIDS[@]}"; do kill "$p" 2>/dev/null; done
	pgc_pg "pg_ctl -D '$TT_DIR' -m immediate stop" >/dev/null 2>&1 || true
	(exit "$rc")
	pgc_on_exit
}
TT_PORT="$(tt_port)"
TQ() { env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$TT_PORT" -U postgres -d "$DB" -XAtq -c "$1" 2>/dev/null; }
# run one statement -> "ok", or its first error line
TRUN() {
	local out
	if out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$TT_PORT" -U postgres -d "$DB" -XAtq \
		-v ON_ERROR_STOP=1 -c "$1" 2>&1)"; then
		echo ok
	else
		printf '%s\n' "$out" | grep -m1 -E 'ERROR|FATAL|psql' || echo "failed"
	fi
}
tstart() { pgc_pg "pg_ctl -D '$TT_DIR' -l '$TT_LOG' start -w" >/dev/null 2>&1; }
tcrash() { pgc_pg "pg_ctl -D '$TT_DIR' -m immediate stop -w" >/dev/null 2>&1; }
tstop() { pgc_pg "pg_ctl -D '$TT_DIR' -m fast stop -w" >/dev/null 2>&1; }
# wait, for up to 60 s, until a session is in pg_sleep(SECONDS)
tsleeping() {
	local i
	for i in $(seq 1 240); do
		[ "$(TQ "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND query LIKE '%pg_sleep($1)%'")" = 1 ] && return 0
		sleep 0.25
	done
	return 1
}
# start a session that runs SQL, then sleeps in pg_sleep(SECONDS); its pid lands in HOLDERS
hold() {	# hold SECONDS SQL...
	local secs="$1" a
	shift
	local args=()
	for a in "$@"; do args+=(-c "$a"); done
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$TT_PORT" -U postgres -d "$DB" -XAtq \
		-v ON_ERROR_STOP=1 "${args[@]}" -c "SELECT pg_sleep($secs)" >/dev/null 2>&1 &
	HOLDERS="$HOLDERS $!"
	tsleeping "$secs"
}
# a columnar temp table with real metadata: an index, six row groups, deleted rows, an options row
rich() {	# rich NAME -> the statements that build it
	printf '%s\n' "CREATE TEMP TABLE $1 (id int, v text) USING pgcolumnar" \
		"SELECT pgcolumnar.set_options('$1', stripe_row_limit => 1000, chunk_group_row_limit => 1000)" \
		"INSERT INTO $1 SELECT g, md5(g::text) FROM generate_series(1, 6000) g" \
		"CREATE INDEX ON $1 (id)" \
		"DELETE FROM $1 WHERE id % 7 = 0"
}
relid() { TQ "SELECT oid FROM pg_class WHERE relname = '$1' AND relpersistence = 't'"; }
nsp() { TQ "SELECT relnamespace::regnamespace FROM pg_class WHERE relname = '$1' AND relpersistence = 't'"; }
ids() { TQ "SELECT coalesce(array_agg(storage_id ORDER BY storage_id), '{}') FROM pgcolumnar.storage WHERE relation_oid = $1"; }
# every pgcolumnar catalog row keyed by these storage ids or this relation oid, or "none"
left() { TQ "SELECT tto_meta_left('$1', $2)"; }
gone() { TQ "SELECT CASE WHEN count(*) = 0 THEN 'gone' ELSE 'still there' END FROM pg_class WHERE oid = $1"; }

if [ "$TT_PORT" = 0 ]; then
	check_skip "another backend's columnar temp table" "SKIP  no free port for the private cluster" "no free port for the private cluster"
	pgc_summary
	exit
fi
trap tt_cleanup EXIT
pgc_pg "initdb -D '$TT_DIR' -U postgres -A trust" >/dev/null 2>&1
printf "port=%s\nlisten_addresses='127.0.0.1'\nunix_socket_directories='%s'\nmax_connections=30\nshared_preload_libraries='pgcolumnar'\nautovacuum=off\nautovacuum_naptime=1\nlc_messages='C'\n" "$TT_PORT" "$TT_DIR" >> "$TT_DIR/postgresql.conf"
tstart
TQ "CREATE EXTENSION pgcolumnar" >/dev/null
TQ "CREATE FUNCTION tto_meta_left(ids bigint[], rel oid) RETURNS text LANGUAGE plpgsql AS \$f\$
DECLARE r record; n bigint; acc text := '';
BEGIN
  FOR r IN SELECT c.relname, a.attname, a.atttypid FROM pg_attribute a
      JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace s ON s.oid = c.relnamespace
      WHERE s.nspname = 'pgcolumnar' AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
        AND ((a.attname IN ('storage_id', 'proj_storage_id') AND a.atttypid = 'int8'::regtype)
          OR (a.attname = 'relation_oid' AND a.atttypid = 'oid'::regtype)
          OR (a.attname IN ('regclass', 'rel') AND a.atttypid = 'regclass'::regtype))
      ORDER BY 1, 2
  LOOP
    IF r.atttypid = 'int8'::regtype THEN
      EXECUTE format('SELECT count(*) FROM pgcolumnar.%I WHERE %I = ANY(\$1)', r.relname, r.attname) INTO n USING ids;
    ELSE
      EXECUTE format('SELECT count(*) FROM pgcolumnar.%I WHERE %I::oid = \$1', r.relname, r.attname) INTO n USING rel;
    END IF;
    IF n > 0 THEN acc := acc || r.relname || '.' || r.attname || '=' || n || ' '; END IF;
  END LOOP;
  RETURN coalesce(nullif(rtrim(acc), ''), 'none');
END \$f\$" >/dev/null
# Phases 4 and 5 each run in a database of their own, copied from this one. An
# orphan is confined to its database, so on a build that cannot drop one, the
# orphans of phases 1 to 3 do not decide the later phases.
DB=template1
TQ "CREATE DATABASE tto_av TEMPLATE postgres" >/dev/null
TQ "CREATE DATABASE tto_live TEMPLATE postgres" >/dev/null
DB=postgres

# --- 1. two sessions hold columnar temp tables, and the server crashes --------

mapfile -t RA < <(rich a1)
hold 601 "${RA[@]}" "CREATE TEMP TABLE a2 (id int) USING pgcolumnar" "CREATE TEMP TABLE h1 (id int)"
mapfile -t RB < <(rich b1)
hold 602 "${RB[@]}" "CREATE TEMP TABLE h2 (id int)"

A1="$(relid a1)"; A2="$(relid a2)"; B1="$(relid b1)"
N1="$(nsp a1)"; N2="$(nsp b1)"
A1_IDS="$(ids "$A1")"; B1_IDS="$(ids "$B1")"
A1_IDX="$(TQ "SELECT indexrelid FROM pg_index WHERE indrelid = $A1")"
check "premise: the two sessions hold their temp tables in two temp namespaces" \
	"$( [ -n "$N1" ] && [ -n "$N2" ] && [ "$N1" != "$N2" ] && echo yes || echo "no ($N1, $N2)")" "yes"
check "premise: a1 has six row groups, deleted rows and an options row" \
	"$(TQ "SELECT (SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = ANY('$A1_IDS'))
		|| '|' || (SELECT count(*) > 0 FROM pgcolumnar.delete_vector WHERE storage_id = ANY('$A1_IDS'))
		|| '|' || (SELECT count(*) FROM pgcolumnar.options WHERE regclass::oid = $A1)")" "6|true|1"
check "premise: a1 has an index" "$( [ -n "$A1_IDX" ] && echo yes || echo no)" "yes"

tcrash
HOLDERS=""
tstart
check "premise: the crash left the columnar temp tables behind" \
	"$(TQ "SELECT count(*) FROM pg_class WHERE oid IN (${A1:-0}, ${A2:-0}, ${B1:-0})")" "3"

# --- 2. a superuser drops the orphans by hand --------------------------------

check "control: DROP TABLE of an orphaned heap temp table succeeds" "$(TRUN "DROP TABLE $N1.h1")" "ok"
check "DROP TABLE of an orphaned columnar temp table succeeds" "$(TRUN "DROP TABLE $N1.a1")" "ok"
check "the dropped orphan is gone, with its index" \
	"$(gone "${A1:-0}")|$(gone "${A1_IDX:-0}")" "gone|gone"
check "the dropped orphan leaves no pgcolumnar catalog row" "$(left "$A1_IDS" "${A1:-0}")" "none"

check "DROP SCHEMA of an orphaned temp namespace with a columnar table succeeds" \
	"$(TRUN "DROP SCHEMA $N2 CASCADE")" "ok"
check "the orphan dropped with its schema leaves no pgcolumnar catalog row" "$(left "$B1_IDS" "${B1:-0}")" "none"

# --- 3. a later backend is given the namespace that still holds a2 -----------
#
# A backend empties its temp namespace before its first temp table, so it drops
# a2. Keep each probe session open until one is given a2's namespace, then
# release them all (#2533). On PG 15 and 16 a new session takes the lowest free
# backend id, so short sessions repeat a free lower id forever; holding each
# session open occupies the lower ids so the next session moves up to N1. On
# PG 17+ a freed slot goes to the back of the max_connections (30) free list,
# so two rounds holding up to 25 sessions visit every regular backend slot
# while keeping 5 slots spare.

REUSE="$PGC_WORKDIR/reuse"
: > "$REUSE"
reuse_err=0
reuse_got=no
REUSE_GATE="$PGC_WORKDIR/reuse_gate.fifo"
for _round in 1 2; do
	rm -f "$REUSE_GATE"
	mkfifo "$REUSE_GATE"
	exec 9<>"$REUSE_GATE"
	REUSE_PIDS=()
	for i in $(seq 1 25); do
		outf="$PGC_WORKDIR/reuse_${_round}_${i}.out"
		errf="$PGC_WORKDIR/reuse_${_round}_${i}.err"
		donef="$PGC_WORKDIR/reuse_${_round}_${i}.done"
		rm -f "$outf" "$errf" "$donef"
		(
			exec 9>&-
			rf="$PGC_WORKDIR/reuse_in_${_round}_${i}.fifo"
			rm -f "$rf"
			mkfifo "$rf"
			{
				printf '%s\n' \
					"CREATE TEMP TABLE z (i int);" \
					"\o $outf" \
					"SELECT 'schema ' || pg_my_temp_schema()::regnamespace;" \
					"\o" \
					"\! touch '$donef'"
				exec cat < "$REUSE_GATE"
			} > "$rf" &
			wpid=$!
			env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$TT_PORT" -U postgres -d "$DB" -XAtq \
				-v ON_ERROR_STOP=1 < "$rf" >"$errf" 2>&1
			touch "$donef"
			kill "$wpid" 2>/dev/null || true
			wait "$wpid" 2>/dev/null || true
			rm -f "$rf"
		) &
		REUSE_PIDS+=("$!")
		for _w in $(seq 1 200); do
			[ -e "$donef" ] && break
			sleep 0.05
		done
		if [ -s "$outf" ]; then
			out="$(cat "$outf")"
		elif [ -s "$errf" ]; then
			out="$(cat "$errf")"
		else
			out="ERROR: probe session timed out"
		fi
		printf '%s\n' "$out" >> "$REUSE"
		case "$out" in
		*ERROR*|*FATAL*|*psql*) reuse_err=$((reuse_err + 1)) ;;
		"schema $N1") reuse_got=yes; break ;;
		esac
		[ "$reuse_err" -ge 3 ] && break
	done
	exec 9>&-
	for p in "${REUSE_PIDS[@]}"; do wait "$p" 2>/dev/null || true; done
	REUSE_PIDS=()
	rm -f "$REUSE_GATE"
	[ "$reuse_got" = yes ] && break
	[ "$reuse_err" -ge 3 ] && break
done
check "every new session creates its temp table" "$reuse_err" "0"
check "one of them was given the orphan's namespace" \
	"$( [ "$reuse_got" = yes ] && echo yes || echo "no: $N1 not reached; last: $(tail -3 "$REUSE" | tr '\n' ' ')")" "yes"
check "the orphan in that namespace is gone, and left no catalog row" \
	"$(gone "${A2:-0}")|$(left '{}' "${A2:-0}")" "gone|none"

# --- 4. autovacuum drops the orphan, and goes on to the rest of the database --

TQ "ALTER SYSTEM SET autovacuum = on" >/dev/null
tstop
tstart
DB=tto_av
TQ "CREATE TABLE bloat (id int) WITH (autovacuum_vacuum_threshold = 0, autovacuum_vacuum_scale_factor = 0)" >/dev/null
# c1 has a projection too, so its rows hang off two storage ids, and the drop
# must delete both: the lookup returns them in no fixed order (#2497 review).
mapfile -t RC < <(rich c1)
RC=("${RC[@]:0:2}" "SELECT pgcolumnar.add_projection('c1', 'c1_by_v', ARRAY['v', 'id'], ARRAY['v'])" "${RC[@]:2}")
hold 603 "${RC[@]}" "CREATE TEMP TABLE hc (id int)"
C1="$(relid c1)"; HC="$(relid hc)"
C1_IDS="$(ids "$C1")"
check "premise: c1 has six row groups" \
	"$(TQ "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = ANY('$C1_IDS')
		AND storage_id NOT IN (SELECT proj_storage_id FROM pgcolumnar.projection WHERE proj_storage_id <> storage_id)")" "6"
check "premise: c1 has a projection with row groups, so pgcolumnar.storage holds two rows for it" \
	"$(TQ "SELECT (SELECT count(*) FROM pgcolumnar.storage WHERE relation_oid = ${C1:-0}) || '|' ||
		(SELECT count(*) > 1 FROM pgcolumnar.row_group WHERE storage_id IN
			(SELECT proj_storage_id FROM pgcolumnar.projection WHERE storage_id = ANY('$C1_IDS') AND proj_storage_id <> storage_id))")" "2|true"
tcrash
HOLDERS=""
tstart
TQ "INSERT INTO bloat SELECT generate_series(1, 10000)" >/dev/null
TQ "DELETE FROM bloat" >/dev/null
for i in $(seq 1 120); do
	[ "$(gone "${C1:-0}")$(gone "${HC:-0}")" = gonegone ] &&
		[ "$(TQ "SELECT coalesce(autovacuum_count, 0) > 0 FROM pg_stat_user_tables WHERE relname = 'bloat'")" = t ] && break
	sleep 0.5
done
check "control: autovacuum drops an orphaned heap temp table" "$(gone "${HC:-0}")" "gone"
check "autovacuum drops an orphaned columnar temp table" "$(gone "${C1:-0}")" "gone"
check "the orphan autovacuum dropped leaves no pgcolumnar catalog row" "$(left "$C1_IDS" "${C1:-0}")" "none"
check "autovacuum goes on to vacuum the database's other tables" \
	"$(TQ "SELECT (coalesce(autovacuum_count, 0) > 0) || '|' || n_dead_tup FROM pg_stat_user_tables WHERE relname = 'bloat'")" "true|0"

# --- 5. a superuser drops a live session's columnar temp table ---------------

DB=tto_live

mapfile -t RD < <(rich d1)
hold 604 "${RD[@]}" "CREATE TEMP TABLE hd (id int)"
D1="$(relid d1)"
N4="$(nsp d1)"
D1_IDS="$(ids "$D1")"
check "premise: d1 has six row groups" \
	"$(TQ "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = ANY('$D1_IDS')")" "6"
check "control: a superuser drops a live session's heap temp table" "$(TRUN "DROP TABLE $N4.hd")" "ok"
check "a superuser drops a live session's columnar temp table" "$(TRUN "DROP TABLE $N4.d1")" "ok"
check "the live session's dropped table leaves no pgcolumnar catalog row" "$(left "$D1_IDS" "${D1:-0}")" "none"
for p in $HOLDERS; do kill "$p" 2>/dev/null; done
HOLDERS=""

# --- 6. the server log -------------------------------------------------------

check "the log has no 'cannot access temporary tables of other sessions'" \
	"$(grep -c 'cannot access temporary tables of other sessions' "$TT_LOG")" "0"
check "the log has no failed assertion and no backend killed by a signal" \
	"$(grep -c -E 'TRAP:|terminated by signal' "$TT_LOG")" "0"

tstop
pgc_summary
