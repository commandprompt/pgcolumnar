#!/usr/bin/env bash
#
# SERIALIZABLE refuses a write skew on a columnar table, as on heap (#1341). Two
# transactions each read what the other is about to change, then each writes
# something the other's read depended on. Run one after the other, the second would
# have read differently, so at SERIALIZABLE one of them must fail with
# serialization_failure (40001).
#
# These shapes, each on a columnar table and on heap, and heap is the answer:
#   - the on-call doctors: both read who is on call, each takes a different doctor
#     off call. Once with the two rows in one row group, once in two;
#   - the empty ward: both see no one on call in a ward, each inserts someone.
#     Once read by a scan of the whole table (columnar's custom scan), once through
#     an index.
#   - the doctors again, each deleted rather than updated (#2498): in one row group,
#     with the first committing before the second deletes, with a delete vector
#     already present, with an UPDATE against a DELETE, in two row groups, and
#     through an index.
#   - a read and a delete with nothing but the catalog between them (#2733), beside
#     another transaction's delete in the same row group. There the first to read is
#     refused.
# In each of the others, the first transaction commits, the second is refused by SSI with 40001
# ("could not serialize access due to read/write dependencies"), and the invariant
# holds afterwards. WHICH STATEMENT raises differs: on heap the second COMMIT; on
# columnar the second write, which waits for the first session to commit and then
# raises, after which its COMMIT returns cleanly (measured on PG17 and PG18 by
# OffgridwithJD, review of #1424). The checks hold the guarantee, not the step: each
# error is tagged with its step (r = BEGIN and read, w = write, c = COMMIT), and a
# failure prints them. At REPEATABLE READ the same interleavings must commit both
# transactions and break the invariant, on both tables -- the control that makes a
# 40001 from anything but SSI fail the checks above.
#
# Usage:  test/serializable.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

W="$PGC_WORKDIR"
session() {	# a psql reading statements from a fifo, reporting SQLSTATEs
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq -v VERBOSITY=verbose
}
# skew READ WRITE1 WRITE2 [LEVEL] -> "<s1>|<s2>", running at LEVEL (SERIALIZABLE)
#   s1: BEGIN LEVEL; READ               s2: BEGIN LEVEL; READ
#   s1: WRITE1                         s2: WRITE2
#   s1: COMMIT                         s2: COMMIT
# Each statement is sent once the session has answered the one before, which a
# marker line echoed after it proves.
skew() {
	local i n
	rm -f "$W/sk1" "$W/sk2"
	mkfifo "$W/sk1" "$W/sk2"
	session <"$W/sk1" >"$W/so1" 2>&1 & local p1=$!
	session <"$W/sk2" >"$W/so2" 2>&1 & local p2=$!
	exec 7>"$W/sk1" 8>"$W/sk2"
	step() {	# step FD OUT MARK SQL [NAME]: send SQL, wait until OUT shows MARK, or
		# until the session named NAME is seen waiting on a lock. On columnar a write
		# to a row group another session is changing waits for that session to
		# commit, as limitations.md says, so the next step must not wait for it.
		echo "$4" >&"$1"; echo "\\echo $3" >&"$1"
		for i in $(seq 1 300); do
			grep -qx "$3" "$2" 2>/dev/null && return 0
			[ -n "${5:-}" ] && [ "$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = '$5' AND wait_event_type = 'Lock'")" = 1 ] && return 0
			sleep 0.1
		done
		echo "timeout at $3" >>"$2"
	}
	local lvl="${4:-SERIALIZABLE}"
	step 7 "$W/so1" m1 "SET application_name = 'sk_s1'; BEGIN ISOLATION LEVEL $lvl; $1"
	step 8 "$W/so2" m2 "SET application_name = 'sk_s2'; BEGIN ISOLATION LEVEL $lvl; $1"
	step 7 "$W/so1" m3 "$2"
	if [ "${5:-}" = seq ]; then	# s1 commits before s2 writes (#2498)
		step 7 "$W/so1" m5 "COMMIT;"
		step 8 "$W/so2" m4 "$3"
	else
		step 8 "$W/so2" m4 "$3" sk_s2
		step 7 "$W/so1" m5 "COMMIT;"
	fi
	step 8 "$W/so2" m6 "COMMIT;"
	exec 7>&- 8>&-
	wait "$p1" "$p2"
	# tagged FILE N WMARK CMARK -> "<step><N>:<sqlstate>:<ssi|message>" per error
	tagged() {
		awk -v n="$2" -v wm="$3" -v cm="$4" 'BEGIN { st = "r" }
			$0 == wm { st = "w" } $0 == cm { st = "c" }
			/^timeout at / { printf "%s ", $0 }
			/^ERROR: +[0-9A-Z][0-9A-Z][0-9A-Z][0-9A-Z][0-9A-Z]:/ {
				code = $2; sub(/:$/, "", code); msg = $0; sub(/^ERROR: +[0-9A-Z]+: /, "", msg)
				printf "%s%s:%s:%s ", st, n, code, (msg ~ /read\/write dependencies/ ? "ssi" : msg) }' "$1" | sed 's/ $//'
	}
	local e1 e2; e1="$(tagged "$W/so1" 1 m1 m3)"; e2="$(tagged "$W/so2" 2 m2 m4)"
	# s2 refused once by SSI, at its write or its COMMIT, reads as 40001/ssi
	[[ "$e2" =~ ^[wc]2:40001:ssi$ ]] && e2="40001/ssi"
	echo "$e1|$e2"
}

for am in pgcolumnar heap; do
	psql_run "CREATE TABLE doc1_$am (id int, on_call bool) USING $am;
	          INSERT INTO doc1_$am VALUES (1, true), (2, true);
	          CREATE TABLE doc2_$am (id int, on_call bool) USING $am;
	          INSERT INTO doc2_$am VALUES (1, true);
	          INSERT INTO doc2_$am VALUES (2, true);
	          CREATE TABLE ward_$am (id int, ward int, on_call bool) USING $am;
	          INSERT INTO ward_$am SELECT g, g % 50, false FROM generate_series(1, 5000) g;
	          CREATE TABLE wardi_$am (id int, ward int, on_call bool) USING $am;
	          INSERT INTO wardi_$am SELECT g, g % 50, false FROM generate_series(1, 5000) g;
	          CREATE INDEX wardi_${am}_w ON wardi_$am (ward);
	          ANALYZE wardi_$am;"
done
check "premise: the second doctors table holds its two rows in two row groups, the first in one" \
	"$(q "SELECT (SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('doc1_pgcolumnar'))
	          || '/' || (SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('doc2_pgcolumnar'))")" "1/2"

# WHERE THE PROTECTION COMES FROM. A serializable read of a columnar table takes a
# predicate lock on the table, which every write checks (#2498, #2733). The read also
# reads columnar's catalog, and reports each writer there that it does not see. It
# leaves no lock on the catalog: every columnar table shares it, so a lock there made
# transactions on two tables conflict (#2724).
check "serializable reads and writes of a columnar table leave no SIRead lock on columnar's catalog, and one on the table (#2724)" \
	"$(q "BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT count(*) FROM doc1_pgcolumnar WHERE on_call; SELECT count(*) FROM wardi_pgcolumnar;
	      UPDATE doc1_pgcolumnar SET on_call = on_call WHERE id = 1;
	      SELECT 'locks=' || count(*) FILTER (WHERE c.relnamespace = 'pgcolumnar'::regnamespace) || '/' ||
	             count(*) FILTER (WHERE c.oid = 'doc1_pgcolumnar'::regclass)
	        FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
	       WHERE l.mode = 'SIReadLock' AND l.pid = pg_backend_pid(); ROLLBACK;" | sed -n 's/^locks=//p')" "0/1"

both() {	# both TABLESTEM READ WRITE1 WRITE2 INVARIANT [LEVEL [ORDER]] -> "<columnar>  <heap>"
	local am out=""
	for am in pgcolumnar heap; do
		t="$1_$am"
		out="$out$(skew "${2//%t/$t}" "${3//%t/$t}" "${4//%t/$t}" "${6:-}" "${7:-}")|$(q "${5//%t/$t}" | tail -1)  "
	done
	echo "${out%  }"
}
reset_tables() {	# the doctors back on call, the wards empty again
	local am
	for am in pgcolumnar heap; do
		psql_run "UPDATE doc1_$am SET on_call = true; UPDATE doc2_$am SET on_call = true;
		          DELETE FROM ward_$am WHERE on_call; DELETE FROM wardi_$am WHERE on_call;"
	done
}
check "two doctors in one row group each taken off call: SSI refuses one of the two with 40001, and one stays on call, as on heap" \
	"$(both doc1 "SELECT count(*) FROM %t WHERE on_call;" "UPDATE %t SET on_call = false WHERE id = 1;" \
	        "UPDATE %t SET on_call = false WHERE id = 2;" "SELECT count(*) FROM %t WHERE on_call")" \
	"|40001/ssi|1  |40001/ssi|1"
check "the same with the two doctors in two row groups" \
	"$(both doc2 "SELECT count(*) FROM %t WHERE on_call;" "UPDATE %t SET on_call = false WHERE id = 1;" \
	        "UPDATE %t SET on_call = false WHERE id = 2;" "SELECT count(*) FROM %t WHERE on_call")" \
	"|40001/ssi|1  |40001/ssi|1"
check "two sessions that each see an empty ward by a scan of the whole table and each put someone on call: SSI refuses one of the two with 40001, as on heap" \
	"$(both ward "SET LOCAL enable_indexscan = off; SELECT count(*) FROM %t WHERE ward = 7 AND on_call;" \
	        "INSERT INTO %t VALUES (101, 7, true);" "INSERT INTO %t VALUES (102, 7, true);" \
	        "SELECT count(*) FROM %t WHERE ward = 7 AND on_call")" \
	"|40001/ssi|1  |40001/ssi|1"
# The columnar custom scan wins over an index scan even with seqscan off, so it is
# turned off for the index arm. The sequential arm above reads columnar through it.
IDX="SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL pgcolumnar.enable_custom_scan = off;"
check "premise: the ward lookup is an index scan on both tables" \
	"$(for t in wardi_pgcolumnar wardi_heap; do q "SET enable_seqscan = off; SET enable_bitmapscan = off; SET pgcolumnar.enable_custom_scan = off; EXPLAIN (COSTS OFF) SELECT count(*) FROM $t WHERE ward = 7 AND on_call" | grep -c "Index.* Scan using ${t}_w"; done | paste -sd'|')" "1|1"
check "the same when both read the ward through an index" \
	"$(both wardi "$IDX SELECT count(*) FROM %t WHERE ward = 7 AND on_call;" \
	        "INSERT INTO %t VALUES (101, 7, true);" "INSERT INTO %t VALUES (102, 7, true);" \
	        "SELECT count(*) FROM %t WHERE ward = 7 AND on_call")" \
	"|40001/ssi|1  |40001/ssi|1"

# ---- the same skew made of DELETEs (#2498) ----------------------------------------
# A DELETE of a columnar row writes no row of the table: it records the row in its
# group's delete_vector row, which the second DELETE in the same group then updates
# in place. The first reader's SIRead lock is on what it read, not on that newer
# version, so heap SSI on the catalog alone never sees the first reader's edge. Each
# arm has its own pair of tables, so no arm depends on another's leftovers.
for am in pgcolumnar heap; do
	psql_run "CREATE TABLE dd1_$am (id int, on_call bool) USING $am;
	          INSERT INTO dd1_$am VALUES (1, true), (2, true);
	          CREATE TABLE dds_$am (id int, on_call bool) USING $am;
	          INSERT INTO dds_$am VALUES (1, true), (2, true);
	          CREATE TABLE ddv_$am (id int, on_call bool) USING $am;
	          INSERT INTO ddv_$am VALUES (1, true), (2, true), (3, false);
	          DELETE FROM ddv_$am WHERE id = 3;
	          CREATE TABLE ddu_$am (id int, on_call bool) USING $am;
	          INSERT INTO ddu_$am VALUES (1, true), (2, true);
	          CREATE TABLE dd2_$am (id int, on_call bool) USING $am;
	          INSERT INTO dd2_$am VALUES (1, true);
	          INSERT INTO dd2_$am VALUES (2, true);
	          CREATE TABLE ddi_$am (id int, on_call bool) USING $am;
	          INSERT INTO ddi_$am SELECT g, g <= 2 FROM generate_series(1, 2000) g;
	          CREATE INDEX ddi_${am}_id ON ddi_$am (id);
	          ANALYZE ddi_$am;
	          CREATE TABLE ddr_$am (id int, on_call bool) USING $am;
	          INSERT INTO ddr_$am VALUES (1, true), (2, true);
	          CREATE TABLE ddw_$am (id int, on_call bool) USING $am;
	          INSERT INTO ddw_$am VALUES (1, true), (2, true);
	          CREATE TABLE ddn_$am (id int, on_call bool) USING $am;
	          INSERT INTO ddn_$am VALUES (1, true), (2, true);"
done
check "premise: the delete-skew tables hold their rows in one row group, except dd2's two, and ddv's group already has a delete vector" \
	"$(q "SELECT string_agg(t || '=' || (SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id((t || '_pgcolumnar')::regclass)), ',' ORDER BY t)
	        || '/' || (SELECT count(*) FROM pgcolumnar.delete_vector WHERE storage_id = pgcolumnar.get_storage_id('ddv_pgcolumnar'))
	      FROM unnest(ARRAY['dd1','dd2','ddi','ddn','ddr','dds','ddu','ddv','ddw']) t")" \
	"dd1=1,dd2=2,ddi=1,ddn=1,ddr=1,dds=1,ddu=1,ddv=1,ddw=1/1"
# The protection is a predicate lock that each write then checks, as on heap. A scan
# locks the whole table. A read by address locks the rows it fetches, so that a write
# of another row does not conflict (#2724); the btree locks its own pages.
sireadrel() {	# sireadrel TABLE READ -> the SIReadLocks READ leaves on TABLE, as RELATION:TUPLE
	q "BEGIN ISOLATION LEVEL SERIALIZABLE; $2
	   SELECT 'locks=' || count(*) FILTER (WHERE locktype = 'relation') || ':' || count(*) FILTER (WHERE locktype = 'tuple')
	     FROM pg_locks WHERE mode = 'SIReadLock' AND relation = '$1'::regclass AND pid = pg_backend_pid(); COMMIT;" | sed -n 's/^locks=//p'
}
# A TID scan reads by the row-version fetch, which takes the lock too. The custom
# scan or a sequential scan would answer a ctid qual itself, so both are off for this read.
TID="$(q "SELECT ctid FROM dd1_pgcolumnar WHERE id = 2")"
check "premise: a read by ctid of the doctors table is a TID scan that finds one row" \
	"$(q "SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; EXPLAIN (COSTS OFF) SELECT count(*) FROM dd1_pgcolumnar WHERE ctid = '$TID'" | grep -c 'Tid Scan')/$(q "SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; SELECT count(*) FROM dd1_pgcolumnar WHERE ctid = '$TID'" | tail -1)" "1/1"
check "a serializable read of a columnar table holds a SIRead lock on the table by a scan, and on the rows alone through an index and by ctid (#2498, #2724)" \
	"$(sireadrel dd1_pgcolumnar "SELECT count(*) FROM dd1_pgcolumnar WHERE on_call AND id > 0;")/$(sireadrel ddi_pgcolumnar "${IDX//LOCAL /} SELECT count(*) FROM ddi_pgcolumnar WHERE on_call AND id <= 2;")/$(sireadrel dd1_pgcolumnar "SET LOCAL pgcolumnar.enable_custom_scan = off; SET LOCAL enable_seqscan = off; SELECT count(*) FROM dd1_pgcolumnar WHERE ctid = '$TID';")" \
	"1:0/0:2/0:1"
# A FETCH-FREE INDEX-ONLY READ never reaches the index fetch, so it takes no relation
# lock. Core locks the page of each TID it returns instead (PredicateLockPage), and a
# write's check must name the row's page to see it. Before #2724 the catalog caught this
# read anyway: the first delete in an all-visible group inserts a delete_vector row
# onto the index page the read locked. The arm pins the page lock itself.
psql_run "CREATE TABLE dio_pgcolumnar (id int) USING pgcolumnar;
          INSERT INTO dio_pgcolumnar SELECT g FROM generate_series(1, 8000) g;
          CREATE INDEX dio_pgcolumnar_id ON dio_pgcolumnar (id);"
psql_run "VACUUM ANALYZE dio_pgcolumnar;"	# alone: VACUUM refuses a transaction block
IOS="SET enable_seqscan = off; SET enable_bitmapscan = off; SET pgcolumnar.enable_custom_scan = off;"
check "premise: a read of a few ids is an index-only scan with no heap fetch" \
	"$(q "$IOS EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*) FROM dio_pgcolumnar WHERE id BETWEEN 4000 AND 4002" | grep -E -c 'Index Only Scan using dio_pgcolumnar_id|Heap Fetches: 0')" "2"
check "a serializable fetch-free index-only read of a columnar table holds a page-level SIRead lock on the table (#2498)" \
	"$(q "BEGIN ISOLATION LEVEL SERIALIZABLE; ${IOS//SET /SET LOCAL } SELECT count(*) FROM dio_pgcolumnar WHERE id BETWEEN 4000 AND 4002;
	      SELECT 'pages=' || count(*) FROM pg_locks WHERE mode = 'SIReadLock' AND locktype = 'page'
	         AND relation = 'dio_pgcolumnar'::regclass AND pid = pg_backend_pid(); COMMIT;" | sed -n 's/^pages=\([1-9][0-9]*\)$/held/p')" "held"
DREAD="SELECT count(*) FROM %t WHERE on_call AND id > 0;"
DINV="SELECT count(*) FROM %t WHERE on_call"
check "two doctors in one row group each deleted: SSI refuses one of the two with 40001, and one stays on call, as on heap (#2498)" \
	"$(both dd1 "$DREAD" "DELETE FROM %t WHERE id = 1;" "DELETE FROM %t WHERE id = 2;" "$DINV")" \
	"|40001/ssi|1  |40001/ssi|1"
check "the same when the first deleter commits before the second deletes" \
	"$(both dds "$DREAD" "DELETE FROM %t WHERE id = 1;" "DELETE FROM %t WHERE id = 2;" "$DINV" SERIALIZABLE seq)" \
	"|40001/ssi|1  |40001/ssi|1"
check "the same when the row group already has a delete vector" \
	"$(both ddv "$DREAD" "DELETE FROM %t WHERE id = 1;" "DELETE FROM %t WHERE id = 2;" "$DINV")" \
	"|40001/ssi|1  |40001/ssi|1"
check "the same when the first takes its doctor off call by an UPDATE and the second deletes" \
	"$(both ddu "$DREAD" "UPDATE %t SET on_call = false WHERE id = 1;" "DELETE FROM %t WHERE id = 2;" "$DINV")" \
	"|40001/ssi|1  |40001/ssi|1"
check "the same when the first deletes and the second takes its doctor off call by an UPDATE" \
	"$(both ddw "$DREAD" "DELETE FROM %t WHERE id = 1;" "UPDATE %t SET on_call = false WHERE id = 2;" "$DINV")" \
	"|40001/ssi|1  |40001/ssi|1"
check "a DELETE against an INSERT: the first deletes a doctor the second read, the second inserts a row the first's read would have seen; SSI refuses one, as on heap" \
	"$(both ddn "$DREAD" "DELETE FROM %t WHERE id = 1;" "INSERT INTO %t VALUES (3, false);" "SELECT count(*) FROM %t")" \
	"|40001/ssi|1  |40001/ssi|1"
check "the same with the deleted doctors in two row groups" \
	"$(both dd2 "$DREAD" "DELETE FROM %t WHERE id = 1;" "DELETE FROM %t WHERE id = 2;" "$DINV")" \
	"|40001/ssi|1  |40001/ssi|1"
check "premise: the doctors lookup by id is an index scan on both tables" \
	"$(for t in ddi_pgcolumnar ddi_heap; do q "SET enable_seqscan = off; SET enable_bitmapscan = off; SET pgcolumnar.enable_custom_scan = off; EXPLAIN (COSTS OFF) SELECT count(*) FROM $t WHERE on_call AND id <= 2" | grep -c "Index.* Scan using ${t}_id"; done | paste -sd'|')" "1|1"
check "the same when both read the doctors through an index" \
	"$(both ddi "$IDX SELECT count(*) FROM %t WHERE on_call AND id <= 2;" "DELETE FROM %t WHERE id = 1;" "DELETE FROM %t WHERE id = 2;" "$DINV")" \
	"|40001/ssi|1  |40001/ssi|1"
check "at REPEATABLE READ both deleting transactions commit and no one stays on call, as on heap" \
	"$(both ddr "$DREAD" "DELETE FROM %t WHERE id = 1;" "DELETE FROM %t WHERE id = 2;" "$DINV" "REPEATABLE READ")" \
	"||0  ||0"

# ---- a read and a write that only the catalog connected (#2733) --------------------
# A reads the table and puts a row in a second one; B reads the second table and
# deletes id 2 from the first. Neither sees the other's write, so one must fail. In
# between D, an ordinary READ COMMITTED transaction, deletes id 3 from the same row
# group. B's delete then replaces D's version of the group's marks, not the one A
# read, so the locks on the catalog say nothing and the table's own must.
#
# trio STEP... -> the errors, or "all commit". A STEP is "a SQL", "b SQL", "d SQL"
# (on a connection of its own), or "B SQL": sent to b, and done once b waits on a lock.
# "c SQL" goes to a session that the caller has opened on descriptor 9, writing to to3.
trio() {
	rm -f "$W/tk1" "$W/tk2"
	mkfifo "$W/tk1" "$W/tk2"
	session <"$W/tk1" >"$W/to1" 2>&1 & local p1=$!
	session <"$W/tk2" >"$W/to2" 2>&1 & local p2=$!
	exec 7>"$W/tk1" 8>"$W/tk2"
	echo "SET application_name = 'trio_a';" >&7
	echo "SET application_name = 'trio_b';" >&8
	local n=0 st who sql fd out i ok
	for st in "$@"; do
		who="${st%% *}"; sql="${st#* }"; n=$((n + 1))
		case "$who" in
			d) psql_run "$sql" >/dev/null; continue ;;
			a) fd=7; out="$W/to1" ;;
			c) fd=9; out="$W/to3" ;;
			*) fd=8; out="$W/to2" ;;
		esac
		echo "$sql" >&"$fd"; echo "\\echo m$n" >&"$fd"
		ok=""
		for i in $(seq 1 300); do
			if grep -qx "m$n" "$out" 2>/dev/null; then ok=1; break; fi
			if [ "$who" = B ] && [ "$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'trio_b' AND wait_event_type = 'Lock'")" = 1 ]; then
				ok=waits; break
			fi
			sleep 0.1
		done
		[ -n "$ok" ] || echo "timeout at m$n" >>"$out"
		[ "$who" = B ] && [ "$ok" != waits ] && echo "timeout: b did not wait" >>"$out"
	done
	exec 7>&- 8>&-
	wait "$p1" "$p2"
	local r="" f
	for f in 1 2; do
		r="$r$(awk -v t="$([ "$f" = 1 ] && echo a || echo b)" '
			/^timeout/ { printf "%s ", $0 }
			/^ERROR: +[0-9A-Z][0-9A-Z][0-9A-Z][0-9A-Z][0-9A-Z]:/ && $2 != "25P02:" {
				code = $2; sub(/:$/, "", code); msg = $0; sub(/^ERROR: +[0-9A-Z]+: /, "", msg)
				printf "%s:%s:%s ", t, code, (msg ~ /read\/write dependencies/ ? "ssi" : msg) }' "$W/to$f")"
	done
	echo "${r:-all commit}" | sed 's/ $//'
}
# between STEM READ LATE MARKS [SETTINGS] -> "<columnar>  <heap>". With LATE=1 A reads
# after B's commit, under the snapshot it took before. With MARKS=1 the row group has
# marks before A starts. SETTINGS are A's, and ask for an index on id.
between() {
	local am t o r out="" begin="BEGIN ISOLATION LEVEL SERIALIZABLE;"
	for am in pgcolumnar heap; do
		t="$1_$am"; o="$1o_$am"; r="${2//%t/$t}"
		psql_run "CREATE TABLE $t (id int, v int) USING $am;
		          INSERT INTO $t SELECT g, g FROM generate_series(1, 1000) g;
		          CREATE TABLE $o (x int);"
		[ "$4" = 1 ] && psql_run "DELETE FROM $t WHERE id = 500;"
		[ -n "${5:-}" ] && psql_run "CREATE INDEX ${t}_id ON $t (id);"
		local steps=("a ${5:-} $begin" "b $begin")
		if [ "$3" = 1 ]; then steps+=("a SELECT count(*) FROM $o;"); else steps+=("a $r"); fi
		steps+=("b SELECT count(*) FROM $o;" "d DELETE FROM $t WHERE id = 3;" "b DELETE FROM $t WHERE id = 2;" "b COMMIT;")
		[ "$3" = 1 ] && steps+=("a $r")
		steps+=("a INSERT INTO $o VALUES (1);" "a COMMIT;")
		out="$out$(trio "${steps[@]}")  "
	done
	echo "${out%  }"
}
REFUSED="a:40001:ssi  a:40001:ssi"
check "a count(*) answered from the metadata, and a delete of a row it counted, with another transaction's delete in the row group in between: SSI refuses one with 40001, as on heap (#2733)" \
	"$(between bc "SELECT count(*) FROM %t;" 0 0)" "$REFUSED"
check "the same when a scan reads after the delete committed, under an older snapshot, and the row group had a delete vector before (#2733)" \
	"$(between ac "SELECT count(*) FROM %t WHERE v > 0;" 1 1)" "$REFUSED"

# during STEM WRITE: the write has taken its row and waits in its RETURNING list for an
# advisory lock, so nothing of it is in the catalog yet when A reads. A's snapshot is
# older than D's. With SETTINGS, A reads the row ID alone, by its key.
during() {	# during STEM WRITE [SETTINGS ID]
	local am t o out="" begin="BEGIN ISOLATION LEVEL SERIALIZABLE;" qual="v > 0"
	[ -n "${3:-}" ] && qual="id = $4"
	local write="$2"
	case $write in *RETURNING*) ;; *) write="$write RETURNING pg_advisory_xact_lock(2733)" ;; esac
	for am in pgcolumnar heap; do
		t="$1_$am"; o="$1o_$am"
		psql_run "CREATE TABLE $t (id int, v int) USING $am;
		          INSERT INTO $t SELECT g, g FROM generate_series(1, 1000) g;
		          CREATE TABLE $o (x int);"
		[ -n "${3:-}" ] && psql_run "CREATE INDEX ${t}_id ON $t (id);"
		out="$out$(trio "a ${3:-} SELECT pg_advisory_lock(2733);" "a $begin" "b $begin" "a SELECT count(*) FROM $o;" "b SELECT count(*) FROM $o;" \
			"d DELETE FROM $t WHERE id = 3;" "B ${write//%t/$t};" \
			"a SELECT sum(v) FROM $t WHERE $qual;" "a SELECT pg_advisory_unlock(2733);" "b COMMIT;" \
			"a INSERT INTO $o VALUES (1);" "a COMMIT;")  "
	done
	echo "${out%  }"
}
check "the same when the scan reads while the DELETE still runs, after it marked the row and before it wrote the mark to the catalog (#2733)" \
	"$(during wc "DELETE FROM %t WHERE id = 2")" "$REFUSED"
check "the same when the scan reads while an INSERT still runs, before its row is in the catalog (#2724)" \
	"$(during wi "INSERT INTO %t VALUES (2001, 1)")" "$REFUSED"
# A read by key locks the row alone, so the check after the marks are written has to
# name each row.
KEY="SET enable_seqscan = off; SET enable_bitmapscan = off; SET pgcolumnar.enable_custom_scan = off;"
wk="$(during wk "DELETE FROM %t WHERE id = 2" "$KEY" 2)"
wkp="$(for t in wk_pgcolumnar wk_heap; do q "$KEY EXPLAIN (COSTS OFF) SELECT sum(v) FROM $t WHERE id = 2" | grep -c "Index Scan using ${t}_id"; done | paste -sd'|')"
[ "$wkp" = "1|1" ] || wk="A does not read by an index scan: $wkp"
check "the same when a read of the row by its key comes while the DELETE of the row still runs (#2724)" "$wk" "$REFUSED"
# The index entry of a new row is there before the row is in the catalog. A finds the
# entry, locks the row's address and sees no row. So the check after the row group is
# written has to name each row too.
check "the same when a read by key finds the index entry of a row whose INSERT still runs (#2724)" \
	"$(during wn "INSERT INTO %t VALUES (2001, 1)" "$KEY" 2001)" "$REFUSED"
check "the same when a read by key finds the index entry of the new key that an UPDATE still writes (#2724)" \
	"$(during wu "UPDATE %t SET id = 2001 WHERE id = 2" "$KEY" 2001)" "$REFUSED"
# No later index entry meets the lock on the index page here, so the check has to name
# every new row, and not the first alone.
check "the same when the read finds the second new row of an INSERT that waits after both (#2724)" \
	"$(during w2 "INSERT INTO %t VALUES (2001, 1), (2002, 1) RETURNING CASE WHEN id = 2002 THEN pg_advisory_xact_lock(2733) END" "$KEY" 2002)" "$REFUSED"

# One statement fetches rows by key, the last one row 1508. B writes row 1508 and commits
# before the last fetch. Columnar keeps the group's marks from the first fetch, and A had
# no lock on row 1508 then. So a later fetch has to look at the marks again. With PRE, the
# group has marks before: the second fetch then keeps their newest version to compare.
# With PRE = groups, two rows of a second group come first, so that version is another group's.
fetches() {	# fetches STEM WRITE [PRE] -> per table "<rows A read> <errors>"
	local am t o n=1 keys="(7), (1508)" out="" begin="BEGIN ISOLATION LEVEL SERIALIZABLE;"
	[ -n "${3:-}" ] && n=2 && keys="(7), (8), (1508)"
	[ "${3:-}" = groups ] && n=4 && keys="(2007), (2008), $keys"
	for am in pgcolumnar heap; do
		t="$1_$am"; o="$1o_$am"
		psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING $am;
		          INSERT INTO $t SELECT g, g FROM generate_series(1, 2000) g;
		          CREATE TABLE $o (x int); CREATE TABLE $1k_$am (i int);
		          INSERT INTO $1k_$am VALUES $keys;
		          INSERT INTO $t SELECT g, g FROM generate_series(2001, 4000) g;
		          ${3:+DELETE FROM $t WHERE id IN (3, 2003);} ANALYZE $t; ANALYZE $1k_$am;" >/dev/null
		out="$out$(trio "a $KEY SET enable_hashjoin = off; SET enable_mergejoin = off; SET enable_material = off; RESET enable_seqscan;" \
			"a $begin" "b $begin" "b SELECT count(*) FROM $o;" \
			"a DECLARE c CURSOR FOR SELECT 'got=' || m.v FROM $1k_$am k JOIN $t m ON m.id = k.i;" "a FETCH $n FROM c;" \
			"b ${2//%t/$t}" "b COMMIT;" "a FETCH 1 FROM c;" "a CLOSE c;" \
			"a INSERT INTO $o VALUES (1);" "a COMMIT;")"
		out="$out $(sed -n 's/^got=//p' "$W/to1" | paste -sd,)  "
	done
	echo "${out%  }"
}
check "one statement fetches two rows by key, and a DELETE of the second commits between the fetches: SSI refuses one with 40001, as on heap (#2724)" \
	"$(fetches fd "DELETE FROM %t WHERE id = 1508;")" "a:40001:ssi 7,1508  a:40001:ssi 7,1508"
check "the same with three rows and a row group that had marks before, when an UPDATE of the last row commits before its fetch (#2724)" \
	"$(fetches fu "UPDATE %t SET v = -1 WHERE id = 1508;" pre)" "a:40001:ssi 7,8,1508  a:40001:ssi 7,8,1508"
check "the same when the statement fetched two rows of another row group first, and both groups had marks before (#2724)" \
	"$(fetches fg "DELETE FROM %t WHERE id = 1508;" groups)" "a:40001:ssi 2007,2008,7,8,1508  a:40001:ssi 2007,2008,7,8,1508"
BMS="SET enable_seqscan = off; SET enable_indexscan = off; SET enable_indexonlyscan = off; SET pgcolumnar.enable_custom_scan = off;"
bm="$(between bm "SELECT v FROM %t WHERE id = 2;" 0 1 "$BMS")"
bmp="$(for t in bm_pgcolumnar bm_heap; do q "$BMS EXPLAIN (COSTS OFF) SELECT v FROM $t WHERE id = 2" | grep -c 'Bitmap Heap Scan'; done | paste -sd'|')"
[ "$bmp" = "1|1" ] || bm="A does not read by a bitmap heap scan: $bmp"
check "the same when a bitmap heap scan reads the row before it is deleted (#2733)" "$bm" "$REFUSED"

# A FETCH-FREE INDEX-ONLY READ locks the page of the row alone, and an online rewrite
# gives the row another. A runs a plan made before, because planning reads the catalog
# and leaves locks there. Heap has no online rewrite that a reader does not block.
psql_run "CREATE TABLE mv_pgcolumnar (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO mv_pgcolumnar SELECT g, -g FROM generate_series(1, 3000) g;
          INSERT INTO mv_pgcolumnar SELECT g, -g FROM generate_series(3001, 6000) g;
          CREATE TABLE mvo (x int);"
psql_run "VACUUM ANALYZE mv_pgcolumnar;"	# alone: VACUUM refuses a transaction block
PREP="$IOS SET plan_cache_mode = force_generic_plan; PREPARE q AS SELECT id FROM mv_pgcolumnar WHERE id = 1500;"
ff="$(q "$PREP EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE q" | grep -c 'Heap Fetches: 0')"
at="$(q "SELECT ctid FROM mv_pgcolumnar WHERE id = 1500")"
mv="$(trio "a $PREP EXECUTE q;" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "b BEGIN ISOLATION LEVEL SERIALIZABLE;" "a EXECUTE q;" \
	"d SELECT pgcolumnar.recluster('mv_pgcolumnar', 'v');" \
	"d CREATE TABLE mvat AS SELECT ctid::text AS c FROM mv_pgcolumnar WHERE id = 1500;" \
	"b SELECT count(*) FROM mvo;" "b DELETE FROM mv_pgcolumnar WHERE id = 1500;" "b COMMIT;" \
	"a INSERT INTO mvo VALUES (1);" "a COMMIT;")"
check "a fetch-free index-only read of a row, which an online recluster then moves, and a delete of the row at its new place: SSI refuses one with 40001 (#2733)" \
	"$ff $(q "SELECT count(*) FROM mvat WHERE c <> '$at'") $mv" "1 1 a:40001:ssi"

# A read by key after the move, under an older snapshot. It stops at the row's old
# place, and B deletes the row at the new one. So the read has to lock the table.
oldplace() {	# oldplace STEM -> "<A read the old place> <row moved> <errors>"
	local t=$1_pgcolumnar o=$1o at r
	psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING pgcolumnar;
	          INSERT INTO $t SELECT g, -g FROM generate_series(1, 3000) g;
	          CREATE TABLE $o (x int); ANALYZE $t;" >/dev/null
	at="$(q "SELECT ctid FROM $t WHERE id = 1500")"
	r="$(trio "a $IOS BEGIN ISOLATION LEVEL SERIALIZABLE;" "b BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT count(*) FROM pg_am;" \
		"d SELECT pgcolumnar.recluster('$t', 'v');" \
		"d CREATE TABLE $1at AS SELECT ctid::text AS c FROM $t WHERE id = 1500;" \
		"b SELECT count(*) FROM $o;" "a SELECT 'read=' || ctid || v FROM $t WHERE id = 1500 LIMIT 1;" \
		"b DELETE FROM $t WHERE id = 1500;" "b COMMIT;" "a INSERT INTO $o VALUES (1);" "a COMMIT;")"
	echo "$(grep -cxF "read=$at-1500" "$W/to1") $(q "SELECT count(*) FROM $1at WHERE c <> '$at'") $r"
}
check "a read by key of a row at its old place, after an online recluster moved it, and a delete of the row at its new place: SSI refuses one with 40001 (#2724)" \
	"$(oldplace ol)" "1 1 a:40001:ssi"
# The same while the rewrite is open: it has turned the row locks into one on the table
# before the read takes its lock. By ctid, as an index has the row's new entry by then.
openmove() {	# openmove STEM -> "<A read the old place> <row moved> <errors>"
	local t=$1_pgcolumnar o=$1o at r p3
	psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING pgcolumnar;
	          INSERT INTO $t SELECT g, -g FROM generate_series(1, 3000) g;
	          CREATE TABLE $o (x int); ANALYZE $t;" >/dev/null
	psql_run "DELETE FROM $t WHERE id = 3;" >/dev/null
	rm -f "$W/tk3"; mkfifo "$W/tk3"
	session <"$W/tk3" >"$W/to3" 2>&1 & p3=$!
	exec 9>"$W/tk3"
	at="$(q "SELECT ctid FROM $t WHERE id = 1500")"
	r="$(trio "c BEGIN;" "c SELECT pgcolumnar.compact_rewrite('$t', 0.0, 0);" \
		"a BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT 'read=' || ctid || v FROM $t WHERE ctid = '$at';" "c COMMIT;" \
		"d CREATE TABLE $1at AS SELECT ctid::text AS c FROM $t WHERE id = 1500;" \
		"b BEGIN ISOLATION LEVEL SERIALIZABLE;" "b SELECT count(*) FROM $o;" \
		"b DELETE FROM $t WHERE id = 1500;" "b COMMIT;" "a INSERT INTO $o VALUES (1);" "a COMMIT;")"
	exec 9>&-
	wait "$p3"
	echo "$(grep -cxF "read=$at-1500" "$W/to1") $(q "SELECT count(*) FROM $1at WHERE c <> '$at'") $r"
}
check "a read by ctid of a row that an open online rewrite has moved, and a delete of the row at its new place after the rewrite commits: SSI refuses one with 40001 (#2768)" \
	"$(openmove om)" "1 1 a:40001:ssi"
# The write commits first. It is on the new address, so the read has to look at the whole
# table for writers. Planning does that too, so A runs a plan made before.
# With COMPACT the group has marks before, and compact_rewrite moves it.
movedthen() {	# movedthen STEM SETTINGS READ WRITE [COMPACT] -> "<row moved> <errors>"
	local t=$1_pgcolumnar o=$1o at r move="recluster('$1_pgcolumnar', 'v')"
	psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int, ts timestamptz) USING pgcolumnar;
	          INSERT INTO $t SELECT g, -g, now() - interval '30 days' FROM generate_series(1, 3000) g;
	          CREATE TABLE $o (x int);
	          SELECT pgcolumnar.set_options('$t', ttl_column => 'ts', ttl_interval => '1 day');
	          ANALYZE $t;" >/dev/null
	[ -n "${5:-}" ] && move="compact_rewrite('$t', 0.0, 0)" && psql_run "DELETE FROM $t WHERE id = 3;" >/dev/null
	at="$(q "SELECT ctid FROM $t WHERE id = 1500")"
	r="$(trio "a $2 SET plan_cache_mode = force_generic_plan; PREPARE q AS $3;" "a EXECUTE q;" \
		"a BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT count(*) FROM pg_am;" "d SELECT pgcolumnar.$move;" \
		"d CREATE TABLE $1at AS SELECT ctid::text AS c FROM $t WHERE id = 1500;" \
		"b BEGIN ISOLATION LEVEL SERIALIZABLE;" "b SELECT count(*) FROM $o;" \
		"b ${4//%t/$t};" "b COMMIT;" "a EXECUTE q;" "a INSERT INTO $o VALUES (1);" "a COMMIT;")"
	echo "$(q "SELECT count(*) FROM $1at WHERE c <> '$at'") $r"
}
DEL="DELETE FROM %t WHERE id = 1500"
check "a read by key that stops at the old place of a row that an online recluster moved, with a plan from before, after a DELETE of the row at its new place committed: SSI refuses one with 40001 (#2742)" \
	"$(movedthen ma "$IOS" "SELECT v FROM ma_pgcolumnar WHERE id = 1500 LIMIT 1" "$DEL")" "1 a:40001:ssi"
check "the same when the read is a sequential scan (#2742)" \
	"$(movedthen mb "SET enable_indexscan = off; SET enable_bitmapscan = off;" "SELECT sum(v) FROM mb_pgcolumnar WHERE v < 0" "$DEL")" "1 a:40001:ssi"
check "the same when pgcolumnar.expire dropped the row's new row group (#2742)" \
	"$(movedthen mc "$IOS" "SELECT v FROM mc_pgcolumnar WHERE id = 1500" "SELECT pgcolumnar.expire('%t')")" "1 a:40001:ssi"
check "the same when pgcolumnar.expire ran in a savepoint (#2742)" \
	"$(movedthen mg "$IOS" "SELECT v FROM mg_pgcolumnar WHERE id = 1500" "SAVEPOINT s; SELECT pgcolumnar.expire('%t'); RELEASE s")" "1 a:40001:ssi"
# One report of every writer serves the whole transaction. So A has to lock the table at the
# first one: its second read does not look again, and B has to find the lock.
psql_run "CREATE TABLE mh (id int PRIMARY KEY, v int, ts timestamptz) USING pgcolumnar;
          INSERT INTO mh SELECT g, -g, now() - interval '30 days' FROM generate_series(1, 3000) g;
          INSERT INTO mh SELECT g, -g, now() FROM generate_series(3001, 6000) g; CREATE TABLE mho (x int);
          SELECT pgcolumnar.set_options('mh', ttl_column => 'ts', ttl_interval => '1 day'); ANALYZE mh;" >/dev/null
check "a read by key of a row that pgcolumnar.expire dropped, and a later one of a row that an online recluster moved, when a DELETE of the second row commits in between: SSI refuses one with 40001 (#2724)" \
	"$(trio "a $IOS SET plan_cache_mode = force_generic_plan; PREPARE q(int) AS SELECT v FROM mh WHERE id = \$1 LIMIT 1;" "a EXECUTE q(1);" \
		"a BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT count(*) FROM pg_am;" "d CREATE TABLE mhe AS SELECT pgcolumnar.expire('mh') AS n;" \
		"d SELECT pgcolumnar.recluster('mh', 'v');" "b BEGIN ISOLATION LEVEL SERIALIZABLE;" "b SELECT count(*) FROM mho;" \
		"a EXECUTE q(1500);" "b DELETE FROM mh WHERE id = 4500;" "b COMMIT;" "a EXECUTE q(4500);" "a INSERT INTO mho VALUES (1);" "a COMMIT;") $(q "SELECT n FROM mhe")" "a:40001:ssi 1"
# The report of one table says nothing of another one, and nothing in the next transaction.
psql_run "CREATE TABLE mi (id int PRIMARY KEY, v int) USING pgcolumnar; CREATE TABLE mj (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO mi SELECT g, -g FROM generate_series(1, 6000) g; INSERT INTO mj SELECT g, -g FROM generate_series(1, 6000) g;
          CREATE TABLE mjo (x int); ANALYZE mi, mj;" >/dev/null
BYKEY="SET plan_cache_mode = force_generic_plan; PREPARE p(int) AS SELECT v FROM mi WHERE id = \$1 LIMIT 1; PREPARE q(int) AS SELECT v FROM mj WHERE id = \$1 LIMIT 1;"
check "a read by key of a row that an online recluster moved and a DELETE then removed, after a read of another table that a recluster moved: SSI refuses one with 40001 (#2724)" \
	"$(trio "a $IOS $BYKEY" "a EXECUTE p(1);" "a EXECUTE q(1);" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT count(*) FROM pg_am;" \
		"d SELECT pgcolumnar.recluster('mi', 'v');" "d SELECT pgcolumnar.recluster('mj', 'v');" \
		"b BEGIN ISOLATION LEVEL SERIALIZABLE;" "b SELECT count(*) FROM mjo;" "b DELETE FROM mj WHERE id = 4500;" "b COMMIT;" \
		"a EXECUTE p(1500);" "a EXECUTE q(4500);" "a INSERT INTO mjo VALUES (1);" "a COMMIT;")" "a:40001:ssi"
check "the same when the session's transaction before read the table after a recluster too (#2724)" \
	"$(trio "a $IOS $BYKEY" "a EXECUTE q(1);" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT count(*) FROM pg_am;" \
		"d SELECT pgcolumnar.recluster('mj', 'id');" "a EXECUTE q(1500);" "a COMMIT;" \
		"a BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT count(*) FROM pg_am;" "d SELECT pgcolumnar.recluster('mj', 'v');" \
		"b BEGIN ISOLATION LEVEL SERIALIZABLE;" "b SELECT count(*) FROM mjo;" "b DELETE FROM mj WHERE id = 4000;" "b COMMIT;" \
		"a EXECUTE q(4000);" "a INSERT INTO mjo VALUES (1);" "a COMMIT;")" "a:40001:ssi"
check "the same for a count(*) after compact_rewrite, in a row group that had marks before (#2742)" \
	"$(movedthen me "" "SELECT count(*) FROM me_pgcolumnar" "$DEL" compact)" "1 a:40001:ssi"
check "the same for an UPDATE of the row after compact_rewrite, and a read that stops at its old place (#2742)" \
	"$(movedthen mf "$IOS" "SELECT v FROM mf_pgcolumnar WHERE id = 1500 LIMIT 1" "UPDATE %t SET v = 5 WHERE id = 1500" compact)" "1 a:40001:ssi"
# A new library on an older installed SQL has no row_forward, so the recluster leaves no
# map. Then nothing says that the row moved, and the read has to lock the table too.
psql_run "ALTER TABLE pgcolumnar.row_forward RENAME TO row_forward_hidden;" >/dev/null
on="$(oldplace on)"
psql_run "ALTER TABLE pgcolumnar.row_forward_hidden RENAME TO row_forward;" >/dev/null
check "the same with an older installed SQL, where the recluster leaves no map of the move (#2724)" \
	"$on" "1 1 a:40001:ssi"

# The same read, and B deletes the row where it is: nothing moves. The
# check of the delete has to name the page that the read locked.
PREP="$IOS SET plan_cache_mode = force_generic_plan; PREPARE q AS SELECT id FROM dio_pgcolumnar WHERE id = 4001;"
ff="$(q "$PREP EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE q" | grep -c 'Heap Fetches: 0')"
psql_run "CREATE TABLE ioo (x int);"
io="$(trio "a $PREP EXECUTE q;" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "b BEGIN ISOLATION LEVEL SERIALIZABLE;" "a EXECUTE q;" \
	"b SELECT count(*) FROM ioo;" "b DELETE FROM dio_pgcolumnar WHERE id = 4001;" "b COMMIT;" \
	"a INSERT INTO ioo VALUES (1);" "a COMMIT;")"
check "a fetch-free index-only read of a row, and a delete of the row: SSI refuses one with 40001 (#2724)" \
	"$ff 0 $io" "1 0 a:40001:ssi"

# The same read, and B drops the row's group with pgcolumnar.expire, which writes no mark.
psql_run "CREATE TABLE ex_pgcolumnar (id int PRIMARY KEY, ts timestamptz) USING pgcolumnar;
          INSERT INTO ex_pgcolumnar SELECT g, now() - interval '30 days' FROM generate_series(1, 3000) g;
          INSERT INTO ex_pgcolumnar SELECT g, now() FROM generate_series(3001, 6000) g;
          CREATE TABLE exo (x int);
          SELECT pgcolumnar.set_options('ex_pgcolumnar', ttl_column => 'ts', ttl_interval => '1 day');" >/dev/null
psql_run "VACUUM ANALYZE ex_pgcolumnar;"	# alone: VACUUM refuses a transaction block
PREP="$IOS SET plan_cache_mode = force_generic_plan; PREPARE q AS SELECT id FROM ex_pgcolumnar WHERE id = 1500;"
ff="$(q "$PREP EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE q" | grep -c 'Heap Fetches: 0')"
ex="$(trio "a $PREP EXECUTE q;" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "b BEGIN ISOLATION LEVEL SERIALIZABLE;" "a EXECUTE q;" \
	"b SELECT count(*) FROM exo;" "b SELECT 'expired=' || pgcolumnar.expire('ex_pgcolumnar');" "b COMMIT;" \
	"a INSERT INTO exo VALUES (1);" "a COMMIT;")"
check "a fetch-free index-only read of a row, and pgcolumnar.expire of its row group: SSI refuses one with 40001 (#2733)" \
	"$ff $(sed -n 's/^expired=//p' "$W/to2") $ex" "1 1 a:40001:ssi"

# ---- transactions on two tables do not conflict (#2724) ----------------------------
# Each reads a row of its own table by key and then writes there. A commits before B
# writes, and nothing conflicts.
for t in tta ttb; do
	psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING pgcolumnar;
	          INSERT INTO $t SELECT g, 1 FROM generate_series(1, 2000) g; ANALYZE $t;"
done
apart() {	# apart WRITE...
	local w out=""
	for w in "$@"; do
		out="$out, $(trio "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "b BEGIN ISOLATION LEVEL SERIALIZABLE;" \
			"a SELECT v FROM tta WHERE id = 7;" "b SELECT v FROM ttb WHERE id = 7;" \
			"a ${w//%t/tta}" "a COMMIT;" "b ${w//%t/ttb}" "b COMMIT;" | sed 's/^all commit$/both commit/')"
	done
	echo "${out#, }"
}
check "two overlapping serializable transactions that each read and write a columnar table of their own both commit, for an UPDATE, a DELETE and an INSERT (#2724)" \
	"$(apart "UPDATE %t SET v = v + 1 WHERE id = 7;" "DELETE FROM %t WHERE id = 7;" "INSERT INTO %t VALUES (9001, 1);")" \
	"both commit, both commit, both commit"

# The same on two rows of ONE table, each read and written by its key (#2724).
rows() {	# rows WRITE...
	local w out=""
	for w in "$@"; do
		out="$out, $(trio "a $KEY BEGIN ISOLATION LEVEL SERIALIZABLE;" "b $KEY BEGIN ISOLATION LEVEL SERIALIZABLE;" \
			"a SELECT v FROM tta WHERE id = 8;" "b SELECT v FROM tta WHERE id = 1508;" \
			"a ${w//%i/8}" "a COMMIT;" "b ${w//%i/1508}" "b COMMIT;" | sed 's/^all commit$/both commit/')"
	done
	echo "${out#, }"
}
check "two overlapping serializable transactions that each read and write a row of their own in one row group both commit, for an UPDATE, a DELETE and an INSERT (#2724)" \
	"$(rows "UPDATE tta SET v = v + 1 WHERE id = %i;" "DELETE FROM tta WHERE id = %i;" "INSERT INTO tta VALUES (%i + 20000, 1);")" \
	"both commit, both commit, both commit"

# A and B each write a row of their own, in two row groups. Then each reads a row of the
# other's group that nobody wrote. Nothing conflicts, so the report has to name the row.
cross() {	# cross STEM WRITE [PLAN] -> "<columnar>  <heap>"
	local am t out="" ra="EXECUTE r(2600);" rb="EXECUTE r(100);" prep
	for am in pgcolumnar heap; do
		t="$1_$am"
		psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING $am;
		          INSERT INTO $t SELECT g, g FROM generate_series(1, 2000) g;
		          INSERT INTO $t SELECT g, g FROM generate_series(2001, 4000) g;
		          DELETE FROM $t WHERE id IN (3, 2003); ANALYZE $t;" >/dev/null
		prep="$KEY SET plan_cache_mode = force_generic_plan; PREPARE r(int) AS SELECT v FROM $t WHERE id = \$1; EXECUTE r(1);"
		[ -n "${3:-}" ] && ra="SELECT v FROM $t WHERE id = 2600;" && rb="SELECT v FROM $t WHERE id = 100;"
		out="$out$(trio "a $prep" "b $prep" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "b BEGIN ISOLATION LEVEL SERIALIZABLE;" \
			"a SELECT count(*) FROM pg_am;" "b SELECT count(*) FROM pg_am;" "a ${2//%t/$t} WHERE id = 1000;" "b ${2//%t/$t} WHERE id = 3500;" \
			"a $ra" "b $rb" "a COMMIT;" "b COMMIT;")  "
	done
	echo "${out%  }"
}
check "two overlapping serializable transactions that each delete a row by key and then read another row of the other one's row group both commit, as on heap (#2724)" \
	"$(cross ca "DELETE FROM %t")" "all commit  all commit"
check "the same when each plans its read after the deletes (#2724)" \
	"$(cross cb "DELETE FROM %t" plan)" "all commit  all commit"
check "the same when each updates its row (#2724)" \
	"$(cross cc "UPDATE %t SET v = v + 1")" "all commit  all commit"

# The other side: the writer of the row itself must be reported. B deletes row 1508 and
# commits. A deletes row 20 of the group, so A's own version of the marks holds B's too.
# Then A reads row 1508.
ownrow() {	# ownrow STEM READ [SETTINGS] [SAVEPOINT] -> "<columnar>  <heap>"
	local am t o out="" begin="BEGIN ISOLATION LEVEL SERIALIZABLE;"
	for am in pgcolumnar heap; do
		t="$1_$am"; o="$1o_$am"
		psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING $am;
		          INSERT INTO $t SELECT g, g FROM generate_series(1, 2000) g;
		          CREATE TABLE $o (x int); DELETE FROM $t WHERE id = 3; ANALYZE $t;" >/dev/null
		out="$out$(trio "a ${3:-$KEY} SET plan_cache_mode = force_generic_plan; PREPARE q AS ${2//%t/$t};" "a EXECUTE q;" \
			"a $begin" "b $begin" "a SELECT count(*) FROM pg_am;" "b SELECT count(*) FROM $o;" \
			"b ${4:+SAVEPOINT s;} DELETE FROM $t WHERE id = 1508; ${4:+RELEASE s;}" "b COMMIT;" "a DELETE FROM $t WHERE id = 20;" "a EXECUTE q;" \
			"a INSERT INTO $o VALUES (1);" "a COMMIT;")  "
	done
	echo "${out%  }"
}
check "a row by key that another transaction deleted and committed, read after this transaction deleted another row of the row group: SSI refuses one with 40001, as on heap (#2724)" \
	"$(ownrow oa "SELECT v FROM %t WHERE id = 1508")" "$REFUSED"
check "the same when the other transaction deleted the row in a savepoint (#2724)" \
	"$(ownrow os "SELECT v FROM %t WHERE id = 1508" "" savepoint)" "$REFUSED"
check "the same when a bitmap scan reads the row after many others (#2724)" \
	"$(ownrow oc "SELECT sum(v) FROM %t WHERE id BETWEEN 1400 AND 1600" "SET enable_seqscan = off; SET enable_indexscan = off; SET pgcolumnar.enable_custom_scan = off;")" "$REFUSED"

# A DELETE looks whether its row is still live. That is no read of the transaction, as on
# heap. Here b waits for a, which wrote another row of the group. Heap has no such wait.
psql_run "CREATE TABLE wl (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO wl SELECT g, g FROM generate_series(1, 6000) g; DELETE FROM wl WHERE id = 3; ANALYZE wl;" >/dev/null
check "a DELETE that waited for another writer of its row group, and a later read of its row: all commit, for the DELETE read nothing that the other writer changed (#2724)" \
	"$(trio "a $KEY" "b $KEY" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "a DELETE FROM wl WHERE id = 5500; SAVEPOINT f;" \
		"b BEGIN ISOLATION LEVEL SERIALIZABLE;" "b SELECT count(*) FROM pg_am;" "B DELETE FROM wl WHERE id = 1500; SAVEPOINT f;" "a COMMIT;" \
		"a BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT v FROM wl WHERE id = 1500;" "b COMMIT;" "a COMMIT;")" "all commit"

# b's DELETE also looks, as it writes its mark, whether another transaction deleted the
# row. Here a and then d marked other rows of the group, so a's version of the marks is
# replaced already. That must report nobody either.
psql_run "CREATE TABLE wf (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO wf SELECT g, g FROM generate_series(1, 6000) g; DELETE FROM wf WHERE id = 3; ANALYZE wf;" >/dev/null
check "the same after two transactions deleted other rows of the row group, one after the other (#2724)" \
	"$(trio "a $KEY" "b $KEY" "b BEGIN ISOLATION LEVEL SERIALIZABLE;" "b SELECT count(*) FROM pg_am;" \
		"a BEGIN ISOLATION LEVEL SERIALIZABLE;" "a DELETE FROM wf WHERE id = 2500;" "a COMMIT;" "d DELETE FROM wf WHERE id = 2600;" \
		"a BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT count(*) FROM pg_am;" "b DELETE FROM wf WHERE id = 1500;" \
		"a SELECT v FROM wf WHERE id = 1500;" "b COMMIT;" "a DELETE FROM wf WHERE id = 4000;" "a COMMIT;")" "all commit"

# Six writers mark a row each. Their versions of the marks fill a page, and the later ones
# go to an earlier page that VACUUM freed, so the catalog gives them in another order than
# they were written. The report has to name the one that deleted the row, the first.
VO="$(for am in pgcolumnar heap; do
	t="vo_$am"; o="voo_$am"
	psql_run "CREATE TABLE vop_$am (id int) USING $am" >/dev/null
	for i in $(seq 1 12); do psql_run "INSERT INTO vop_$am SELECT g FROM generate_series(1, 14000) g" >/dev/null; done
	psql_run "DELETE FROM vop_$am WHERE hashint4(id) % 2 = 0;
	          CREATE TABLE $t (id int PRIMARY KEY, v int) USING $am; CREATE TABLE $o (x int);
	          INSERT INTO $t SELECT g, g FROM generate_series(1, 14000) g; ANALYZE $t;
	          DELETE FROM $t WHERE id > 4000 AND hashint4(id) % 2 = 0; DROP TABLE vop_$am;" >/dev/null
	psql_run "VACUUM pgcolumnar.delete_vector" >/dev/null
	[ "$am" = pgcolumnar ] && q "SELECT (ctid::text::point)[0] FROM pgcolumnar.delete_vector ORDER BY storage_id DESC LIMIT 1" >"$W/vo1"
	trio "a $KEY SET plan_cache_mode = force_generic_plan; PREPARE q AS SELECT v FROM $t WHERE id = 1000;" "a EXECUTE q;" \
		"a BEGIN ISOLATION LEVEL SERIALIZABLE;" "b BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT count(*) FROM pg_am;" "b SELECT count(*) FROM $o;" \
		"b DELETE FROM $t WHERE id = 1000;" "b COMMIT;" "d DELETE FROM $t WHERE id = 1001;" "d DELETE FROM $t WHERE id = 1002;" \
		"d DELETE FROM $t WHERE id = 1003;" "d DELETE FROM $t WHERE id = 1004;" "d DELETE FROM $t WHERE id = 1005;" \
		"a EXECUTE q;" "a INSERT INTO $o VALUES (1);" "a COMMIT;"
	[ "$am" = pgcolumnar ] && q "SELECT (ctid::text::point)[0] FROM pgcolumnar.delete_vector ORDER BY storage_id DESC LIMIT 1" >"$W/vo2"
done | paste -sd'~' | sed 's/~/  /g')"
check "premise: later marks of the row group are on an earlier page of the catalog than its first marks (#2724)" \
	"$([ "$(cat "$W/vo2")" -lt "$(cat "$W/vo1")" ] && echo earlier || echo "$(cat "$W/vo1") then $(cat "$W/vo2")")" "earlier"
check "a row by key that the first of six transactions deleted after the reader's snapshot, when later marks are on an earlier page: SSI refuses one with 40001, as on heap (#2724)" \
	"$VO" "$REFUSED"

# The marks do not change while one statement fetches two rows. The second fetch has to
# report its own writer, and not only the first (jdatcmd, review of #2748).
check "one statement fetches two rows of a row group by key, and the second was deleted after its snapshot: SSI refuses one with 40001, as on heap (#2724)" \
	"$(for am in pgcolumnar heap; do
		psql_run "CREATE TABLE lf_$am (id int PRIMARY KEY, v int) USING $am; CREATE TABLE lfo_$am (x int);
		          INSERT INTO lf_$am SELECT g, g FROM generate_series(1, 2000) g; ANALYZE lf_$am;" >/dev/null
		trio "a $KEY" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "b BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT count(*) FROM pg_am;" \
			"b SELECT count(*) FROM lfo_$am;" "b DELETE FROM lf_$am WHERE id = 2;" "b COMMIT;" \
			"a SELECT s.v FROM (VALUES (9), (2)) k(id) CROSS JOIN LATERAL (SELECT v FROM lf_$am t WHERE t.id = k.id OFFSET 0) s;" \
			"a INSERT INTO lfo_$am VALUES (1);" "a COMMIT;"
	done | paste -sd'~' | sed 's/~/  /g')" "$REFUSED"

# Two transactions mark a row each, and the second one's row is fetched. The report has to
# name the second, and not the first whose version it finds (jdatcmd, review of #2748).
check "a row by key that the second of two transactions deleted after the reader's snapshot, when the first deleted another row of the row group: SSI refuses one with 40001, as on heap (#2724)" \
	"$(for am in pgcolumnar heap; do
		psql_run "CREATE TABLE lw_$am (id int PRIMARY KEY, v int) USING $am; CREATE TABLE lwo_$am (x int);
		          INSERT INTO lw_$am SELECT g, g FROM generate_series(1, 2000) g; ANALYZE lw_$am;" >/dev/null
		trio "a $KEY" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "b BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT count(*) FROM pg_am;" \
			"b SELECT count(*) FROM lwo_$am;" "d DELETE FROM lw_$am WHERE id = 5;" "b DELETE FROM lw_$am WHERE id = 1;" "b COMMIT;" \
			"a SELECT v FROM lw_$am WHERE id = 1;" "a INSERT INTO lwo_$am VALUES (1);" "a COMMIT;"
	done | paste -sd'~' | sed 's/~/  /g')" "$REFUSED"

# 40 fetches by key go from one row group to another and back, and 40 transactions marked
# other rows after the snapshot. Each version of the marks is in TOAST here, in three
# chunks. A fetch that reads every version reads 5,160 (jdatcmd, review of #2748).
psql_run "CREATE TABLE sw (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO sw SELECT g, g FROM generate_series(1, 40000) g;
          INSERT INTO sw SELECT g, g FROM generate_series(40001, 80000) g;
          DELETE FROM sw WHERE id % 40000 > 4000 AND hashint4(id) % 2 = 0;
          CREATE TABLE swk AS SELECT n, (n % 2) * 40000 + n AS id FROM generate_series(1, 40) n; ANALYZE sw, swk;" >/dev/null
CHUNKS="pg_stat_get_xact_tuples_returned(i.indexrelid) FROM pg_class c JOIN pg_index i ON i.indrelid = c.reltoastrelid WHERE c.oid = 'pgcolumnar.delete_vector'::regclass;"
sw="$(trio "a $KEY" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT count(*) FROM pg_am;" \
	"d DO \$\$ BEGIN FOR i IN 1..40 LOOP DELETE FROM sw WHERE id = (i % 2) * 40000 + 1000 + i; COMMIT; END LOOP; END \$\$" \
	"a SELECT 'was=' || $CHUNKS" \
	"a SELECT 'got=' || count(s.v) FROM (SELECT * FROM swk ORDER BY n) k CROSS JOIN LATERAL (SELECT v FROM sw t WHERE t.id = k.id OFFSET 0) s;" \
	"a SELECT 'now=' || $CHUNKS" "a ROLLBACK;")"
read_chunks=$(( $(sed -n 's/^now=//p' "$W/to1") - $(sed -n 's/^was=//p' "$W/to1") ))
[ "$read_chunks" -gt 0 ] && [ "$read_chunks" -lt 1600 ] && read_chunks=few
[ "$sw" = "all commit" ] || read_chunks="$sw, $read_chunks"
check "fetches by key that go from one row group to another and back, after 40 transactions that the snapshot does not see marked other rows, do not read every version of the marks (#2724)" \
	"$(sed -n 's/^got=//p' "$W/to1") rows, $read_chunks chunks" "40 rows, few chunks"

# Each writer adds its bounds to column_extent at commit, and reads the others' to keep them
# few. A row that another writer has merged away since is reported to SSI by its writer. So A
# depended on D, and B on A, and B had to fail. D writes often, for a merge before each of them.
psql_run "CREATE TABLE sx (id int PRIMARY KEY, v int) USING pgcolumnar; INSERT INTO sx SELECT g, 0 FROM generate_series(1, 6000) g; ANALYZE sx;" >/dev/null
SXD="DO \$\$ BEGIN FOR i IN 1..40 LOOP COMMIT; SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; UPDATE sx SET v = v + 1 WHERE id = 5900; END LOOP; END \$\$"
sx="$(trio "a $KEY" "b $KEY" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT v FROM sx WHERE id = 10;" \
	"b BEGIN ISOLATION LEVEL SERIALIZABLE;" "b SELECT v FROM sx WHERE id = 3000;" \
	"d $SXD" "a UPDATE sx SET v = v + 1 WHERE id = 10;" "a COMMIT;" "d $SXD" "b UPDATE sx SET v = v + 1 WHERE id = 3000;" "b COMMIT;")"
check "three SERIALIZABLE transactions that each read and update a row of their own by key, far apart, all commit: the upkeep of the column bounds at commit is no read of theirs (#2724)" \
	"$sx, $(q "SELECT sum(v) FROM sx") updates" "all commit, 82 updates"

# A range of five rows is one lock on their page. Two rows that were deleted long ago are on
# those pages too, one on each. A writer's flush merges their marks into its own, and has to
# check for readers of the rows it marked alone. Checking all of them, A and B each found
# the other one.
psql_run "CREATE TABLE sr (id int PRIMARY KEY, v int) USING pgcolumnar; INSERT INTO sr SELECT g, 0 FROM generate_series(1, 6000) g; ANALYZE sr; DELETE FROM sr WHERE id IN (20, 3020);" >/dev/null
sr="$(trio "a $KEY" "b $KEY" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT sum(v) FROM sr WHERE id BETWEEN 10 AND 14;" \
	"b BEGIN ISOLATION LEVEL SERIALIZABLE;" "b SELECT sum(v) FROM sr WHERE id BETWEEN 3010 AND 3014;" \
	"a UPDATE sr SET v = v + 1 WHERE id = 10;" "a COMMIT;" "b UPDATE sr SET v = v + 1 WHERE id = 3010;" "b COMMIT;")"
check "two SERIALIZABLE transactions that each read five rows by key and update one of them, far apart in one row group, both commit: a writer conflicts with no reader of a row that others deleted before (#2724)" \
	"$sr, $(q "SELECT sum(v) FROM sr") updates" "all commit, 2 updates"

# A's commit fails in that upkeep. A report that stayed off would lose the next conflict of
# the session, so A reads with a scan what B wrote, and B read what A writes.
psql_run "CREATE TABLE er (id int PRIMARY KEY, v int) USING pgcolumnar; INSERT INTO er SELECT g, 1 FROM generate_series(1, 6000) g;" >/dev/null
check "after a commit that failed in the upkeep of the column bounds, the session still reports its reads: of two SERIALIZABLE transactions in a write skew one fails (#2724)" \
	"$(trio "a SET lock_timeout = '300ms'; BEGIN; INSERT INTO er VALUES (7000, 1);" \
		"b BEGIN; LOCK TABLE pgcolumnar.column_extent IN ACCESS EXCLUSIVE MODE;" "a COMMIT;" "b ROLLBACK;" "a RESET lock_timeout;" \
		"a BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT pg_current_xact_id();" "b BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT pg_current_xact_id();" \
		"b SELECT sum(v) FROM er WHERE v = 2; INSERT INTO er VALUES (8000, 3); COMMIT;" \
		"a SELECT sum(v) FROM er WHERE v = 3; INSERT INTO er VALUES (8001, 2); COMMIT;")" \
	"a:55P03:canceling statement due to lock timeout a:40001:ssi"

# An UPDATE of a row leaves an index entry for the old version. A SERIALIZABLE read by key
# locks the row of each entry it meets, and core turns more than 32 locks into one on the
# table. So such a read has to mark the entries that nobody needs, as it does on heap.
for am in pgcolumnar heap; do
	psql_run "CREATE TABLE hr_$am (id int PRIMARY KEY, v int) USING $am; INSERT INTO hr_$am SELECT g, 0 FROM generate_series(1, 6000) g; ANALYZE hr_$am;" >/dev/null
	for id in 10 3000; do
		PGOPTIONS="-c enable_seqscan=off -c enable_bitmapscan=off -c pgcolumnar.enable_custom_scan=off" psql_run "DO \$\$ BEGIN FOR i IN 1..40 LOOP COMMIT; SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; UPDATE hr_$am SET v = v + 1 WHERE id = $id; END LOOP; END \$\$" >/dev/null
	done
	trio "a $KEY" "b $KEY" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "b BEGIN ISOLATION LEVEL SERIALIZABLE;" \
		"a SELECT v FROM hr_$am WHERE id = 10;" "b SELECT v FROM hr_$am WHERE id = 3000;" \
		"a UPDATE hr_$am SET v = v + 1 WHERE id = 10;" "a COMMIT;" "b UPDATE hr_$am SET v = v + 1 WHERE id = 3000;" "b COMMIT;" >"$W/hr_$am"
done
check "two overlapping SERIALIZABLE transactions that each read and update a row of their own by key both commit, when 40 SERIALIZABLE transactions updated each row before, as on heap (#2724)" \
	"$(for am in pgcolumnar heap; do echo "$(cat "$W/hr_$am") $(q "SELECT sum(v) FROM hr_$am")"; done | paste -sd'|')" "all commit 82|all commit 82"

# The look at such an entry reports nothing. The reads after it have to report again.
check "a SERIALIZABLE transaction that met an index entry of an old version still reports its later reads: SSI refuses one of two with 40001, as on heap (#2724)" \
	"$(for am in pgcolumnar heap; do
		psql_run "CREATE TABLE hq_$am (id int PRIMARY KEY, v int) USING $am; INSERT INTO hq_$am SELECT g, 1 FROM generate_series(1, 2000) g; ANALYZE hq_$am;" >/dev/null
		psql_run "UPDATE hq_$am SET v = 5 WHERE id = 10" >/dev/null
		trio "a $KEY" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "b BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT v FROM hq_$am WHERE id = 10;" \
			"b SELECT count(*) FROM hq_$am WHERE v = 2;" "b INSERT INTO hq_$am VALUES (3000, 3);" "b COMMIT;" \
			"a SELECT count(*) FROM hq_$am WHERE v = 3;" "a INSERT INTO hq_$am VALUES (3001, 2);" "a COMMIT;"
	done | paste -sd'~' | sed 's/~/  /g')" "$REFUSED"

# ANALYZE reads without a snapshot, and its read took the predicate lock with that. The server
# crashed. Heap's ANALYZE takes no such lock, so this must not either.
analyzed() {	# analyzed TABLE -> "<its predicate locks> locks, <rows it counted> rows"
	psql_run "CREATE TABLE $1 (id int PRIMARY KEY, v int) USING ${1#an_}; INSERT INTO $1 SELECT g, 0 FROM generate_series(1, 3000) g;" >/dev/null
	q "BEGIN ISOLATION LEVEL SERIALIZABLE; ANALYZE $1; SELECT 'locks', count(*) FROM pg_locks WHERE mode = 'SIReadLock' AND relation = '$1'::regclass; COMMIT;" | awk -F'|' '$1 == "locks" { printf "%s locks, ", $2 }'
	for i in $(seq 1 60); do [ "$(q "SELECT 1" 2>/dev/null)" = 1 ] && break; sleep 0.5; done
	echo "$(q "SELECT reltuples FROM pg_class WHERE relname = '$1'") rows"
}
check "ANALYZE in a SERIALIZABLE transaction counts the rows and takes no predicate lock on the table, as on heap (#2769)" \
	"$(analyzed an_pgcolumnar)  $(analyzed an_heap)" "0 locks, 3000 rows  0 locks, 3000 rows"

# Twenty updated rows are in twenty row groups. A read of more than a few row groups by key
# took the table's whole list of them, and so did the read of a row group that another session
# wrote. That reports every writer that the snapshot does not see. Here B writes a row that A
# does not read, and B read the row that A writes: no conflict, as on heap. WHEN says whether A
# knows the row groups: "cold" A never read the table, "before" and "after" it read it then.
# A prepares its read, because planning a query reads the list too.
ranges() {	# ranges STEM WHEN FIRST LAST ROW [WRITE] -> "<columnar>  <heap>": A reads FIRST..LAST, or updates them too with WRITE, B updates ROW, and inserts it when that is 7000
	local am t up
	for am in pgcolumnar heap; do
		t="$1_$am"
		up="d DO \$\$ BEGIN FOR i IN 11..30 LOOP UPDATE $t SET v = v + 1 WHERE id = i; COMMIT; END LOOP; END \$\$"
		psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING $am; INSERT INTO $t SELECT g, 0 FROM generate_series(1, 6000) g; ANALYZE $t;" >/dev/null
		local st=("a $KEY" "b $KEY" "a SET plan_cache_mode = force_generic_plan;" "a PREPARE r AS $([ -n "${6:-}" ] && echo "UPDATE $t SET v = v + 1" || echo "SELECT sum(v) FROM $t") WHERE id BETWEEN \$1 AND \$2;")
		[ "$2" = before ] && st+=("a EXECUTE r(5000, 5000);")
		st+=("$up")
		[ "$2" = after ] && st+=("a EXECUTE r(5000, 5000);")
		trio "${st[@]}" "a BEGIN ISOLATION LEVEL SERIALIZABLE;" "a SELECT count(*) FROM pg_am;" \
			"b BEGIN ISOLATION LEVEL SERIALIZABLE;" "b SELECT v FROM $t WHERE id = 3000;" "b $([ "$5" = 7000 ] && echo "INSERT INTO $t VALUES (7000, 1)" || echo "UPDATE $t SET v = v + 1 WHERE id = $5");" "b COMMIT;" \
			"a EXECUTE r($3, $4);" "a UPDATE $t SET v = v + 1 WHERE id = 3000;" "a COMMIT;"
		q "SELECT sum(v) FROM $t"
	done | paste -sd' ' | sed 's/\([0-9]\) /\1  /'
}
check "a SERIALIZABLE read by key of 20 rows in 20 row groups does not conflict with a writer of another row, as on heap (#2766)" \
	"$(ranges ra after 11 30 4000)" "all commit 22  all commit 22"
check "the same in a session that never read the table (#2766)" \
	"$(ranges rb cold 11 30 4000)" "all commit 22  all commit 22"
check "the same for one row, in a row group that another session wrote after this one read the table (#2766)" \
	"$(ranges rc before 15 15 4000)" "all commit 22  all commit 22"
check "the same when it updates the 20 rows by key (#2766)" \
	"$(ranges re cold 11 30 4000 write)" "all commit 42  all commit 42"
check "and when the writer updated the last of the 20 rows, SSI refuses the reader with 40001, as on heap (#2766)" \
	"$(for w in after cold before; do ranges "rd$w" "$w" 11 30 30; done | paste -sd'/')" \
	"$(for w in after cold before; do echo "a:40001:ssi 21  a:40001:ssi 21"; done | paste -sd'/')"

check "and when the writer inserted the row that the reader looks up by key and does not see, SSI refuses the reader with 40001, as on heap (#2766)" \
	"$(for w in after cold before; do ranges "rf$w" "$w" 7000 7000 7000; done | paste -sd'/')" \
	"$(for w in after cold before; do echo "a:40001:ssi 21  a:40001:ssi 21"; done | paste -sd'/')"

# A SERIALIZABLE read by key asks for each row whether a rewrite moved it. The answer is in
# row_forward, where each UPDATE leaves a pointer too, and it read all those of the row group.
psql_run "CREATE TABLE mv (id int PRIMARY KEY, v int) USING pgcolumnar; INSERT INTO mv SELECT g, 0 FROM generate_series(1, 2000) g; ANALYZE mv;" >/dev/null
psql_run "DO \$\$ BEGIN FOR i IN 1..200 LOOP COMMIT; UPDATE mv SET v = 1 WHERE id = i; END LOOP; END \$\$" >/dev/null
mv="$(q "$KEY BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT 'sum', sum(v), count(*) FROM mv WHERE id BETWEEN 101 AND 600;
	SELECT 'read', pg_stat_get_xact_tuples_returned('pgcolumnar.row_forward_idx'::regclass); COMMIT;" | awk -F'|' '$1 == "sum" { printf "sum %s of %s rows, ", $2, $3 } $1 == "read" { print ($2 ~ /^[0-9]+$/ && $2 + 0 <= 1000 ? "few" : $2) " pointers read" }')"
check "a SERIALIZABLE read by key of 500 rows does not read the 200 update pointers of their row group for each row (#2768)" \
	"$mv, $(q "SELECT count(*) FROM pgcolumnar.row_forward WHERE storage_id = pgcolumnar.get_storage_id('mv'::regclass)") there" "sum 100 of 500 rows, few pointers read, 200 there"

# ---- the control: REPEATABLE READ lets both commit --------------------------------
# Snapshot isolation without SSI allows the write skew, on heap and on columnar, so
# both transactions commit and the invariant breaks. A 40001 above that came from
# anything but SSI's read/write tracking would show up here as a failure too.
reset_tables
DOFF=("SELECT count(*) FROM %t WHERE on_call;" "UPDATE %t SET on_call = false WHERE id = 1;"
      "UPDATE %t SET on_call = false WHERE id = 2;" "SELECT count(*) FROM %t WHERE on_call")
WON=("INSERT INTO %t VALUES (101, 7, true);" "INSERT INTO %t VALUES (102, 7, true);"
     "SELECT count(*) FROM %t WHERE ward = 7 AND on_call")
r1="$(both doc1 "${DOFF[@]}" "REPEATABLE READ")"; r2="$(both doc2 "${DOFF[@]}" "REPEATABLE READ")"
check "at REPEATABLE READ both doctors' transactions commit and no one stays on call, in one row group and in two, as on heap" \
	"$r1 / $r2" "||0  ||0 / ||0  ||0"
r1="$(both ward "SET LOCAL enable_indexscan = off; SELECT count(*) FROM %t WHERE ward = 7 AND on_call;" "${WON[@]}" "REPEATABLE READ")"
r2="$(both wardi "$IDX SELECT count(*) FROM %t WHERE ward = 7 AND on_call;" "${WON[@]}" "REPEATABLE READ")"
check "at REPEATABLE READ both ward transactions commit and two are on call, by a scan and by an index, as on heap" \
	"$r1 / $r2" "||2  ||2 / ||2  ||2"

pgc_summary
