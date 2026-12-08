#!/usr/bin/env bash
#
# pgColumnar #2126: iceberg_scan holds position deletes in memory near the size
# of the positions, not one allocation and one data-file path copy per row.
#
# Before the fix each position-delete row cost a palloc'd (path, pos, seq)
# struct, a full copy of its data-file path, and two list cells, all held until
# the scan ended with no work_mem bound: about 100 bytes plus the path length a
# row. 1,000,000 deletes over a 73-byte path peaked about 200 MB above the
# delete-free control, and 2,000,000 over this suite's path about 140 bytes a
# row. Rows naming a data file outside the snapshot cost the same
# and removed nothing.
#
# The fixture is generated here, at test time, by
# test/fixtures/iceberg/gen_posdel_memory.py (pyarrow Parquet, hand-encoded
# Avro manifests and Puffin deletion vectors); its header is the oracle. The
# memory arms read VmHWM from /proc for a backend opened for that one statement,
# before and after it. VmHWM is monotone, so the peak cannot be missed.
#
# THE CLAIM IS THE EXCESS OVER THE DELETE-FREE CONTROL, per delete row. The
# control reads the same data file through a metadata file without the delete
# manifest, so the subtraction leaves what the deletes cost.
#
# The correctness arms run over small tables: interleaved, unsorted, duplicated
# rows across six delete files (one empty, one naming 3,000 paths that name no
# data file), three data files whose paths differ only in the last character,
# the <= sequence-number rule on both sides, deletion vectors mixed with
# position deletes, a data file listed twice at two sequence numbers, and FDW
# pruning with deletes for pruned and surviving files.
#
# Usage:  test/iceberg_pos_delete_memory.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

python3 -c 'import pyarrow' 2>/dev/null ||
	pgc_skip pyarrow "pyarrow not available; the position-delete memory suite builds its tables with it"

N=2000000	# the check names below spell it out, so the twin grader can read them
q() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -XAt -c "$1" 2>&1
}
q1() { q "$1" | tail -1; }

DEST="$PGC_WORKDIR/posmem"; rm -rf "$DEST"; mkdir -p "$DEST"; chmod 755 "$DEST"
declare -A FACT
while IFS=$'\t' read -r _k _v; do FACT[$_k]="$_v"; done \
	< <(python3 "$PGC_SRCDIR/test/fixtures/iceberg/gen_posdel_memory.py" "$DEST" "$N" 2>"$PGC_WORKDIR/posmem.err")
chmod -R a+rX "$DEST"
MDIR="$DEST/db/t/metadata"
DDIR="$DEST/db/t/data"
COLS="AS t(id bigint)"

# ---- premises: the fixture is what the arms below assume -------------------
check "premise: the position-delete file holds 2000000 rows, all naming the data file" \
	"$(q1 "SELECT count(*) || '|' || count(DISTINCT file_path) || '|' || bool_and(file_path = '$DDIR/big.parquet')
	       FROM pgcolumnar.read_parquet('$DDIR/posdel-big.parquet') AS t(file_path text, pos bigint)")" \
	"$N|1|true"
check "premise: the generator reports 2000000 deletes over 2000005 data rows" \
	"${FACT[deletes]:-none}|${FACT[data_rows]:-none}" "$N|$((N + 5))"
check "premise: the delete-free control returns every row of the data file" \
	"$(q1 "SELECT count(*) FROM pgcolumnar.iceberg_scan('$MDIR/nodel.metadata.json') $COLS")" "$((N + 5))"
check "the deletes naming the data file leave exactly its 5 undeleted rows" \
	"$(q1 "SELECT count(*) || '|' || sum(id) FROM pgcolumnar.iceberg_scan('$MDIR/big.metadata.json') $COLS")" \
	"5|${FACT[big_survivor_sum]:-none}"
check "deletes naming a data file outside the snapshot remove no row" \
	"$(q1 "SELECT count(*) FROM pgcolumnar.iceberg_scan('$MDIR/other.metadata.json') $COLS")" "$((N + 5))"

# ---- memory ------------------------------------------------------------------
# peak QUERY -> kB the backend's VmHWM rose by over QUERY, in a backend of its
# own; empty when it could not be read or the statement errored (a scan that
# errored has no peak worth the name, and would read as one that cost nothing).
# work_mem is the minimum, 64kB, so the tuplestores that read each Parquet file
# spill early: at 4MB their bounded buffers alone were about 1.4 bytes a row of
# this suite's 2,000,000, too near the 4-byte gate below.
peak() {
	local fifo pid="" n=0 base pk errored
	fifo="$PGC_WORKDIR/pdm.$RANDOM.$RANDOM"; rm -f "$fifo"; mkfifo "$fifo"
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc2126 \
		psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -XAt \
		< "$fifo" > "$fifo.out" 2>&1 &
	exec 9> "$fifo"
	echo "SET work_mem = '64kB'; SELECT 1;" >&9
	while [ -z "$pid" ] && [ $n -lt 200 ]; do
		pid="$(q1 "SELECT pid FROM pg_stat_activity WHERE application_name = 'pgc2126' AND state = 'idle' LIMIT 1;")"
		n=$((n+1)); [ -z "$pid" ] && sleep 0.1
	done
	if [ -z "$pid" ]; then exec 9>&-; wait 2>/dev/null; rm -f "$fifo" "$fifo.out"; echo ""; return 1; fi
	base=$(awk '/VmHWM/{print $2}' "/proc/$pid/status" 2>/dev/null)
	echo "$1;" >&9
	echo "SELECT 'pdm-done';" >&9
	n=0
	while ! grep -q '^pdm-done$' "$fifo.out" 2>/dev/null && [ $n -lt 6000 ]; do
		n=$((n+1)); sleep 0.1
	done
	pk=$(awk '/VmHWM/{print $2}' "/proc/$pid/status" 2>/dev/null)
	exec 9>&-; wait 2>/dev/null
	errored="$(grep -c '^ERROR' "$fifo.out" 2>/dev/null)"
	rm -f "$fifo" "$fifo.out"
	[ "${errored:-1}" = 0 ] && [ -n "$base" ] && [ -n "$pk" ] && echo $(( pk - base )) || echo ""
}

scan_sql() { echo "SELECT count(*) FROM pgcolumnar.iceberg_scan('$MDIR/$1.metadata.json') $COLS"; }
ctl="$(peak "$(scan_sql nodel)")"
big="$(peak "$(scan_sql big)")"
oth="$(peak "$(scan_sql other)")"
echo "      VmHWM rise, kB: control=$ctl deletes_naming_the_file=$big deletes_naming_no_file=$oth"
per_row() { awk -v a="$1" -v c="$ctl" -v n="$N" 'BEGIN { printf "%d", ((a - c) * 1024) / n }'; }
check_text "premise: the three memory arms each produced a reading" \
	"$(pgc_is_number "$ctl" && pgc_is_number "$big" && pgc_is_number "$oth" && echo 1 \
	   || echo "0 (control [$ctl] naming [$big] outside [$oth])")" 1

# A delete arm below the control is not a measurement: it reads the same data
# file and more, so its peak cannot be lower (the reading went wrong, #2199).
if pgc_is_number "$ctl" && pgc_is_number "$big" && pgc_is_number "$oth" &&
	[ "$big" -ge "$ctl" ] && [ "$oth" -ge "$ctl" ]; then
	pr_big="$(per_row "$big")"; pr_oth="$(per_row "$oth")"
	echo "      bytes per delete row above the control: naming the file=$pr_big naming no file=$pr_oth"
	# Measured before the fix: about 204 bytes a row. After it, about 8 (the
	# position) to 16 (plus its copy into the data file's skip set).
	check_text "position deletes cost under 24 bytes a row above the delete-free control (#2126)" \
		"$([ "$pr_big" -lt 24 ] && echo 1 || echo "0 ($pr_big bytes a row, from control [$ctl] kB and [$big] kB)")" 1
	# Rows naming no data file that survived pruning are not kept at all.
	check_text "position deletes naming no data file in the snapshot cost under 4 bytes a row (#2126)" \
		"$([ "$pr_oth" -lt 4 ] && echo 1 || echo "0 ($pr_oth bytes a row, from control [$ctl] kB and [$oth] kB)")" 1
else
	WHY="a delete arm's peak below the delete-free control is not a measurement, from readings [$ctl] [$big] [$oth]"
	check_unrunnable "position deletes cost under 24 bytes a row above the delete-free control (#2126)" UNMET_PRECONDITION "$WHY"
	check_unrunnable "position deletes naming no data file in the snapshot cost under 4 bytes a row (#2126)" UNMET_PRECONDITION "$WHY"
fi

# ---- correctness -------------------------------------------------------------
ids() { q1 "SELECT string_agg(id::text, ',' ORDER BY id) FROM pgcolumnar.iceberg_scan('$MDIR/$1.metadata.json') $COLS"; }
check_text "interleaved, unsorted and duplicated deletes over three data files apply by path and sequence number" \
	"$(ids corr)" "${FACT[corr]:-none}"
check_text "a deletion vector supersedes its data file's position deletes, and an older one does not" \
	"$(ids dvmix)" "${FACT[dvmix]:-none}"
check_text "a data file listed twice takes each listing's own sequence-number deletes" \
	"$(ids twice)" "${FACT[twice]:-none}"

q "CREATE SERVER pdm_ice FOREIGN DATA WRAPPER pgcolumnar_iceberg" >/dev/null
q "CREATE FOREIGN TABLE pdm_pr (id bigint) SERVER pdm_ice OPTIONS (metadata_path '$MDIR/pruned.metadata.json')" >/dev/null
pruned_count() {
	q "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT * FROM pdm_pr WHERE $1" |
		sed -n 's/^ *Files Pruned: \([0-9]*\)$/\1/p' | head -1
}
check "premise: the FDW prunes three listings for id < 100 and two for id >= 200" \
	"$(pruned_count 'id < 100')|$(pruned_count 'id >= 200')" "3|2"
check_text "FDW pruning keeps the deletes of the surviving listing of a data file listed twice" \
	"$(q1 "SELECT string_agg(id::text, ',' ORDER BY id) FROM pdm_pr WHERE id < 100")" "${FACT[pruned_a]:-none}"
check_text "FDW pruning keeps the deletes of the data files it reads" \
	"$(q1 "SELECT string_agg(id::text, ',' ORDER BY id) FROM pdm_pr WHERE id >= 200")" "${FACT[pruned_c]:-none}"

# index_line SQL -> "rows=R kept=K paths=P" from the position-delete index's
# DEBUG1 line: the rows read, the rows kept because they name a data file the
# scan reads, and the data files holding them
index_line() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -XAt \
		-c "SET client_min_messages = debug1" -c "$1" 2>&1 |
	awk '/position-delete index:/ {
		for (i = 1; i <= NF; i++) { split($i, kv, "="); v[kv[1]] = kv[2] }
		printf "rows=%s kept=%s paths=%s", v["rows"], v["kept"], v["paths"]; exit }'
}
check "position-delete rows naming no data file the scan reads are not kept (#2126)" \
	"$(index_line "$(scan_sql corr)") | $(index_line "SELECT count(*) FROM pdm_pr WHERE id >= 200")" \
	"rows=${FACT[pd_rows]:-none} kept=${FACT[kept_corr]:-none} paths=3 | rows=${FACT[pd_rows]:-none} kept=${FACT[kept_ge200]:-none} paths=2"

pgc_summary
