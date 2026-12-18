#!/usr/bin/env bash
#
# pgColumnar clustering refusal on PG 18+ VIRTUAL generated columns (#2505).
#
# cluster(), cluster_hilbert(), recluster() and recluster_hilbert() all validate
# their key columns through cluster_verb_validate() in src/columnar_vacuum.c.
# A VIRTUAL generated column (attgenerated = 'v', PG 18+) stores no column chunk,
# so clustering on it would sort on constant NULLs and stamp a false sorted_by
# label into pgcolumnar.storage. All four verbs must refuse it with SQLSTATE
# 22023 (matching vacuum_sorted()), before the type-support check, without
# rewriting storage or updating sort_status. STORED generated columns (all
# majors) and non-virtual columns on the same table must keep working.
#
# Usage:  test/cluster_virtual_generated.sh [PG_CONFIG]
#
# Written fresh for pgColumnar.

set -uo pipefail

. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

pgc_setup "${1:-/usr/local/pg18/bin/pg_config}"

SR=1000
CG=500

sort_sig() {
	q "SELECT coalesce(sort_key::text, '<NULL>') || '|' ||
	          coalesce(sorted_kind::text, '<NULL>') || '|' ||
	          sorted_groups || '/' || total_groups
	   FROM pgcolumnar.sort_status('$1');"
}

physlayout() {
	local d
	d="$(q "SELECT md5(string_agg(stripeid::text || ':' || fileoffset::text || ':' || rowcount::text, ',' ORDER BY stripeid))
	        FROM pgcolumnar.stats('$1');")"
	printf '%s\n' "${d:-NO_LAYOUT}"
}

storage_id() {
	q "SELECT pgcolumnar.get_storage_id('$1');"
}

# Run SQL and return "SQLSTATE|has_col|has_virtual" when it errors, "noerror"
# when it succeeds, or "PROBE_UNREACHABLE" if psql never reached the server.
probe_err() {
	local sql="$1" col="$2" out st errline has_col has_virt
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -At -v VERBOSITY=verbose -v ON_ERROR_STOP=0 \
		-c "$sql" -c "SELECT 'PGC_PROBE_OK';" 2>&1)"
	case "$out" in
		*PGC_PROBE_OK*) ;;
		*) echo "PROBE_UNREACHABLE"; return ;;
	esac
	errline="$(printf '%s\n' "$out" | grep -m1 'ERROR:' || true)"
	if [ -z "$errline" ]; then
		echo "noerror"
		return
	fi
	st="$(printf '%s\n' "$errline" | sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\):.*$/\1/p')"
	[ -n "$st" ] || st="NOSTATE"
	case "$errline" in
		*"\"$col\""*) has_col="yes" ;;
		*) has_col="no" ;;
	esac
	case "$errline" in
		*[Vv]irtual*) has_virt="yes" ;;
		*) has_virt="no" ;;
	esac
	printf '%s|%s|%s\n' "$st" "$has_col" "$has_virt"
}

# --- STORED generated column controls (all supported majors) ----------------
echo "-- stored generated column controls"
psql_run "CREATE TABLE gs (
    a int,
    s bigint GENERATED ALWAYS AS (a * 2) STORED
) USING pgcolumnar WITH (stripe_row_limit = $SR, chunk_group_row_limit = $CG);"
psql_run "INSERT INTO gs (a) SELECT (g * 73) % 2000 FROM generate_series(1, 2000) g;"

st_c="$(probe_err "SELECT pgcolumnar.cluster('gs', 's');" "s")"
check_text "stored generated: cluster accepts stored column and records zorder" \
	"$st_c|$(sort_sig gs)" "noerror|{s}|zorder|2/2"

st_ch="$(probe_err "SELECT pgcolumnar.cluster_hilbert('gs', 'a', 's');" "s")"
check_text "stored generated: cluster_hilbert accepts stored column and records hilbert" \
	"$st_ch|$(sort_sig gs)" "noerror|{a,s}|hilbert|2/2"

rc_z="$(q "SELECT pgcolumnar.recluster('gs', 's');")"
check_text "stored generated: recluster accepts stored column and rewrites groups" \
	"$rc_z|$(sort_sig gs)" "2|{s}|zorder|2/2"

rc_h="$(q "SELECT pgcolumnar.recluster_hilbert('gs', 'a', 's');")"
check_text "stored generated: recluster_hilbert accepts stored column and rewrites groups" \
	"$rc_h|$(sort_sig gs)" "2|{a,s}|hilbert|2/2"

# --- VIRTUAL generated column arms (PostgreSQL 18+) -------------------------
make_gv() {
	local tbl="$1"
	psql_run "CREATE TABLE $tbl (
	    a int,
	    v bigint GENERATED ALWAYS AS (a * 2) VIRTUAL,
	    u bytea GENERATED ALWAYS AS (decode(lpad(to_hex(a), 8, '0'), 'hex')) VIRTUAL
	) USING pgcolumnar WITH (stripe_row_limit = $SR, chunk_group_row_limit = $CG);"
	psql_run "INSERT INTO $tbl (a) SELECT (g * 73) % 2000 FROM generate_series(1, 2000) g;"
}

WANT_REFUSED="22023|yes|yes|same_sid|same_layout|<NULL>|<NULL>|0/2"

probe_virtual_refused() {
	local tbl="$1" sql="$2" col="$3"
	local sid_before lay_before res sid_after lay_after sig_after same_sid same_lay
	make_gv "$tbl"
	sid_before="$(storage_id "$tbl")"
	lay_before="$(physlayout "$tbl")"
	res="$(probe_err "$sql" "$col")"
	sid_after="$(storage_id "$tbl")"
	lay_after="$(physlayout "$tbl")"
	sig_after="$(sort_sig "$tbl")"
	if [ -n "$sid_before" ] && [ "$sid_before" = "$sid_after" ]; then
		same_sid="same_sid"
	else
		same_sid="sid_changed"
	fi
	if [ "$lay_before" != "NO_LAYOUT" ] && [ "$lay_before" = "$lay_after" ]; then
		same_lay="same_layout"
	else
		same_lay="layout_changed"
	fi
	printf '%s|%s|%s|%s\n' "$res" "$same_sid" "$same_lay" "$sig_after"
}

if ! pgc_is_number "${PGC_MAJOR:-}"; then
	pgc_fail "could not read the server major, so the virtual arm cannot be gated" \
		"got [${PGC_MAJOR:-<none>}]"
elif [ "$PGC_MAJOR" -ge 18 ]; then
	echo "-- virtual generated column arms (PG $PGC_MAJOR)"
	make_gv gv_base

	vchunks="$(q "SELECT count(*) FILTER (WHERE column_index IN (1, 2)) || '/' ||
	                     (count(*) FILTER (WHERE column_index = 0) > 0)
	              FROM pgcolumnar.column_chunk
	              WHERE storage_id = pgcolumnar.get_storage_id('gv_base');")"
	check_text "virtual generated: premise no chunk stored for virtual columns" \
		"$vchunks" "0/true"

	check_text "virtual generated: vacuum_sorted control refuses virtual column with 22023" \
		"$(probe_virtual_refused gv_vs "SELECT pgcolumnar.vacuum_sorted('gv_vs', 'v');" v)" \
		"$WANT_REFUSED"

	check_text "virtual generated: cluster refuses virtual column with 22023" \
		"$(probe_virtual_refused gv_c1 "SELECT pgcolumnar.cluster('gv_c1', 'v');" v)" \
		"$WANT_REFUSED"

	check_text "virtual generated: cluster refuses virtual column in second position with 22023" \
		"$(probe_virtual_refused gv_c2 "SELECT pgcolumnar.cluster('gv_c2', 'a', 'v');" v)" \
		"$WANT_REFUSED"

	check_text "virtual generated: cluster_hilbert refuses virtual column with 22023" \
		"$(probe_virtual_refused gv_ch1 "SELECT pgcolumnar.cluster_hilbert('gv_ch1', 'v');" v)" \
		"$WANT_REFUSED"

	check_text "virtual generated: cluster_hilbert refuses virtual column in second position with 22023" \
		"$(probe_virtual_refused gv_ch2 "SELECT pgcolumnar.cluster_hilbert('gv_ch2', 'a', 'v');" v)" \
		"$WANT_REFUSED"

	check_text "virtual generated: recluster refuses virtual column with 22023" \
		"$(probe_virtual_refused gv_r1 "SELECT pgcolumnar.recluster('gv_r1', 'v');" v)" \
		"$WANT_REFUSED"

	check_text "virtual generated: recluster refuses virtual column in second position with 22023" \
		"$(probe_virtual_refused gv_r2 "SELECT pgcolumnar.recluster('gv_r2', 'a', 'v');" v)" \
		"$WANT_REFUSED"

	check_text "virtual generated: recluster_hilbert refuses virtual column with 22023" \
		"$(probe_virtual_refused gv_rh1 "SELECT pgcolumnar.recluster_hilbert('gv_rh1', 'v');" v)" \
		"$WANT_REFUSED"

	check_text "virtual generated: recluster_hilbert refuses virtual column in second position with 22023" \
		"$(probe_virtual_refused gv_rh2 "SELECT pgcolumnar.recluster_hilbert('gv_rh2', 'a', 'v');" v)" \
		"$WANT_REFUSED"

	check_text "virtual generated: unsupported-type virtual column reports 22023 before 0A000" \
		"$(probe_virtual_refused gv_u "SELECT pgcolumnar.cluster('gv_u', 'u');" u)" \
		"$WANT_REFUSED"

	st_ok="$(probe_err "SELECT pgcolumnar.cluster('gv_base', 'a');" "a")"
	mism="$(q "SELECT count(*) FILTER (WHERE v IS DISTINCT FROM a * 2) || '/' || count(*) FROM gv_base;")"
	check_text "virtual generated: non-virtual base column on same table still clusters" \
		"$st_ok|$(sort_sig gv_base)|$mism" "noerror|{a}|zorder|2/2|0/2000"
else
	for _skip_name in \
		"virtual generated: premise no chunk stored for virtual columns" \
		"virtual generated: vacuum_sorted control refuses virtual column with 22023" \
		"virtual generated: cluster refuses virtual column with 22023" \
		"virtual generated: cluster refuses virtual column in second position with 22023" \
		"virtual generated: cluster_hilbert refuses virtual column with 22023" \
		"virtual generated: cluster_hilbert refuses virtual column in second position with 22023" \
		"virtual generated: recluster refuses virtual column with 22023" \
		"virtual generated: recluster refuses virtual column in second position with 22023" \
		"virtual generated: recluster_hilbert refuses virtual column with 22023" \
		"virtual generated: recluster_hilbert refuses virtual column in second position with 22023" \
		"virtual generated: unsupported-type virtual column reports 22023 before 0A000" \
		"virtual generated: non-virtual base column on same table still clusters"
	do
		check_skip "$_skip_name" \
			"SKIP  VIRTUAL generated columns arrived in PostgreSQL 18; this server is $PGC_MAJOR" \
			"needs VIRTUAL generated columns, PG18+"
	done
fi

pgc_summary
