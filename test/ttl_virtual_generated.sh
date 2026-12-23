#!/usr/bin/env bash
#
# pgColumnar TTL retention refusal on PG 18+ VIRTUAL generated columns (#2531).
#
# A VIRTUAL generated column (attgenerated = 'v', PG 18+) stores no column chunk
# and no zone map, so pgcolumnar.expire() could never evaluate retention on it
# and would silently return 0 groups retired forever. Both set_options()
# (including CREATE TABLE ... WITH, ALTER TABLE ... SET and partitioned parents)
# and pgcolumnar.expire() (for any pre-existing catalog row) must refuse a
# virtual generated ttl_column with SQLSTATE 22023, before expire()'s time-type
# check (42804). STORED generated columns (all majors) and non-virtual timestamp
# columns on the same table must continue to expire aged groups normally.
#
# Usage:  test/ttl_virtual_generated.sh [PG_CONFIG]
#
# Written fresh for pgColumnar.

set -uo pipefail

. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

pgc_setup "${1:-/usr/local/pg18/bin/pg_config}"

SR=1000

ttl_opt() {
	q "SELECT coalesce(ttl_column::text, '<NULL>') || '|' ||
	          coalesce(ttl_interval::text, '<NULL>')
	   FROM pgcolumnar.options
	   WHERE regclass = '$1'::regclass;"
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
psql_run "CREATE TABLE ts_stored (
    id int,
    base_ts timestamptz,
    sts timestamptz GENERATED ALWAYS AS (base_ts) STORED
) USING pgcolumnar WITH (stripe_row_limit = $SR);"
psql_run "INSERT INTO ts_stored (id, base_ts)
          SELECT g, now() - interval '10 days' FROM generate_series(1, 2000) g;"
psql_run "INSERT INTO ts_stored (id, base_ts)
          SELECT g, now() FROM generate_series(2001, 3000) g;"

st_set="$(probe_err "SELECT pgcolumnar.set_options('ts_stored', ttl_column => 'sts', ttl_interval => '1 day');" "sts")"
ret_s="$(q "SELECT pgcolumnar.expire('ts_stored');")"
rem_s="$(q "SELECT count(*) FROM ts_stored;")"
check_text "stored generated: set_options accepts stored ttl_column and expire retires expired groups" \
	"$st_set|$ret_s|$rem_s" "noerror|2|1000"

st_with="$(probe_err "CREATE TABLE ts_with (
    id int,
    base_ts timestamptz,
    sts timestamptz GENERATED ALWAYS AS (base_ts) STORED
) USING pgcolumnar WITH (stripe_row_limit = $SR, ttl_column = 'sts', ttl_interval = '1 day');" "sts")"
psql_run "INSERT INTO ts_with (id, base_ts)
          SELECT g, now() - interval '10 days' FROM generate_series(1, 2000) g;"
ret_w="$(q "SELECT pgcolumnar.expire('ts_with');")"
rem_w="$(q "SELECT count(*) FROM ts_with;")"
check_text "stored generated: CREATE TABLE WITH accepts stored ttl_column and expire retires expired groups" \
	"$st_with|$ret_w|$rem_w" "noerror|2|0"

psql_run "CREATE TABLE ts_alt (
    id int,
    base_ts timestamptz,
    sts timestamptz GENERATED ALWAYS AS (base_ts) STORED
) USING pgcolumnar WITH (stripe_row_limit = $SR);"
st_alt="$(probe_err "ALTER TABLE ts_alt SET (ttl_column = 'sts', ttl_interval = '1 day');" "sts")"
check_text "stored generated: ALTER TABLE SET accepts stored ttl_column" \
	"$st_alt|$(ttl_opt ts_alt)" "noerror|sts|1 day"

# --- VIRTUAL generated column arms (PostgreSQL 18+) -------------------------
make_tv() {
	local tbl="$1"
	psql_run "CREATE TABLE $tbl (
	    id int,
	    base_ts timestamptz,
	    vts timestamptz GENERATED ALWAYS AS (base_ts) VIRTUAL,
	    vdt date GENERATED ALWAYS AS ((base_ts AT TIME ZONE 'UTC')::date) VIRTUAL,
	    vint int GENERATED ALWAYS AS (id * 2) VIRTUAL
	) USING pgcolumnar WITH (stripe_row_limit = $SR);"
	psql_run "INSERT INTO $tbl (id, base_ts)
	          SELECT g, now() - interval '10 days' FROM generate_series(1, 2000) g;"
}

seed_stale_ttl() {
	local tbl="$1" col="$2"
	make_tv "$tbl"
	psql_run "UPDATE pgcolumnar.options SET ttl_column = '$col', ttl_interval = '1 day'
	          WHERE regclass = '$tbl'::regclass;"
}

if ! pgc_is_number "${PGC_MAJOR:-}"; then
	pgc_fail "could not read the server major, so the virtual arm cannot be gated" \
		"got [${PGC_MAJOR:-<none>}]"
elif [ "$PGC_MAJOR" -ge 18 ]; then
	echo "-- virtual generated column arms (PG $PGC_MAJOR)"
	make_tv tv

	vmeta="$(q "SELECT (SELECT count(*) FILTER (WHERE column_index IN (2, 3, 4)) || '/' ||
	                           (count(*) FILTER (WHERE column_index = 1) > 0)
	                    FROM pgcolumnar.column_chunk
	                    WHERE storage_id = pgcolumnar.get_storage_id('tv'))
	                   || '|' ||
	                   (SELECT count(*)
	                    FROM pgcolumnar.zone_map
	                    WHERE storage_id = pgcolumnar.get_storage_id('tv')
	                      AND column_index IN (2, 3, 4));")"
	check_text "virtual generated: premise no chunk or zone_map stored for virtual ttl columns" \
		"$vmeta" "0/true|0"

	r_vts="$(probe_err "SELECT pgcolumnar.set_options('tv', ttl_column => 'vts', ttl_interval => '1 day');" "vts")"
	check_text "virtual generated: set_options refuses virtual timestamptz ttl_column with 22023" \
		"$r_vts|$(ttl_opt tv)" "22023|yes|yes|<NULL>|<NULL>"

	r_vdt="$(probe_err "SELECT pgcolumnar.set_options('tv', ttl_column => 'vdt', ttl_interval => '1 day');" "vdt")"
	check_text "virtual generated: set_options refuses virtual date ttl_column with 22023" \
		"$r_vdt|$(ttl_opt tv)" "22023|yes|yes|<NULL>|<NULL>"

	r_vint="$(probe_err "SELECT pgcolumnar.set_options('tv', ttl_column => 'vint', ttl_interval => '1 day');" "vint")"
	check_text "virtual generated: set_options refuses non-time virtual ttl_column with 22023" \
		"$r_vint|$(ttl_opt tv)" "22023|yes|yes|<NULL>|<NULL>"

	r_with="$(probe_err "CREATE TABLE tv_with (
	    id int,
	    base_ts timestamptz,
	    vts timestamptz GENERATED ALWAYS AS (base_ts) VIRTUAL
	) USING pgcolumnar WITH (ttl_column = 'vts', ttl_interval = '1 day');" "vts")"
	w_gone="$(q "SELECT CASE WHEN to_regclass('tv_with') IS NULL THEN 'absent' ELSE 'exists' END;")"
	check_text "virtual generated: CREATE TABLE WITH refuses virtual ttl_column with 22023" \
		"$r_with|$w_gone" "22023|yes|yes|absent"

	r_alt="$(probe_err "ALTER TABLE tv SET (ttl_column = 'vts', ttl_interval = '1 day');" "vts")"
	check_text "virtual generated: ALTER TABLE SET refuses virtual ttl_column with 22023" \
		"$r_alt|$(ttl_opt tv)" "22023|yes|yes|<NULL>|<NULL>"

	r_part="$(probe_err "CREATE TABLE tv_part (
	    id int,
	    base_ts timestamptz,
	    vts timestamptz GENERATED ALWAYS AS (base_ts) VIRTUAL
	) PARTITION BY RANGE (id) USING pgcolumnar WITH (ttl_column = 'vts', ttl_interval = '1 day');" "vts")"
	p_gone="$(q "SELECT CASE WHEN to_regclass('tv_part') IS NULL THEN 'absent' ELSE 'exists' END;")"
	check_text "virtual generated: partitioned parent WITH refuses virtual ttl_column with 22023" \
		"$r_part|$p_gone" "22023|yes|yes|absent"

	seed_stale_ttl tv_stale vts
	r_ex_vts="$(probe_err "SELECT pgcolumnar.expire('tv_stale');" "vts")"
	check_text "virtual generated: expire refuses pre-existing virtual timestamptz ttl_column with 22023" \
		"$r_ex_vts|$(q "SELECT count(*) FROM tv_stale;")" "22023|yes|yes|2000"

	seed_stale_ttl tv_stale_dt vdt
	r_ex_vdt="$(probe_err "SELECT pgcolumnar.expire('tv_stale_dt');" "vdt")"
	check_text "virtual generated: expire refuses pre-existing virtual date ttl_column with 22023" \
		"$r_ex_vdt|$(q "SELECT count(*) FROM tv_stale_dt;")" "22023|yes|yes|2000"

	seed_stale_ttl tv_stale_int vint
	r_ex_vint="$(probe_err "SELECT pgcolumnar.expire('tv_stale_int');" "vint")"
	check_text "virtual generated: expire refuses non-time virtual ttl_column with 22023 before 42804" \
		"$r_ex_vint|$(q "SELECT count(*) FROM tv_stale_int;")" "22023|yes|yes|2000"

	st_ok="$(probe_err "SELECT pgcolumnar.set_options('tv', ttl_column => 'base_ts', ttl_interval => '1 day');" "base_ts")"
	ret_ok="$(q "SELECT pgcolumnar.expire('tv');")"
	rem_ok="$(q "SELECT count(*) FROM tv;")"
	check_text "virtual generated: non-virtual timestamp column on same table still expires" \
		"$st_ok|$ret_ok|$rem_ok" "noerror|2|0"
else
	for _skip_name in \
		"virtual generated: premise no chunk or zone_map stored for virtual ttl columns" \
		"virtual generated: set_options refuses virtual timestamptz ttl_column with 22023" \
		"virtual generated: set_options refuses virtual date ttl_column with 22023" \
		"virtual generated: set_options refuses non-time virtual ttl_column with 22023" \
		"virtual generated: CREATE TABLE WITH refuses virtual ttl_column with 22023" \
		"virtual generated: ALTER TABLE SET refuses virtual ttl_column with 22023" \
		"virtual generated: partitioned parent WITH refuses virtual ttl_column with 22023" \
		"virtual generated: expire refuses pre-existing virtual timestamptz ttl_column with 22023" \
		"virtual generated: expire refuses pre-existing virtual date ttl_column with 22023" \
		"virtual generated: expire refuses non-time virtual ttl_column with 22023 before 42804" \
		"virtual generated: non-virtual timestamp column on same table still expires"
	do
		check_skip "$_skip_name" \
			"SKIP  VIRTUAL generated columns arrived in PostgreSQL 18; this server is $PGC_MAJOR" \
			"needs VIRTUAL generated columns, PG18+"
	done
fi

pgc_summary
