#!/usr/bin/env bash
#
# pgColumnar TTL retention on row groups older than the retention column (#2538).
#
# ALTER TABLE ... ADD COLUMN ts ... DEFAULT <const> changes only the catalog. A
# row group written before it has no column chunk and no zone map for ts, and
# every one of its rows reads as the attribute's missing value. expire() took the
# absent zone map for "nothing is known" and kept such a group forever, however
# old the value was.
#
# The missing value is the group's whole content for that column, so expire()
# compares it to the cutoff. The arms that KEEP a group matter as much as the ones
# that retire one: expire deletes rows.
#
# Usage:  test/ttl_fast_default.sh [PG_CONFIG]
#
# Written fresh for pgColumnar.

set -uo pipefail

. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

pgc_setup "${1:-/usr/local/pg18/bin/pg_config}"

SR=1000

# One group of 1000 rows, then the ADD COLUMN given, then a one-day retention.
make_old() {
	psql_run "CREATE TABLE $1 (id int) USING pgcolumnar WITH (stripe_row_limit = $SR);"
	psql_run "INSERT INTO $1 SELECT g FROM generate_series(1, 1000) g;"
	psql_run "ALTER TABLE $1 ADD COLUMN ts $2;"
	psql_run "SELECT pgcolumnar.set_options('$1', ttl_column => 'ts', ttl_interval => '1 day');"
}

# "<groups retired>|<rows left>"
expire_and_count() {
	local n
	n="$(q "SELECT pgcolumnar.expire('$1');")"
	printf '%s|%s\n' "$n" "$(q "SELECT count(*) FROM $1;")"
}

# "<groups>|<groups with a chunk for ts>|<groups with a zone map for ts>"
stored_for_ts() {
	q "SELECT (SELECT count(*) FROM pgcolumnar.row_group
	           WHERE storage_id = pgcolumnar.get_storage_id('$1'))
	          || '|' ||
	          (SELECT count(DISTINCT group_number) FROM pgcolumnar.column_chunk
	           WHERE storage_id = pgcolumnar.get_storage_id('$1') AND column_index = 1)
	          || '|' ||
	          (SELECT count(DISTINCT group_number) FROM pgcolumnar.zone_map
	           WHERE storage_id = pgcolumnar.get_storage_id('$1') AND column_index = 1);"
}

# --- an expired default retires the group -----------------------------------
echo "-- expired missing value"
make_old fd_tz "timestamptz NOT NULL DEFAULT '2020-01-01 00:00:00+00'"
check_text "premise: the old group stores no chunk and no zone map for the added column" \
	"$(stored_for_ts fd_tz)" "1|0|0"
check_text "premise: every row of the old group reads as past the retention" \
	"$(q "SELECT count(*) FROM fd_tz WHERE ts < now() - interval '1 day';")" "1000"
check_text "expire retires a group whose timestamptz missing value has expired" \
	"$(expire_and_count fd_tz)" "1|0"

make_old fd_ts "timestamp NOT NULL DEFAULT '2020-01-01 00:00:00'"
check_text "expire retires a group whose timestamp missing value has expired" \
	"$(expire_and_count fd_ts)" "1|0"

make_old fd_date "date NOT NULL DEFAULT '2020-01-01'"
check_text "expire retires a group whose date missing value has expired" \
	"$(expire_and_count fd_date)" "1|0"

# --- what must be kept ------------------------------------------------------
echo "-- kept groups"
make_old fd_now "timestamptz NOT NULL DEFAULT now()"
check_text "expire keeps a group whose missing value is inside the retention" \
	"$(expire_and_count fd_now)" "0|1000"

make_old fd_null "timestamptz"
check_text "expire keeps a group whose missing value is NULL" \
	"$(expire_and_count fd_null)" "0|1000"

# A group written after the ADD COLUMN has a chunk. Without its zone map nothing
# is known about its rows, and the missing value does not describe them.
make_old fd_nozm "timestamptz NOT NULL DEFAULT '2020-01-01 00:00:00+00'"
psql_run "INSERT INTO fd_nozm SELECT g, now() FROM generate_series(1001, 2000) g;"
psql_run "DELETE FROM pgcolumnar.zone_map
          WHERE storage_id = pgcolumnar.get_storage_id('fd_nozm') AND column_index = 1;"
check_text "premise: the newer group has a chunk and no zone map" \
	"$(stored_for_ts fd_nozm)" "2|1|0"
check_text "expire keeps a group that stores the column but has no zone map for it" \
	"$(expire_and_count fd_nozm)" "1|1000"

# --- old and new groups together --------------------------------------------
echo "-- mixed groups"
make_old fd_mix "timestamptz NOT NULL DEFAULT '2020-01-01 00:00:00+00'"
psql_run "INSERT INTO fd_mix SELECT g, now() FROM generate_series(1001, 2000) g;"
check_text "expire retires the old group when every stored value is inside the retention" \
	"$(expire_and_count fd_mix)|$(q "SELECT min(id) FROM fd_mix;")" "1|1000|1001"

make_old fd_mix2 "timestamptz NOT NULL DEFAULT now()"
psql_run "INSERT INTO fd_mix2 SELECT g, now() - interval '10 days' FROM generate_series(1001, 2000) g;"
check_text "expire retires an aged newer group and keeps an old group inside the retention" \
	"$(expire_and_count fd_mix2)|$(q "SELECT max(id) FROM fd_mix2;")" "1|1000|1000"

make_old fd_upd "timestamptz NOT NULL DEFAULT '2020-01-01 00:00:00+00'"
psql_run "UPDATE fd_upd SET ts = now() WHERE id = 7;"
check_text "a row updated to a value inside the retention survives its old group" \
	"$(expire_and_count fd_upd)|$(q "SELECT min(id) FROM fd_upd;")" "1|1|7"

# --- a default changed after the ADD COLUMN ---------------------------------
echo "-- default changed later"
make_old fd_set "timestamptz NOT NULL DEFAULT '2020-01-01 00:00:00+00'"
psql_run "ALTER TABLE fd_set ALTER COLUMN ts SET DEFAULT now();"
check_text "a later SET DEFAULT inside the retention does not keep the expired old group" \
	"$(expire_and_count fd_set)" "1|0"

make_old fd_set2 "timestamptz NOT NULL DEFAULT now()"
psql_run "ALTER TABLE fd_set2 ALTER COLUMN ts SET DEFAULT '2020-01-01 00:00:00+00';"
check_text "a later SET DEFAULT past the retention does not retire the old group" \
	"$(expire_and_count fd_set2)" "0|1000"

make_old fd_drop "timestamptz NOT NULL DEFAULT '2020-01-01 00:00:00+00'"
psql_run "ALTER TABLE fd_drop ALTER COLUMN ts DROP DEFAULT;"
check_text "a later DROP DEFAULT does not keep the expired old group" \
	"$(expire_and_count fd_drop)" "1|0"

pgc_summary
