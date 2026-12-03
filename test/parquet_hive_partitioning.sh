#!/usr/bin/env bash
#
# pgColumnar: Hive-style partition columns are inferred from the path (#2107), for
# read_parquet and for the Parquet foreign table.
#
# A tree written as year=2024/region=eu/d=2024-03-01/part-0.parquet carries three
# column values in its directory names, and the files themselves hold only the
# other columns. Before #2107 the foreign table read those values only when the
# partition_columns option named every one, and read_parquet could not read them
# at all: a declared `region` failed as a column the file lacks.
#
# The contract this suite pins:
#
#   - hive_partitioning is opt-in: read_parquet(path, hive_partitioning => true)
#     and the foreign table option hive_partitioning 'true'. Off (the default), a
#     declared partition column is refused as before, and the refusal now says the
#     column is a Hive key of the path and names the option.
#   - On, a declared column is a partition column when its name is a key=value
#     directory component below the path's root (the part before any glob
#     character). Its value is percent-decoded, __HIVE_DEFAULT_PARTITION__ is
#     NULL, and the text is cast to the declared type; a bad cast names the file.
#   - Every file must carry every partition key; a file missing one is refused
#     naming it. A file column with a partition key's name is refused (42702),
#     never silently preferred. A declared column that is neither in the file nor
#     a key gets the reader's existing column error.
#   - On the foreign table, a predicate on an inferred column prunes whole files
#     before they are opened, counted by EXPLAIN's Files and Files Pruned.
#   - Under #2109's binding (match_by name, the default, name_ci or position, on
#     read_parquet(path, match_by, hive_partitioning) and the foreign table) a
#     partition column has no file column and every binding skips it. Under
#     name_ci a file column whose name differs from a key only in case clashes.
#
# Every md5 below is checked against pyarrow's own dataset read of the same tree
# (pyarrow.dataset with partitioning="hive"), which never went through this reader.
# The object-store arms read the same tree through the local SigV4 fixture server
# (test/objstore_http_server.py).
#
# Usage:  test/parquet_hive_partitioning.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is
# test/pytest/test_parquet_hive_partitioning.py, with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
export PGC_EXTRA_CONF="pgcolumnar.objstore_allowed_endpoints='127.0.0.1'"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

python3 -c 'import pyarrow.dataset' 2>/dev/null \
	|| pgc_skip pyarrow "pyarrow is required to write the Hive trees"

W="$PGC_WORKDIR/hive"
BUCKET="pgc-bucket"
mkdir -p "$W"
chmod 777 "$W"

# ---- the trees ---------------------------------------------------------------
# t/: 480 rows over 16 files, three levels year (int) / region (text) / d (date).
#     region takes "us/west" (written us%2Fwest), "a b%c" (a%20b%25c) and NULL
#     (__HIVE_DEFAULT_PARTITION__). The writer prints pyarrow's md5 of the rows.
# bad/: year=20x4 does not cast to int.       col/: the file also holds region.
# mix/: one file lacks the region= level.      top/region=zz/sub/: a key above a glob.
# ci/: the file's columns are "ID" and "Amount". cicol/: the file also holds "Region".
python3 - "$W" "$W/$BUCKET" > "$W/expect.txt" <<'PY'
import datetime, hashlib, os, shutil, sys
import pyarrow as pa, pyarrow.dataset as ds, pyarrow.parquet as pq
W, B = sys.argv[1], sys.argv[2]
n = 480
regions = ["eu", "us/west", "a b%c", None]
t = pa.table({
    "id": pa.array(range(n), pa.int64()),
    "amount": pa.array([(i * 7) % 13 for i in range(n)], pa.int32()),
    "year": pa.array([2023 + i % 2 for i in range(n)], pa.int32()),
    "region": pa.array([regions[(i // 2) % 4] for i in range(n)], pa.string()),
    "d": pa.array([datetime.date(2024, 3, 1 + (i // 8) % 2) for i in range(n)], pa.date32()),
})
ds.write_dataset(t, os.path.join(W, "t"), format="parquet",
                 partitioning=["year", "region", "d"], partitioning_flavor="hive")
back = ds.dataset(os.path.join(W, "t"), format="parquet", partitioning="hive").to_table()
def md5(rows):
    rows = sorted(rows, key=lambda r: r["id"])
    s = "\n".join("%d|%d|%d|%s|%s" % (r["id"], r["amount"], r["year"],
                  "NULL" if r["region"] is None else r["region"], r["d"]) for r in rows)
    return hashlib.md5(s.encode()).hexdigest()
rows = back.to_pylist()
print("all", md5(rows))
print("y2023", md5([r for r in rows if r["year"] == 2023]))
print("nullregion", md5([r for r in rows if r["region"] is None]))
def one(path, cols):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.table(cols), path)
ids = lambda a, b: {"id": pa.array(range(a, b), pa.int64())}
one(os.path.join(W, "bad/year=2024/a.parquet"), ids(0, 3))
one(os.path.join(W, "bad/year=20x4/b.parquet"), ids(3, 6))
one(os.path.join(W, "col/region=eu/a.parquet"),
    {"id": pa.array([1, 2], pa.int64()), "region": pa.array(["us", "us"])})
one(os.path.join(W, "mix/year=2024/region=eu/a.parquet"), ids(0, 3))
one(os.path.join(W, "mix/year=2024/b.parquet"), ids(3, 6))
one(os.path.join(W, "top/region=zz/sub/a.parquet"), ids(0, 3))
one(os.path.join(W, "ci/year=2024/region=eu/a.parquet"),
    {"ID": pa.array([10, 11, 12], pa.int64()), "Amount": pa.array([5, 6, 7], pa.int32())})
one(os.path.join(W, "cicol/region=eu/a.parquet"),
    {"id": pa.array([1, 2], pa.int64()), "Region": pa.array(["us", "us"])})
shutil.copytree(os.path.join(W, "t"), os.path.join(B, "t"))
PY
for _d in "$W" "$W"/*; do [ -d "$_d" ] && chmod -R a+rwX "$_d"; done
T="$W/t"
GLOB="$T/*/*/*/*.parquet"
expect() { awk -v k="$1" '$1 == k { print $2 }' "$W/expect.txt"; }

check "premise: pyarrow wrote 16 files three directory levels deep" \
	"$(find "$T" -mindepth 4 -name '*.parquet' | wc -l | tr -d ' ')" "16"
check "premise: the tree holds an encoded value and the null marker" \
	"$(ls "$T/year=2023" | LC_ALL=C sort | tr '\n' ' ')" \
	"region=__HIVE_DEFAULT_PARTITION__ region=a%20b%25c region=eu region=us%2Fwest "
check "premise: the files themselves hold only id and amount" \
	"$(q "SELECT string_agg(column_name, ',') FROM pgcolumnar.parquet_schema('$T/year=2023/region=eu/d=2024-03-01/part-0.parquet')")" \
	"id,amount"
check "premise: pyarrow's dataset read gave an md5 for the whole tree" \
	"$(expect all | grep -cE '^[0-9a-f]{32}$')" "1"

psql_run "CREATE FUNCTION pgc_err(q text) RETURNS text LANGUAGE plpgsql AS \$\$
          DECLARE st text; m text; c text;
          BEGIN EXECUTE q; RETURN 'NO ERROR';
          EXCEPTION WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS st = RETURNED_SQLSTATE, m = MESSAGE_TEXT,
                                    c = PG_EXCEPTION_CONTEXT;
            RETURN st || ' | ' || m || ' | ' || replace(c, E'\n', ' / ');
          END \$\$;"
err() { q "SELECT pgc_err(\$q\$$1\$q\$);"; }
sqlstate() { local e; e="$(err "$1")"; echo "${e%% | *}"; }
# has TEXT NEEDLE -> "yes" when NEEDLE is in TEXT, else the text itself
has() { if grep -qF -- "$2" <<<"$1"; then echo yes; else echo "${1:-<empty>}"; fi; }
# refused STATE... : "refused" when the reading's SQLSTATE is one of STATE, else the error
refused() { local e st; e="$(err "$1")"; shift; st="${e%% | *}"
	for s in "$@"; do [ "$st" = "$s" ] && { echo refused; return; }; done; echo "$e"; }

COLS="id bigint, amount int, year int, region text, d date"
MD5="md5(string_agg(format('%s|%s|%s|%s|%s', id, amount, year, coalesce(region, 'NULL'),
	to_char(d, 'YYYY-MM-DD')), E'\n' ORDER BY id))"
RPH="pgcolumnar.read_parquet('$GLOB', hive_partitioning => true) AS t($COLS)"

# ---- read_parquet ------------------------------------------------------------
check "read_parquet over a hive glob with hive_partitioning => true matches pyarrow's dataset read" \
	"$(q "SELECT $MD5 FROM $RPH")" "$(expect all)"
check "read_parquet over the tree's directory reads the same rows" \
	"$(q "SELECT $MD5 FROM pgcolumnar.read_parquet('$T', hive_partitioning => true) AS t($COLS)")" \
	"$(expect all)"
check "an int partition column is typed: year = 2023 counts 240 rows" \
	"$(q "SELECT count(*) FROM $RPH WHERE year = 2023")" "240"
check "a date partition column compares as a date" \
	"$(q "SELECT count(*) FROM $RPH WHERE d = DATE '2024-03-02'")" "240"
check "a percent-encoded value reads decoded: us%2Fwest is us/west, a%20b%25c is a b%c" \
	"$(q "SELECT string_agg(DISTINCT region, ',' ORDER BY region) FROM $RPH WHERE region IS NOT NULL")" \
	"a b%c,eu,us/west"
check "__HIVE_DEFAULT_PARTITION__ reads as NULL, not as text" \
	"$(q "SELECT count(*) FILTER (WHERE region IS NULL) || ' ' || count(*) FILTER (WHERE region LIKE '\\_\\_HIVE%') FROM $RPH")" \
	"120 0"
check "nested levels: each row's year, region and d come from its own directories" \
	"$(q "SELECT year || ' ' || region || ' ' || d FROM $RPH WHERE id = 11")" "2024 us/west 2024-03-02"
check "the partition columns may sit anywhere in the column list" \
	"$(q "SELECT $MD5 FROM pgcolumnar.read_parquet('$GLOB', hive_partitioning => true)
	      AS t(d date, id bigint, region text, amount int, year int)")" "$(expect all)"
check "hive_partitioning => false reads as the one-argument form" \
	"$(pgc_set_hash "SELECT * FROM pgcolumnar.read_parquet('$GLOB', hive_partitioning => false) AS t(id bigint, amount int)")" \
	"$(pgc_set_hash "SELECT * FROM pgcolumnar.read_parquet('$GLOB') AS t(id bigint, amount int)")"

# Off is the default: the declared partition column is refused as it was before
# #2107 (42804 by position; #2109's by-name binding says 42703), and the refusal
# now points at the option.
check "without hive_partitioning a partition column is still refused" \
	"$(refused "SELECT count(*) FROM pgcolumnar.read_parquet('$GLOB') AS t($COLS)" 42804 42703)" "refused"
check "the refusal says region is a Hive key of the path and names hive_partitioning" \
	"$(has "$(err "SELECT count(*) FROM pgcolumnar.read_parquet('$GLOB') AS t(id bigint, amount int, region text)")" \
		'"region" is a Hive partition key in the path; read it with hive_partitioning => true')" "yes"

# ---- what the tree may not do -----------------------------------------------
check "a partition value that does not cast raises the type's own error (22P02)" \
	"$(sqlstate "SELECT count(*) FROM pgcolumnar.read_parquet('$W/bad', hive_partitioning => true) AS t(id bigint, year int)")" \
	"22P02"
check "the bad-cast error names the file and the column" \
	"$(has "$(err "SELECT count(*) FROM pgcolumnar.read_parquet('$W/bad', hive_partitioning => true) AS t(id bigint, year int)")" \
		"partition column \"year\" value \"20x4\" in file \"$W/bad/year=20x4/b.parquet\"")" "yes"
check "a file column named like a partition key is refused (42702)" \
	"$(sqlstate "SELECT count(*) FROM pgcolumnar.read_parquet('$W/col', hive_partitioning => true) AS t(id bigint, region text)")" \
	"42702"
check "the name-collision error names the column and the file" \
	"$(has "$(err "SELECT count(*) FROM pgcolumnar.read_parquet('$W/col', hive_partitioning => true) AS t(id bigint, region text)")" \
		"column \"region\" is both a Hive partition key and a column of Parquet file \"$W/col/region=eu/a.parquet\"")" "yes"
check "a file missing a partition level the others carry is refused naming it" \
	"$(has "$(err "SELECT count(*) FROM pgcolumnar.read_parquet('$W/mix', hive_partitioning => true) AS t(id bigint, year int, region text)")" \
		"HV004 | file \"$W/mix/year=2024/b.parquet\" has no \"region=\" directory component")" "yes"
check "a declared column neither in the file nor a partition key gets the existing error" \
	"$(refused "SELECT count(*) FROM pgcolumnar.read_parquet('$GLOB', hive_partitioning => true)
	            AS t($COLS, nosuch int)" 42804 42703)" "refused"
check "a key=value component above the glob's root is not a partition value" \
	"$(refused "SELECT count(*) FROM pgcolumnar.read_parquet('$W/top/region=zz/sub/*.parquet', hive_partitioning => true)
	            AS t(id bigint, region text)" 42804 42703)" "refused"
check "a key=value component above a glob's root is not a partition value when the root has a backslash escape" \
	"$(refused "SELECT count(*) FROM pgcolumnar.read_parquet('$W/top/region=zz/s\\ub/*.parquet', hive_partitioning => true)
	            AS t(id bigint, region text)" 42804 42703)" "refused"

# ---- the foreign table -------------------------------------------------------
psql_run "CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet;"
psql_run "CREATE FOREIGN TABLE hv ($COLS) SERVER pq OPTIONS (path '$T', hive_partitioning 'true');"
psql_run "CREATE FOREIGN TABLE hvg ($COLS) SERVER pq OPTIONS (path '$GLOB', hive_partitioning 'true');"
psql_run "CREATE FOREIGN TABLE hvoff (id bigint, amount int) SERVER pq OPTIONS (path '$T', hive_partitioning 'false');"
psql_run "CREATE FOREIGN TABLE hvnone ($COLS) SERVER pq OPTIONS (path '$T');"

check "a foreign table with hive_partitioning 'true' matches pyarrow's dataset read" \
	"$(q "SELECT $MD5 FROM hv")" "$(expect all)"
check "a foreign table over the glob reads the same rows" \
	"$(q "SELECT $MD5 FROM hvg")" "$(expect all)"
check "hive_partitioning 'false' reads the file columns as with no option" \
	"$(q "SELECT count(*) || ' ' || sum(id) FROM hvoff")" "480 114960"
check "a foreign table without the option still refuses the partition column" \
	"$(refused "SELECT count(*) FROM hvnone" 42804 42703)" "refused"
check "hive_partitioning takes a boolean (HV024)" \
	"$(sqlstate "CREATE FOREIGN TABLE hvbad (id bigint) SERVER pq OPTIONS (path '$T', hive_partitioning 'maybe')")" \
	"HV024"
check "hive_partitioning with partition_columns is refused (HV021)" \
	"$(sqlstate "CREATE FOREIGN TABLE hvboth ($COLS) SERVER pq OPTIONS (path '$T', hive_partitioning 'true', partition_columns 'year')")" \
	"HV021"

# ---- pruning on the inferred columns ----------------------------------------
explain() { q "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*) FROM ${2:-hv} WHERE $1"; }
# counter WHERE NAME -> EXPLAIN's NAME, or "no reading" when the plan has no Files
# line; Files Pruned prints only above 0, so its absence is 0 only after a Files line
counter() {
	local out n; out="$(explain "$1" "${3:-hv}")"
	grep -qE '^\s*Files:' <<<"$out" || { echo "no reading (no Files line)"; return; }
	n="$(grep -E "^\s*$2:" <<<"$out" | grep -oE '[0-9]+' | head -1)"
	echo "${n:-0}"
}
check "with no partition predicate every file opens (Files 16, Files Pruned 0)" \
	"$(counter "amount >= 0" Files) $(counter "amount >= 0" 'Files Pruned')" "16 0"
check "a point predicate year = 2023 opens only the 8 matching files" \
	"$(counter "year = 2023" Files) $(counter "year = 2023" 'Files Pruned')" "8 8"
check "the pruned scan returns exactly pyarrow's year = 2023 rows" \
	"$(q "SELECT $MD5 FROM hv WHERE year = 2023")" "$(expect y2023)"
check "a three-column point predicate opens one file" \
	"$(counter "year = 2024 AND region = 'us/west' AND d = DATE '2024-03-02'" Files)" "1"
check "an IN list on the decoded value prunes to its 8 files" \
	"$(counter "region IN ('eu', 'us/west')" Files)" "8"
check "a range on the date column prunes to its 8 files" \
	"$(counter "d > DATE '2024-03-01'" Files)" "8"
check "region IS NULL opens only the 4 default-partition files" \
	"$(counter "region IS NULL" Files)" "4"
check "and returns exactly pyarrow's NULL-region rows" \
	"$(q "SELECT $MD5 FROM hv WHERE region IS NULL")" "$(expect nullregion)"

# ---- with #2109's binding ---------------------------------------------------
# read_parquet and the foreign table bind the column list by name by default
# (#2109). A partition column has no file column, so every binding must skip it:
# by name it is never refused as missing, and by position it does not count among
# the leaf columns. A file column named like a key still clashes, and under
# name_ci a name that differs only in case clashes too, since the key's column
# would bind it.
check "hive_partitioning under name binding reads a column list in another order than the file" \
	"$(q "SELECT $MD5 FROM pgcolumnar.read_parquet('$GLOB', hive_partitioning => true)
	      AS t(amount int, region text, id bigint, d date, year int)")" "$(expect all)"
check "match_by name_ci with hive_partitioning binds file columns that differ in case" \
	"$(q "SELECT sum(id) || ' ' || sum(amount) || ' ' || min(year) || ' ' || min(region)
	      FROM pgcolumnar.read_parquet('$W/ci', match_by => 'name_ci', hive_partitioning => true)
	      AS t(amount int, region text, id bigint, year int)")" "33 18 2024 eu"
check "match_by position with hive_partitioning leaves the partition columns out of the positional count" \
	"$(q "SELECT $MD5 FROM (SELECT k AS id, v AS amount, year, region, d
	      FROM pgcolumnar.read_parquet('$GLOB', match_by => 'position', hive_partitioning => true)
	      AS t(year int, k bigint, region text, v int, d date)) s")" "$(expect all)"
check "under name binding a file column Region does not clash with the key region" \
	"$(q "SELECT string_agg(id || ' ' || region, ',' ORDER BY id)
	      FROM pgcolumnar.read_parquet('$W/cicol', hive_partitioning => true) AS t(id bigint, region text)")" \
	"1 eu,2 eu"
check "match_by name_ci refuses a file column Region named like the key region (42702)" \
	"$(sqlstate "SELECT count(*) FROM pgcolumnar.read_parquet('$W/cicol', match_by => 'name_ci', hive_partitioning => true)
	             AS t(id bigint, region text)")" "42702"
check "under name binding a file column named like a key is refused even as the only declared column (42702)" \
	"$(sqlstate "SELECT count(*) FROM pgcolumnar.read_parquet('$W/col', hive_partitioning => true) AS t(region text)")" \
	"42702"
psql_run "CREATE FOREIGN TABLE hvord (amount int, year int, id bigint, d date, region text)
          SERVER pq OPTIONS (path '$T', hive_partitioning 'true');"
psql_run "CREATE FOREIGN TABLE hvci (amount int, region text, id bigint, year int)
          SERVER pq OPTIONS (path '$W/ci', match_by 'name_ci', hive_partitioning 'true');"
psql_run "CREATE FOREIGN TABLE hvpos (year int, k bigint, region text, v int, d date)
          SERVER pq OPTIONS (path '$T', match_by 'position', hive_partitioning 'true');"
psql_run "CREATE FOREIGN TABLE hvcol (region text, id bigint)
          SERVER pq OPTIONS (path '$W/col', hive_partitioning 'true');"
check "a foreign table with hive_partitioning binds a column list in another order than the file by name" \
	"$(q "SELECT $MD5 FROM hvord")" "$(expect all)"
check "a foreign table with match_by 'name_ci' and hive_partitioning 'true' reads both" \
	"$(q "SELECT sum(id) || ' ' || sum(amount) || ' ' || min(year) || ' ' || min(region) FROM hvci")" \
	"33 18 2024 eu"
check "a foreign table with match_by 'position' and hive_partitioning 'true' binds the file columns by position" \
	"$(q "SELECT $MD5 FROM (SELECT k AS id, v AS amount, year, region, d FROM hvpos) s")" "$(expect all)"
check "a foreign table with hive_partitioning refuses a file column named like a key under name binding (42702)" \
	"$(sqlstate "SELECT count(*) FROM hvcol")" "42702"

# ---- the same tree in object storage -----------------------------------------
S3_PORT="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
AKID="PGCTESTKEYID"; SECRET="pgctest-secret-shhh"; REGION="pgc-test-1"
SRV_PID=""
hive_teardown() { [ -n "$SRV_PID" ] && kill "$SRV_PID" 2>/dev/null; pgc_teardown; }
trap hive_teardown EXIT INT TERM
python3 "$(dirname "${BASH_SOURCE[0]}")/objstore_http_server.py" \
	--dir "$W" --port "$S3_PORT" --log "$W/s3.log" \
	--sigv4-key "$AKID" --sigv4-secret "$SECRET" --sigv4-region "$REGION" \
	> "$W/s3_server.out" 2>&1 &
SRV_PID=$!
for _ in $(seq 1 50); do grep -q READY "$W/s3_server.out" 2>/dev/null && break; sleep 0.1; done
check "premise: the object-store fixture server is up" "$(grep -c READY "$W/s3_server.out" 2>/dev/null)" "1"
pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m fast -w" >/dev/null 2>&1
pgc_pg "AWS_ENDPOINT_URL='http://127.0.0.1:$S3_PORT' AWS_ACCESS_KEY_ID='$AKID' \
	AWS_SECRET_ACCESS_KEY='$SECRET' AWS_REGION='$REGION' \
	pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1
for _ in $(seq 1 30); do [ "$(q 'SELECT 1')" = 1 ] && break; sleep 0.5; done
check "premise: the cluster answers after the restart with the S3 environment" "$(q 'SELECT 1')" "1"
psql_run "CREATE SERVER s3srv FOREIGN DATA WRAPPER pgcolumnar_parquet;"
psql_run "CREATE FOREIGN TABLE hvs ($COLS) SERVER s3srv OPTIONS (path 's3://$BUCKET/t/', hive_partitioning 'true');"

check "read_parquet over an s3:// prefix with hive_partitioning matches pyarrow's dataset read" \
	"$(q "SELECT $MD5 FROM pgcolumnar.read_parquet('s3://$BUCKET/t/', hive_partitioning => true) AS t($COLS)")" \
	"$(expect all)"
check "read_parquet over an s3:// glob with hive_partitioning matches pyarrow's dataset read" \
	"$(q "SELECT $MD5 FROM pgcolumnar.read_parquet('s3://$BUCKET/t/*/*/*/*.parquet', hive_partitioning => true) AS t($COLS)")" \
	"$(expect all)"
check "a remote foreign table prunes by an inferred column (Files 8, Files Pruned 8)" \
	"$(counter "year = 2023" Files hvs) $(counter "year = 2023" 'Files Pruned' hvs)" "8 8"

pgc_summary
