#!/usr/bin/env bash
#
# pgColumnar Iceberg foreign-data wrapper: identity-partition pruning (#388).
# iceberg_scan is a bare SRF that receives no predicate; the FDW gives Iceberg a
# predicate-bearing scan node and prunes whole data files whose identity-
# partition value cannot match a qual, reading the file's partition value out of
# the manifest (already decoded and typed) before opening it. Pruning is only an
# optimization: the proof is that pruned reads return the SAME rows as
# iceberg_scan of the same table with the same predicate, and EXPLAIN shows the
# files were pruned. A predicate on a non-partition column prunes nothing yet
# still returns correct rows.
#
# The committed warehouse/db/events is identity-partitioned by region (eu: 2
# rows, us: 3 rows).
#
# Usage:  test/iceberg_fdw.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

FX="$(dirname "${BASH_SOURCE[0]}")/fixtures/iceberg"
WH="$FX/warehouse"
[ -f "$(ls "$WH"/db/events/data/*/*.parquet 2>/dev/null | head -1)" ] \
	|| pgc_skip fixture "iceberg warehouse data files are missing"

DEST="$PGC_WORKDIR/wh"
rm -rf "$DEST"; mkdir -p "$DEST"
cp -r "$WH/db" "$DEST/db"
chmod -R u+rwX "$DEST"
MD="$(ls "$DEST"/db/events/metadata/*.metadata.json | sort | tail -1)"

q "CREATE SERVER ice FOREIGN DATA WRAPPER pgcolumnar_iceberg" >/dev/null
q "CREATE FOREIGN TABLE ev (id bigint, region text, amount int)
   SERVER ice OPTIONS (metadata_path '$MD')" >/dev/null

# number of "Files Pruned" reported by EXPLAIN ANALYZE for a query
fp() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -At -c "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) $1" 2>/dev/null \
		| grep -oE 'Files Pruned: [0-9]+' | grep -oE '[0-9]+' | head -1
}

# ---- premise: the foreign table reads the whole table like iceberg_scan ------
check "the FDW reads the whole table (5 rows, no predicate)" \
	"$(q "SELECT id||'|'||region||'|'||amount FROM ev ORDER BY id")" \
	"$(printf '1|eu|10\n2|eu|20\n3|us|30\n4|us|40\n5|us|50')"
check "no predicate prunes no files" "$(fp "SELECT * FROM ev")" "0"

# ---- SAME ORACLE: a partition predicate returns iceberg_scan's rows ----------
FDW_EU="$(q "SELECT id||'|'||region||'|'||amount FROM ev WHERE region='eu' ORDER BY id")"
SCAN_EU="$(q "SELECT id||'|'||region||'|'||amount
              FROM pgcolumnar.iceberg_scan('$MD') AS t(id bigint, region text, amount int)
              WHERE region='eu' ORDER BY id")"
check "region='eu' returns the eu rows" "$FDW_EU" "$(printf '1|eu|10\n2|eu|20')"
check_text "the FDW matches iceberg_scan under the same predicate (same oracle)" \
	"$FDW_EU" "$SCAN_EU"

# ---- and it PRUNED the us file (EXPLAIN, both arms) --------------------------
check "region='eu' prunes the us file (Files Pruned: 1)" \
	"$(fp "SELECT * FROM ev WHERE region='eu'")" "1"
check "region='us' prunes the eu file (Files Pruned: 1)" \
	"$(fp "SELECT * FROM ev WHERE region='us'")" "1"
check "region='us' returns the three us rows" \
	"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM ev WHERE region='us'")" \
	"3,4,5"

# ---- a value in no partition prunes everything, returns nothing --------------
check "region='zz' prunes both files (Files Pruned: 2)" \
	"$(fp "SELECT * FROM ev WHERE region='zz'")" "2"
check "region='zz' returns no rows" \
	"$(q "SELECT count(*) FROM ev WHERE region='zz'")" "0"

# ---- metrics pruning: a NON-partition int column prunes by file min/max ------
# amount bounds: region=eu file [10,20], region=us file [30,50].
check "amount > 25 prunes the eu file by metrics (Files Pruned: 1)" \
	"$(fp "SELECT * FROM ev WHERE amount > 25")" "1"
check "amount > 25 still returns the right rows" \
	"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM ev WHERE amount > 25")" \
	"3,4,5"
check "amount < 15 prunes the us file by metrics (Files Pruned: 1)" \
	"$(fp "SELECT * FROM ev WHERE amount < 15")" "1"
check "amount < 15 returns only id 1" \
	"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM ev WHERE amount < 15")" "1"
check "amount = 30 prunes the eu file, keeps us (Files Pruned: 1)" \
	"$(fp "SELECT * FROM ev WHERE amount = 30")" "1"
check "amount = 30 returns id 3" \
	"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM ev WHERE amount = 30")" "3"
check "amount = 100 prunes both files by metrics (Files Pruned: 2)" \
	"$(fp "SELECT * FROM ev WHERE amount = 100")" "2"
check "amount = 100 returns no rows" \
	"$(q "SELECT count(*) FROM ev WHERE amount = 100")" "0"
check_text "a metrics-pruned query matches iceberg_scan (same oracle)" \
	"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM ev WHERE amount >= 30")" \
	"$(q "SELECT string_agg(id::text, ',' ORDER BY id)
	      FROM pgcolumnar.iceberg_scan('$MD') AS t(id bigint, region text, amount int)
	      WHERE amount >= 30")"

# ---- a DATE identity partition must NOT over-prune (the #660 bug) ------------
# the FDW cannot convert a date partition cell, so it must read the file in full
# and let the recheck qual filter -- never NULL-fill and prune, which would drop
# rows. dt=2020-01-01 -> ids 1,2 ; dt=2020-02-01 -> ids 3,4.
if [ -f "$FX/warehouse_datepart/db/byday/metadata/00001-08bb95d5-d5eb-442f-b2f4-11b44457c66a.metadata.json" ]; then
	DDEST="$PGC_WORKDIR/whd"; rm -rf "$DDEST"; mkdir -p "$DDEST"
	cp -r "$FX/warehouse_datepart/db" "$DDEST/db"; chmod -R u+rwX "$DDEST"
	MDD="$(ls "$DDEST"/db/byday/metadata/*.metadata.json | sort | tail -1)"
	q "CREATE FOREIGN TABLE evd (id bigint, dt date, amount int)
	   SERVER ice OPTIONS (metadata_path '$MDD')" >/dev/null
	check "a date-partitioned FDW reads the whole table (4 rows)" \
		"$(q "SELECT count(*) FROM evd")" "4"
	check "dt='2020-01-01' returns its rows, not over-pruned to zero" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evd WHERE dt=DATE '2020-01-01'")" \
		"1,2"
	check_text "the date FDW matches iceberg_scan under the same predicate" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evd WHERE dt=DATE '2020-01-01'")" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id)
		      FROM pgcolumnar.iceberg_scan('$MDD') AS t(id bigint, dt date, amount int)
		      WHERE dt=DATE '2020-01-01'")"
	check "a date partition prunes nothing in this release (Files Pruned: 0)" \
		"$(fp "SELECT * FROM evd WHERE dt=DATE '2020-01-01'")" "0"
fi

# ---- bucket[N] partition pruning (murmur3 cross-checked vs pyiceberg) --------
# warehouse_bucket is partitioned by bucket[8](id); pyiceberg wrote the buckets
# (1->4, 4->6, 3->3), so a green same-oracle read proves the C murmur3/bucket
# agrees with Iceberg. 5 files (buckets 1,3,4,6,7); WHERE id=k keeps one.
if [ -f "$FX/warehouse_bucket/db/byid/data/id_bucket=4/00000-0-aa63bd5e-94cd-4a44-a529-fde21cc16eab.parquet" ]; then
	BDEST="$PGC_WORKDIR/whb"; rm -rf "$BDEST"; mkdir -p "$BDEST"
	cp -r "$FX/warehouse_bucket/db" "$BDEST/db"; chmod -R u+rwX "$BDEST"
	MDB="$(ls "$BDEST"/db/byid/metadata/*.metadata.json | sort | tail -1)"
	q "CREATE FOREIGN TABLE evb (id bigint, val text, amount int)
	   SERVER ice OPTIONS (metadata_path '$MDB')" >/dev/null
	check "the bucket FDW reads the whole table (8 rows)" \
		"$(q "SELECT count(*) FROM evb")" "8"
	check "id = 1 keeps only its bucket file (Files Pruned: 4)" \
		"$(fp "SELECT * FROM evb WHERE id = 1")" "4"
	check "id = 1 returns row 1" \
		"$(q "SELECT string_agg(id::text||'|'||val, ',' ORDER BY id) FROM evb WHERE id = 1")" \
		"1|v1"
	check "id = 4 keeps only its bucket file (Files Pruned: 4)" \
		"$(fp "SELECT * FROM evb WHERE id = 4")" "4"
	check "id = 4 returns row 4" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evb WHERE id = 4")" "4"
	check_text "a bucket-pruned equality matches iceberg_scan (murmur3 oracle)" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evb WHERE id = 3")" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id)
		      FROM pgcolumnar.iceberg_scan('$MDB') AS t(id bigint, val text, amount int)
		      WHERE id = 3")"
	check "id = 3 returns row 3" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evb WHERE id = 3")" "3"
	# id=5 (bucket 7): metrics alone keeps bucket-3 [3,7] AND bucket-7 (prunes 3),
	# but bucket pruning drops bucket-3 too (prunes 4). This distinguishes bucket
	# pruning from metrics, so it is the removal-proof target.
	check "id = 5 bucket-prunes past metrics (Files Pruned: 4)" \
		"$(fp "SELECT * FROM evb WHERE id = 5")" "4"
	check "id = 5 returns row 5" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evb WHERE id = 5")" "5"
	# a RANGE predicate cannot bucket-prune (the hash destroys order); metrics
	# pruning still applies to id's own min/max, so 2 all-<=4 bucket files drop.
	check "id > 4 prunes by metrics not bucket, correctly (Files Pruned: 2)" \
		"$(fp "SELECT * FROM evb WHERE id > 4")" "2"
	check "id > 4 still returns the right rows" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evb WHERE id > 4")" \
		"5,6,7,8"
fi

# ---- bucket[N] on a STRING column, and the comparison collation (#1818) -----
# warehouse_bucket_text is bucket[16](s), one row per file: 1 abc, 2 ABC, 3 Abc,
# 4 aBc, 5 x, 6 y, in buckets 10, 5, 0, 7, 11, 6. Iceberg hashes the UTF-8
# bytes, so under a case-insensitive (nondeterministic) collation four rows
# equal 'ABC' while sitting in four buckets. Pruning by bucket('ABC') there
# would skip three files of matching rows. The wrapper must read every file
# then, and must still prune under a deterministic collation.
if ls "$FX"/warehouse_bucket_text/db/bystr/metadata/*.metadata.json >/dev/null 2>&1; then
	SDEST="$PGC_WORKDIR/whs"; rm -rf "$SDEST"; mkdir -p "$SDEST"
	cp -r "$FX/warehouse_bucket_text/db" "$SDEST/db"; chmod -R u+rwX "$SDEST"
	MDS="$(ls "$SDEST"/db/bystr/metadata/*.metadata.json | sort | tail -1)"
	q "CREATE FOREIGN TABLE evs (id bigint, s text)
	   SERVER ice OPTIONS (metadata_path '$MDS')" >/dev/null
	check "text bucket: the FDW reads the whole table (6 rows)" \
		"$(q "SELECT count(*) FROM evs")" "6"
	check "text bucket: s = 'ABC' under the default collation prunes 5 files" \
		"$(fp "SELECT * FROM evs WHERE s = 'ABC'")" "5"
	check "text bucket: s = 'ABC' under the default collation returns row 2" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evs WHERE s = 'ABC'")" "2"
	check "text bucket: s = 'ABC' under the deterministic C collation still prunes 5 files" \
		"$(fp "SELECT * FROM evs WHERE s = 'ABC' COLLATE \"C\"")" "5"

	q "CREATE COLLATION IF NOT EXISTS ice_ci
	   (provider = icu, locale = 'und-u-ks-level2', deterministic = false)" >/dev/null
	if [ "$(q "SELECT 1 FROM pg_collation WHERE collname = 'ice_ci'")" = "1" ]; then
		q "CREATE FOREIGN TABLE evs_ci (id bigint, s text COLLATE ice_ci)
		   SERVER ice OPTIONS (metadata_path '$MDS')" >/dev/null
		check "text bucket: s = 'ABC' COLLATE ice_ci returns all four case variants" \
			"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evs WHERE s = 'ABC' COLLATE ice_ci")" \
			"1,2,3,4"
		check_text "text bucket: s = 'ABC' COLLATE ice_ci matches iceberg_scan (same oracle)" \
			"$(q "SELECT string_agg(id::text||'|'||s, ',' ORDER BY id) FROM evs WHERE s = 'ABC' COLLATE ice_ci")" \
			"$(q "SELECT string_agg(id::text||'|'||s, ',' ORDER BY id)
			      FROM pgcolumnar.iceberg_scan('$MDS') AS t(id bigint, s text)
			      WHERE s = 'ABC' COLLATE ice_ci")"
		check "text bucket: s = 'ABC' COLLATE ice_ci prunes no file (Files Pruned: 0)" \
			"$(fp "SELECT * FROM evs WHERE s = 'ABC' COLLATE ice_ci")" "0"
		check "text bucket: a column declared COLLATE ice_ci returns all four case variants" \
			"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evs_ci WHERE s = 'ABC'")" \
			"1,2,3,4"
		check "text bucket: a column declared COLLATE ice_ci prunes no file (Files Pruned: 0)" \
			"$(fp "SELECT * FROM evs_ci WHERE s = 'ABC'")" "0"
		# identity pruning evaluates the qual itself, under its own collation, so
		# 'EU' COLLATE ice_ci keeps the eu file and prunes only the us one.
		check "identity: region = 'EU' COLLATE ice_ci returns the eu rows" \
			"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM ev WHERE region = 'EU' COLLATE ice_ci")" \
			"1,2"
		check "identity: region = 'EU' COLLATE ice_ci prunes only the us file (Files Pruned: 1)" \
			"$(fp "SELECT * FROM ev WHERE region = 'EU' COLLATE ice_ci")" "1"
	else
		check_skip "text bucket: the nondeterministic collation case" \
			"SKIP  text bucket: the nondeterministic collation case (ICU unavailable)" \
			"ICU unavailable"
	fi
fi

# ---- truncate[W] partition pruning (range, order-preserving) -----------------
# warehouse_trunc is partitioned by truncate[100](amount) with column metrics
# DISABLED, so truncate is the only mechanism (metrics would otherwise subsume
# it). Files: amount_tr=0 (ids 1,2), =100 (ids 3,4), =200 (id 5).
if ls "$FX"/warehouse_trunc/db/bytr/metadata/*.metadata.json >/dev/null 2>&1; then
	TDEST="$PGC_WORKDIR/wht"; rm -rf "$TDEST"; mkdir -p "$TDEST"
	cp -r "$FX/warehouse_trunc/db" "$TDEST/db"; chmod -R u+rwX "$TDEST"
	MDT="$(ls "$TDEST"/db/bytr/metadata/*.metadata.json | sort | tail -1)"
	q "CREATE FOREIGN TABLE evt (id bigint, amount int)
	   SERVER ice OPTIONS (metadata_path '$MDT')" >/dev/null
	check "the truncate FDW reads the whole table (5 rows)" \
		"$(q "SELECT count(*) FROM evt")" "5"
	check "amount < 100 truncate-prunes 2 files" \
		"$(fp "SELECT * FROM evt WHERE amount < 100")" "2"
	check "amount < 100 returns ids 1,2" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evt WHERE amount < 100")" "1,2"
	check "amount = 130 truncate-prunes 2 files" \
		"$(fp "SELECT * FROM evt WHERE amount = 130")" "2"
	check "amount = 130 returns id 3" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evt WHERE amount = 130")" "3"
	check "amount >= 200 truncate-prunes 2 files" \
		"$(fp "SELECT * FROM evt WHERE amount >= 200")" "2"
	check_text "a truncate-pruned query matches iceberg_scan (same oracle)" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evt WHERE amount >= 200")" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id)
		      FROM pgcolumnar.iceberg_scan('$MDT') AS t(id bigint, amount int)
		      WHERE amount >= 200")"
fi

# ---- day() temporal partition pruning (date, epoch-converted) ----------------
# warehouse_day is partitioned by day(dt) with column metrics disabled, so day()
# is the sole mechanism. The stored cell is Iceberg days (from 1970); the FDW
# converts a PG date const (+10957). A wrong offset would drop the wrong file, so
# the same-oracle read is the epoch cross-check. Dates 2020-01-01/02, 2020-03-15.
if ls "$FX"/warehouse_day/db/byday/metadata/*.metadata.json >/dev/null 2>&1; then
	YDEST="$PGC_WORKDIR/why"; rm -rf "$YDEST"; mkdir -p "$YDEST"
	cp -r "$FX/warehouse_day/db" "$YDEST/db"; chmod -R u+rwX "$YDEST"
	MDY="$(ls "$YDEST"/db/byday/metadata/*.metadata.json | sort | tail -1)"
	q "CREATE FOREIGN TABLE evy (id bigint, dt date)
	   SERVER ice OPTIONS (metadata_path '$MDY')" >/dev/null
	check "the day() FDW reads the whole table (3 rows)" \
		"$(q "SELECT count(*) FROM evy")" "3"
	check "dt = 2020-01-02 day-prunes 2 files" \
		"$(fp "SELECT * FROM evy WHERE dt = DATE '2020-01-02'")" "2"
	check "dt = 2020-01-02 returns id 2" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evy WHERE dt = DATE '2020-01-02'")" "2"
	check "dt < 2020-01-02 day-prunes 2 files" \
		"$(fp "SELECT * FROM evy WHERE dt < DATE '2020-01-02'")" "2"
	check "dt < 2020-01-02 returns id 1" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evy WHERE dt < DATE '2020-01-02'")" "1"
	check "dt >= 2020-02-01 day-prunes 2 files" \
		"$(fp "SELECT * FROM evy WHERE dt >= DATE '2020-02-01'")" "2"
	check_text "a day()-pruned query matches iceberg_scan (epoch cross-check)" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM evy WHERE dt >= DATE '2020-02-01'")" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id)
		      FROM pgcolumnar.iceberg_scan('$MDY') AS t(id bigint, dt date)
		      WHERE dt >= DATE '2020-02-01'")"
fi

# ---- coarse temporal pruning: year/month/hour/day() on a TIMESTAMP -----------
# warehouse_temporal has four tables partitioned by year(ts), month(ts), day(ts),
# hour(ts) with column metrics disabled, so the temporal transform is the sole
# mechanism. Each transform's bucket is coarse (spans a range), so at the boundary
# bucket V == b the file MUST be read: the ">" predicates below keep the file
# whose bucket equals the constant's bucket AND that file holds a matching row, so
# a wrong exact-[V,V] rule would over-prune and drop it. pyiceberg-core wrote the
# buckets (year 2020->50; month 2021-06->617; day 2021-03-01->18687; hour ->448488),
# so the same-oracle read is the transform cross-check.
ftmp() {   # create a foreign table `rel` over warehouse_temporal/db/<sub>
	local rel="$1" sub="$2" md
	md="$(ls "$FX/warehouse_temporal/db/$sub"/metadata/*.metadata.json 2>/dev/null | sort | tail -1)"
	[ -n "$md" ] || return 1
	local dest="$PGC_WORKDIR/wt_$sub"; rm -rf "$dest"; mkdir -p "$dest"
	cp -r "$FX/warehouse_temporal/db/$sub" "$dest/$sub"; chmod -R u+rwX "$dest"
	md="$(ls "$dest/$sub"/metadata/*.metadata.json | sort | tail -1)"
	eval "MD_$rel=\"$md\""
	q "CREATE FOREIGN TABLE $rel (id bigint, ts timestamp)
	   SERVER ice OPTIONS (metadata_path '$md')" >/dev/null
}
oracle() {   # ids from iceberg_scan of MD_<rel> under the same WHERE
	local rel="$1" where="$2" md
	eval "md=\$MD_$rel"
	q "SELECT string_agg(id::text, ',' ORDER BY id)
	   FROM pgcolumnar.iceberg_scan('$md') AS t(id bigint, ts timestamp) WHERE $where"
}
if ftmp ty byyear && ftmp tm bymonth && ftmp td bydayts && ftmp th byhour; then
	# year(ts): 2020,2021,2023
	check "the year() FDW reads the whole table (3 rows)" "$(q 'SELECT count(*) FROM ty')" "3"
	check "ts > 2021-01-01 year-prunes the 2020 file (Files Pruned: 1)" \
		"$(fp "SELECT * FROM ty WHERE ts > TIMESTAMP '2021-01-01 00:00:00'")" "1"
	check "ts > 2021-01-01 keeps the boundary-year file, returns ids 2,3" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM ty WHERE ts > TIMESTAMP '2021-01-01 00:00:00'")" "2,3"
	check_text "year(): boundary read matches iceberg_scan (no over-prune)" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM ty WHERE ts > TIMESTAMP '2021-01-01 00:00:00'")" \
		"$(oracle ty "ts > TIMESTAMP '2021-01-01 00:00:00'")"
	check "ts = 2021-06-01 year-prunes to one file (Files Pruned: 2)" \
		"$(fp "SELECT * FROM ty WHERE ts = TIMESTAMP '2021-06-01 00:00:00'")" "2"
	check "ts = 2021-06-01 returns id 2" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM ty WHERE ts = TIMESTAMP '2021-06-01 00:00:00'")" "2"

	# month(ts): 2021-01,-02,-06
	check "ts >= 2021-02-01 month-prunes the Jan file (Files Pruned: 1)" \
		"$(fp "SELECT * FROM tm WHERE ts >= TIMESTAMP '2021-02-01 00:00:00'")" "1"
	check_text "month(): boundary read matches iceberg_scan" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM tm WHERE ts >= TIMESTAMP '2021-02-01 00:00:00'")" \
		"$(oracle tm "ts >= TIMESTAMP '2021-02-01 00:00:00'")"

	# day(ts): 2021-03-01,-02,-05 (coarse: a whole day of timestamps per bucket)
	check "ts >= 2021-03-02 day-prunes the Mar-01 file (Files Pruned: 1)" \
		"$(fp "SELECT * FROM td WHERE ts >= TIMESTAMP '2021-03-02 00:00:00'")" "1"
	check_text "day()-on-timestamp: boundary read matches iceberg_scan" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM td WHERE ts >= TIMESTAMP '2021-03-02 00:00:00'")" \
		"$(oracle td "ts >= TIMESTAMP '2021-03-02 00:00:00'")"

	# hour(ts): 2021-03-01 00,01,05
	check "ts >= 2021-03-01 01:00 hour-prunes the 00h file (Files Pruned: 1)" \
		"$(fp "SELECT * FROM th WHERE ts >= TIMESTAMP '2021-03-01 01:00:00'")" "1"
	check_text "hour(): boundary read matches iceberg_scan" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM th WHERE ts >= TIMESTAMP '2021-03-01 01:00:00'")" \
		"$(oracle th "ts >= TIMESTAMP '2021-03-01 01:00:00'")"
fi

# ---- coarse temporal on a DATE (year/month) and a TIMESTAMPTZ (all four) ------
# warehouse_temporal_xt covers the source types beyond plain timestamp: year() and
# month() on a DATE column (day() on a date keeps the exact path), and all four on
# a TIMESTAMPTZ column, whose stored value is the UTC instant. Same coarse rule and
# boundary proof; pyiceberg-core wrote the buckets, so the same-oracle read is the
# cross-check. The timestamptz literals are absolute (+00), so the result is
# timezone-independent.
ftmpx() {   # rel sub "coldef"; foreign table over warehouse_temporal_xt/db/<sub>
	local rel="$1" sub="$2" coldef="$3" md
	md="$(ls "$FX/warehouse_temporal_xt/db/$sub"/metadata/*.metadata.json 2>/dev/null | sort | tail -1)"
	[ -n "$md" ] || return 1
	local dest="$PGC_WORKDIR/wx_$sub"; rm -rf "$dest"; mkdir -p "$dest"
	cp -r "$FX/warehouse_temporal_xt/db/$sub" "$dest/$sub"; chmod -R u+rwX "$dest"
	md="$(ls "$dest/$sub"/metadata/*.metadata.json | sort | tail -1)"
	eval "MD_$rel=\"$md\""; eval "COL_$rel=\"$coldef\""
	q "CREATE FOREIGN TABLE $rel (id bigint, $coldef)
	   SERVER ice OPTIONS (metadata_path '$md')" >/dev/null
}
oraclex() {   # rel where; ids from iceberg_scan of MD_<rel> under the same WHERE
	local rel="$1" where="$2" md coldef
	eval "md=\$MD_$rel"; eval "coldef=\$COL_$rel"
	q "SELECT string_agg(id::text, ',' ORDER BY id)
	   FROM pgcolumnar.iceberg_scan('$md') AS t(id bigint, $coldef) WHERE $where"
}
if ftmpx yd byyear_d "dt date" && ftmpx mo bymonth_d "dt date" \
	&& ftmpx yz byyear_tz "tt timestamptz" && ftmpx mz bymonth_tz "tt timestamptz" \
	&& ftmpx dz byday_tz "tt timestamptz" && ftmpx hz byhour_tz "tt timestamptz"; then

	# year() / month() on a DATE column
	check "year()-on-date prunes the 2020 file (Files Pruned: 1)" \
		"$(fp "SELECT * FROM yd WHERE dt > DATE '2021-01-01'")" "1"
	check_text "year()-on-date: boundary read matches iceberg_scan" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM yd WHERE dt > DATE '2021-01-01'")" \
		"$(oraclex yd "dt > DATE '2021-01-01'")"
	check "year()-on-date equality prunes to one file (Files Pruned: 2)" \
		"$(fp "SELECT * FROM yd WHERE dt = DATE '2021-06-01'")" "2"
	check "year()-on-date equality returns id 2" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM yd WHERE dt = DATE '2021-06-01'")" "2"
	check "month()-on-date prunes the Jan file (Files Pruned: 1)" \
		"$(fp "SELECT * FROM mo WHERE dt >= DATE '2021-02-01'")" "1"
	check_text "month()-on-date: boundary read matches iceberg_scan" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM mo WHERE dt >= DATE '2021-02-01'")" \
		"$(oraclex mo "dt >= DATE '2021-02-01'")"

	# year / month / day / hour on a TIMESTAMPTZ column (UTC instants)
	check "year()-on-timestamptz prunes the 2020 file (Files Pruned: 1)" \
		"$(fp "SELECT * FROM yz WHERE tt > TIMESTAMPTZ '2021-01-01 00:00:00+00'")" "1"
	check_text "year()-on-timestamptz: boundary read matches iceberg_scan" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM yz WHERE tt > TIMESTAMPTZ '2021-01-01 00:00:00+00'")" \
		"$(oraclex yz "tt > TIMESTAMPTZ '2021-01-01 00:00:00+00'")"
	check "month()-on-timestamptz prunes the Jan file (Files Pruned: 1)" \
		"$(fp "SELECT * FROM mz WHERE tt >= TIMESTAMPTZ '2021-02-01 00:00:00+00'")" "1"
	check_text "month()-on-timestamptz: boundary read matches iceberg_scan" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM mz WHERE tt >= TIMESTAMPTZ '2021-02-01 00:00:00+00'")" \
		"$(oraclex mz "tt >= TIMESTAMPTZ '2021-02-01 00:00:00+00'")"
	check "day()-on-timestamptz prunes the Mar-01 file (Files Pruned: 1)" \
		"$(fp "SELECT * FROM dz WHERE tt >= TIMESTAMPTZ '2021-03-02 00:00:00+00'")" "1"
	check_text "day()-on-timestamptz: boundary read matches iceberg_scan" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM dz WHERE tt >= TIMESTAMPTZ '2021-03-02 00:00:00+00'")" \
		"$(oraclex dz "tt >= TIMESTAMPTZ '2021-03-02 00:00:00+00'")"
	check "hour()-on-timestamptz prunes the 00h file (Files Pruned: 1)" \
		"$(fp "SELECT * FROM hz WHERE tt >= TIMESTAMPTZ '2021-03-01 01:00:00+00'")" "1"
	check_text "hour()-on-timestamptz: boundary read matches iceberg_scan" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM hz WHERE tt >= TIMESTAMPTZ '2021-03-01 01:00:00+00'")" \
		"$(oraclex hz "tt >= TIMESTAMPTZ '2021-03-01 01:00:00+00'")"
fi

# ---- day() and hour() pruning near the largest timestamp (#2230) -------------
# day() and hour() move the constant from the PostgreSQL epoch (2000) to the
# Iceberg one (1970) by adding 30 years of microseconds. Past
# 294247-01-10 04:00:54.775807 that sum overflows int64. Before #2230 it wrapped
# to a large negative bucket, so "ts < constant" pruned every file and returned
# no rows. Each table holds three rows in 2021, so every "<" below must return
# all three. The last safe microsecond must still prune: the guard is exactly
# the overflow, not a margin below it.
if [ -n "${MD_td:-}" ] && [ -n "${MD_th:-}" ] && [ -n "${MD_dz:-}" ] && [ -n "${MD_hz:-}" ]; then
	check_text "day()-on-timestamp: ts < the largest timestamp matches iceberg_scan (#2230)" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM td WHERE ts < TIMESTAMP '294276-12-31 23:59:59.999999'")" \
		"$(oracle td "ts < TIMESTAMP '294276-12-31 23:59:59.999999'")"
	check "day()-on-timestamp: the largest timestamp > ts, constant on the left, returns ids 1,2,3 (#2230)" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM td WHERE TIMESTAMP '294276-12-31 23:59:59.999999' > ts")" "1,2,3"
	check "day()-on-timestamp: ts <= the first overflowing microsecond prunes no file (Files Pruned: 0) (#2230)" \
		"$(fp "SELECT * FROM td WHERE ts <= TIMESTAMP '294247-01-10 04:00:54.775808'")" "0"
	check "day()-on-timestamp: ts > the last safe microsecond still prunes every file (Files Pruned: 3) (#2230)" \
		"$(fp "SELECT * FROM td WHERE ts > TIMESTAMP '294247-01-10 04:00:54.775807'")" "3"

	check_text "hour()-on-timestamp: ts < the largest timestamp matches iceberg_scan (#2230)" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM th WHERE ts < TIMESTAMP '294276-12-31 23:59:59.999999'")" \
		"$(oracle th "ts < TIMESTAMP '294276-12-31 23:59:59.999999'")"
	check "hour()-on-timestamp: ts <= the first overflowing microsecond prunes no file (Files Pruned: 0) (#2230)" \
		"$(fp "SELECT * FROM th WHERE ts <= TIMESTAMP '294247-01-10 04:00:54.775808'")" "0"
	check "hour()-on-timestamp: ts > the last safe microsecond still prunes every file (Files Pruned: 3) (#2230)" \
		"$(fp "SELECT * FROM th WHERE ts > TIMESTAMP '294247-01-10 04:00:54.775807'")" "3"

	check_text "day()-on-timestamptz: tt < the largest timestamptz matches iceberg_scan (#2230)" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM dz WHERE tt < TIMESTAMPTZ '294276-12-31 23:59:59.999999+00'")" \
		"$(oraclex dz "tt < TIMESTAMPTZ '294276-12-31 23:59:59.999999+00'")"
	check "day()-on-timestamptz: tt <= the first overflowing microsecond prunes no file (Files Pruned: 0) (#2230)" \
		"$(fp "SELECT * FROM dz WHERE tt <= TIMESTAMPTZ '294247-01-10 04:00:54.775808+00'")" "0"
	check "day()-on-timestamptz: tt > the last safe microsecond still prunes every file (Files Pruned: 3) (#2230)" \
		"$(fp "SELECT * FROM dz WHERE tt > TIMESTAMPTZ '294247-01-10 04:00:54.775807+00'")" "3"

	check_text "hour()-on-timestamptz: tt < the largest timestamptz matches iceberg_scan (#2230)" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM hz WHERE tt < TIMESTAMPTZ '294276-12-31 23:59:59.999999+00'")" \
		"$(oraclex hz "tt < TIMESTAMPTZ '294276-12-31 23:59:59.999999+00'")"
	check "hour()-on-timestamptz: tt <= the first overflowing microsecond prunes no file (Files Pruned: 0) (#2230)" \
		"$(fp "SELECT * FROM hz WHERE tt <= TIMESTAMPTZ '294247-01-10 04:00:54.775808+00'")" "0"
	check "hour()-on-timestamptz: tt > the last safe microsecond still prunes every file (Files Pruned: 3) (#2230)" \
		"$(fp "SELECT * FROM hz WHERE tt > TIMESTAMPTZ '294247-01-10 04:00:54.775807+00'")" "3"
fi

# ---- a temporal transform read into the OTHER timestamp type (#1706) ---------
# The reader converts a naive (timestamp) source read into timestamptz, and a
# timestamptz source read into timestamp, as PostgreSQL's casts do in the session
# zone. The writer computed each partition cell in the source's own kind, so a
# cell does not bound the converted rows, and the FDW must not prune on it.
# In New York, byhour's naive 2021-03-01 00:00, 01:00, 05:00 are 05:00Z, 06:00Z
# and 10:00Z; byhour_tz's 00:00Z, 01:00Z, 05:00Z are the wall times 2021-02-28
# 19:00, 20:00 and 2021-03-01 00:00. Each FDW read is compared with iceberg_scan
# under the same declaration and zone, and check_text refuses two empty readings.
qny() { PGOPTIONS="-c TimeZone=America/New_York" q "$1"; }
if [ -n "${MD_th:-}" ] && ftmpx hn byhour_tz "tt timestamp"; then
	q "CREATE FOREIGN TABLE hw (id bigint, ts timestamptz)
	   SERVER ice OPTIONS (metadata_path '$MD_th')" >/dev/null
	check_text "hour() on a naive source read as timestamptz in New York matches iceberg_scan" \
		"$(qny "SELECT string_agg(id::text, ',' ORDER BY id) FROM hw WHERE ts >= TIMESTAMPTZ '2021-03-01 06:00:00+00'")" \
		"$(qny "SELECT string_agg(id::text, ',' ORDER BY id)
		        FROM pgcolumnar.iceberg_scan('$MD_th') AS t(id bigint, ts timestamptz)
		        WHERE ts >= TIMESTAMPTZ '2021-03-01 06:00:00+00'")"
	check_text "hour() on a timestamptz source read as timestamp in New York matches iceberg_scan" \
		"$(qny "SELECT string_agg(id::text, ',' ORDER BY id) FROM hn WHERE tt <= TIMESTAMP '2021-02-28 20:00:00'")" \
		"$(qny "SELECT string_agg(id::text, ',' ORDER BY id)
		        FROM pgcolumnar.iceberg_scan('$MD_hn') AS t(id bigint, tt timestamp)
		        WHERE tt <= TIMESTAMP '2021-02-28 20:00:00'")"
fi

# ---- a declared typmod applies, and pruning respects it (#1790) ---------------
# The foreign table returns each value as its declared type, typmod included. A
# typmod can change a value: varchar(2) reads the stored 'eu  ' as 'eu', and
# timestamp(0) reads 00:59:59.7 as 01:00:00. The partition value in the manifest
# is the stored one, so a file pruned on it could hold a row the query must
# return. warehouse_typmod (fixtures/iceberg/gen_iceberg_typmod.py) holds exactly
# those two values, each in its own partition.
q "CREATE FOREIGN TABLE ev_v1 (id bigint, region varchar(1), amount int)
   SERVER ice OPTIONS (metadata_path '$MD')" >/dev/null
# tm_state SQL -> the SQLSTATE SQL raised, or "no error (<first output line>)"
tm_state() {
	local out state
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtA 2>&1 <<SQLEOF
\\set VERBOSITY verbose
$1;
SQLEOF
)"
	state="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): .*/\1/p' <<<"$out" | head -1)"
	echo "${state:-no error ($(head -1 <<<"$out"))}"
}
check "typmod: a varchar(1) Iceberg foreign column refuses 'eu' (22001)" \
	"$(tm_state "SELECT string_agg(region, ',' ORDER BY region) FROM ev_v1")" "22001"
TMWH="$PGC_WORKDIR/tmwh"
rm -rf "$TMWH"; mkdir -p "$TMWH"
cp -r "$FX/warehouse_typmod/db" "$TMWH/db"
chmod -R u+rwX "$TMWH"
MD_PAD="$(ls "$TMWH"/db/byregion_pad/metadata/*.metadata.json | sort | tail -1)"
MD_FRAC="$(ls "$TMWH"/db/byhour_frac/metadata/*.metadata.json | sort | tail -1)"
q "CREATE FOREIGN TABLE pad2 (id bigint, region varchar(2))
   SERVER ice OPTIONS (metadata_path '$MD_PAD')" >/dev/null
q "CREATE FOREIGN TABLE frac0 (id bigint, ts timestamp(0))
   SERVER ice OPTIONS (metadata_path '$MD_FRAC')" >/dev/null
check "typmod: region = 'eu' on varchar(2) returns id 1, stored as 'eu  '" \
	"$(q "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM pad2 WHERE region = 'eu'")" "1"
check "typmod: ts >= 01:00 on timestamp(0) returns id 1, stored at 00:59:59.7, and id 2" \
	"$(q "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM frac0
	      WHERE ts >= TIMESTAMP '2021-03-01 01:00:00'")" "1,2"
# byregion_bucket is bucket[8](region): 'eu  ' (id 1) and 'eu' (id 3) sit in
# different buckets, yet both read 'eu' as varchar(2). A bucket pruned on the
# constant 'eu' would drop id 1. Today the planner wraps a varchar column in a
# cast to text for "=", so its qual never reaches bucket pruning; the typmod
# guard in ice_fdw_bucket_quals keeps id 1 if that changes.
MD_BKT="$(ls "$TMWH"/db/byregion_bucket/metadata/*.metadata.json | sort | tail -1)"
q "CREATE FOREIGN TABLE bkt2 (id bigint, region varchar(2))
   SERVER ice OPTIONS (metadata_path '$MD_BKT')" >/dev/null
check "typmod: region = 'eu' on a bucket-partitioned varchar(2) returns ids 1 and 3" \
	"$(q "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM bkt2 WHERE region = 'eu'")" "1,3"
# A time type at full microsecond precision changes no value, so it keeps
# pruning: the hour(ts) table read as timestamp(6) prunes as plain timestamp does.
q "CREATE FOREIGN TABLE th6 (id bigint, ts timestamp(6))
   SERVER ice OPTIONS (metadata_path '${MD_th:-}')" >/dev/null
check "typmod: ts >= 01:00 on timestamp(6) still hour-prunes the 00h file (Files Pruned: 1)" \
	"$(fp "SELECT * FROM th6 WHERE ts >= TIMESTAMP '2021-03-01 01:00:00'")" "1"

# ---- a decimal declared int or bigint is not pruned on its bounds (#2086) -----
# Spark stores a decimal of precision 18 or less as a Parquet INT32 or INT64
# holding the unscaled value, and the reader lets the foreign table declare it
# int or bigint. Iceberg writes a decimal's bounds big-endian, not as an
# integer's little-endian bytes, and hashes a decimal's bytes for bucket[N], not
# a long. warehouse_decimal (fixtures/iceberg/gen_iceberg_decimal.py) holds the
# unscaled values 10000000 and 20000000 in dec9 (decimal(9,2), INT32), dec18
# (decimal(18,2), INT64) and dec9_bucket (bucket[8](d), one file per row).
DCWH="$PGC_WORKDIR/dcwh"
rm -rf "$DCWH"; mkdir -p "$DCWH"
cp -r "$FX/warehouse_decimal/db" "$DCWH/db"
chmod -R u+rwX "$DCWH"
MD_D9="$(ls "$DCWH"/db/dec9/metadata/*.metadata.json | sort | tail -1)"
MD_D18="$(ls "$DCWH"/db/dec18/metadata/*.metadata.json | sort | tail -1)"
MD_DB="$(ls "$DCWH"/db/dec9_bucket/metadata/*.metadata.json | sort | tail -1)"
q "CREATE FOREIGN TABLE dec9i (id bigint, d int)
   SERVER ice OPTIONS (metadata_path '$MD_D9')" >/dev/null
q "CREATE FOREIGN TABLE dec9b (id bigint, d bigint)
   SERVER ice OPTIONS (metadata_path '$MD_D9')" >/dev/null
q "CREATE FOREIGN TABLE dec18b (id bigint, d bigint)
   SERVER ice OPTIONS (metadata_path '$MD_D18')" >/dev/null
q "CREATE FOREIGN TABLE dec9k (id bigint, d int)
   SERVER ice OPTIONS (metadata_path '$MD_DB')" >/dev/null
check "decimal: dec9 read as int returns both unscaled values (premise)" \
	"$(q "SELECT coalesce(string_agg(id||'|'||d, ',' ORDER BY id), 'none') FROM dec9i")" \
	"1|10000000,2|20000000"
check "decimal: d = 20000000 on decimal(9,2) read as int returns id 2" \
	"$(q "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM dec9i WHERE d = 20000000")" "2"
check "decimal: count where d > 15000000 on decimal(9,2) read as int is 1" \
	"$(q "SELECT count(*) FROM dec9i WHERE d > 15000000")" "1"
check "decimal: d = 20000000 on decimal(18,2) read as bigint returns id 2" \
	"$(q "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM dec18b WHERE d = 20000000")" "2"
check "decimal: d >= 15000000 on decimal(18,2) read as bigint returns id 2" \
	"$(q "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM dec18b WHERE d >= 15000000")" "2"
check "decimal: a full scan of decimal(9,2) read as bigint is refused (42804)" \
	"$(tm_state "SELECT * FROM dec9b")" "42804"
check "decimal: a filtered scan of decimal(9,2) read as bigint is refused the same way, not empty" \
	"$(tm_state "SELECT * FROM dec9b WHERE d = 20000000")" "42804"
check "decimal: d = 10000000 on bucket[8](decimal) read as int returns id 1" \
	"$(q "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM dec9k WHERE d = 10000000")" "1"
check "decimal: d = 20000000 on bucket[8](decimal) read as int returns id 2" \
	"$(q "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM dec9k WHERE d = 20000000")" "2"
# dec9kb reads the bucket source as bigint, which the reader refuses. The bucket
# map must not hash 20000000 as a long and prune both files, which returned 0
# rows and no error.
q "CREATE FOREIGN TABLE dec9kb (id bigint, d bigint)
   SERVER ice OPTIONS (metadata_path '$MD_DB')" >/dev/null
check "decimal: d = 20000000 on bucket[8](decimal) read as bigint is refused (42804), not empty" \
	"$(tm_state "SELECT * FROM dec9kb WHERE d = 20000000")" "42804"
# The long column beside it still prunes on its own bounds, so the fix did not
# switch min/max pruning off.
check "decimal: id = 5 on the long column of dec9 still prunes its file (Files Pruned: 1)" \
	"$(fp "SELECT * FROM dec9i WHERE id = 5")" "1"

# The gate matches the Iceberg field by its whole name. In pfx the long field
# d_x comes before the decimal d. A lookup that matched names by prefix would
# take d for a long, read its big-endian bounds as an integer's, and prune the
# file that holds d = 20000000.
MD_PFX="$(ls "$DCWH"/db/pfx/metadata/*.metadata.json | sort | tail -1)"
q "CREATE FOREIGN TABLE dpfx (id bigint, d_x bigint, d int)
   SERVER ice OPTIONS (metadata_path '$MD_PFX')" >/dev/null
check "decimal: d = 20000000 on a decimal after a long field whose name it prefixes returns id 2" \
	"$(q "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM dpfx WHERE d = 20000000")" "2"
# pfx2 tests the other direction: the long d comes before the decimal d_x, and
# its name is a prefix of d_x. A lookup that compared only the field name's
# length would take d_x for a long.
MD_PFX2="$(ls "$DCWH"/db/pfx2/metadata/*.metadata.json | sort | tail -1)"
q "CREATE FOREIGN TABLE dpfx2 (id bigint, d bigint, d_x int)
   SERVER ice OPTIONS (metadata_path '$MD_PFX2')" >/dev/null
check "decimal: d_x = 20000000 on a decimal after a long field whose name prefixes it returns id 2" \
	"$(q "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM dpfx2 WHERE d_x = 20000000")" "2"

# ---- a bool column prunes on bounds only over an Iceberg boolean (#2086) -----
# boolt: an Iceberg boolean, one file with b false (ids 1, 2) and one with b
# true (ids 3, 4). booli: an Iceberg int (values 5 to 8) declared bool, which
# the reader refuses. b > false is used, not b = true, because the planner folds
# b = true to a bare "Filter: b" that never reaches the bounds check.
MD_BT="$(ls "$DCWH"/db/boolt/metadata/*.metadata.json | sort | tail -1)"
MD_BI="$(ls "$DCWH"/db/booli/metadata/*.metadata.json | sort | tail -1)"
q "CREATE FOREIGN TABLE boolt (id bigint, b bool)
   SERVER ice OPTIONS (metadata_path '$MD_BT')" >/dev/null
q "CREATE FOREIGN TABLE booli (id bigint, b bool)
   SERVER ice OPTIONS (metadata_path '$MD_BI')" >/dev/null
check "bool: b > false on an Iceberg boolean prunes the all-false file (Files Pruned: 1)" \
	"$(fp "SELECT * FROM boolt WHERE b > false")" "1"
check "bool: b > false on an Iceberg boolean returns ids 3 and 4" \
	"$(q "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM boolt WHERE b > false")" "3,4"
check "bool: a full scan of an Iceberg int declared bool is refused (42804)" \
	"$(tm_state "SELECT * FROM booli")" "42804"
check "bool: b < true on an Iceberg int declared bool is refused the same way, not empty" \
	"$(tm_state "SELECT * FROM booli WHERE b < true")" "42804"
# booll: an Iceberg long (values 5 to 8) declared bool, refused the same way.
MD_BL="$(ls "$DCWH"/db/booll/metadata/*.metadata.json | sort | tail -1)"
q "CREATE FOREIGN TABLE booll (id bigint, b bool)
   SERVER ice OPTIONS (metadata_path '$MD_BL')" >/dev/null
check "bool: b < true on an Iceberg long declared bool is refused (42804), not empty" \
	"$(tm_state "SELECT * FROM booll WHERE b < true")" "42804"

# ---- an integer column prunes on bounds only over an Iceberg int or long -----
# booli read as smallint: the int2 arm prunes on the Iceberg int's bounds. boolt
# read as int: the reader refuses an int over an Iceberg boolean, and a filter
# must not turn that into an empty answer.
q "CREATE FOREIGN TABLE booli2 (id bigint, b smallint)
   SERVER ice OPTIONS (metadata_path '$MD_BI')" >/dev/null
q "CREATE FOREIGN TABLE boolti (id bigint, b int)
   SERVER ice OPTIONS (metadata_path '$MD_BT')" >/dev/null
check "int: b > 8 on a smallint over an Iceberg int prunes its file (Files Pruned: 1)" \
	"$(fp "SELECT * FROM booli2 WHERE b > 8")" "1"
check "int: b = 8 on a smallint over an Iceberg int returns id 8" \
	"$(q "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM booli2 WHERE b = 8")" "8"
check "int: a full scan of an Iceberg boolean declared int is refused (42804)" \
	"$(tm_state "SELECT * FROM boolti")" "42804"
check "int: b = 5 on an Iceberg boolean declared int is refused the same way, not empty" \
	"$(tm_state "SELECT * FROM boolti WHERE b = 5")" "42804"
# boolts reads the same Iceberg boolean as smallint. The int2 arm must check
# the Iceberg type too, or b = 5 prunes both files on the boolean's bounds and
# returns 0 rows.
q "CREATE FOREIGN TABLE boolts (id bigint, b smallint)
   SERVER ice OPTIONS (metadata_path '$MD_BT')" >/dev/null
check "int: b = 5 on a smallint over an Iceberg boolean is refused (42804), not empty" \
	"$(tm_state "SELECT * FROM boolts WHERE b = 5")" "42804"
# bib reads booli's Iceberg int as bigint. The int8 arm must accept an Iceberg
# int, not only a long, or b > 8 loses the bounds pruning main has.
q "CREATE FOREIGN TABLE bib (id bigint, b bigint)
   SERVER ice OPTIONS (metadata_path '$MD_BI')" >/dev/null
check "int: b > 8 on a bigint over an Iceberg int prunes its file (Files Pruned: 1)" \
	"$(fp "SELECT * FROM bib WHERE b > 8")" "1"

# ---- bucket pruning on an Iceberg int source (#2086) -------------------------
# byint: k int, bucket[8](k), k = 1 to 8, written by pyiceberg into five files.
# Iceberg hashes an int as an 8-byte long. k = 5 is in bucket 7 with k = 8.
# Bounds alone prune only 3 files: the bucket 3 file holds k = 3 and 7, so its
# bounds contain 5.
MD_BY="$(ls "$DCWH"/db/byint/metadata/*.metadata.json | sort | tail -1)"
q "CREATE FOREIGN TABLE byint (k int)
   SERVER ice OPTIONS (metadata_path '$MD_BY')" >/dev/null
check "bucket: k = 5 on bucket[8] of an Iceberg int prunes 4 of 5 files (Files Pruned: 4)" \
	"$(fp "SELECT * FROM byint WHERE k = 5")" "4"
check "bucket: k = 5 on bucket[8] of an Iceberg int returns 5" \
	"$(q "SELECT coalesce(string_agg(k::text, ',' ORDER BY k), 'none') FROM byint WHERE k = 5")" "5"
# byb reads the same Iceberg int as bigint. The bucket gate must accept a bigint
# over an Iceberg int, or k = 5 loses the bucket pruning main has.
q "CREATE FOREIGN TABLE byb (k bigint)
   SERVER ice OPTIONS (metadata_path '$MD_BY')" >/dev/null
check "bucket: k = 5 on a bigint over bucket[8] of an Iceberg int prunes 4 of 5 files (Files Pruned: 4)" \
	"$(fp "SELECT * FROM byb WHERE k = 5")" "4"
# byintt reads the same Iceberg int as text. The reader refuses a full scan
# (42804). The bucket map must not hash 'a' as an int's bucket and prune every
# file, which returned 0 rows and no error.
q "CREATE FOREIGN TABLE byintt (k text)
   SERVER ice OPTIONS (metadata_path '$MD_BY')" >/dev/null
check "bucket: k = 'a' on a text column over an Iceberg int is refused (42804), not empty" \
	"$(tm_state "SELECT * FROM byintt WHERE k = 'a'")" "42804"
# byn reads the same Iceberg int as name, which the reader refuses. k = 'a'::text
# uses the name = text operator, so the bucket map sees a text constant. The gate
# must refuse a name column, or every file is pruned and the query returns 0
# rows and no error.
q "CREATE FOREIGN TABLE byn (k name)
   SERVER ice OPTIONS (metadata_path '$MD_BY')" >/dev/null
check "bucket: k = 'a' on a name column over an Iceberg int is refused (42804), not empty" \
	"$(tm_state "SELECT * FROM byn WHERE k = 'a'::text")" "42804"
# two: k int, d decimal(9,2), partitioned by bucket[2](d) then bucket[4](k),
# k = 1 to 16 with d = 1.00, written by pyiceberg into four files. The gate
# skips the decimal's bucket field. The bucket map must still keep k's field:
# k = 5 prunes 3 files by bucket, but only 1 by bounds.
MD_TWO="$(ls "$DCWH"/db/two/metadata/*.metadata.json | sort | tail -1)"
q "CREATE FOREIGN TABLE two (k int, d numeric)
   SERVER ice OPTIONS (metadata_path '$MD_TWO')" >/dev/null
check "bucket: k = 5 after a gated bucket[2](decimal) field prunes 3 of 4 files (Files Pruned: 3)" \
	"$(fp "SELECT * FROM two WHERE k = 5")" "3"
check "bucket: k = 5 after a gated bucket[2](decimal) field returns 5 with d 1.00" \
	"$(q "SELECT coalesce(string_agg(k::text || ':' || d::text, ',' ORDER BY k), 'none') FROM two WHERE k = 5")" "5:1.00"

# ---- a filter does not decide whether a column type is refused (#2190) -------
# The reader refuses a column type per data file: an int over a file that stores
# the field as Parquet INT64, say. The FDW prunes files on their partition
# values and bounds before it opens them, so a filter that pruned every refused
# file used to return rows, or nothing, where the same scan without the filter
# was refused. The FDW now checks each column's type against the Iceberg
# field's current type before it prunes anything, so every query below is
# refused with the same 42804, whatever the filter prunes.
# fr_state SQL REL COL TYPE ICETYPE DECLARE -> "42804" when SQL is refused with
# the up-front message for that column and the hint to declare it DECLARE,
# "SQLSTATE (another refusal: MESSAGE / HINT)" for any other error, and
# "no error (<first output line>)" when it ran.
fr_state() {
	local out st msg hint want
	want="column \"$3\" of foreign table \"$2\" has type $4, which cannot read the Iceberg type $5"
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtA 2>&1 <<SQLEOF
\\set VERBOSITY verbose
$1;
SQLEOF
)"
	st="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): .*/\1/p' <<<"$out" | head -1)"
	msg="$(sed -n 's/^ERROR:  [0-9A-Z]\{5\}: //p' <<<"$out" | head -1)"
	hint="$(sed -n 's/^HINT:  //p' <<<"$out" | head -1)"
	if [ -z "$st" ]; then echo "no error ($(head -1 <<<"$out"))"
	elif [ "$msg" = "$want" ] && [ "$hint" = "Declare the column as $6." ]; then echo "$st"
	else echo "$st (another refusal: $msg / $hint)"
	fi
}
# an id-ordered answer, "none" for no rows
fr_rows() { q "SELECT coalesce(string_agg($2, ',' ORDER BY id), 'none') FROM $1"; }

# An Iceberg long that was always a long, declared int and smallint. events has
# id long, region (the identity partition: eu ids 1-2, us ids 3-5) and amount
# int with bounds eu [10,20], us [30,50]. ev declares id bigint.
q "CREATE FOREIGN TABLE evi (id int, region text, amount int)
   SERVER ice OPTIONS (metadata_path '$MD')" >/dev/null
q "CREATE FOREIGN TABLE evsm (id smallint, region text, amount int)
   SERVER ice OPTIONS (metadata_path '$MD')" >/dev/null
check "filter refusal: a full scan of an Iceberg long declared int is refused (42804)" \
	"$(fr_state "SELECT * FROM evi" evi id integer long bigint)" "42804"
check "filter refusal: region = 'zz' (partition prunes every file) on an int over a long is refused (42804)" \
	"$(fr_state "SELECT count(*) FROM evi WHERE region = 'zz'" evi id integer long bigint)" "42804"
check "filter refusal: region = 'eu' (partition prunes one file) on an int over a long is refused (42804)" \
	"$(fr_state "SELECT * FROM evi WHERE region = 'eu'" evi id integer long bigint)" "42804"
check "filter refusal: amount > 100 (bounds prune every file) on an int over a long is refused (42804)" \
	"$(fr_state "SELECT count(*) FROM evi WHERE amount > 100" evi id integer long bigint)" "42804"
check "filter refusal: amount > 25 (bounds prune one file) on an int over a long is refused (42804)" \
	"$(fr_state "SELECT * FROM evi WHERE amount > 25" evi id integer long bigint)" "42804"
check "filter refusal: amount > 0 (prunes no file) on an int over a long is refused (42804)" \
	"$(fr_state "SELECT * FROM evi WHERE amount > 0" evi id integer long bigint)" "42804"
check "filter refusal: id = 99 (the refused column's own bounds prune every file) is refused (42804)" \
	"$(fr_state "SELECT count(*) FROM evi WHERE id = 99" evi id integer long bigint)" "42804"
check "filter refusal: region = 'zz' on a smallint over a long is refused (42804)" \
	"$(fr_state "SELECT count(*) FROM evsm WHERE region = 'zz'" evsm id smallint long bigint)" "42804"
check "filter refusal: control: id = 3 on a bigint over the long returns id 3" \
	"$(fr_rows "ev WHERE id = 3" "id::text")" "3"
check "filter refusal: control: id = 3 on a bigint over the long prunes the eu file (Files Pruned: 1)" \
	"$(fp "SELECT * FROM ev WHERE id = 3")" "1"
check "filter refusal: control: amount > 100 on the bigint table prunes both files (Files Pruned: 2)" \
	"$(fp "SELECT * FROM ev WHERE amount > 100")" "2"
# The one widening the reader does for a plain integer: a bigint over an Iceberg
# int (booli, b = 5 to 8 in one file) is read, not refused.
check "filter refusal: control: b = 8 on a bigint over an Iceberg int returns id 8" \
	"$(fr_rows "bib WHERE b = 8" "id::text")" "8"
check "filter refusal: control: b > 8 on a bigint over an Iceberg int prunes its file (Files Pruned: 1)" \
	"$(fp "SELECT * FROM bib WHERE b > 8")" "1"

# An Iceberg string declared int: no filter can prune on it, and it is refused
# up front all the same.
q "CREATE FOREIGN TABLE evri (id bigint, region int, amount int)
   SERVER ice OPTIONS (metadata_path '$MD')" >/dev/null
check "filter refusal: a full scan of an Iceberg string declared int is refused (42804)" \
	"$(fr_state "SELECT * FROM evri" evri region integer string text)" "42804"

# An Iceberg int promoted to long (the issue's case). prom: id long, r string
# (identity partition), v; d0 (1, a, -5) and d1 (2, b, 7) were added while v was
# an int and store it as INT32, d2 (3, c, 9) after the promotion as INT64. The
# second metadata version has the promotion and only the INT32 files, the first
# has neither.
MD_PROM="$(ls "$DCWH"/db/prom/metadata/*.metadata.json | sort | tail -1)"
MD_PROM1="$(ls "$DCWH"/db/prom/metadata/00001-*.metadata.json)"
MD_PROM2="$(ls "$DCWH"/db/prom/metadata/00002-*.metadata.json)"
q "CREATE FOREIGN TABLE prom (id bigint, r text, v int)
   SERVER ice OPTIONS (metadata_path '$MD_PROM')" >/dev/null
q "CREATE FOREIGN TABLE promb (id bigint, r text, v bigint)
   SERVER ice OPTIONS (metadata_path '$MD_PROM')" >/dev/null
q "CREATE FOREIGN TABLE prom1 (id bigint, r text, v int)
   SERVER ice OPTIONS (metadata_path '$MD_PROM1')" >/dev/null
q "CREATE FOREIGN TABLE prom2 (id bigint, r text, v int)
   SERVER ice OPTIONS (metadata_path '$MD_PROM2')" >/dev/null
check "filter refusal: a full scan of a promoted long declared int is refused (42804)" \
	"$(fr_state "SELECT * FROM prom" prom v integer long bigint)" "42804"
check "filter refusal: v = -5 (bounds prune the INT64 file) on a promoted long declared int is refused (42804)" \
	"$(fr_state "SELECT * FROM prom WHERE v = -5" prom v integer long bigint)" "42804"
check "filter refusal: r = 'a' (partition prunes the INT64 file) on a promoted long declared int is refused (42804)" \
	"$(fr_state "SELECT * FROM prom WHERE r = 'a'" prom v integer long bigint)" "42804"
check "filter refusal: v > 100 (bounds prune every file) on a promoted long declared int is refused (42804)" \
	"$(fr_state "SELECT count(*) FROM prom WHERE v > 100" prom v integer long bigint)" "42804"
check "filter refusal: r = 'c' (reads only the INT64 file) on a promoted long declared int is refused (42804)" \
	"$(fr_state "SELECT * FROM prom WHERE r = 'c'" prom v integer long bigint)" "42804"
check "filter refusal: a promoted long declared int is refused while every file is still INT32 (42804)" \
	"$(fr_state "SELECT * FROM prom2" prom2 v integer long bigint)" "42804"
check "filter refusal: control: before the promotion an int column reads both INT32 files" \
	"$(fr_rows prom1 "id || '|' || r || '|' || v")" "1|a|-5,2|b|7"
check "filter refusal: control: v = 7 before the promotion prunes the other file (Files Pruned: 1)" \
	"$(fp "SELECT * FROM prom1 WHERE v = 7")" "1"
check "filter refusal: control: a bigint over the promoted long reads all three files" \
	"$(fr_rows promb "id || '|' || r || '|' || v")" "1|a|-5,2|b|7,3|c|9"
check "filter refusal: control: v = -5 on the bigint returns id 1" \
	"$(fr_rows "promb WHERE v = -5" "id::text")" "1"
check "filter refusal: control: v = -5 on the bigint prunes the other two files (Files Pruned: 2)" \
	"$(fp "SELECT * FROM promb WHERE v = -5")" "2"
check "filter refusal: control: r = 'c' on the bigint returns id 3 from the INT64 file" \
	"$(fr_rows "promb WHERE r = 'c'" "id || '|' || v")" "3|9"
check "filter refusal: control: r = 'c' on the bigint prunes the two INT32 files (Files Pruned: 2)" \
	"$(fp "SELECT * FROM promb WHERE r = 'c'")" "2"

# An identity partition on an Iceberg boolean, declared int. boolp: ids 1, 2 in
# the b = false file, ids 3, 4 in the b = true file. The partition cells are 0
# and 1, so b = 5 pruned both files and returned nothing.
MD_BP="$(ls "$DCWH"/db/boolp/metadata/*.metadata.json | sort | tail -1)"
q "CREATE FOREIGN TABLE boolpi (id bigint, b int)
   SERVER ice OPTIONS (metadata_path '$MD_BP')" >/dev/null
q "CREATE FOREIGN TABLE boolpb (id bigint, b bool)
   SERVER ice OPTIONS (metadata_path '$MD_BP')" >/dev/null
check "filter refusal: a full scan of a boolean identity partition declared int is refused (42804)" \
	"$(fr_state "SELECT * FROM boolpi" boolpi b integer boolean boolean)" "42804"
check "filter refusal: b = 5 (partition prunes every file) on a boolean declared int is refused (42804)" \
	"$(fr_state "SELECT count(*) FROM boolpi WHERE b = 5" boolpi b integer boolean boolean)" "42804"
check "filter refusal: b = 1 (partition prunes one file) on a boolean declared int is refused (42804)" \
	"$(fr_state "SELECT * FROM boolpi WHERE b = 1" boolpi b integer boolean boolean)" "42804"
check "filter refusal: control: NOT b on the boolean partition returns ids 1 and 2" \
	"$(fr_rows "boolpb WHERE NOT b" "id::text")" "1,2"
check "filter refusal: control: NOT b on the boolean partition prunes the true file (Files Pruned: 1)" \
	"$(fp "SELECT * FROM boolpb WHERE NOT b")" "1"

# An identity partition on an Iceberg time, declared int. timep: ids 1, 2 at
# 01:00 and id 3 at 02:00; the cells are microseconds.
MD_TP="$(ls "$DCWH"/db/timep/metadata/*.metadata.json | sort | tail -1)"
q "CREATE FOREIGN TABLE timepi (id bigint, t int)
   SERVER ice OPTIONS (metadata_path '$MD_TP')" >/dev/null
q "CREATE FOREIGN TABLE timepb (id bigint, t bigint)
   SERVER ice OPTIONS (metadata_path '$MD_TP')" >/dev/null
check "filter refusal: a full scan of a time identity partition declared int is refused (42804)" \
	"$(fr_state "SELECT * FROM timepi" timepi t integer time time)" "42804"
check "filter refusal: t = 5 (partition prunes every file) on a time declared int is refused (42804)" \
	"$(fr_state "SELECT count(*) FROM timepi WHERE t = 5" timepi t integer time time)" "42804"
check "filter refusal: control: a bigint over the time partition returns ids 1 and 2 for 01:00" \
	"$(fr_rows "timepb WHERE t = 3600000000" "id::text")" "1,2"
check "filter refusal: control: t = 01:00 in microseconds on the bigint prunes the 02:00 file (Files Pruned: 1)" \
	"$(fp "SELECT * FROM timepb WHERE t = 3600000000")" "1"

# Temporal transforms read a date or timestamp column the reader refuses: a date
# over an Iceberg timestamp or timestamptz (year), a timestamp or timestamptz over
# an Iceberg date (day, month). A constant before 1900 pruned every file.
q "CREATE FOREIGN TABLE tyd (id bigint, ts date)
   SERVER ice OPTIONS (metadata_path '${MD_ty:-}')" >/dev/null
check "filter refusal: ts < 1900-01-01 (year prunes every file) on a date over an Iceberg timestamp is refused (42804)" \
	"$(fr_state "SELECT count(*) FROM tyd WHERE ts < DATE '1900-01-01'" tyd ts date timestamp timestamp)" "42804"
q "CREATE FOREIGN TABLE tzd (id bigint, tt date)
   SERVER ice OPTIONS (metadata_path '${MD_yz:-}')" >/dev/null
check "filter refusal: tt < 1900-01-01 (year prunes every file) on a date over an Iceberg timestamptz is refused (42804)" \
	"$(fr_state "SELECT count(*) FROM tzd WHERE tt < DATE '1900-01-01'" tzd tt date "timestamptz" "timestamp with time zone")" "42804"
q "CREATE FOREIGN TABLE dts (id bigint, dt timestamp)
   SERVER ice OPTIONS (metadata_path '${MDY:-}')" >/dev/null
check "filter refusal: dt < 1900-01-01 (day prunes every file) on a timestamp over an Iceberg date is refused (42804)" \
	"$(fr_state "SELECT count(*) FROM dts WHERE dt < TIMESTAMP '1900-01-01'" dts dt "timestamp without time zone" date date)" "42804"
q "CREATE FOREIGN TABLE mdz (id bigint, dt timestamptz)
   SERVER ice OPTIONS (metadata_path '${MD_mo:-}')" >/dev/null
check "filter refusal: dt < 1900-01-01 (month prunes every file) on a timestamptz over an Iceberg date is refused (42804)" \
	"$(fr_state "SELECT count(*) FROM mdz WHERE dt < TIMESTAMPTZ '1900-01-01 00:00+00'" mdz dt "timestamp with time zone" date date)" "42804"
# A date identity partition declared bigint: the reader widens only a plain int
# into a bigint, never a date, and dt = 5 pruned both files on the day numbers.
q "CREATE FOREIGN TABLE evd8 (id bigint, dt bigint, amount int)
   SERVER ice OPTIONS (metadata_path '${MDD:-}')" >/dev/null
check "filter refusal: dt = 5 (partition prunes every file) on a bigint over an Iceberg date is refused (42804)" \
	"$(fr_state "SELECT count(*) FROM evd8 WHERE dt = 5" evd8 dt bigint date date)" "42804"

# The other declarations the reader refuses for an Iceberg int, now refused by
# name up front: a bool, a text and a varchar column.
check "filter refusal: b < true on a bool over an Iceberg int is refused up front (42804)" \
	"$(fr_state "SELECT * FROM booli WHERE b < true" booli b boolean int integer)" "42804"
check "filter refusal: k = 'a' on a text column over an Iceberg int is refused up front (42804)" \
	"$(fr_state "SELECT * FROM byintt WHERE k = 'a'" byintt k text int integer)" "42804"
q "CREATE FOREIGN TABLE byv (k varchar)
   SERVER ice OPTIONS (metadata_path '$MD_BY')" >/dev/null
check "filter refusal: a full scan of an Iceberg int declared varchar is refused up front (42804)" \
	"$(fr_state "SELECT * FROM byv" byv k "character varying" int integer)" "42804"

# ---- partition pruning skips SubPlans and non-leakproof quals (#2618) -------
# ice_fdw_partition_quals() compiles quals referencing only identity-partition
# columns and evaluates them per manifest file before row-level filters and
# Iceberg deletes run. Compiling a SubPlan attaches a duplicate SubPlanState
# and runs it during pruning and again in ExecScan (wrong rows when volatile,
# since contain_volatile_functions does not descend into SubPlan->plan).
# Compiling a non-leakproof cast/operator/function raises spurious runtime
# errors on files whose rows are eliminated by another qual.
pq_rows() {
	local out st
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtA 2>&1 <<SQLEOF
\\set VERBOSITY verbose
$1;
SQLEOF
)"
	st="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): .*/\1/p' <<<"$out" | head -1)"
	if [ -n "$st" ]; then echo "error $st"
	else echo "$out"
	fi
}

q "CREATE SEQUENCE ice_fdw_subplan_seq" >/dev/null
q "SELECT setval('ice_fdw_subplan_seq', 1, false)" >/dev/null
PQ_SUB_FDW="$(pq_rows "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none')
	FROM ev
	WHERE EXISTS (
		SELECT 1 FROM (VALUES ('eu')) v(r)
		WHERE v.r = ev.region AND nextval('ice_fdw_subplan_seq') = 1
	)")"
q "SELECT setval('ice_fdw_subplan_seq', 1, false)" >/dev/null
PQ_SUB_SCAN="$(pq_rows "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none')
	FROM pgcolumnar.iceberg_scan('$MD') AS t(id bigint, region text, amount int)
	WHERE EXISTS (
		SELECT 1 FROM (VALUES ('eu')) v(r)
		WHERE v.r = t.region AND nextval('ice_fdw_subplan_seq') = 1
	)")"
check "partition qual: correlated volatile SubPlan returns id 1 (#2618)" \
	"$PQ_SUB_FDW" "1"
check_text "partition qual: correlated volatile SubPlan matches iceberg_scan (same oracle) (#2618)" \
	"$PQ_SUB_FDW" "$PQ_SUB_SCAN"
q "SELECT setval('ice_fdw_subplan_seq', 1, false)" >/dev/null
check "partition qual: correlated volatile SubPlan prunes no file (Files Pruned: 0) (#2618)" \
	"$(fp "SELECT * FROM ev WHERE EXISTS (SELECT 1 FROM (VALUES ('eu')) v(r) WHERE v.r = ev.region AND nextval('ice_fdw_subplan_seq') = 1)")" "0"

check "partition qual: guarded non-leakproof text::int cast returns no rows without error (#2618)" \
	"$(pq_rows "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM ev WHERE id % 2 = 9 AND region::int = 42")" "none"
check "partition qual: guarded non-leakproof text::int cast prunes no file (Files Pruned: 0) (#2618)" \
	"$(fp "SELECT * FROM ev WHERE id % 2 = 9 AND region::int = 42")" "0"
check "partition qual: guarded division by zero on partition value returns no rows without error (#2618)" \
	"$(pq_rows "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM ev WHERE id % 2 = 9 AND 10 / (CASE WHEN region = 'eu' THEN 0 ELSE 1 END) > 0")" "none"
check "partition qual: guarded CASE with non-leakproof current_setting returns no rows without error (#2618)" \
	"$(pq_rows "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM ev WHERE id % 2 = 9 AND CASE WHEN region = 'eu' THEN current_setting('pgcolumnar.no_such_guc') = 'x' ELSE true END")" "none"

check "partition qual: control: region IN ('eu', 'zz') still prunes the us file (Files Pruned: 1) (#2618)" \
	"$(fp "SELECT * FROM ev WHERE region IN ('eu', 'zz')")" "1"
check "partition qual: control: region IN ('eu', 'zz') returns ids 1 and 2 (#2618)" \
	"$(pq_rows "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM ev WHERE region IN ('eu', 'zz')")" "1,2"
PQ_PARAM_FP="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
	-d "$PGC_DB" -At 2>/dev/null <<'SQLEOF' | grep -oE 'Files Pruned: [0-9]+' | grep -oE '[0-9]+' | head -1
SET plan_cache_mode = force_generic_plan;
PREPARE ice_fdw_part_p(text) AS SELECT * FROM ev WHERE region = $1;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE ice_fdw_part_p('eu');
SQLEOF
)"
PQ_PARAM_ROWS="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
	-d "$PGC_DB" -qtA 2>/dev/null <<'SQLEOF'
SET plan_cache_mode = force_generic_plan;
PREPARE ice_fdw_part_r(text) AS SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM ev WHERE region = $1;
EXECUTE ice_fdw_part_r('eu');
SQLEOF
)"
check "partition qual: control: generic-plan bound parameter still prunes the us file (Files Pruned: 1) (#2618)" \
	"$PQ_PARAM_FP" "1"
check "partition qual: control: generic-plan bound parameter returns ids 1 and 2 (#2618)" \
	"$PQ_PARAM_ROWS" "1,2"

# ---- an invalid option is rejected by the validator -------------------------
check "an unknown table option is refused (FDW_INVALID_OPTION_NAME)" \
	"$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA 2>&1 <<SQLEOF | sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\).*/\1/p' | head -1
\\set VERBOSITY sqlstate
CREATE FOREIGN TABLE bad (id bigint) SERVER ice OPTIONS (nosuch 'x');
SQLEOF
)" "HV00D"

pgc_summary
