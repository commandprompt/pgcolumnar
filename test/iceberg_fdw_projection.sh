#!/usr/bin/env bash
# Regression: the Iceberg FDW pushes projection down (decodes only the columns a
# query references), and doing so must not change results. The reader already
# supports a needTop mask; this asserts the FDW passes it correctly by comparing
# every projection shape against bare iceberg_scan (which reads all columns).
#
# The performance win itself (a narrow projection over a wide table decodes far
# fewer columns) is not asserted here because timing is environment-dependent; it
# was measured out of band (a 1-of-40-column scan ran ~5x faster than the same
# query before the pushdown). This suite pins the CORRECTNESS of the pushdown.
set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

python3 -c 'import json' 2>/dev/null || pgc_skip python "python3 is needed"
FX="$(dirname "${BASH_SOURCE[0]}")/fixtures/iceberg/warehouse_wide"
[ -f "$(ls "$FX"/db/wide/data/*.parquet 2>/dev/null | head -1)" ] \
	|| pgc_skip fixture "wide iceberg fixture is missing"

DEST="$PGC_WORKDIR/wh"; rm -rf "$DEST"; mkdir -p "$DEST"
cp -r "$FX/db" "$DEST/db"; chmod -R u+rwX "$DEST"
MD="$(ls "$DEST"/db/wide/metadata/*.metadata.json | sort | tail -1)"

COLS="k bigint$(for i in $(seq 0 11); do printf ', c%d text' "$i"; done)"
q "CREATE SERVER ice FOREIGN DATA WRAPPER pgcolumnar_iceberg" >/dev/null
q "CREATE FOREIGN TABLE w ($COLS) SERVER ice OPTIONS (metadata_path '$MD')" >/dev/null

# Each projection shape: the FDW (projected) must equal iceberg_scan (all columns).
# One literal check per shape, so the grader reads each name: a helper that built
# "$name : ..." left all six names unreadable.
fdw_of()  { q "SELECT $1 FROM w ${2:-}"; }
scan_of() { q "SELECT $1 FROM pgcolumnar.iceberg_scan('$MD') AS t($COLS) ${2:-}"; }
# check_text: with the metadata unreadable both sides failed, read empty, and all
# six shapes passed (measured).
check_text "one column : FDW projection matches iceberg_scan" \
	"$(fdw_of "string_agg(c0, ',' ORDER BY k)")" "$(scan_of "string_agg(c0, ',' ORDER BY k)")"
check_text "three columns : FDW projection matches iceberg_scan" \
	"$(fdw_of "string_agg(c0||c5||c11, ',' ORDER BY k)")" "$(scan_of "string_agg(c0||c5||c11, ',' ORDER BY k)")"
check_text "whole row : FDW projection matches iceberg_scan" \
	"$(fdw_of "string_agg(k||c0||c6||c11, ',' ORDER BY k)")" "$(scan_of "string_agg(k||c0||c6||c11, ',' ORDER BY k)")"
check_text "count only (no column referenced) : FDW projection matches iceberg_scan" \
	"$(fdw_of "count(*)")" "$(scan_of "count(*)")"
check_text "filter references an unselected column : FDW projection matches iceberg_scan" \
	"$(fdw_of "string_agg(c1, ',' ORDER BY k)" "WHERE c7 = 'c7r10'")" \
	"$(scan_of "string_agg(c1, ',' ORDER BY k)" "WHERE c7 = 'c7r10'")"
check_text "select one, filter another : FDW projection matches iceberg_scan" \
	"$(fdw_of "string_agg(c2, ',' ORDER BY k)" "WHERE c9 = 'c9r5' OR c9 = 'c9r6'")" \
	"$(scan_of "string_agg(c2, ',' ORDER BY k)" "WHERE c9 = 'c9r5' OR c9 = 'c9r6'")"

# ---- a column before the referenced one binds no field in the file (#2353) --
# The reader skips a declared column that binds no field of the data file (a
# column the file predates, or a dropped one), so its bound targets stop lining
# up with attribute numbers from that column on. The projection mask was built
# by attribute and read by target, so the referenced column was skipped and read
# NULL, and a filter on it dropped every row. SELECT * of the added-column table
# references every column and stayed right, which is the premise below.
#
# added.metadata.json: the same snapshot under a schema 1 that adds "added"
# (field 14), which the data file was written without.
python3 - "$MD" "$(dirname "$MD")/added.metadata.json" <<'PY'
import json, sys
m = json.load(open(sys.argv[1]))
old = [s for s in m["schemas"] if s["schema-id"] == m["current-schema-id"]][0]
m["schemas"].append({"type": "struct", "schema-id": 1, "fields": old["fields"] + [
    {"id": 14, "name": "added", "required": False, "type": "string"}]})
m["current-schema-id"] = 1
m["last-column-id"] = 14
json.dump(m, open(sys.argv[2], "w"))
PY
MDA="$(dirname "$MD")/added.metadata.json"
COLSA="k bigint, added text$(for i in $(seq 0 11); do printf ', c%d text' "$i"; done)"
COLSD="k bigint, gone text$(for i in $(seq 0 11); do printf ', c%d text' "$i"; done)"
q "CREATE FOREIGN TABLE wa ($COLSA) SERVER ice OPTIONS (metadata_path '$MDA')" >/dev/null
q "CREATE FOREIGN TABLE wd ($COLSD) SERVER ice OPTIONS (metadata_path '$MD')" >/dev/null
q "ALTER FOREIGN TABLE wd DROP COLUMN gone" >/dev/null
# the Parquet FDW over the same data file, with the same dropped column: its
# mask follows the same convention, so it is pinned beside the Iceberg one
PQF="$(ls "$DEST"/db/wide/data/*.parquet | head -1)"
q "CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet" >/dev/null
q "CREATE FOREIGN TABLE pd ($COLSD) SERVER pq OPTIONS (path '$PQF')" >/dev/null
q "ALTER FOREIGN TABLE pd DROP COLUMN gone" >/dev/null

# Read through iceberg_scan, the oracle, not through wa: a premise must hold for
# every mutant of the code under test (#2355 review, B2).
check_text "premise: added column before it : the added column reads null on every row" \
	"$(q "SELECT count(*) FILTER (WHERE added IS NULL) || '/' || count(*) FROM pgcolumnar.iceberg_scan('$MDA') AS t($COLSA)")" \
	"$(scan_of "count(*) || '/' || count(*)")"
check_text "premise: added column before it : select-star matches iceberg_scan" \
	"$(q "SELECT * FROM wa ORDER BY k")" \
	"$(q "SELECT * FROM pgcolumnar.iceberg_scan('$MDA') AS t($COLSA) ORDER BY k")"
check_text "added column before it : one column matches iceberg_scan" \
	"$(q "SELECT string_agg(c0, ',' ORDER BY k) FROM wa")" "$(scan_of "string_agg(c0, ',' ORDER BY k)")"
check_text "added column before it : a filter on the column keeps its rows" \
	"$(q "SELECT count(*) FROM wa WHERE c7 = 'c7r10'")" "$(scan_of "count(*)" "WHERE c7 = 'c7r10'")"
check_text "added column before it : a join reads the column" \
	"$(q "SELECT string_agg(wa.c5, ',' ORDER BY k) FROM wa JOIN w USING (k)")" \
	"$(scan_of "string_agg(c5, ',' ORDER BY k)")"
check_text "dropped column before it : one column matches iceberg_scan" \
	"$(q "SELECT string_agg(c0, ',' ORDER BY k) FROM wd")" "$(scan_of "string_agg(c0, ',' ORDER BY k)")"
check_text "dropped column before it : select-star matches iceberg_scan" \
	"$(q "SELECT * FROM wd ORDER BY k")" "$(scan_of "*" "ORDER BY k")"
check_text "parquet FDW, dropped column before it : one column matches iceberg_scan" \
	"$(q "SELECT string_agg(c3, ',' ORDER BY k) FROM pd")" "$(scan_of "string_agg(c3, ',' ORDER BY k)")"

check "backend alive" "$(q 'SELECT 1')" "1"
pgc_summary
