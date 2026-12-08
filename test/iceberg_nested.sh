#!/usr/bin/env bash
#
# pgColumnar Iceberg nested columns (#2118): struct, list and map columns read by
# iceberg_scan, iceberg_rest_scan and the pgcolumnar_iceberg foreign table. A
# struct reads into a composite, a list into a 1-D array, a map into an array of a
# composite with attributes named key and value; any depth of struct nesting with
# at most one repeated level on a leaf's path. Nulls come from the file's def
# levels, children bind by field id, and the shapes left out are refused from the
# schema with their SQLSTATEs. The check list follows the revised plan on #2118
# (decisions D1 to D13, arms A1 to A45); each arm's comment names its plan number
# and the mutant it kills.
#
# WRITTEN BEFORE THE CODE. On main every behaviour check here is red: a nested
# declaration is refused at schema binding (0A000 "only top-level primitive columns
# can be read"). The premises and controls are green on main and say what the
# fixture is, so a red cannot come from the fixture.
#
# Fixture: test/fixtures/iceberg/warehouse_nested, written once by
# gen_iceberg_nested.py with pyiceberg and committed with its data files. The
# crafted files (D10 faults, a row split across pages, the amplification pair, the
# legacy list, the id-less file) are written by test/craft_parquet_nested_levels.py
# and committed inside it; this suite runs only that tool's `describe` and `verify`,
# standard library only. The hand-edited variants (v3 initial-default, the deep
# schema, the data-less copy) are written here at test time.
# The Garage arms run against a real S3 implementation when
# PGC_S3_INTEGRATION_ENDPOINT is set; otherwise they print a note.
#
# The pytest twin is test/pytest/test_iceberg_nested.py, every check by the same name.
#
# Usage:  test/iceberg_nested.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

python3 -c 'import json' 2>/dev/null || pgc_skip python "python3 is needed"
# PYARROW, PROBED IN THE SUITE ITSELF (#2394). One premise needs it: the crosscheck
# below runs fixtures/iceberg/crosscheck_nested.py, whose reference reader is
# pyarrow. The suite never imported pyarrow itself, so it fell outside the pyarrow
# population capability_sweep.sh derives from `import pyarrow` in code, while its
# check names (the pyarrow md5, the pyarrow oracle) put it inside the wider one, and
# the sweep's premise that the two derivations agree went red. Without pyarrow the
# crosscheck exited 66 and the premise recorded UNRUN, so the suite read INCOMPLETE
# on the developer box #1215 supports. It is the per-arm idiom of
# native_parquet_flba.sh and arrow_import.sh now: the probe here, and a SKIP under
# the premise's own name when pyarrow is absent. Not `pgc_skip`, which ends the run:
# every other check reads committed literals and runs without pyarrow.
have_pyarrow=0
python3 -c 'import pyarrow.parquet' 2>/dev/null && have_pyarrow=1
HERE="$(dirname "${BASH_SOURCE[0]}")"
FX="$HERE/fixtures/iceberg"
WN="$FX/warehouse_nested"
LEVELS="$HERE/craft_parquet_nested_levels.py"
[ -f "$WN/db/nested/metadata/nested_v1.metadata.json" ] && [ -f "$WN/expected_nested.json" ] \
	|| pgc_skip fixture "the nested warehouse (warehouse_nested) is missing"
MODDIR="$("$PGC_PG_CONFIG" --pkglibdir)"

# ---- relocate, then write the test-time variants ------------------------------
DEST="$PGC_WORKDIR/wn"
rm -rf "$DEST"; mkdir -p "$DEST"
cp -r "$WN/db" "$DEST/db"
chmod -R u+rwX,go+rX "$DEST"
D="$DEST/db"
md() { echo "$D/$1/metadata/$2.metadata.json"; }
V1="$(md nested nested_v1)"; EV="$(md nested nested)"
NPOS="$(md nested nested_pos)"; NEQ="$(md nested nested_eq)"; NDV="$(md nested nested_dv)"
BIG="$(md nested_big nested_big)"; BPOS="$(md nested_big nested_big_pos)"
BEQ="$(md nested_big nested_big_eq)"; BDV="$(md nested_big nested_big_dv)"
REQ="$(md nested_req nested_req)"; WIT="$(md nested_wit nested_wit)"
SKEY="$(md nested_skey nested_skey)"; NEG="$(md nested_neg nested_neg)"
RF="$(md reqflag reqflag)"; RFREQ="$(md reqflag reqflag_req)"
cmd() { echo "$D/c_$1/metadata/c_$1.metadata.json"; }
cfile() { ls "$D/c_$1/data/"*.parquet 2>/dev/null | head -1; }
F1=""
for f in $(ls -tr "$D/nested/data/"*.parquet); do
	case "$(python3 "$LEVELS" describe "$f" --no-levels)" in *'"st.a"'*) F1="$f"; break ;; esac
done
F2="$(ls "$D/nested/data/"0*.parquet | grep -v "^$F1\$" | head -1)"
FBIG="$(ls "$D/nested_big/data/"0*.parquet | head -1)"

# The test-time variants: the v3 initial-default on st.c (A21), the data-less copy
# (A8) and the deep schemas (A30 and its control).
mkdir -p "$D/nested_nofile"
cp -r "$D/nested/metadata" "$D/nested_nofile/metadata"
NOFILE="$D/nested_nofile/metadata/nested_v1.metadata.json"
python3 - "$EV" "$V1" "$D/nested/metadata" <<'PY'
import json, sys
ev, v1, mdir = sys.argv[1:]
m = json.load(open(ev))
m["format-version"] = 3
m["next-row-id"] = 0
for sc in m["schemas"]:
    if sc["schema-id"] == m["current-schema-id"]:
        for f in sc["fields"]:
            if f["name"] == "st":
                for c in f["type"]["fields"]:
                    if c["name"] == "c":
                        c["initial-default"] = 9
json.dump(m, open(f"{mdir}/x_initdef.metadata.json", "w"))
for depth, name in ((5000, "x_deep5k"), (100000, "x_deep100k")):
    m = json.load(open(v1))
    for sc in m["schemas"]:
        for f in sc["fields"]:
            if f["name"] == "st":
                f["type"] = "__DEEP__"
    s = json.dumps(m)
    lvl = '{"type": "struct", "fields": [{"id": %d, "name": "d", "required": false, "type": '
    s = s.replace('"__DEEP__"', "".join(lvl % (100000 + i) for i in range(depth)) + '"int"' + "}]}" * depth)
    open(f"{mdir}/{name}.metadata.json", "w").write(s)
PY
INITDEF="$D/nested/metadata/x_initdef.metadata.json"
# sibling_null (A27): c_sibling's metadata over a data file of the same name whose
# leaves disagree on whether row 0's list is NULL, with equal counts
mkdir -p "$D/c_sibnull/data"
cp -r "$D/c_sibling/metadata" "$D/c_sibnull/metadata"
python3 "$LEVELS" variant sibling_null "$D/c_sibnull/data/$(basename "$(cfile sibling)")"
SIBNULL="$D/c_sibnull/metadata/c_sibling.metadata.json"
DEEP5K="$D/nested/metadata/x_deep5k.metadata.json"
DEEP100K="$D/nested/metadata/x_deep100k.metadata.json"
eval "$(python3 - "$WN/expected_nested.json" <<'PY'
import json, sys
o = json.load(open(sys.argv[1]))["nested_big"]
for k in ("md5_all", "md5_without_99_100", "row_98", "row_101", "st_98", "st_101"):
    print(f"BIG_{k.upper()}='{o[k]}'")
PY
)"

# ---- every value arm's expected text, in one place ----------------------------------
# Each is handed, under its key, to fixtures/iceberg/crosscheck_nested.py, which reads
# the same tables without pgcolumnar and renders them as record_out and array_out would
# (the crosscheck premise below). Row 2 of nested_v1 was written as {"id": 2}, but the
# writer stored ls (and lsl) as PRESENT AND EMPTY: def level 1, not 0 (the row-2 level
# premise below pins it). So ls reads '{}' in row 2, not NULL (#2118, B1).
W_A1='(5,x,"(7)") | NULL | (,,) | (1,y,"()")'
W_A2='(7) | NULL | NULL | ()'
W_A3='(x,5) | NULL | (,) | (y,1)'
W_A4='{1,2} | NULL | {} | {NULL,3}'
W_A5='{"(1,p)"} | {} | {} | {NULL,"(,)"}'
W_A6='("{t1,t2}") | NULL | ({}) | ()'
W_A7_MP='{"(a,1)","(b,)"} | NULL | {} | {"(z,)"}'
W_A7_MS='{"(v,k)"} | NULL | {} | {"(,k2)"}'
W_A42='{"(\"(1,a)\",10)","(\"(,b)\",)"} | NULL'
W_A36='("(1,2)") | NULL | ("(3,)")'
W_A37_RL='{1,2} | NULL | {}'
W_A37_RM='{"(a,1)","(b,2)"} | NULL | {}'
W_A38='(1) | () | (3)'
W_A43='{NULL,3} | {1}'
W_A17B='() | NULL | () | ()'
W_A11='(5,x,"(7)");{1,2};{"(a,1)","(b,)"};{"(1,p)"};("{t1,t2}") | N;N;N;{};N | (,,);{};{};{};({}) | (1,y,"()");{NULL,3};{"(z,)"};{NULL,"(,)"};()'
W_THREE='(5,x,"(7)");{1,2};{"(a,1)","(b,)"} | N;N;N | (,,);{};{} | (1,y,"()");{NULL,3};{"(z,)"}'
W_A16='(5) | NULL | () | (1) | (50) | NULL'
W_A17='() | NULL | () | () | (8) | NULL'
W_A18='() | NULL | () | () | (nb) | NULL'
W_A19_LI='{1,2} | NULL | {} | {NULL,3} | {5000000000} | NULL'
W_A19_MI='{"(a,1)"} | NULL | {} | {"(b,)"} | {"(c,5000000000)"} | NULL'
W_A20='(5,"(7)") | NULL | (,) | (1,"()") | (50,"(70)") | NULL'
W_NWANT='N;{};N | {};{};{} | {NULL,3};{NULL,"(,)"};{"(z,)"}'
W_A24_DELETED='NULL | {} | {b,NULL}'
W_SPAN='1:3000:{0,1}:{2998,2999} 2:2:{7,NULL}:{7,NULL} 3:N:N:N 4:0:{}:{} 5:1:{42}:{42}'

# psql_v SQL -> psql's output with verbose errors. One session.
psql_v() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qXAt 2>&1 <<SQLEOF
\\set VERBOSITY verbose
$1
SQLEOF
}
# rows SQL -> what SQL returned, its lines joined by " ", or "ERROR <state>: <msg>"
rows() {
	local out
	out="$(psql_v "$1;")"
	if grep -q '^ERROR:  ' <<<"$out"; then
		sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): \(.*\)/ERROR \1: \2/p' <<<"$out" | head -1
	else
		out="$(tr '\n' ' ' <<<"$out" | sed 's/ $//')"
		echo "${out:-(empty)}"
	fi
}
# state SQL -> the SQLSTATE SQL raised, or "ok"
state() {
	local out
	out="$(psql_v "$1;")"
	if grep -q '^ERROR:  ' <<<"$out"; then
		sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): .*/\1/p' <<<"$out" | head -1
	else echo ok; fi
}
# refused SQL STATE REGEX -> "STATE (matches)" when SQL raised STATE and its ERROR or
# DETAIL line matches REGEX; otherwise what it raised and its message
refused() {
	local out st
	out="$(psql_v "$1;")"
	if ! grep -q '^ERROR:  ' <<<"$out"; then echo "no error: $(tr '\n' ' ' <<<"$out")"; return; fi
	st="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): .*/\1/p' <<<"$out" | head -1)"
	if [ "$st" = "$2" ] && [ "$(grep -E '^(ERROR|DETAIL):  ' <<<"$out" | grep -cE -- "$3")" -gt 0 ]; then echo "$2 (matches)"
	else echo "$st: [$(sed -n 's/^ERROR:  [0-9A-Z]\{5\}: //p' <<<"$out" | head -1)]"; fi
}
scan() { echo "pgcolumnar.iceberg_scan('$1') AS t($2)"; }
# col FROM-ITEM EXPR -> EXPR::text per row, NULL as "NULL", ordered by id, " | "-joined
col() { rows "SELECT string_agg(coalesce(($2)::text, 'NULL'), ' | ' ORDER BY id) FROM $1"; }
ids() { rows "SELECT string_agg(id::text, ',' ORDER BY id) FROM $1"; }
crashes() {
	local _n
	_n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$_n" in '' | *[!0-9]*) ;; *) echo "$_n" ;; esac
}
survived() {
	local _up _now
	_up="$(q 'SELECT 1')"; _now="$(crashes)"
	if ! [[ "$1" =~ ^[0-9]+$ && "$_now" =~ ^[0-9]+$ ]]; then echo "no (crash count unreadable)"
	elif [ "$_up" = 1 ] && [ "$_now" = "$1" ]; then echo 1
	else echo "no ([$_up], $(( _now - $1 )) backend crashes)"; fi
}
CRASHES_BEFORE="$(crashes)"

# The declarations every arm uses.
TYPES="CREATE TYPE sin AS (x bigint);
CREATE TYPE sfull AS (a int, b text, \"inner\" sin);
CREATE TYPE sba AS (b text, a int);
CREATE TYPE sa AS (a int);
CREATE TYPE sab AS (a int, b text);
CREATE TYPE satext AS (a text);
CREATE TYPE sflat AS (a int, b text, x bigint);
CREATE TYPE szzz AS (zzz int);
CREATE TYPE sc AS (c int);
CREATE TYPE sd AS (d int);
CREATE TYPE salpha AS (alpha int);
CREATE TYPE sbonly AS (b text);
CREATE TYPE salin AS (alpha int, \"inner\" sin);
CREATE TYPE pq AS (p int, q text);
CREATE TYPE pq2 AS (p int, q int);
CREATE TYPE kv AS (key text, value bigint);
CREATE TYPE vk AS (value text, key text);
CREATE TYPE kvonly AS (value bigint);
CREATE TYPE kvx AS (key text, value bigint, extra int);
CREATE TYPE kvarr AS (key text, value int[]);
CREATE TYPE sv AS (v int[]);
CREATE TYPE stags AS (tags text[]);
CREATE TYPE srs AS (a int, b int);
CREATE TYPE sos AS (rs srs);
CREATE TYPE sx AS (x int);
CREATE TYPE sk AS (k1 int, k2 text);
CREATE TYPE kvsk AS (key sk, value bigint);
CREATE DOMAIN intarr AS int[];
CREATE DOMAIN posint AS int CHECK (VALUE > 0);
CREATE TYPE sposint AS (a posint);
CREATE TYPE kvpos AS (key text, value posint);
CREATE SERVER ice FOREIGN DATA WRAPPER pgcolumnar_iceberg;"
q "$TYPES" >/dev/null

# ==== premises: the fixture has the shape each arm needs ========================
missing=""
for m in "$V1" "$EV" "$NPOS" "$NEQ" "$NDV" "$BIG" "$BPOS" "$BEQ" "$BDV" "$REQ" "$WIT" "$SKEY" "$NEG" "$RF" "$RFREQ"; do
	[ -f "$m" ] || missing="$missing $(basename "$m")"
done
for c in span_v1 rgstart absent_el absent_key sibling optkey leftover corrupt_b twolevel amp1 amp50 nm; do
	[ -f "$(cmd "$c")" ] && [ -n "$(cfile "$c")" ] || missing="$missing c_$c"
done
check "premise: the nested warehouse is present with every table's metadata and data file" \
	"${missing:-none missing}" "none missing"

# every Iceberg id of schema 0 (fields, elements, keys, values) is on a node of
# file 1, and the repeated list/key_value groups carry none
check "premise: nested fixture carries a field id on every nested node" \
	"$(python3 "$LEVELS" describe "$F1" --no-levels | python3 -c "
import json, sys
d = json.load(sys.stdin); m = json.load(open(sys.argv[1]))
ice = set()
def walk(t):
    if isinstance(t, dict):
        if t['type'] == 'struct':
            for f in t['fields']: ice.add(f['id']); walk(f['type'])
        elif t['type'] == 'list': ice.add(t['element-id']); walk(t['element'])
        elif t['type'] == 'map': ice.update((t['key-id'], t['value-id'])); walk(t['key']); walk(t['value'])
walk(next(s for s in m['schemas'] if s['schema-id'] == 0))
pq = {n['field_id'] for n in d['schema'] if n['field_id'] is not None}
rep = [n['path'] for n in d['schema'] if n['repetition'] == 'REPEATED' and n['children'] and n['field_id'] is not None]
print(len(ice), ice == pq, rep == [])" "$V1")" \
	"41 True True"
# B1: row 2 of file 1 was written all-NULL, and every list leaf's row-2 entry is (0,0)
# but ls's and lsl's, which are (0,1): present lists with no entries
check "premise: nested_v1 row 2 is NULL on every list leaf but ls and lsl, which are empty" \
	"$(python3 "$LEVELS" describe "$F1" | python3 -c "
import json, sys
d = json.load(sys.stdin)
rep = {n['path'] for n in d['schema'] if n['max_rep'] >= 1 and not n['children']}
out = []
for path, c in d['row_groups'][0]['columns'].items():
    if path in rep:
        lv = c['levels']
        s = [i for i, (r, _) in enumerate(lv) if r == 0]
        out.append(path + '=' + ''.join(f'({r},{x})' for r, x in lv[s[1]:s[2]]))
print(' '.join(out))")" \
	"li.list.element=(0,0) mp.key_value.key=(0,0) mp.key_value.value=(0,0) ls.list.element.p=(0,1) ls.list.element.q=(0,1) ll.list.element.list.element=(0,0) sl.tags.list.element=(0,0) ms.key_value.key=(0,0) ms.key_value.value=(0,0) mi.key_value.key=(0,0) mi.key_value.value=(0,0) lv.list.element=(0,0) lm.list.element.key_value.key=(0,0) lm.list.element.key_value.value=(0,0) ml.key_value.key=(0,0) ml.key_value.value.list.element=(0,0) lsl.list.element.v.list.element=(0,1)"
# Departure 8: every value arm's literal against an independent reader of the same
# tables (crosscheck_nested.py: pyarrow, plus pyiceberg's own scan when importable)
python3 -c 'import json, sys; a = sys.argv[1:]; print(json.dumps(dict(zip(a[::2], a[1::2]))))' \
	A1 "$W_A1" A2 "$W_A2" A3 "$W_A3" A4 "$W_A4" A5 "$W_A5" A6 "$W_A6" A7_MP "$W_A7_MP" A7_MS "$W_A7_MS" \
	A42 "$W_A42" A36 "$W_A36" A37_RL "$W_A37_RL" A37_RM "$W_A37_RM" A38 "$W_A38" A43 "$W_A43" A17B "$W_A17B" \
	A11 "$W_A11" THREE "$W_THREE" A16 "$W_A16" A17 "$W_A17" A18 "$W_A18" A19_LI "$W_A19_LI" A19_MI "$W_A19_MI" \
	A20 "$W_A20" NWANT_POS "$W_NWANT" NWANT_EQ "$W_NWANT" NWANT_DV "$W_NWANT" A24_DELETED "$W_A24_DELETED" \
	SPAN "$W_SPAN" BIG_MD5_ALL "$BIG_MD5_ALL" BIG_MD5_POS "$BIG_MD5_WITHOUT_99_100" \
	BIG_MD5_EQ "$BIG_MD5_WITHOUT_99_100" BIG_MD5_DV "$BIG_MD5_WITHOUT_99_100" BIG_ROW_98 "$BIG_ROW_98" \
	BIG_ROW_101 "$BIG_ROW_101" BIG_ST_98 "$BIG_ST_98" BIG_ST_101 "$BIG_ST_101" > "$PGC_WORKDIR/wants.json"
if [ "$have_pyarrow" = 1 ]; then
	# The probe said pyarrow is here, so a 66 from the crosscheck is a FAIL: the two
	# disagree about the same interpreter.
	XC="$(python3 "$FX/crosscheck_nested.py" "$PGC_WORKDIR/wants.json" "$WN" 2>"$PGC_WORKDIR/crosscheck.err")"; XRC=$?
	echo "note: $(cat "$PGC_WORKDIR/crosscheck.err" 2>/dev/null | tail -1)"
	check "premise: every value arm's expected text matches an independent reader of the fixture" \
		"$XC (rc $XRC)" "mismatches: none (rc 0)"
else
	check_skip "premise: every value arm's expected text matches an independent reader of the fixture" \
		"SKIP  premise: every value arm's expected text matches an independent reader of the fixture (pyarrow not available)" \
		"pyarrow not available"
fi
check "premise: the sibling_null variant's leaves disagree on row 0's list presence with equal counts" \
	"$(python3 "$LEVELS" describe "$D/c_sibnull/data/$(basename "$(cfile sibling)")" | python3 -c "
import json, sys
c = json.load(sys.stdin)['row_groups'][0]['columns']
print(' '.join(k + '=' + ','.join('(%d,%d)' % tuple(x) for x in c['ls.list.element.' + k]['levels']) for k in ('p', 'q')))")" \
	"p=(0,4),(0,4) q=(0,0),(0,4)"
# point 1
check "premise: nested_req holds REQUIRED nodes where it claims" \
	"$(python3 "$LEVELS" describe "$(ls "$D/nested_req/data/"*.parquet | head -1)" --no-levels | python3 -c "
import json, sys
s = {n['path']: n for n in json.load(sys.stdin)['schema']}
print(' '.join(f'{p}={s[p][\"max_def\"]}' for p in ('os.rs.a', 'os.rs.b', 'rl.list.element', 'rm.key_value.value', 'rq.x')))")" \
	"os.rs.a=1 os.rs.b=2 rl.list.element=2 rm.key_value.value=2 rq.x=1"
# point 2
check "premise: nested_big spans three row groups and its long row has one page" \
	"$(python3 "$LEVELS" describe "$FBIG" | python3 -c "
import json, sys
d = json.load(sys.stdin)
rg = d['row_groups']
c = rg[1]['columns']['li.list.element']
lv = c['levels']
# row 150 is the 51st row of row group 1: its entries are one run from the 51st rep 0
starts = [i for i, (r, _) in enumerate(lv) if r == 0]
a, b = starts[50], starts[51]
edges, n = [], 0
for p in c['pages']:
    if p['type'].startswith('DATA_PAGE'):
        edges.append((n, n + p['num_values'])); n += p['num_values']
one = any(lo <= a and b <= hi for lo, hi in edges)
print(len(rg), [g['num_rows'] for g in rg], b - a, one)")" \
	"3 [100, 100, 100] 3000 True"
mkdir -p "$DEST/craftcheck"
cp "$WN/crafted_manifest.json" "$DEST/craftcheck/manifest.json"
for c in span_v1 rgstart absent_el absent_key sibling optkey leftover corrupt_b twolevel amp1 amp50; do
	cp "$(cfile "$c")" "$DEST/craftcheck/$c.parquet"
done
cp "$(cfile nm)" "$DEST/craftcheck/nm_noids.parquet"
VERIFY="$(python3 "$LEVELS" verify "$DEST/craftcheck" 2>&1 | tr '\n' ' ' | sed 's/ $//')"
check "premise: span_v1 splits a row across two DATA_PAGE pages" \
	"$(python3 "$LEVELS" describe "$(cfile span_v1)" | python3 -c "
import json, sys
c = json.load(sys.stdin)['row_groups'][0]['columns']['li.list.element']
print([(p['type'], p['first_rep']) for p in c['pages']])")" \
	"[('DATA_PAGE', 0), ('DATA_PAGE', 1)]"
# point 3
check "premise: nested_wit row 1 has two tags, and sl.c postdates the file" \
	"$(python3 "$LEVELS" describe "$(ls "$D/nested_wit/data/"*.parquet | head -1)" | python3 -c "
import json, sys
d = json.load(sys.stdin); m = json.load(open(sys.argv[1]))
lv = d['row_groups'][0]['columns']['sl.tags.list.element']['levels']
cur = next(s for s in m['schemas'] if s['schema-id'] == m['current-schema-id'])
sl = next(f for f in cur['fields'] if f['name'] == 'sl')
c = next(f['id'] for f in sl['type']['fields'] if f['name'] == 'c')
print(''.join(f'({r},{x})' for r, x in lv), c not in {n['field_id'] for n in d['schema']})" "$WIT")" \
	"(0,4)(1,4)(0,0)(0,2)(0,1) True"
# point 7
check "premise: reqflag metadata marks n required and li's element required over an OPTIONAL file" \
	"$(python3 "$LEVELS" describe "$(ls "$D/reqflag/data/"*.parquet | head -1)" --no-levels | python3 -c "
import json, sys
s = {n['path']: n['repetition'] for n in json.load(sys.stdin)['schema']}
m = json.load(open(sys.argv[1]))
f = {x['name']: x for x in next(s for s in m['schemas'] if s['schema-id'] == m['current-schema-id'])['fields']}
print(f['n']['required'], f['li']['type']['element-required'], s['n'], s['li.list.element'])" "$RFREQ")" \
	"True True OPTIONAL OPTIONAL"
check "premise: nested fixture evolved after the first data file" \
	"$(python3 - "$EV" "$F1" "$F2" "$LEVELS" <<'PY'
import json, subprocess, sys
ev, f1, f2, lv = sys.argv[1:]
m = json.load(open(ev))
sc = {s["schema-id"]: s for s in m["schemas"]}
def fields(s):
    return {f["name"]: f for f in s["fields"]}
s0, cur = fields(sc[0]), fields(sc[m["current-schema-id"]])
st0 = {f["name"]: f for f in s0["st"]["type"]["fields"]}
stc = {f["name"]: f for f in cur["st"]["type"]["fields"]}
ids = lambda f: {n["field_id"] for n in json.loads(subprocess.run([sys.executable, lv, "describe", f, "--no-levels"],
                capture_output=True, text=True).stdout)["schema"]}
i1, i2 = ids(f1), ids(f2)
print(m["current-schema-id"] > 0,
      "a" not in stc and stc["alpha"]["id"] == st0["a"]["id"],
      stc["c"]["id"] not in i1 and stc["c"]["id"] in i2 and cur["added"]["id"] not in i1 and cur["added"]["id"] in i2,
      s0["li"]["type"]["element"] == "int" and cur["li"]["type"]["element"] == "long"
      and s0["mi"]["type"]["value"] == "int" and cur["mi"]["type"]["value"] == "long",
      stc["b"]["id"] != st0["b"]["id"] and st0["b"]["id"] in i1,
      [f["name"] for f in cur["st"]["type"]["fields"]][0] == "inner")
PY
)" \
	"True True True True True True"
check "premise: nested fixture deletes apply" \
	"$(ids "$(scan "$NPOS" "id bigint")") $(ids "$(scan "$NEQ" "id bigint")") $(ids "$(scan "$NDV" "id bigint")") / $(for m in "$BPOS" "$BEQ" "$BDV"; do
		rows "SELECT count(*) || ':' || count(*) FILTER (WHERE id IN (99, 100)) FROM $(scan "$m" "id bigint")"; done | tr '\n' ' ' | sed 's/ $//')" \
	"2,3,4 2,3,4 2,3,4 / 298:0 298:0 298:0"
check "premise: each crafted nested file holds the fault it claims" "$VERIFY" \
	"absent_el=ok absent_key=ok amp1=ok amp50=ok corrupt_b=ok leftover=ok nm_noids=ok optkey=ok rgstart=ok sibling=ok span_v1=ok twolevel=ok"
idonly=""
for c in span_v1 rgstart absent_el absent_key sibling optkey leftover corrupt_b twolevel amp1 amp50 nm; do
	idonly="$idonly $c=$(rows "SELECT count(*) FROM $(scan "$(cmd "$c")" "id bigint")")"
done
check "premise: crafted nested files read with their nested column left out" "${idonly# }" \
	"span_v1=5 rgstart=2 absent_el=2 absent_key=2 sibling=2 optkey=2 leftover=2 corrupt_b=4 twolevel=2 amp1=1 amp50=50 nm=2"
# P4: read_parquet decodes a declared b, so the corruption is real
check "premise: corrupted st.b chunk is refused when b is read (read_parquet)" \
	"$(state "SELECT * FROM pgcolumnar.read_parquet('$(cfile corrupt_b)') AS t(id bigint, st sab)") $(rows "SELECT count(*) FROM pgcolumnar.read_parquet('$(cfile corrupt_b)') AS t(id bigint)")" \
	"XX001 4"

# ==== controls: green on main ===================================================
check "control: the id column alone reads the nested table before and after evolution" \
	"$(ids "$(scan "$V1" "id bigint")") / $(ids "$(scan "$EV" "id bigint")")" "1,2,3,4 / 1,2,3,4,5,6"
check "control: read_parquet reads file 1's li and flattened st as the fixture says" \
	"$(col "pgcolumnar.read_parquet('$F1') AS t(id bigint, li int[])" li) / $(col "pgcolumnar.read_parquet('$F1') AS t(id bigint, st sflat)" st)" \
	"{1,2} | NULL | {} | {NULL,3} / (5,x,7) | NULL | (,,) | (1,y,)"
BIGMD5="md5(string_agg(id || ':' || coalesce(li::text, 'N') || ':' || coalesce(st::text, 'N'), ';' ORDER BY id))"
check "control: read_parquet reads nested_big's li and st to the pyarrow md5" \
	"$(rows "SELECT $BIGMD5 FROM pgcolumnar.read_parquet('$FBIG') AS t(id bigint, li int[], st sab)")" "$BIG_MD5_ALL"
check "control: read_parquet reads span_v1's split row whole" \
	"$(rows "SELECT string_agg(id || ':' || coalesce(cardinality(li)::text, 'N') || ':' || coalesce(li[1:2]::text, 'N') || ':' || coalesce(li[cardinality(li)-1:cardinality(li)]::text, 'N'), ' ' ORDER BY id) FROM pgcolumnar.read_parquet('$(cfile span_v1)') AS t(id bigint, li int[])")" \
	"$W_SPAN"
q "CREATE FOREIGN TABLE f_rf (id bigint, n int) SERVER ice OPTIONS (metadata_path '$RFREQ')" >/dev/null
check "control: a top-level NULL under a required flag reads NULL (iceberg_scan and the foreign table)" \
	"$(col "$(scan "$RFREQ" "id bigint, n int")" "n IS NULL") / $(col f_rf "n IS NULL")" "true | false / true | false"
check "control: a top-level domain column is refused with 42804" \
	"$(state "SELECT * FROM $(scan "$RF" "id bigint, n posint")")" "42804"
B="$(crashes)"
check "control: a 100,000-deep schema is refused by the JSON parser (54001) and the server survives" \
	"$(state "SELECT count(*) FROM $(scan "$DEEP100K" "id bigint")") $(survived "$B")" "54001 1"

# ==== D3/D4: the mapping and the nulls ===========================================
# A1: struct-null at the leaf's own parent; struct-null on def < max_def
check "struct reads into a composite with NULL struct distinct from all-NULL fields" \
	"$(col "$(scan "$V1" "id bigint, st sfull")" st)" "$W_A1"
# A2: nullDef taken from the wrong ancestor
check "struct inside struct reads into a nested composite" \
	"$(col "$(scan "$V1" "id bigint, st sfull")" '(st)."inner"')" "$W_A2"
# A3: bind by position
check "composite binds struct fields by name in any order and subset" \
	"$(col "$(scan "$V1" "id bigint, st sba")" st)" "$W_A3"
# A4: rep_def off by one (empty becomes NULL); NULL element dropped
check "list reads into an array: NULL, empty and NULL element distinct" \
	"$(col "$(scan "$V1" "id bigint, li int[]")" li)" "$W_A4"
# A5: NULL element vs element with NULL fields conflated
check "list of struct reads into an array of composites" \
	"$(col "$(scan "$V1" "id bigint, ls pq[]")" ls)" "$W_A5"
# A6: list-null level taken from the struct
check "struct holding a list reads into a composite with an array field" \
	"$(col "$(scan "$V1" "id bigint, sl stags")" sl)" "$W_A6"
# A7: bind key/value by position (ms is map<string,string> declared (value, key))
check "map reads into key-value composites, bound by attribute name" \
	"$(col "$(scan "$V1" "id bigint, mp kv[]")" mp) / $(col "$(scan "$V1" "id bigint, ms vk[]")" ms)" \
	"$W_A7_MP / $W_A7_MS"
# A42: nested_depth_struct on the REQUIRED key group; key fields bound by position
check "map with a struct key reads into key-value composites" \
	"$(col "$(scan "$SKEY" "id bigint, m kvsk[]")" m)" "$W_A42"
# A36: nested_depth_struct (gives ()); nested_depth_leaf (gives ("(,)"))
check "REQUIRED struct under an optional struct reads by the file's def levels" \
	"$(col "$(scan "$REQ" "id bigint, os sos")" os)" "$W_A36"
# A37: nested_depth_leaf (gives {NULL,NULL} and {"(,)","(,)"})
check "list with a REQUIRED element and map with a REQUIRED value read by def levels" \
	"$(col "$(scan "$REQ" "id bigint, rl int[]")" rl) / $(col "$(scan "$REQ" "id bigint, rm kv[]")" rm)" \
	"$W_A37_RL / $W_A37_RM"
# A38: nested_depth_struct (row 2 NULL)
check "REQUIRED struct with no nullable ancestor is never NULL" \
	"$(col "$(scan "$REQ" "id bigint, rq sx")" rq)" "$W_A38"
# A43: nested_iceberg_required_flag
check "a NULL in an OPTIONAL file element reads NULL though the schema says element-required" \
	"$(col "$(scan "$RFREQ" "id bigint, li int[]")" li)" "$W_A43"
# A17b: nested_witness_per_row (gives (), (), NULL, ())
check "witness under a struct whose only leaf is repeated is read once per row" \
	"$(col "$(scan "$WIT" "id bigint, sl sc")" sl)" "$W_A17B"

# ==== D2/D5/D6: the shapes refused, from the schema ===============================
# A8: the check moved into the reader (the data file is gone from this copy)
check "two repeated levels are refused before any data file is opened" \
	"idonly=$(state "SELECT count(*) FROM $(scan "$NOFILE" "id bigint")") ll=$(refused "SELECT * FROM $(scan "$NOFILE" "id bigint, ll int[]")" 0A000 "repeated level")" \
	"idonly=58P01 ll=0A000 (matches)"
# A9: the depth rule counting only lists
check "list of map, map of list and list of struct of list are refused" \
	"lm=$(refused "SELECT * FROM $(scan "$V1" "id bigint, lm kv[]")" 0A000 "repeated level") ml=$(refused "SELECT * FROM $(scan "$V1" "id bigint, ml kvarr[]")" 0A000 "repeated level") lsl=$(refused "SELECT * FROM $(scan "$V1" "id bigint, lsl sv[]")" 0A000 "repeated level")" \
	"lm=0A000 (matches) ml=0A000 (matches) lsl=0A000 (matches)"
# A13: falling back to scalar binding; an extra attribute ignored
check "a nested declaration of the wrong kind is refused with 42804" \
	"st:int=$(state "SELECT * FROM $(scan "$V1" "id bigint, st int")") li:composite=$(state "SELECT * FROM $(scan "$V1" "id bigint, li sa")") mp:text[]=$(state "SELECT * FROM $(scan "$V1" "id bigint, mp text[]")") mp:no-key=$(state "SELECT * FROM $(scan "$V1" "id bigint, mp kvonly[]")") mp:extra=$(state "SELECT * FROM $(scan "$V1" "id bigint, mp kvx[]")") li:domain=$(state "SELECT * FROM $(scan "$V1" "id bigint, li intarr")")" \
	"st:int=42804 li:composite=42804 mp:text[]=42804 mp:no-key=42804 mp:extra=42804 li:domain=42804"
# A14: a silently NULL attribute
check "a composite attribute that names no struct field is refused with 42703" \
	"$(state "SELECT * FROM $(scan "$V1" "id bigint, st szzz")")" "42703"
# A41: nested_domain_base (binds the base type, returns -5)
q "CREATE FOREIGN TABLE f_dom (id bigint, st sposint) SERVER ice OPTIONS (metadata_path '$NEG')" >/dev/null
check "a domain-typed nested leaf is refused with 42804, also under a pruning filter" \
	"st=$(state "SELECT * FROM $(scan "$NEG" "id bigint, st sposint")") li=$(state "SELECT * FROM $(scan "$NEG" "id bigint, li posint[]")") mi=$(state "SELECT * FROM $(scan "$NEG" "id bigint, mi kvpos[]")") fdw-pruned=$(state "SELECT * FROM f_dom WHERE id > 100")" \
	"st=42804 li=42804 mi=42804 fdw-pruned=42804"
# A21: the check applied at top level only
check "initial-default on a nested field is refused" \
	"$(refused "SELECT * FROM $(scan "$INITDEF" "id bigint, st sc")" 0A000 "initial-default")" "0A000 (matches)"
# A30: no check_stack_depth on the schema walk. 5,000 levels parse as JSON (the
# control above shows 100,000 do not); the walk refuses or binds, and survives.
B="$(crashes)"
st30="$(state "SELECT * FROM $(scan "$DEEP5K" "id bigint, st sd")")"
case "$st30" in 54001 | 42804) d30="refused (54001 or 42804)" ;; *) d30="$st30" ;; esac
check "a deeply nested schema is refused without a crash" "$d30 $(survived "$B")" "refused (54001 or 42804) 1"
check "backend still up after the schema refusals" "$(survived "$CRASHES_BEFORE")" "1"

# ==== D2/D5: the foreign table ======================================================
q "CREATE FOREIGN TABLE fn (id bigint, li int[], ll int[]) SERVER ice OPTIONS (metadata_path '$V1')" >/dev/null
# A10: binding every column up front; fdw_nil_means_all; fdw_whole_row_ignored
check "foreign table refuses an unsupported nested column only when the query reads it" \
	"id=$(ids fn) count=$(rows "SELECT count(*) FROM fn") one=$(rows "SELECT 1 FROM fn") ll=$(state "SELECT ll FROM fn") whole=$(state "SELECT t FROM fn t") json=$(state "SELECT row_to_json(t) FROM fn t")" \
	"id=1,2,3,4 count=4 one=1 1 1 1 ll=0A000 whole=0A000 json=0A000"
q "CREATE FOREIGN TABLE fa (id bigint, st sfull, li int[], mp kv[], ls pq[], sl stags) SERVER ice OPTIONS (metadata_path '$V1')" >/dev/null
ALLCOLS="coalesce(st::text, 'N') || ';' || coalesce(li::text, 'N') || ';' || coalesce(mp::text, 'N') || ';' || coalesce(ls::text, 'N') || ';' || coalesce(sl::text, 'N')"
# A11: per-caller divergence
check "foreign table and iceberg_scan read the same nested rows" \
	"fdw=$(col fa "$ALLCOLS") scan=$(col "$(scan "$V1" "id bigint, st sfull, li int[], mp kv[], ls pq[], sl stags")" "$ALLCOLS")" \
	"fdw=$W_A11 scan=$W_A11"
q "CREATE FOREIGN TABLE f_lt (id bigint, st satext) SERVER ice OPTIONS (metadata_path '$V1')" >/dev/null
# A15: the #2190 check not recursing
check "foreign table refuses a wrongly typed nested leaf before pruning" \
	"$(state "SELECT * FROM f_lt WHERE id > 100")" "42804"
# A44 (P1): pushdown_nonscalar_top
q "CREATE FOREIGN TABLE f_st (id bigint, st sfull) SERVER ice OPTIONS (metadata_path '$V1')" >/dev/null
removed() {
	local out
	out="$(psql_v "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) $1;")"
	if grep -q '^ERROR:  ' <<<"$out"; then sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): .*/ERROR \1/p' <<<"$out" | head -1
	else sed -n 's/^ *\(Rows Removed by Filter: [0-9]*\)$/\1/p' <<<"$out" | head -1; fi
}
W1="(st).a = 5"; W2="st = ROW(5, 'x', ROW(7)::sin)::sfull"
check "filters on a nested column are applied above the scan" \
	"fdw a: $(ids "f_st WHERE $W1") [$(removed "SELECT * FROM f_st WHERE $W1")]; fdw row: $(ids "f_st WHERE $W2") [$(removed "SELECT * FROM f_st WHERE $W2")]; scan: $(ids "$(scan "$V1" "id bigint, st sfull") WHERE $W1")" \
	"fdw a: 1 [Rows Removed by Filter: 3]; fdw row: 1 [Rows Removed by Filter: 3]; scan: 1"
check "backend still up after the foreign-table arms" "$(survived "$CRASHES_BEFORE")" "1"

# ==== D7/D8: ids per file and evolution ==============================================
# A16: bind child by Parquet name
check "renamed nested field reads by id in an older file" \
	"$(col "$(scan "$EV" "id bigint, st salpha")" st)" "$W_A16"
# A17: no witness leaf
check "nested field added later reads NULL in an older file under a present struct" \
	"$(col "$(scan "$EV" "id bigint, st sc")" st)" "$W_A17"
# A18: bind child by name
check "nested field dropped and re-added reads NULL in older files" \
	"$(col "$(scan "$EV" "id bigint, st sbonly")" st)" "$W_A18"
# A19: widening skipped for nested leaves
check "promoted list element and map value widen in older files" \
	"$(col "$(scan "$EV" "id bigint, li bigint[]")" li) / $(col "$(scan "$EV" "id bigint, mi kv[]")" mi)" \
	"$W_A19_LI / $W_A19_MI"
# A20: position within the group
check "reordered struct fields read by id" \
	"$(col "$(scan "$EV" "id bigint, st salin")" st)" "$W_A20"
# A32: silent NULL
check "a nested column in an id-less file is refused under name mapping" \
	"st=$(refused "SELECT * FROM $(scan "$(cmd nm)" "id bigint, st sab")" 0A000 "$(basename "$(cfile nm)")") li=$(col "$(scan "$(cmd nm)" "id bigint, li int[]")" li)" \
	"st=0A000 (matches) li=NULL | NULL"
# A33: misread as a scalar or array
check "legacy two-level list in a data file is refused" \
	"$(refused "SELECT * FROM $(scan "$(cmd twolevel)" "id bigint, li int[]")" 0A000 "$(basename "$(cfile twolevel)")")" \
	"0A000 (matches)"

# ==== D9: deletes ===================================================================
NROWS="coalesce(li::text, 'N') || ';' || coalesce(ls::text, 'N') || ';' || coalesce(mp::text, 'N')"
NCOLS="id bigint, li int[], ls pq[], mp kv[]"
big_after() {	# big_after METADATA -> rows 98 and 101 and the md5 of the rest
	echo "$(rows "SELECT string_agg(id || '=' || coalesce(li::text, 'N') || '/' || coalesce(st::text, 'N'), ' ' ORDER BY id) FROM $(scan "$1" "id bigint, li int[], st sab") WHERE id IN (98, 101)") md5=$(rows "SELECT $BIGMD5 FROM $(scan "$1" "id bigint, li int[], st sab")")"
}
BIGWANT="98=$BIG_ROW_98/$BIG_ST_98 101=$BIG_ROW_101/$BIG_ST_101 md5=$BIG_MD5_WITHOUT_99_100"
# A22: deleted row not consumed; nested_ei_carry
check "position delete at a row-group boundary keeps nested values aligned" \
	"big: $(big_after "$BPOS") nested: $(col "$(scan "$NPOS" "$NCOLS")" "$NROWS")" "big: $BIGWANT nested: $W_NWANT"
# A23
check "equality delete and DV keep later rows' nested values aligned" \
	"big eq: $(big_after "$BEQ") big dv: $(big_after "$BDV") nested eq: $(col "$(scan "$NEQ" "$NCOLS")" "$NROWS") nested dv: $(col "$(scan "$NDV" "$NCOLS")" "$NROWS")" \
	"big eq: $BIGWANT big dv: $BIGWANT nested eq: $W_NWANT nested dv: $W_NWANT"
# A24: coerce ignoring deleted (lv's only over-long element, 'long', is in deleted row 1)
check "a deleted row's nested value is not coerced to the typmod" \
	"deleted: $(col "$(scan "$NPOS" "id bigint, lv varchar(1)[]")" lv) live: $(state "SELECT * FROM $(scan "$V1" "id bigint, lv varchar(1)[]")")" \
	"deleted: $W_A24_DELETED live: 22001"
# A39: nested_ei_carry (cursor not reset per row group)
check "nested columns across three row groups match the pyarrow oracle" \
	"$(rows "SELECT $BIGMD5 FROM $(scan "$BIG" "id bigint, li int[], st sab")")" "$BIG_MD5_ALL"
# A40: decode_page_entry_reset
check "a list row spanning a DATA_PAGE boundary reads whole" \
	"$(rows "SELECT string_agg(id || ':' || coalesce(cardinality(li)::text, 'N') || ':' || coalesce(li[1:2]::text, 'N') || ':' || coalesce(li[cardinality(li)-1:cardinality(li)]::text, 'N'), ' ' ORDER BY id) FROM $(scan "$(cmd span_v1)" "id bigint, li int[]")")" \
	"$W_SPAN"

# ==== D10: malformed files ==========================================================
B="$(crashes)"
# A25: phantom element
check "malformed nested file: continuation at row-group start is refused" \
	"$(refused "SELECT * FROM $(scan "$(cmd rgstart)" "id bigint, li int[]")" XX001 'starts row group 0 with a continuation')" \
	"XX001 (matches)"
# A26: a list NULL and non-empty at once
check "malformed nested file: element of an absent list is refused" \
	"list=$(state "SELECT * FROM $(scan "$(cmd absent_el)" "id bigint, li int[]")") map-key=$(state "SELECT * FROM $(scan "$(cmd absent_key)" "id bigint, m kv[]")")" \
	"list=XX001 map-key=XX001"
# A27: misaligned composites
check "malformed nested file: sibling leaves that disagree are refused" \
	"count: $(refused "SELECT * FROM $(scan "$(cmd sibling)" "id bigint, ls pq[]")" XX001 'hold 2 and 3 elements in one row') presence: $(refused "SELECT * FROM $(scan "$SIBNULL" "id bigint, ls pq[]")" XX001 'disagree on whether a group is NULL')" \
	"count: XX001 (matches) presence: XX001 (matches)"
# A28: nested_optional_key_read (reads (,v))
check "a map whose key is OPTIONAL in the file is refused" \
	"$(refused "SELECT * FROM $(scan "$(cmd optkey)" "id bigint, m kv[]")" XX001 "$(basename "$(cfile optkey)")")" "XX001 (matches)"
# A29: silently dropped
check "malformed nested file: leftover entries in a row group are refused" \
	"$(refused "SELECT * FROM $(scan "$(cmd leftover)" "id bigint, li int[]")" XX001 'holds 3 rows in row group 0, which has 2')" \
	"XX001 (matches)"
# A31 (P4): decoding every leaf of the group
check "an undeclared struct child is never decoded" \
	"a only: $(col "$(scan "$(cmd corrupt_b)" "id bigint, st sa")" st) a and b: $(state "SELECT * FROM $(scan "$(cmd corrupt_b)" "id bigint, st sab")")" \
	"a only: (5) | NULL | () | (1) a and b: XX001"
check "backend still up after the malformed nested files" "$(survived "$B")" "1"

# ==== D11: memory ===================================================================
# A45: nested_elems_in_group_ctx. amp1 and amp50 hold the same 1,000,000 entries per
# leaf in one row group, so everything sized by the row group is the same in both;
# amp1 builds its million composites in one row, amp50 in 50 rows of 20,000. Each is
# read in a fresh session and the backend's VmHWM growth is compared: built in the
# per-row context, amp50's growth stays under a quarter of amp1's. Measured on the
# first green run (PG 18 cassert, three runs): amp1 grew 220,580 to 221,220 kB and
# amp50 38,416 to 38,688 kB, a ratio of 5.70 to 5.76. The threshold 4 leaves about
# 30% margin under the lowest ratio; built in the row group's context the ratio is
# near 1.
hwm_growth() {	# hwm_growth METADATA -> "<kB grown> <elements read>", or the error
	local out
	out="$(rows "SELECT count(*) FROM $(scan "$1" "id bigint");
		SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\s+(\d+) kB')::bigint AS b \\gset
		SELECT (substring(pg_read_file('/proc/self/status') from 'VmHWM:\s+(\d+) kB')::bigint - :b) || ' ' || n
		FROM (SELECT sum(cardinality(ls)) AS n FROM $(scan "$1" "id bigint, ls pq2[]")) s")"
	echo "${out#* }"
}
g1="$(hwm_growth "$(cmd amp1)")"; g50="$(hwm_growth "$(cmd amp50)")"
echo "A45 measured: amp1 grew ${g1%% *} kB, amp50 grew ${g50%% *} kB"
if [[ "$g1" =~ ^[0-9]+\ 1000000$ && "$g50" =~ ^[0-9]+\ 1000000$ ]] && (( ${g1%% *} > 0 && ${g50%% *} * 4 < ${g1%% *} )); then
	a45="yes"
else a45="no (amp1: $g1; amp50: $g50)"; fi
check "peak memory of a long list of composites does not grow with the row count" "$a45" "yes"

# ==== the REST path, against the hermetic fixture catalog ============================
if [ -f "$MODDIR/pgcolumnar_objstore.so" ]; then
	REST_PORT="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
	python3 "$HERE/iceberg_rest_server.py" --port "$REST_PORT" --log "$PGC_WORKDIR/rest.log" \
		--namespace db --table nested --metadata-location "file://$V1" \
		> "$PGC_WORKDIR/rest_server.out" 2>&1 &
	SRV_PID=$!
	trap '_rc=$?; [ -n "${SRV_PID:-}" ] && kill "$SRV_PID" 2>/dev/null; [ -n "${S3_PID:-}" ] && kill "$S3_PID" 2>/dev/null; (exit $_rc); pgc_on_exit' EXIT
	for _ in $(seq 1 50); do grep -q READY "$PGC_WORKDIR/rest_server.out" 2>/dev/null && break; sleep 0.1; done
	check "premise: the nested REST fixture server is up" \
		"$(grep -c READY "$PGC_WORKDIR/rest_server.out" 2>/dev/null)" "1"
	CAT="http://127.0.0.1:$REST_PORT"
	# a local metadata-location from a catalog needs the opt-in (#2435)
	ALLOW="SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1'; SET pgcolumnar.iceberg_rest_allow_local_metadata = on;"
	RC="coalesce(st::text, 'N') || ';' || coalesce(li::text, 'N') || ';' || coalesce(mp::text, 'N')"
	# A12: any per-caller bind divergence
	check "iceberg_rest_scan reads nested columns through the REST catalog" \
		"$(rows "$ALLOW SELECT string_agg($RC, ' | ' ORDER BY id) FROM pgcolumnar.iceberg_rest_scan('$CAT', 'db', 'nested') AS t(id bigint, st sfull, li int[], mp kv[])")" \
		"$W_THREE"
	kill "$SRV_PID" 2>/dev/null; SRV_PID=""
else
	check_unrunnable "premise: the nested REST fixture server is up" MISSING_DEPENDENCY "pgcolumnar_objstore.so is not installed"
	check_unrunnable "iceberg_rest_scan reads nested columns through the REST catalog" MISSING_DEPENDENCY "pgcolumnar_objstore.so is not installed"
fi

# ==== object storage: the hermetic S3 fixture, then Garage when it is set ===============
pg_restart_env() {
	pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m fast -w" >/dev/null 2>&1
	pgc_pg "$* pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1
	for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && return 0; sleep 0.5; done
	return 1
}
S3C="coalesce(st::text, 'N') || ';' || coalesce(li::text, 'N') || ';' || coalesce(mp::text, 'N')"
s3_reads() {	# s3_reads METADATA_URL ALLOW TABLE -> "scan=<rows> fdw=<rows>"
	q "DROP FOREIGN TABLE IF EXISTS $3; CREATE FOREIGN TABLE $3 (id bigint, st sfull, li int[], mp kv[]) SERVER ice OPTIONS (metadata_path '$1')" >/dev/null
	echo "scan=$(rows "$2 SELECT string_agg($S3C, ' | ' ORDER BY id) FROM pgcolumnar.iceberg_scan('$1') AS t(id bigint, st sfull, li int[], mp kv[])") fdw=$(rows "$2 SELECT string_agg($S3C, ' | ' ORDER BY id) FROM $3")"
}
if [ -f "$MODDIR/pgcolumnar_objstore.so" ]; then
	AKID="PGCTESTKEYID"; SECRET="pgctest-secret-shhh"; REGION="pgc-test-1"; BUCKET="pgc-bucket"
	S3_PORT="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
	mkdir -p "$PGC_WORKDIR/s3/$BUCKET/db"
	cp -r "$D/nested" "$PGC_WORKDIR/s3/$BUCKET/db/nested"
	chmod -R u+rwX,go+rX "$PGC_WORKDIR/s3"
	python3 "$HERE/objstore_http_server.py" --dir "$PGC_WORKDIR/s3" --port "$S3_PORT" --log "$PGC_WORKDIR/s3.log" \
		--sigv4-key "$AKID" --sigv4-secret "$SECRET" --sigv4-region "$REGION" \
		> "$PGC_WORKDIR/s3_server.out" 2>&1 &
	S3_PID=$!
	for _ in $(seq 1 50); do grep -q READY "$PGC_WORKDIR/s3_server.out" 2>/dev/null && break; sleep 0.1; done
	check "premise: the nested S3 fixture server is up" "$(grep -c READY "$PGC_WORKDIR/s3_server.out" 2>/dev/null)" "1"
	if pg_restart_env "AWS_ENDPOINT_URL='http://127.0.0.1:$S3_PORT'" "AWS_ACCESS_KEY_ID='$AKID'" \
		"AWS_SECRET_ACCESS_KEY='$SECRET'" "AWS_REGION='$REGION'"; then
		check "nested warehouse over the hermetic S3 fixture matches the local oracle" \
			"$(s3_reads "s3://$BUCKET/db/nested/metadata/nested_v1.metadata.json" "SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1';" f_s3)" \
			"scan=$W_THREE fdw=$W_THREE"
	else
		check "nested warehouse over the hermetic S3 fixture matches the local oracle" "the cluster did not restart" "restarted"
	fi
	kill "$S3_PID" 2>/dev/null; S3_PID=""
else
	check_unrunnable "premise: the nested S3 fixture server is up" MISSING_DEPENDENCY "pgcolumnar_objstore.so is not installed"
	check_unrunnable "nested warehouse over the hermetic S3 fixture matches the local oracle" MISSING_DEPENDENCY "pgcolumnar_objstore.so is not installed"
fi
s3cli() {
	env AWS_ACCESS_KEY_ID="$PGC_S3_INTEGRATION_KEY" AWS_SECRET_ACCESS_KEY="$PGC_S3_INTEGRATION_SECRET" \
		AWS_DEFAULT_REGION="${PGC_S3_INTEGRATION_REGION:-garage}" \
		aws --endpoint-url "$PGC_S3_INTEGRATION_ENDPOINT" "$@"
}
if [ -n "${PGC_S3_INTEGRATION_ENDPOINT:-}" ] && [ -f "$MODDIR/pgcolumnar_objstore.so" ]; then
	IB="${PGC_S3_INTEGRATION_BUCKET:-pgcolumnar-test}"
	IRUN="pgc-nested-$$-$(date +%s)"
	IHOST="$(echo "${PGC_S3_INTEGRATION_ENDPOINT#*://}" | cut -d/ -f1 | cut -d: -f1)"
	if s3cli s3 cp --recursive --only-show-errors "$D/nested" "s3://$IB/$IRUN/db/nested" >/dev/null 2>&1 \
		&& pg_restart_env "AWS_ENDPOINT_URL='$PGC_S3_INTEGRATION_ENDPOINT'" \
			"AWS_ACCESS_KEY_ID='$PGC_S3_INTEGRATION_KEY'" \
			"AWS_SECRET_ACCESS_KEY='$PGC_S3_INTEGRATION_SECRET'" \
			"AWS_REGION='${PGC_S3_INTEGRATION_REGION:-garage}'"; then
		IALLOW="SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1,$IHOST';"
		g="$(s3_reads "s3://$IB/$IRUN/db/nested/metadata/nested_v1.metadata.json" "$IALLOW" f_garage)"
		check "PGC_S3_INTEGRATION: nested warehouse on Garage reads the local oracle" "${g%% fdw=*}" "scan=$W_THREE"
		check "PGC_S3_INTEGRATION: foreign table over a nested Garage table reads the local oracle" \
			"$(rows "$IALLOW SELECT string_agg($S3C, ' | ' ORDER BY id) FROM f_garage")" "$W_THREE"
		s3cli s3 rm --recursive --only-show-errors "s3://$IB/$IRUN/" >/dev/null 2>&1 \
			|| echo "note: could not remove s3://$IB/$IRUN/"
	else
		echo "note: integration endpoint set but the upload or the restart failed; the Garage arms are not run"
	fi
else
	echo "note: PGC_S3_INTEGRATION_ENDPOINT unset (or no object-store module); the Garage arms are not run"
fi

pgc_summary
