#!/usr/bin/env bash
#
# pgColumnar Iceberg time travel (#2113): reading an Iceberg table as it was at a
# snapshot id, at a point in time, or at a branch or tag, through iceberg_scan,
# iceberg_data_files, iceberg_rest_scan and the pgcolumnar_iceberg foreign table,
# with the schema that snapshot was written under. The check list follows the
# revised plan on #2113 (decisions D1 to D8, arms A1 to A48); each arm's comment
# names its plan number and the mutant it kills.
# The section for #2404 reads nested columns (db.ttnest) as of a snapshot whose
# schema differs from the current one, and the section for #2405 checks that a
# nested refusal names the schema the struct was bound through.
#
# WRITTEN BEFORE THE CODE. On main every behaviour check here is red: the selector
# overloads do not exist (42883) and the foreign table refuses the options
# (HV00D). The premises and controls are green on main, and say what the fixture
# is, so a red cannot come from the fixture.
#
# Fixture: test/fixtures/iceberg/warehouse_tt, written by gen_iceberg_timetravel.py
# with pyiceberg and committed with its data files, plus warehouse_del's
# ttdel.metadata.json. The hand-edited variants are written at test time, beside
# a relocated copy, by gen_iceberg_timetravel_variants.py (standard library only).
# The integration arms run against a real S3 implementation when
# PGC_S3_INTEGRATION_ENDPOINT is set, and against a real Iceberg REST catalog when
# PGC_ICEBERG_REST_INTEGRATION_URI is set as well; otherwise each prints a note.
#
# The pytest twin is test/pytest/test_iceberg_time_travel.py, every check by the
# same name.
#
# Usage:  test/iceberg_time_travel.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

python3 -c 'import json' 2>/dev/null || pgc_skip python "python3 is needed"
HERE="$(dirname "${BASH_SOURCE[0]}")"
FX="$HERE/fixtures/iceberg"
WHT="$FX/warehouse_tt"
WHD="$FX/warehouse_del"
[ -f "$WHT/db/tt/metadata/tt.metadata.json" ] && [ -f "$WHD/db/t/metadata/ttdel.metadata.json" ] \
	|| pgc_skip fixture "the time-travel warehouse (warehouse_tt) is missing"

# ---- relocate, then write the variants beside the copy ------------------------
DEST="$PGC_WORKDIR/tt"; DDEST="$PGC_WORKDIR/del"
rm -rf "$DEST" "$DDEST"; mkdir -p "$DEST" "$DDEST"
cp -r "$WHT/db" "$DEST/db"; cp -r "$WHD/db" "$DDEST/db"
chmod -R u+rwX,go+rX "$DEST" "$DDEST"
MDDIR="$DEST/db/tt/metadata"
TT="$MDDIR/tt.metadata.json"
STALE="$MDDIR/tt_stale.metadata.json"
ROLL="$DEST/db/ttroll/metadata/ttroll.metadata.json"
PART="$DEST/db/ttpart/metadata/ttpart.metadata.json"
TTDEL="$DDEST/db/t/metadata/ttdel.metadata.json"
VARS="$(python3 "$FX/gen_iceberg_timetravel_variants.py" "$MDDIR" "$DDEST/db/t/metadata" 2>&1)"
vpath() { local p; p="$(sed -n "s/^$1=//p" <<<"$VARS")"; echo "${p:-no-variant-$1}"; }

# ---- the values every arm needs, read from the relocated metadata and the oracle
# S1..S4 come from the main snapshot-log in order, Sb from refs.audit. Each as_of
# is printed twice: AS_* for the function (a timestamptz literal) and Z_* in the
# strict ISO form the foreign-table option accepts.
eval "$(python3 - "$TT" "$WHT/expected_tt.json" "$ROLL" "$PART" "$TTDEL" <<'PY'
import datetime, json, sys
tt, orc, roll, part, ttdel = (json.load(open(p)) for p in sys.argv[1:])
log = tt["snapshot-log"]
v = {}
for i, e in enumerate(log, 1):
    v[f"S{i}"], v[f"T{i}"] = e["snapshot-id"], e["timestamp-ms"]
v["SB"] = tt["refs"]["audit"]["snapshot-id"]
v["TB"] = next(s["timestamp-ms"] for s in tt["snapshots"] if s["snapshot-id"] == v["SB"])
E = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
def at(us, off_min=0):
    d = E + datetime.timedelta(microseconds=us) + datetime.timedelta(minutes=off_min)
    return d
def fn(us):                      # timestamptz literal, microseconds, UTC
    return at(us).strftime("%Y-%m-%d %H:%M:%S.%f") + "+00"
def iso(ms, off_min=0):          # strict ISO, milliseconds, Z or a numeric offset
    d = at(ms * 1000, off_min)
    s = d.strftime("%Y-%m-%dT%H:%M:%S.") + "%03d" % (ms % 1000)
    if off_min == 0:
        return s + "Z"
    sign = "+" if off_min > 0 else "-"
    return s + "%s%02d:%02d" % (sign, abs(off_min) // 60, abs(off_min) % 60)
ms = lambda x: x * 1000
v["AS_A3"] = fn(ms((v["T2"] + v["TB"]) // 2))
v["AS_A4"] = fn(ms(v["T2"]))
v["AS_A5"] = fn(ms(v["T2"]) - 400)
v["AS_A6"] = fn(ms((v["TB"] + v["T3"]) // 2))
v["AS_BEFORE"] = fn(ms(v["T1"] - 1000))
v["AS_DANG"] = fn(ms((v["T1"] + v["T2"]) // 2))
v["AS_SKEW1"] = fn(ms(v["T1"] + 2500))
v["AS_SKEW2"] = fn(ms(v["T1"] + 3500))
v["AS_S1"] = fn(ms(v["T1"]))
v["W_S2"] = fn(ms(v["T2"]))[:-3]
v["W_S2P14"] = fn(ms(v["T2"]) + 14 * 3600 * 1000000)[:-3]
v["Z_S1"] = iso(v["T1"])
v["Z_S2"] = iso(v["T2"])
v["Z_S2M7"] = iso(v["T2"], -7 * 60)
v["Z_S2P530"] = iso(v["T2"], 5 * 60 + 30)
v["Z_S2SP"] = iso(v["T2"]).replace("T", " ", 1)
v["Z_S2P0530"] = iso(v["T2"], 5 * 60 + 30)[:-3] + iso(v["T2"], 5 * 60 + 30)[-2:]
v["Z_S2P05"] = iso(v["T2"], 5 * 60)[:-3]
v["Z_S2P15"] = iso(v["T2"], 15 * 60)
v["Z_S2LATE"] = iso(v["T2"] + 30 * 60 * 1000)
rl = roll["snapshot-log"]
v["R1"], v["R2"] = rl[0]["snapshot-id"], rl[1]["snapshot-id"]
v["AS_ROLL_AFTER3"] = fn(ms(rl[2]["timestamp-ms"] + 10))
v["AS_ROLL_BETWEEN"] = fn(ms((rl[1]["timestamp-ms"] + rl[2]["timestamp-ms"]) // 2))
v["ROLL_LOG"] = ",".join(str(e["snapshot-id"]) for e in rl)
v["P1"] = part["snapshot-log"][0]["snapshot-id"]
v["SA"], v["SD"] = ttdel["snapshots"][0]["snapshot-id"], ttdel["snapshots"][1]["snapshot-id"]
for lab in ("S1", "S2", "Sb", "S3", "S4"):
    v["IDS_" + lab.upper()] = ",".join(str(r["1"]) for r in orc["tt"][lab]["rows"])
v["ORACLE_COUNTS"] = " ".join(f"{lab} {len(orc['tt'][lab]['rows'])}" for lab in ("S1", "S2", "Sb", "S3", "S4"))
v["FILES_S1"] = ",".join(f["file_basename"] for f in orc["tt"]["S1"]["files"])
v["FILES_SB"] = ",".join(f["file_basename"] for f in orc["tt"]["Sb"]["files"])
v["NFILES_S1"] = len(orc["tt"]["S1"]["files"])
v["NFILES_P1"] = len(orc["ttpart"]["S1"]["files"])
v["ALL_FILES"] = " ".join(f["file_basename"] for lab in orc["tt"] for f in orc["tt"][lab]["files"])
v["P1_BOUNDS"] = ";".join(",".join(map(str, f["bounds_field_ids"])) for f in orc["ttpart"]["S1"]["files"])
for k, x in v.items():
    print(f"{k}='{x}'")
PY
)"

# psql_v SQL -> psql's output with verbose errors ("ERROR:  <SQLSTATE>: <message>",
# then DETAIL, HINT and CONTEXT lines). One session, so SET and PREPARE carry.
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
# state SQL -> the SQLSTATE SQL raised, or "ok" when it raised none
state() {
	local out
	out="$(psql_v "$1;")"
	if grep -q '^ERROR:  ' <<<"$out"; then
		sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): .*/\1/p' <<<"$out" | head -1
	else echo ok; fi
}
# refused SQL STATE FIELD REGEX -> "STATE (FIELD matches)" when SQL raised STATE and
# its FIELD line (ERROR, DETAIL, HINT or CONTEXT) matches REGEX; otherwise what it
# raised and that line, or "no error: <rows>"
refused() {
	local out st line
	out="$(psql_v "$1;")"
	if ! grep -q '^ERROR:  ' <<<"$out"; then echo "no error: $(tr '\n' ' ' <<<"$out")"; return; fi
	st="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): .*/\1/p' <<<"$out" | head -1)"
	line="$(sed -n "s/^$3:  //p" <<<"$out" | head -1)"
	if [ "$st" = "$2" ] && grep -qE -- "$4" <<<"$line"; then echo "$2 ($3 matches)"
	else echo "$st: $3 [$line]"; fi
}
ids() {	# ids FROM-ITEM -> the ids it returns, in order, comma-joined
	rows "SELECT string_agg(id::text, ',' ORDER BY id) FROM $1"
}
scan() { echo "pgcolumnar.iceberg_scan('$1', $2)"; }
crashes() {
	local _n
	_n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$_n" in '' | *[!0-9]*) ;; *) echo "$_n" ;; esac
}
survived() {	# survived BEFORE -> "1" when the server answers and no backend died since
	local _up _now
	_up="$(q 'SELECT 1')"; _now="$(crashes)"
	if ! [[ "$1" =~ ^[0-9]+$ && "$_now" =~ ^[0-9]+$ ]]; then echo "no (crash count unreadable)"
	elif [ "$_up" = 1 ] && [ "$_now" = "$1" ]; then echo 1
	else echo "no ([$_up], $(( _now - $1 )) backend crashes)"; fi
}
CRASHES_BEFORE="$(crashes)"

# ==== premises: the fixture has the shape each arm needs ========================
missing=""
for f in $ALL_FILES; do
	[ -n "$(find "$DEST/db/tt" -name "$f" -print -quit)" ] || missing="$missing $f"
done
check "premise: the time-travel fixture is present with every data file the oracle names" \
	"${missing:-none missing}" "none missing"
check "premise: Sb is in snapshots and absent from snapshot-log" \
	"$(python3 -c "
import json,sys; m=json.load(open(sys.argv[1])); sb=$SB
print(any(s['snapshot-id']==sb for s in m['snapshots']), any(e['snapshot-id']==sb for e in m['snapshot-log']))" "$TT")" \
	"True False"
check "premise: the oracle holds S1 3, S2 5, Sb 7, S3 7, S4 6 rows" \
	"$ORACLE_COUNTS" "S1 3 S2 5 Sb 7 S3 7 S4 6"
check "premise: gone is in schema 0 and absent from the current schema" \
	"$(python3 -c "
import json,sys; m=json.load(open(sys.argv[1])); sc={s['schema-id']:[f['name'] for f in s['fields']] for s in m['schemas']}
print('gone' in sc[0], 'gone' in sc[m['current-schema-id']])" "$TT")" \
	"True False"
check "premise: the default spec's source ids are absent from schema 0, whose own k is id 3" \
	"$(python3 -c "
import json,sys; m=json.load(open(sys.argv[1])); s0={f['id']:f['name'] for f in next(s for s in m['schemas'] if s['schema-id']==0)['fields']}
sp=next(p for p in m['partition-specs'] if p['spec-id']==m['default-spec-id'])
print(sorted(f['source-id'] for f in sp['fields']), [i for i in (6,7) if i in s0], s0.get(3))" "$TT")" \
	"[6, 7] [] k"
check "premise: the rollback table's snapshot-log is S1, S2, S1" "$ROLL_LOG" "$R1,$R2,$R1"
check "premise: pre2000's log entries are both before 946684800000" \
	"$(python3 -c "
import json,sys; m=json.load(open(sys.argv[1])); print([e['timestamp-ms'] for e in m['snapshot-log']])" "$(vpath pre2000)")" \
	"[946684798000, 946684799000]"
check "premise: stale's current snapshot is S2 under schema 0 and its current schema is another" \
	"$(python3 -c "
import json,sys; m=json.load(open(sys.argv[1])); c=m['current-snapshot-id']; s=next(x for x in m['snapshots'] if x['snapshot-id']==c)
print(c, s['schema-id'], m['current-schema-id'] != 0)" "$STALE")" \
	"$S2 0 True"
check "premise: ttpart's S1 files carry no bounds for k and its default spec is identity on k's id 2" \
	"$P1_BOUNDS $(python3 -c "
import json,sys; m=json.load(open(sys.argv[1])); sp=next(p for p in m['partition-specs'] if p['spec-id']==m['default-spec-id'])
print([(f['source-id'], f['transform']) for f in sp['fields']])" "$PART")" \
	"1;1;1 [(2, 'identity')]"
check "premise: skew's log is not in time order and holds a tie" \
	"$(python3 -c "
import json,sys; t=[e['timestamp-ms'] for e in json.load(open(sys.argv[1]))['snapshot-log']]
print(t != sorted(t), len(t) != len(set(t)))" "$(vpath skew)")" \
	"True True"

# ==== controls: what main reads today, the baseline the arms move ===============
check "control: no selector reads S4's rows" "$(ids "pgcolumnar.iceberg_scan('$TT') AS t(id bigint)")" "$IDS_S4"
check "control: no selector refuses gone (42703)" \
	"$(state "SELECT * FROM pgcolumnar.iceberg_scan('$TT') AS t(id bigint, gone text)")" "42703"
check "control: no selector on stale reads the new name as NULL for S2's rows" \
	"$(rows "SELECT string_agg(coalesce(name, '-'), ',' ORDER BY id) FROM pgcolumnar.iceberg_scan('$STALE') AS t(id bigint, name text)")" \
	"-,-,-,-,-"
check "control: iceberg_scan(NULL) returns zero rows" \
	"$(rows "SELECT count(*) FROM pgcolumnar.iceberg_scan(NULL) AS t(id bigint)")" "0"
check "control: ttdel's current snapshot Sd drops rows 2 and 4" \
	"$(ids "pgcolumnar.iceberg_scan('$TTDEL') AS t(id bigint)")" "1,3,5"
check "control: ttdel's Sa read as the current snapshot keeps rows 2 and 4 and lists one file" \
	"$(ids "pgcolumnar.iceberg_scan('$(vpath sa_current)') AS t(id bigint)") $(rows "SELECT count(*) FROM pgcolumnar.iceberg_data_files('$(vpath sa_current)')")" \
	"1,2,3,4,5 1"

# ==== D1: the SQL surface ========================================================
# Three typed overloads per function, the selector last, named snapshot_id, as_of
# and ref, none STRICT; the existing one-argument forms untouched.
check "D1: twelve selector overloads with these names and types, none STRICT" \
	"$(rows "SELECT string_agg(format('%s %s %s', p.oid::regprocedure, array_to_string(p.proargnames[1:p.pronargs], ','), p.proisstrict), '; ' ORDER BY p.oid::regprocedure::text COLLATE \"C\")
	         FROM pg_proc p WHERE p.pronamespace = 'pgcolumnar'::regnamespace
	          AND ((p.proname IN ('iceberg_scan', 'iceberg_data_files') AND p.pronargs = 2)
	               OR (p.proname = 'iceberg_rest_scan' AND p.pronargs = 4))")" \
	"pgcolumnar.iceberg_data_files(text,bigint) metadata_path,snapshot_id f; pgcolumnar.iceberg_data_files(text,text) metadata_path,ref f; pgcolumnar.iceberg_data_files(text,timestamp with time zone) metadata_path,as_of f; pgcolumnar.iceberg_rest_scan(text,text,text,bigint) catalog_uri,namespace,table_name,snapshot_id f; pgcolumnar.iceberg_rest_scan(text,text,text,text) catalog_uri,namespace,table_name,ref f; pgcolumnar.iceberg_rest_scan(text,text,text,timestamp with time zone) catalog_uri,namespace,table_name,as_of f; pgcolumnar.iceberg_rest_scan(text,text[],text,bigint) catalog_uri,namespace,table_name,snapshot_id f; pgcolumnar.iceberg_rest_scan(text,text[],text,text) catalog_uri,namespace,table_name,ref f; pgcolumnar.iceberg_rest_scan(text,text[],text,timestamp with time zone) catalog_uri,namespace,table_name,as_of f; pgcolumnar.iceberg_scan(text,bigint) metadata_path,snapshot_id f; pgcolumnar.iceberg_scan(text,text) metadata_path,ref f; pgcolumnar.iceberg_scan(text,timestamp with time zone) metadata_path,as_of f"
check "D1: a positional bigint picks snapshot_id and a positional timestamptz picks as_of" \
	"$(ids "$(scan "$TT" "$S1::bigint") AS t(id bigint)") $(ids "$(scan "$TT" "'$AS_S1'::timestamptz") AS t(id bigint)")" \
	"$IDS_S1 $IDS_S1"
check "D1: as_of takes a date, a timestamp and a timestamptz (each in the future reads S4)" \
	"$(ids "$(scan "$TT" "as_of => date '2100-01-01'") AS t(id bigint)") $(ids "$(scan "$TT" "as_of => timestamp '2100-01-01 00:00'") AS t(id bigint)") $(ids "$(scan "$TT" "as_of => timestamptz '2100-01-01 00:00+00'") AS t(id bigint)")" \
	"$IDS_S4 $IDS_S4 $IDS_S4"
# T2 (jdatcmd on #2113): a timestamp (or date) as_of is wall time in the session's
# TimeZone, converted by core before the call. At +14 h, S2's UTC wall time is the
# instant 14 h before S2, before S1 (22023); the same wall time 14 h later is S2's
# instant exactly. The inverted direction reads S4 for both.
KIRI="SET timezone = 'Pacific/Kiritimati';"
check "D1: under TimeZone Pacific/Kiritimati a timestamp as_of is wall time there: S2's UTC wall time is 14 h before S2 (22023), and 14 h later reads S2" \
	"$(state "$KIRI SELECT * FROM $(scan "$TT" "as_of => timestamp '$W_S2'") AS t(id bigint)") $(rows "$KIRI SELECT string_agg(id::text, ',' ORDER BY id) FROM $(scan "$TT" "as_of => timestamp '$W_S2P14'") AS t(id bigint)")" \
	"22023 $IDS_S2"
check "D1: two named selectors are 42883 while either alone reads" \
	"$(state "SELECT * FROM pgcolumnar.iceberg_scan('$TT', snapshot_id => $S1, ref => 'v1') AS t(id bigint)") $(ids "$(scan "$TT" "ref => 'v1'") AS t(id bigint)")" \
	"42883 $IDS_S1"

# ==== D4: snapshot_id ============================================================
# A1: the walker reads the selected snapshot, not current
check "snapshot_id S1 returns S1's rows" "$(ids "$(scan "$TT" "snapshot_id => $S1") AS t(id bigint)")" "$IDS_S1"

# ==== D4: as_of ===================================================================
# A3: "first entry >= as_of" gives Sb or S3
check "as_of between S2 and Sb returns S2" "$(ids "$(scan "$TT" "as_of => '$AS_A3'") AS t(id bigint)")" "$IDS_S2"
# A4: < instead of <= gives S1
check "as_of exactly at S2's timestamp-ms returns S2" "$(ids "$(scan "$TT" "as_of => '$AS_A4'") AS t(id bigint)")" "$IDS_S2"
# A5: rounding instead of floor gives S2
check "as_of 0.4 ms before S2 returns S1" "$(ids "$(scan "$TT" "as_of => '$AS_A5'") AS t(id bigint)")" "$IDS_S1"
# A6: resolving from snapshots instead of snapshot-log gives Sb (ids 90, 91)
check "as_of after Sb and before S3 returns S2, not the branch commit Sb" \
	"$(ids "$(scan "$TT" "as_of => '$AS_A6'") AS t(id bigint)")" "$IDS_S2"
# A7: "last entry in log order" gives S4 at both; last-wins on the tie gives S4 at T1+2.5s
check "skew: the greatest timestamp at or before as_of wins, and the first entry on a tie" \
	"$(ids "$(scan "$(vpath skew)" "as_of => '$AS_SKEW1'") AS t(id bigint)") / $(ids "$(scan "$(vpath skew)" "as_of => '$AS_SKEW2'") AS t(id bigint)")" \
	"$IDS_S2 / $IDS_S3"
# A8: a future as_of, and infinity, read the latest entry (Q4)
check "as_of in the future and infinity return the latest snapshot" \
	"$(ids "$(scan "$TT" "as_of => '2100-01-01 00:00+00'") AS t(id bigint)") $(ids "$(scan "$TT" "as_of => 'infinity'") AS t(id bigint)")" \
	"$IDS_S4 $IDS_S4"
# A9: an empty result instead of a refusal
check "as_of before S1, and -infinity, are refused (22023)" \
	"$(state "SELECT * FROM $(scan "$TT" "as_of => '$AS_BEFORE'") AS t(id bigint)") $(state "SELECT * FROM $(scan "$TT" "as_of => '-infinity'") AS t(id bigint)")" \
	"22023 22023"
# A10: falling back to the snapshots list
check "nolog: as_of is refused (22023)" \
	"$(state "SELECT * FROM $(scan "$(vpath nolog)" "as_of => '2100-01-01 00:00+00'") AS t(id bigint)")" "22023"
# A11: stepping back to an older entry
check "dangling: as_of landing on the expired entry is refused (42704, expired)" \
	"$(refused "SELECT * FROM $(scan "$(vpath dangling)" "as_of => '$AS_DANG'") AS t(id bigint)" 42704 ERROR 'expired')" \
	"42704 (ERROR matches)"
# A40, A41 (point 3): C's truncating / instead of floor gives S2, then S1
check "pre2000: as_of 0.4 ms before the S2 entry returns S1 (floor, not truncation)" \
	"$(ids "$(scan "$(vpath pre2000)" "as_of => '1999-12-31 23:59:58.9996+00'") AS t(id bigint)")" "1,2,3"
check "pre2000: as_of 0.4 ms before the S1 entry is refused (22023)" \
	"$(state "SELECT * FROM $(scan "$(vpath pre2000)" "as_of => '1999-12-31 23:59:57.9996+00'") AS t(id bigint)")" "22023"
# A42 (P4): a repeated id in the log refused, or the time looked up by the id's first entry
check "rollback: as_of after the third entry reads S1, between the second and third reads S2" \
	"$(ids "$(scan "$ROLL" "as_of => '$AS_ROLL_AFTER3'") AS t(id bigint)") / $(ids "$(scan "$ROLL" "as_of => '$AS_ROLL_BETWEEN'") AS t(id bigint)")" \
	"1 / 1,2"

# ==== D4: ref ======================================================================
# A12: a tag resolved as a branch binds the current schema (name reads NULL)
check "ref v1 (a tag) reads S1 through schema 0" \
	"$(rows "SELECT string_agg(id || ':' || coalesce(name, '-'), ',' ORDER BY id) FROM $(scan "$TT" "ref => 'v1'") AS t(id bigint, name text)")" \
	"1:a,2:b,3:c"
# A13: a branch resolved as a tag binds schema 0 (label is not in it)
check "ref audit (a branch) reads Sb through the current schema" \
	"$(rows "SELECT string_agg(id || ':' || coalesce(label, '-') || ':' || coalesce(name, '-'), ',' ORDER BY id) FROM $(scan "$TT" "ref => 'audit'") AS t(id bigint, label text, name text)")" \
	"1:a:-,2:b:-,3:c:-,4:d:-,5:e:-,90:x:-,91:y:-"
# A14: main only from refs, or through the snapshot schema
ALLCOLS="id || ':' || coalesce(label, '-') || ':' || coalesce(k_old::text, '-') || ':' || coalesce(name, '-') || ':' || coalesce(k::text, '-') || ':' || coalesce(p::text, '-')"
ALLDECL="AS t(id bigint, label text, k_old bigint, name text, k bigint, p bigint)"
check "ref main equals the no-selector read, row for row" \
	"$(rows "SELECT string_agg($ALLCOLS, ',' ORDER BY id) FROM $(scan "$TT" "ref => 'main'") $ALLDECL")" \
	"$(rows "SELECT string_agg($ALLCOLS, ',' ORDER BY id) FROM pgcolumnar.iceberg_scan('$TT') $ALLDECL")"
# A15: main not synthesized when refs is absent; a case-insensitive lookup
check "norefs: ref main is synthesized from current-snapshot-id" \
	"$(ids "$(scan "$(vpath norefs)" "ref => 'main'") AS t(id bigint)")" "$IDS_S4"
check "ref V1 is refused (42704) where v1 is a tag: the lookup is case-sensitive" \
	"$(state "SELECT * FROM $(scan "$TT" "ref => 'V1'") AS t(id bigint)")" "42704"
# A16 (P2): the D1 literal trap goes silent when the hint is dropped
check "an untyped '2026-01-01' resolves to ref and is refused (42704) with an as_of hint" \
	"$(refused "SELECT * FROM pgcolumnar.iceberg_scan('$TT', '2026-01-01') AS t(id bigint)" 42704 HINT 'as_of')" \
	"42704 (HINT matches)"
check "an untyped '5' resolves to ref and is refused (42704) with a snapshot_id hint" \
	"$(refused "SELECT * FROM pgcolumnar.iceberg_scan('$TT', '5') AS t(id bigint)" 42704 HINT 'snapshot_id')" \
	"42704 (HINT matches)"

# ==== D5: the bound schema =========================================================
# A2: the current schema used for snapshot_id reads the new name as NULL
check "snapshot_id S1 binds name through schema 0" \
	"$(rows "SELECT string_agg(id || ':' || coalesce(name, '-'), ',' ORDER BY id) FROM $(scan "$TT" "snapshot_id => $S1") AS t(id bigint, name text)")" \
	"1:a,2:b,3:c"
# A17: "id equals current, so treat it as no selector" (compare the stale control)
check "stale: snapshot_id equal to the current id binds schema 0" \
	"$(rows "SELECT string_agg(coalesce(name, '-'), ',' ORDER BY id) FROM $(scan "$STALE" "snapshot_id => $S2") AS t(id bigint, name text)")" \
	"a,b,c,d,e"
# A18: refusing a missing schema-id
check "norefs: a snapshot with no schema-id reads through the current schema" \
	"$(rows "SELECT string_agg(id || ':' || coalesce(label, '-'), ',' ORDER BY id) FROM $(scan "$(vpath norefs)" "snapshot_id => $S1") AS t(id bigint, label text)")" \
	"1:a,2:b,3:c"
# A43 (point 4): a default-spec source id missing from the bound schema raises
check "snapshot_id S1 reads S1's columns though the default spec's sources are not in schema 0" \
	"$(rows "SELECT string_agg(id || ':' || name || ':' || k, ',' ORDER BY id) FROM $(scan "$TT" "snapshot_id => $S1") AS t(id bigint, name text, k bigint)")" \
	"1:a:10,2:b:20,3:c:30"
# A44, A45, A46, A47 (point 5)
check "snapshot_id S1 reads the dropped column gone" \
	"$(rows "SELECT string_agg(gone, ',' ORDER BY id) FROM $(scan "$TT" "snapshot_id => $S1") AS t(id bigint, gone text)")" \
	"g1,g2,g3"
check "ref audit refuses the dropped column gone (42703)" \
	"$(state "SELECT * FROM $(scan "$TT" "ref => 'audit'") AS t(id bigint, gone text)")" "42703"
check "ref v1 reads the dropped column gone" \
	"$(rows "SELECT string_agg(gone, ',' ORDER BY id) FROM $(scan "$TT" "ref => 'v1'") AS t(id bigint, gone text)")" \
	"g1,g2,g3"
check "snapshot_id S1 refuses p, a column only the current schema has (42703)" \
	"$(state "SELECT * FROM $(scan "$TT" "snapshot_id => $S1") AS t(id bigint, p bigint)")" "42703"

# ==== D6: refusals =================================================================
# A19
check "an unknown snapshot_id is refused (42704)" \
	"$(state "SELECT * FROM $(scan "$TT" "snapshot_id => 1") AS t(id bigint)")" "42704"
check "dangling: snapshot_id S1 is refused (42704) with an expired detail" \
	"$(refused "SELECT * FROM $(scan "$(vpath dangling)" "snapshot_id => $S1") AS t(id bigint)" 42704 DETAIL 'expired')" \
	"42704 (DETAIL matches)"
# A20: STRICT functions (zero rows), or NULL read as current
check "a NULL selector with a path is refused (22004) for each of the three forms" \
	"$(state "SELECT * FROM $(scan "$TT" "snapshot_id => NULL::bigint") AS t(id bigint)") $(state "SELECT * FROM $(scan "$TT" "as_of => NULL::timestamptz") AS t(id bigint)") $(state "SELECT * FROM $(scan "$TT" "ref => NULL::text") AS t(id bigint)")" \
	"22004 22004 22004"
# A38 (P1): the selector's NULL check runs before the path's. Only a NULL selector
# can tell the order apart, so each form is read with a NULL selector as well: a
# NULL path wins and gives zero rows, as a STRICT function would.
nullpath=""
for sel in "snapshot_id => $S1" "as_of => '$AS_S1'" "ref => 'v1'" \
	"snapshot_id => NULL::bigint" "as_of => NULL::timestamptz" "ref => NULL::text"; do
	nullpath="$nullpath $(rows "SELECT count(*) FROM pgcolumnar.iceberg_scan(NULL, $sel) AS t(id bigint)")"
done
check "a NULL metadata_path with each selector, a NULL selector too, returns zero rows" "${nullpath# }" "0 0 0 0 0 0"
# A30: liveness
check "nomlist: snapshot_id S1 is refused (58P01) with a context naming the snapshot" \
	"$(refused "SELECT * FROM $(scan "$(vpath nomlist)" "snapshot_id => $S1") AS t(id bigint)" 58P01 CONTEXT "$S1")" \
	"58P01 (CONTEXT matches)"
# A48: each corruption variant
corrupt=""
for pair in "c_logts:as_of => '2100-01-01 00:00+00'" "c_logid:as_of => '2100-01-01 00:00+00'" \
	"c_refid:ref => 'v1'" "c_reftype:ref => 'v1'" "c_refmissing:ref => 'v1'" \
	"c_dupsnap:snapshot_id => $S1" "c_schema:snapshot_id => $S1" "c_main:ref => 'main'"; do
	corrupt="$corrupt ${pair%%:*}=$(state "SELECT * FROM $(scan "$(vpath "${pair%%:*}")" "${pair#*:}") AS t(id bigint)")"
done
check "each corrupt variant is refused (XX001)" "${corrupt# }" \
	"c_logts=XX001 c_logid=XX001 c_refid=XX001 c_reftype=XX001 c_refmissing=XX001 c_dupsnap=XX001 c_schema=XX001 c_main=XX001"
check "backend still up after the selector refusals" "$(survived "$CRASHES_BEFORE")" "1"

# ==== D7: listing ==================================================================
check "D7: iceberg_snapshots and iceberg_refs exist with their documented columns, STRICT" \
	"$(rows "SELECT string_agg(format('%s %s %s', p.oid::regprocedure, pg_get_function_result(p.oid), p.proisstrict), '; ' ORDER BY p.proname)
	         FROM pg_proc p WHERE p.pronamespace = 'pgcolumnar'::regnamespace AND p.proname IN ('iceberg_snapshots', 'iceberg_refs')")" \
	"pgcolumnar.iceberg_refs(text) TABLE(name text, type text, snapshot_id bigint, max_ref_age_ms bigint, min_snapshots_to_keep integer, max_snapshot_age_ms bigint) t; pgcolumnar.iceberg_snapshots(text) TABLE(snapshot_id bigint, parent_snapshot_id bigint, sequence_number bigint, timestamp_ms bigint, operation text, manifest_list text, schema_id integer, is_current boolean, in_snapshot_log boolean) t"
# A23
check "iceberg_snapshots: 5 rows, is_current only on S4, in_snapshot_log false only for Sb" \
	"$(rows "SELECT count(*) || ' ' || string_agg(snapshot_id::text, ',') FILTER (WHERE is_current) || ' ' || string_agg(snapshot_id::text, ',') FILTER (WHERE NOT in_snapshot_log) FROM pgcolumnar.iceberg_snapshots('$TT')")" \
	"5 $S4 $SB"
check "iceberg_refs: main and audit are branches, v1 is a tag, each at its snapshot" \
	"$(rows "SELECT string_agg(name || ':' || type || ':' || snapshot_id, ',' ORDER BY name) FROM pgcolumnar.iceberg_refs('$TT')")" \
	"audit:branch:$SB,main:branch:$S4,v1:tag:$S1"
check "norefs: iceberg_refs synthesizes main at the current snapshot" \
	"$(rows "SELECT string_agg(name || ':' || type || ':' || snapshot_id, ',' ORDER BY name) FROM pgcolumnar.iceberg_refs('$(vpath norefs)')")" \
	"main:branch:$S4"

# ==== D3/D4 through the lister and deletes ==========================================
basenames() {	# basenames SELECTOR -> the files iceberg_data_files lists, by basename
	rows "SELECT string_agg(regexp_replace(file_path, '^.*/', ''), ',' ORDER BY regexp_replace(file_path, '^.*/', '') COLLATE \"C\") FROM pgcolumnar.iceberg_data_files('$TT', $1)"
}
# A21: deletes read from the current snapshot
check "ttdel: Sa keeps the rows Sd's position delete drops" \
	"$(ids "$(scan "$TTDEL" "snapshot_id => $SA") AS t(id bigint)") / $(ids "$(scan "$TTDEL" "snapshot_id => $SD") AS t(id bigint)")" \
	"1,2,3,4,5 / 1,3,5"
# A22: the lister ignores the selector
check "iceberg_data_files with snapshot_id S1 lists exactly S1's files" "$(basenames "snapshot_id => $S1")" "$FILES_S1"
check "iceberg_data_files with ref audit lists exactly Sb's files" "$(basenames "ref => 'audit'")" "$FILES_SB"
check "ttdel: iceberg_data_files lists Sa's one file and refuses Sd (0A000)" \
	"$(rows "SELECT count(*) FROM pgcolumnar.iceberg_data_files('$TTDEL', snapshot_id => $SA)") $(state "SELECT * FROM pgcolumnar.iceberg_data_files('$TTDEL', snapshot_id => $SD)")" \
	"1 0A000"

# ==== D2: the foreign table =========================================================
q "CREATE SERVER tts FOREIGN DATA WRAPPER pgcolumnar_iceberg" >/dev/null
ft() {	# ft NAME COLUMNS OPTIONS -> the CREATE's state ("ok" or a SQLSTATE)
	state "CREATE FOREIGN TABLE $1 ($2) SERVER tts OPTIONS ($3)"
}
ft f_id "id bigint, name text" "metadata_path '$TT', snapshot_id '$S1'" >/dev/null
ft f_ref "id bigint, name text" "metadata_path '$TT', ref 'v1'" >/dev/null
ft f_asof "id bigint, name text" "metadata_path '$TT', as_of '$Z_S1'" >/dev/null
ft f_prune "id bigint, k bigint" "metadata_path '$TT', snapshot_id '$S1'" >/dev/null
ft f_part "id bigint, k bigint" "metadata_path '$PART', snapshot_id '$P1'" >/dev/null
ft f_m7 "id bigint" "metadata_path '$TT', as_of '$Z_S2M7'" >/dev/null
ft f_z "id bigint" "metadata_path '$TT', as_of '$Z_S2'" >/dev/null
ft f_p530 "id bigint" "metadata_path '$TT', as_of '$Z_S2P530'" >/dev/null
ft f_sp "id bigint" "metadata_path '$TT', as_of '$Z_S2SP'" >/dev/null
ft f_p0530 "id bigint" "metadata_path '$TT', as_of '$Z_S2P0530'" >/dev/null
ft f_p05 "id bigint" "metadata_path '$TT', as_of '$Z_S2P05'" >/dev/null
ft f_p15 "id bigint" "metadata_path '$TT', as_of '$Z_S2P15'" >/dev/null
ft f_late "id bigint" "metadata_path '$TT', as_of '$Z_S2LATE'" >/dev/null
pruned() {	# pruned SELECT -> the Files Pruned figure EXPLAIN ANALYZE reports
	local out
	out="$(psql_v "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) $1;")"
	if grep -q '^ERROR:  ' <<<"$out"; then sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): \(.*\)/ERROR \1: \2/p' <<<"$out" | head -1
	else sed -n 's/^ *Files Pruned: \([0-9]*\)$/\1/p' <<<"$out" | head -1; fi
}
# A24: the FDW ignores the option
check "FDW snapshot_id S1, ref v1 and as_of at S1's instant each read S1's rows" \
	"$(ids f_id) $(ids f_ref) $(ids f_asof)" "$IDS_S1 $IDS_S1 $IDS_S1"
# A25: metrics pruning resolves k through the current schema (no bounds, nothing pruned)
check "FDW snapshot_id S1, WHERE k = 100: every S1 file is pruned by its k bounds" \
	"$(pruned "SELECT * FROM f_prune WHERE k = 100")" "$NFILES_S1"
# A43 (point 4), through the FDW
check "FDW snapshot_id S1, WHERE k = 10, returns id 1" \
	"$(ids "f_prune WHERE k = 10")" "1"
# A26: the partition map binds through the current schema
check "FDW ttpart snapshot_id S1, WHERE k = 10: the partition map prunes the other two files" \
	"$(pruned "SELECT * FROM f_part WHERE k = 10") $(ids "f_part WHERE k = 10")" "$(( NFILES_P1 - 1 )) 1"
# A27: the estimate from the current snapshot
check "FDW estimate for snapshot_id S1 equals S1's record count" \
	"$(est="$(rows "EXPLAIN SELECT * FROM f_id")"; grep -oE 'rows=[0-9]+' <<<"$est" | head -1 | cut -d= -f2 | grep . || echo "no estimate: $est")" "3"
# A28: the validator checks only the CREATE list
check "FDW: two selectors at CREATE, and a second added by ALTER, are refused (HV024)" \
	"create=$(ft f_two "id bigint" "metadata_path '$TT', snapshot_id '$S1', ref 'v1'") alter=$(state "ALTER FOREIGN TABLE f_id OPTIONS (ADD ref 'v1')")" \
	"create=HV024 alter=HV024"
# try_opts OPTION VALUE... -> "VALUE=STATE" for each, the table dropped again when made
try_opts() {
	local opt="$1" v st out=""
	shift
	for v in "$@"; do
		st="$(ft f_try "id bigint" "metadata_path '$TT', $opt '$v'")"
		[ "$st" = ok ] && q "DROP FOREIGN TABLE f_try" >/dev/null
		out="$out${out:+ | }$v=$st"
	done
	echo "$out"
}
want_all() {	# want_all STATE VALUE... -> what try_opts prints when every VALUE gives STATE
	local st="$1" v out=""
	shift
	for v in "$@"; do out="$out${out:+ | }$v=$st"; done
	echo "$out"
}
# A29: strtoll without an end or overflow check
BADIDS=("1.5" "+5" " 5" "5x" "9223372036854775808")
check "FDW: a snapshot_id that is not a base-10 int64 is refused (HV024)" \
	"$(try_opts snapshot_id "${BADIDS[@]}")" "$(want_all HV024 "${BADIDS[@]}")"
# A32: special words (M-d2-tzproxy, M-d2-mask, M-ci, M-neginf)
SPECIAL=("now" "Now" " NOW " "today" "tomorrow" "yesterday" "allballs" "epoch" "zulu" "+infinity" \
	"Infinity" "-infinity" "today 12:00+00" "12:00+00 today" "tomorrow 00:00Z" "yesterday 00:00+00" \
	"2026-01-02 allballs" "2026-01-02 z")
check "FDW: as_of refuses every special word but infinity (HV024)" \
	"$(try_opts as_of "${SPECIAL[@]}")" "$(want_all HV024 "${SPECIAL[@]}")"
# A33: non-ISO date orders (M-d2-tzproxy, M-short-fields)
NONISO=("01/02/2026 00:00+00" "02.01.2026 00:00+00" "Jan 2 2026 00:00+00" "20260102T000000Z" \
	"J2461043 00:00+00" "2026-1-2 00:00+00")
check "FDW: as_of refuses a non-ISO date order (HV024)" \
	"$(try_opts as_of "${NONISO[@]}")" "$(want_all HV024 "${NONISO[@]}")"
# A34: zone names and abbreviations (M-zone-token)
ZONES=("2026-01-02 00:00 EST" "2026-01-02 00:00 IST" "2026-01-02 00:00 UTC" \
	"2026-01-02 00:00 America/Denver" "2026-01-02 00:00 +00")
check "FDW: as_of refuses a zone name or abbreviation (HV024)" \
	"$(try_opts as_of "${ZONES[@]}")" "$(want_all HV024 "${ZONES[@]}")"
# A35: field ranges (M-dim31, M-leap4, M-hour24, and B1 on #2395: LEAP400, ZMANY
# and the 15-hour bound), and two leap days accepted, one of them a 400-year one
RANGE=("2026-02-30T00:00Z" "2100-02-29T00:00Z" "1900-02-29T00:00Z" "2026-01-02T24:00Z" \
	"2026-01-02T23:59:60Z" "2026-01-02T00:00+16" "2026-01-02T00:00+16:00" "2026-01-02T00:00+15:01" \
	"2026-01-02T00:00+05:60" "2026-01-02T00:00:00.1234567Z" "0000-01-01T00:00Z")
check "FDW: as_of refuses out-of-range fields (HV024) and accepts 2024-02-29 and 2000-02-29" \
	"$(try_opts as_of "${RANGE[@]}") | $(try_opts as_of "2024-02-29T00:00Z" "2000-02-29T00:00Z")" \
	"$(want_all HV024 "${RANGE[@]}") | 2024-02-29T00:00Z=ok | 2000-02-29T00:00Z=ok"
# A49 (B1 on #2395): every documented form reads the instant it names (NOSPACE,
# NOHOURONLY, NOCOLONLESS, COLONLESSMIN, ZH14). +0530 read as +05:00 is 30 minutes
# later, which the control after this one shows is S4, not S2.
check "FDW: S2's instant with a space for T, as +0530, as +05 and as +15:00 each reads S2, as its Z form does" \
	"$(ids f_sp) / $(ids f_p0530) / $(ids f_p05) / $(ids f_p15) / $(ids f_z)" \
	"$IDS_S2 / $IDS_S2 / $IDS_S2 / $IDS_S2 / $IDS_S2"
check "control: 30 minutes after S2's instant, what its +0530 form read as +05:00 names, reads S4" \
	"$(ids f_late)" "$IDS_S4"
# A36: the offset added instead of subtracted lands 14 h before S2, before S1
check "FDW: as_of at S2's instant written with -07:00 reads S2, as its Z form does" \
	"$(ids f_m7) / $(ids f_z)" "$IDS_S2 / $IDS_S2"
# A37, a CONTROL (T1, jdatcmd on #2113): strict ISO with an explicit offset names
# one instant under every DateStyle, TimeZone and abbreviation set even to core's
# timestamptz_in, so this cannot kill a GUC-reading parse. A33 (date orders) and
# A34 (zone names, abbreviations) are what kill it.
gucs=""
for ds in "ISO, MDY" "ISO, DMY" "ISO, YMD"; do
	for tz in UTC Pacific/Kiritimati; do
		for ab in Default Australia; do
			gucs="$gucs $(rows "SET datestyle = '$ds'; SET timezone = '$tz'; SET timezone_abbreviations = '$ab';
				SELECT string_agg(id::text, ',' ORDER BY id) FROM f_p530")"
		done
	done
done
check "control: FDW as_of at S2's instant with +05:30 reads S2 under 3 DateStyles, 2 TimeZones and 2 abbreviation sets" \
	"${gucs# }" "$(for _ in 1 2 3 4 5 6 7 8 9 10 11 12; do printf '%s ' "$IDS_S2"; done | sed 's/ $//')"

# ==== D3: pinning ====================================================================
# A39 (P3): the scan uses the snapshot GetForeignRelSize resolved. A generic plan
# over a symlinked metadata_path, retargeted between two EXECUTEs.
ln -sfn tt_s2.metadata.json "$MDDIR/latest.metadata.json"
ft f_link "id bigint" "metadata_path '$MDDIR/latest.metadata.json', ref 'main'" >/dev/null
check "FDW: a generic plan rescans through a retargeted symlink and reads what the new file selects" \
	"$(rows "SET plan_cache_mode = force_generic_plan;
		PREPARE pin AS SELECT string_agg(id::text, ',' ORDER BY id) FROM f_link;
		EXECUTE pin;
		\\! ln -sfn tt.metadata.json '$MDDIR/latest.metadata.json'
		EXECUTE pin")" \
	"$IDS_S2 $IDS_S4"
check "backend still up after the foreign-table arms" "$(survived "$CRASHES_BEFORE")" "1"

# ==== #2404: a nested column as of an older schema ===================================
# db.ttnest (gen_iceberg_timetravel.py): after S2, s.b is renamed b_old, a NEW s.b
# and s.c are added, y is dropped from l's element struct, and `added` is added.
# A nested column binds through the snapshot's schema as a primitive one does
# (ice_field_ids_for_columns passes the bound schema's field to the nested binder).
# Each arm names the mutant it kills: RESOLVECUR binds every column through the
# current schema (ice_bound_schema_fields with a NULL bound); NESTCUR binds the
# top-level column through S2's schema but hands the nested binder the current
# schema's field; FDWCUR pins the foreign table to the current schema.
NEST="$DEST/db/ttnest/metadata/ttnest.metadata.json"
eval "$(python3 - "$NEST" "$WHT/expected_tt.json" <<'PY'
import datetime, json, sys
m, orc = json.load(open(sys.argv[1])), json.load(open(sys.argv[2]))["ttnest"]
log = m["snapshot-log"]
ms = log[1]["timestamp-ms"]
d = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc) + datetime.timedelta(milliseconds=ms)
print(f"NS2='{log[1]['snapshot-id']}'")
print("Z_NS2='" + d.strftime("%Y-%m-%dT%H:%M:%S.") + "%03dZ'" % (ms % 1000))
rows = orc["S2"]["rows"]
print("ORC_NS2_S='" + ",".join(f"{r['id']}:{r['s']['a']}:{r['s']['b']}" for r in rows) + "'")
print("ORC_NS2_L='" + ",".join(f"{r['id']}:" + "|".join(e["y"] for e in r["l"]) for r in rows) + "'")
PY
)"
q "CREATE TYPE tn_s2 AS (a bigint, b text);
CREATE TYPE tn_scur AS (a bigint, b_old text, b text, c bigint);
CREATE TYPE tn_sac AS (a bigint, c bigint);
CREATE TYPE tn_xy AS (x bigint, y text);
CREATE TYPE tn_x AS (x bigint)" >/dev/null
# FROM-item renderers: id:a:b of s, and id:y|y of l's elements in order
nest_s() { rows "SELECT string_agg(id || ':' || coalesce((s).a::text, '-') || ':' || coalesce((s).b, '-'), ',' ORDER BY id) FROM $1"; }
nest_l() { rows "SELECT string_agg(id || ':' || coalesce((SELECT string_agg(coalesce(e.y, '-'), '|' ORDER BY e.o) FROM unnest(l) WITH ORDINALITY AS e(x, y, o)), '-'), ',' ORDER BY id) FROM $1"; }
NS2_S="1:10:b1,2:20:b2,3:30:b3"
NS2_L="1:y1a|y1b,2:y2,3:y3"

check "premise: ttnest's S2 is under schema 0 and its current schema is another" \
	"$(python3 -c "
import json,sys; m=json.load(open(sys.argv[1])); s=next(x for x in m['snapshots'] if x['snapshot-id']==$NS2)
print(s['schema-id'], m['current-schema-id'] != 0)" "$NEST")" \
	"0 True"
check "premise: ttnest's schema 0 has s(a, b) and element (x, y); its current schema has s(a, b_old, b, c), element (x) and added" \
	"$(python3 -c "
import json,sys; m=json.load(open(sys.argv[1])); sc={s['schema-id']:{f['name']:f for f in s['fields']} for s in m['schemas']}
def shape(s): return 's(%s) element(%s) top(%s)' % (','.join(f['name'] for f in s['s']['type']['fields']), ','.join(f['name'] for f in s['l']['type']['element']['fields']), ','.join(sorted(s)))
print(shape(sc[0]), '/', shape(sc[m['current-schema-id']]))" "$NEST")" \
	"s(a,b) element(x,y) top(id,l,s) / s(a,b_old,b,c) element(x) top(added,id,l,s)"
check "premise: ttnest's current b_old is schema 0's b by id, and its current b and c are ids schema 0 does not have" \
	"$(python3 -c "
import json,sys; m=json.load(open(sys.argv[1])); sc={s['schema-id']:s for s in m['schemas']}
def kids(s): return {f['name']:f['id'] for f in next(f for f in s['fields'] if f['name']=='s')['type']['fields']}
k0, kc = kids(sc[0]), kids(sc[m['current-schema-id']])
print(kc['b_old']==k0['b'], kc['b'] not in k0.values() and kc['c'] not in k0.values())" "$NEST")" \
	"True True"
check "premise: pyiceberg reads ttnest as of S2 as the values the arms expect" \
	"$ORC_NS2_S $ORC_NS2_L" "$NS2_S $NS2_L"

check "control: ttnest with no selector reads the current shape: s(a, b_old, b, c), element x and added" \
	"$(rows "SELECT string_agg(concat_ws(':', id, (s).a, coalesce((s).b_old, '-'), coalesce((s).b, '-'), coalesce((s).c::text, '-'), (SELECT string_agg(e.x::text, '|' ORDER BY e.o) FROM unnest(l) WITH ORDINALITY AS e(x, o)), coalesce(added::text, '-')), ',' ORDER BY id) FROM pgcolumnar.iceberg_scan('$NEST') AS t(id bigint, s tn_scur, l tn_x[], added bigint)")" \
	"1:10:b1:-:-:1|2:-,2:20:b2:-:-:3:-,3:30:b3:-:-:4:-,4:40:o4:n4:400:5:4000"
check "control: ttnest with no selector binds b of S2's struct shape to the later child, NULL for S2's rows" \
	"$(nest_s "pgcolumnar.iceberg_scan('$NEST') AS t(id bigint, s tn_s2)")" \
	"1:10:-,2:20:-,3:30:-,4:40:n4"
check "control: ttnest with no selector refuses S2's element shape, whose y was dropped (42703)" \
	"$(refused "SELECT * FROM pgcolumnar.iceberg_scan('$NEST') AS t(id bigint, l tn_xy[])" 42703 ERROR 'attribute "y"')" \
	"42703 (ERROR matches)"

# RESOLVECUR, NESTCUR
check "nested: snapshot_id S2 with S2's struct shape reads S2's values of s" \
	"$(nest_s "$(scan "$NEST" "snapshot_id => $NS2") AS t(id bigint, s tn_s2)")" "$NS2_S"
# RESOLVECUR, NESTCUR, and a refusal whose SQLSTATE changed
check "nested: snapshot_id S2 refuses the current struct shape and one naming only the later child c (42703), as it refuses the later primitive added" \
	"$(refused "SELECT * FROM $(scan "$NEST" "snapshot_id => $NS2") AS t(id bigint, s tn_scur)" 42703 ERROR 'nested column "s"') / $(refused "SELECT * FROM $(scan "$NEST" "snapshot_id => $NS2") AS t(id bigint, s tn_sac)" 42703 ERROR 'attribute "c"') / $(state "SELECT * FROM $(scan "$NEST" "snapshot_id => $NS2") AS t(id bigint, added bigint)")" \
	"42703 (ERROR matches) / 42703 (ERROR matches) / 42703"
# RESOLVECUR, NESTCUR, and a dropped child read as NULL
check "nested: snapshot_id S2 reads y, a field later dropped from l's element struct" \
	"$(nest_l "$(scan "$NEST" "snapshot_id => $NS2") AS t(id bigint, l tn_xy[])")" "$NS2_L"

# one foreign table per column, so each arm reddens through its own column
ft f_ns_id "id bigint, s tn_s2" "metadata_path '$NEST', snapshot_id '$NS2'" >/dev/null
ft f_ns_asof "id bigint, s tn_s2" "metadata_path '$NEST', as_of '$Z_NS2'" >/dev/null
ft f_nl_id "id bigint, l tn_xy[]" "metadata_path '$NEST', snapshot_id '$NS2'" >/dev/null
ft f_nl_asof "id bigint, l tn_xy[]" "metadata_path '$NEST', as_of '$Z_NS2'" >/dev/null
ft f_ncur_id "id bigint, s tn_scur" "metadata_path '$NEST', snapshot_id '$NS2'" >/dev/null
ft f_ncur_asof "id bigint, s tn_scur" "metadata_path '$NEST', as_of '$Z_NS2'" >/dev/null
# RESOLVECUR, NESTCUR, FDWCUR
check "nested FDW: snapshot_id S2 and as_of at S2's instant each read S2's values of s" \
	"$(nest_s f_ns_id) / $(nest_s f_ns_asof)" "$NS2_S / $NS2_S"
check "nested FDW: snapshot_id S2 and as_of at S2's instant each refuse the current struct shape (42703)" \
	"$(refused "SELECT * FROM f_ncur_id" 42703 ERROR 'nested column "s"') / $(refused "SELECT * FROM f_ncur_asof" 42703 ERROR 'nested column "s"')" \
	"42703 (ERROR matches) / 42703 (ERROR matches)"
check "nested FDW: snapshot_id S2 and as_of at S2's instant each read y, the dropped element field" \
	"$(nest_l f_nl_id) / $(nest_l f_nl_asof)" "$NS2_L / $NS2_L"
check "backend still up after the nested arms" "$(survived "$CRASHES_BEFORE")" "1"

# ==== #2405: a nested refusal names the schema it bound ================================
# An attribute that names no field of the struct is refused 42703, and the message
# names the schema the struct was bound through, as the primitive refusal does: the
# schema of the snapshot being read when that is not the current schema, else the
# table's current schema. ttnest_var, written here, is ttnest with a tag n2 at S2,
# and with three columns no data file holds added to schema 0 and the current
# schema: ss struct<sub struct<a>>, mkey map<struct<a>, string> and
# mval map<string, struct<a>>. A refusal is raised while the columns are bound,
# before any data file is opened, so they need none.
# Each arm names the mutant it kills: ALWAYSCUR words every nested refusal "current"
# (the defect); ALWAYSSNAP words it "snapshot" whatever was bound; INVERT swaps the
# two; PINFLAG takes the flag from the bound's schema_current alone, so the foreign
# table, whose pin names even the current schema by id, says "snapshot" with no
# option; PRIMFLAG does that for the primitive refusal; DEEPCUR and DEEPSNAP pass
# "current" or "snapshot" instead of the flag at one recursive call (the list
# element, the struct child, the map key or the map value).
NEST_VAR="$DEST/db/ttnest/metadata/ttnest_var.metadata.json"
python3 - "$NEST" "$NEST_VAR" "$NS2" <<'PY'
import json, sys
m = json.load(open(sys.argv[1]))
m["refs"]["n2"] = {"snapshot-id": int(sys.argv[3]), "type": "tag"}
def st(fid):
    return {"type": "struct", "fields": [{"id": fid, "name": "a", "required": False, "type": "long"}]}
for sc in m["schemas"]:
    if sc["schema-id"] in (0, m["current-schema-id"]):
        sc["fields"] += [
            {"id": 901, "name": "ss", "required": False, "type": {"type": "struct", "fields": [
                {"id": 902, "name": "sub", "required": False, "type": st(903)}]}},
            {"id": 904, "name": "mkey", "required": False, "type": {"type": "map", "key-id": 905, "key": st(906),
                "value-id": 907, "value": "string", "value-required": False}},
            {"id": 908, "name": "mval", "required": False, "type": {"type": "map", "key-id": 909, "key": "string",
                "value-id": 910, "value": st(911), "value-required": False}}]
m["last-column-id"] = max(m.get("last-column-id", 0), 911)
json.dump(m, open(sys.argv[2], "w"))
PY
q "CREATE TYPE tn_sz AS (a bigint, z bigint);
CREATE TYPE tn_xz AS (x bigint, z bigint);
CREATE TYPE tn_ssz AS (sub tn_sz);
CREATE TYPE tn_mkz AS (key tn_sz, value text);
CREATE TYPE tn_mvz AS (key text, value tn_sz)" >/dev/null
# deep SEL WORDING -> the four refusals of z under l's element, ss.sub, mkey's key and
# mval's value, through ttnest_var with selector SEL (or none), each matched to WORDING
deep() {
	local c f out=""
	for c in "l tn_xz[]" "ss tn_ssz" "mkey tn_mkz[]" "mval tn_mvz[]"; do
		if [ -n "$1" ]; then f="$(scan "$NEST_VAR" "$1")"; else f="pgcolumnar.iceberg_scan('$NEST_VAR')"; fi
		out="$out / $(refused "SELECT * FROM $f AS t(id bigint, $c)" 42703 ERROR "iceberg: attribute \"z\" of nested column \"${c%% *}\" is not a field of struct \"[^\"]+\" in the $2\$")"
	done
	echo "${out# / }"
}
M_SNAP_C='iceberg: attribute "c" of nested column "s" is not a field of struct "s" in the schema of the snapshot being read$'
M_CUR_Z="iceberg: attribute \"z\" of nested column \"s\" is not a field of struct \"s\" in the table's current schema\$"
ft f_nc_id "id bigint, s tn_sac" "metadata_path '$NEST', snapshot_id '$NS2'" >/dev/null
ft f_nc_asof "id bigint, s tn_sac" "metadata_path '$NEST', as_of '$Z_NS2'" >/dev/null
ft f_nc_tag "id bigint, s tn_sac" "metadata_path '$NEST_VAR', ref 'n2'" >/dev/null
ft f_nz_cur "id bigint, s tn_sz" "metadata_path '$NEST'" >/dev/null
ft f_nzz_cur "id bigint, zz bigint" "metadata_path '$NEST'" >/dev/null
ft f_nadd_id "id bigint, added bigint" "metadata_path '$NEST', snapshot_id '$NS2'" >/dev/null
# ALWAYSCUR, INVERT
check "nested refusal: snapshot_id S2 and as_of at S2's instant each name the schema of the snapshot being read for the later child c (42703)" \
	"$(refused "SELECT * FROM $(scan "$NEST" "snapshot_id => $NS2") AS t(id bigint, s tn_sac)" 42703 ERROR "$M_SNAP_C") / $(refused "SELECT * FROM $(scan "$NEST" "as_of => '$Z_NS2'") AS t(id bigint, s tn_sac)" 42703 ERROR "$M_SNAP_C")" \
	"42703 (ERROR matches) / 42703 (ERROR matches)"
# ALWAYSCUR, INVERT
check "nested refusal FDW: snapshot_id S2 and as_of at S2's instant each name the schema of the snapshot being read for the later child c (42703)" \
	"$(refused "SELECT * FROM f_nc_id" 42703 ERROR "$M_SNAP_C") / $(refused "SELECT * FROM f_nc_asof" 42703 ERROR "$M_SNAP_C")" \
	"42703 (ERROR matches) / 42703 (ERROR matches)"
# ALWAYSCUR, INVERT
check "nested refusal: a tag at S2, through iceberg_scan and the foreign table, names the schema of the snapshot being read for the later child c (42703)" \
	"$(refused "SELECT * FROM $(scan "$NEST_VAR" "ref => 'n2'") AS t(id bigint, s tn_sac)" 42703 ERROR "$M_SNAP_C") / $(refused "SELECT * FROM f_nc_tag" 42703 ERROR "$M_SNAP_C")" \
	"42703 (ERROR matches) / 42703 (ERROR matches)"
# ALWAYSSNAP, INVERT
check "control: ttnest with no selector names the table's current schema for a child no schema has (42703)" \
	"$(refused "SELECT * FROM pgcolumnar.iceberg_scan('$NEST') AS t(id bigint, s tn_sz)" 42703 ERROR "$M_CUR_Z")" \
	"42703 (ERROR matches)"
# ALWAYSSNAP, INVERT, PINFLAG
check "nested refusal FDW: with no option the foreign table names the table's current schema for a child no schema has (42703)" \
	"$(refused "SELECT * FROM f_nz_cur" 42703 ERROR "$M_CUR_Z")" "42703 (ERROR matches)"
# PRIMFLAG, and the primitive refusal's own as-of wording
check "FDW refusal: with no option the foreign table names the table's current schema for a primitive column no schema has, and snapshot_id S2 the schema of the snapshot being read for the later primitive added (42703)" \
	"$(refused "SELECT * FROM f_nzz_cur" 42703 ERROR "iceberg: output column \"zz\" is not a field in the table's current schema\$") / $(refused "SELECT * FROM f_nadd_id" 42703 ERROR 'iceberg: output column "added" is not a field in the schema of the snapshot being read$')" \
	"42703 (ERROR matches) / 42703 (ERROR matches)"
# ALWAYSCUR, INVERT, DEEPCUR
check "nested refusal: snapshot_id S2 names the schema of the snapshot being read for an attribute no schema has under a list element, a struct, a map key and a map value (42703)" \
	"$(deep "snapshot_id => $NS2" "schema of the snapshot being read")" \
	"42703 (ERROR matches) / 42703 (ERROR matches) / 42703 (ERROR matches) / 42703 (ERROR matches)"
# ALWAYSSNAP, INVERT, DEEPSNAP
check "control: ttnest_var with no selector names the table's current schema for an attribute no schema has under a list element, a struct, a map key and a map value (42703)" \
	"$(deep "" "table's current schema")" \
	"42703 (ERROR matches) / 42703 (ERROR matches) / 42703 (ERROR matches) / 42703 (ERROR matches)"
check "backend still up after the nested refusal arms" "$(survived "$CRASHES_BEFORE")" "1"

# ==== the REST path, against the hermetic fixture catalog ==============================
# A31: the REST path drops the selector
MODDIR="$("$PGC_PG_CONFIG" --pkglibdir)"
if [ -f "$MODDIR/pgcolumnar_objstore.so" ]; then
	REST_PORT="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
	python3 "$HERE/iceberg_rest_server.py" --port "$REST_PORT" --log "$PGC_WORKDIR/rest.log" \
		--namespace db --table tt --metadata-location "file://$TT" \
		> "$PGC_WORKDIR/rest_server.out" 2>&1 &
	SRV_PID=$!
	# the fixture server goes with the suite; pgc_on_exit still sees the exit status
	trap '_rc=$?; [ -n "${SRV_PID:-}" ] && kill "$SRV_PID" 2>/dev/null; (exit $_rc); pgc_on_exit' EXIT
	for _ in $(seq 1 50); do grep -q READY "$PGC_WORKDIR/rest_server.out" 2>/dev/null && break; sleep 0.1; done
	check "premise: the time-travel REST fixture server is up" \
		"$(grep -c READY "$PGC_WORKDIR/rest_server.out" 2>/dev/null)" "1"
	CAT="http://127.0.0.1:$REST_PORT"
	# a local metadata-location from a catalog needs the opt-in (#2435)
	ALLOW="SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1'; SET pgcolumnar.iceberg_rest_allow_local_metadata = on;"
	check "control: iceberg_rest_scan with no selector reads the current snapshot" \
		"$(rows "$ALLOW SELECT string_agg(id::text, ',' ORDER BY id) FROM pgcolumnar.iceberg_rest_scan('$CAT', 'db', 'tt') AS t(id bigint)")" \
		"$IDS_S4"
	rest=""
	for ns in "'db'" "ARRAY['db']"; do
		for sel in "snapshot_id => $S1" "as_of => '$AS_S1'" "ref => 'v1'"; do
			rest="$rest $(rows "$ALLOW SELECT string_agg(id::text, ',' ORDER BY id) FROM pgcolumnar.iceberg_rest_scan('$CAT', $ns, 'tt', $sel) AS t(id bigint)")"
		done
	done
	check "iceberg_rest_scan reads S1 by id, as_of and tag, with a text and a text[] namespace" \
		"${rest# }" "$IDS_S1 $IDS_S1 $IDS_S1 $IDS_S1 $IDS_S1 $IDS_S1"
	kill "$SRV_PID" 2>/dev/null; SRV_PID=""
else
	check_unrunnable "premise: the time-travel REST fixture server is up" MISSING_DEPENDENCY "pgcolumnar_objstore.so is not installed"
	check_unrunnable "control: iceberg_rest_scan with no selector reads the current snapshot" MISSING_DEPENDENCY "pgcolumnar_objstore.so is not installed"
	check_unrunnable "iceberg_rest_scan reads S1 by id, as_of and tag, with a text and a text[] namespace" MISSING_DEPENDENCY "pgcolumnar_objstore.so is not installed"
fi

# ==== integration: a real S3 implementation, and a real Iceberg REST catalog ==========
pg_restart_env() {
	pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m fast -w" >/dev/null 2>&1
	pgc_pg "$* pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1
	for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && return 0; sleep 0.5; done
	return 1
}
s3cli() {
	env AWS_ACCESS_KEY_ID="$PGC_S3_INTEGRATION_KEY" AWS_SECRET_ACCESS_KEY="$PGC_S3_INTEGRATION_SECRET" \
		AWS_DEFAULT_REGION="${PGC_S3_INTEGRATION_REGION:-garage}" \
		aws --endpoint-url "$PGC_S3_INTEGRATION_ENDPOINT" "$@"
}
if [ -n "${PGC_S3_INTEGRATION_ENDPOINT:-}" ] && [ -f "$MODDIR/pgcolumnar_objstore.so" ]; then
	IB="${PGC_S3_INTEGRATION_BUCKET:-pgcolumnar-test}"
	IRUN="pgc-tt-$$-$(date +%s)"
	IHOST="$(echo "${PGC_S3_INTEGRATION_ENDPOINT#*://}" | cut -d/ -f1 | cut -d: -f1)"
	if s3cli s3 cp --recursive --only-show-errors "$DEST/db/tt" "s3://$IB/$IRUN/db/tt" >/dev/null 2>&1 \
		&& pg_restart_env "AWS_ENDPOINT_URL='$PGC_S3_INTEGRATION_ENDPOINT'" \
			"AWS_ACCESS_KEY_ID='$PGC_S3_INTEGRATION_KEY'" \
			"AWS_SECRET_ACCESS_KEY='$PGC_S3_INTEGRATION_SECRET'" \
			"AWS_REGION='${PGC_S3_INTEGRATION_REGION:-garage}'"; then
		IALLOW="SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1,$IHOST';"
		S3MD="s3://$IB/$IRUN/db/tt/metadata/tt.metadata.json"
		s3r=""
		for sel in "snapshot_id => $S1" "as_of => '$AS_S1'" "ref => 'v1'"; do
			s3r="$s3r $(rows "$IALLOW SELECT string_agg(id::text, ',' ORDER BY id) FROM pgcolumnar.iceberg_scan('$S3MD', $sel) AS t(id bigint)")"
		done
		check "integration time travel over s3 reads S1 by id, as_of and tag" "${s3r# }" "$IDS_S1 $IDS_S1 $IDS_S1"
		if [ -n "${PGC_ICEBERG_REST_INTEGRATION_URI:-}" ]; then
			RURI="${PGC_ICEBERG_REST_INTEGRATION_URI%/}"
			RNS="pgc_tt_$$"
			reg="$(curl -sS -o /dev/null -w '%{http_code}' -X POST -H 'Content-Type: application/json' \
				-d "{\"namespace\":[\"$RNS\"]}" "$RURI/v1/namespaces" 2>&1) $(curl -sS -o /dev/null -w '%{http_code}' \
				-X POST -H 'Content-Type: application/json' -d "{\"name\":\"tt\",\"metadata-location\":\"$S3MD\"}" \
				"$RURI/v1/namespaces/$RNS/register" 2>&1)"
			rr=""
			for sel in "snapshot_id => $S1" "ref => 'v1'"; do
				rr="$rr $(rows "$IALLOW SELECT string_agg(id::text, ',' ORDER BY id) FROM pgcolumnar.iceberg_rest_scan('$RURI', '$RNS', 'tt', $sel) AS t(id bigint)")"
			done
			check "integration rest catalog time travel reads S1 by id and tag" \
				"registered=$reg ${rr# }" "registered=200 200 $IDS_S1 $IDS_S1"
			curl -sS -o /dev/null -X DELETE "$RURI/v1/namespaces/$RNS/tables/tt" 2>/dev/null
			curl -sS -o /dev/null -X DELETE "$RURI/v1/namespaces/$RNS" 2>/dev/null
		else
			echo "note: PGC_ICEBERG_REST_INTEGRATION_URI is unset; the real REST catalog arm is not run"
		fi
		s3cli s3 rm --recursive --only-show-errors "s3://$IB/$IRUN/" >/dev/null 2>&1 \
			|| echo "note: could not remove s3://$IB/$IRUN/"
	else
		echo "note: integration endpoint set but the upload or the restart failed; the integration arms are not run"
	fi
elif [ -z "${PGC_S3_INTEGRATION_ENDPOINT:-}" ]; then
	# departure 5 on #2113: say which variable is missing for each arm
	if [ -n "${PGC_ICEBERG_REST_INTEGRATION_URI:-}" ]; then
		echo "note: PGC_S3_INTEGRATION_ENDPOINT is unset; the real-S3 arm and the real REST catalog arm (which also needs it) are not run"
	else
		echo "note: PGC_S3_INTEGRATION_ENDPOINT and PGC_ICEBERG_REST_INTEGRATION_URI are unset; the integration arms are not run"
	fi
else
	echo "note: pgcolumnar_objstore.so is not installed; the integration arms are not run"
fi

pgc_summary
