"""Iceberg nested columns (#2118): the pytest twin of `test/iceberg_nested.sh`, every
check by the shell's name.

Struct, list and map columns read by iceberg_scan, iceberg_rest_scan and the
pgcolumnar_iceberg foreign table: a struct into a composite, a list into a 1-D array,
a map into an array of a composite with attributes named key and value, with at most
one repeated level on a leaf's path. Nulls come from the file's def levels, children
bind by field id, and the shapes left out are refused from the schema with their
SQLSTATEs. The checks follow the revised plan on #2118 (decisions D1 to D13, arms A1
to A45).

WRITTEN BEFORE THE CODE. On main every behaviour check is red: a nested declaration is
refused at schema binding (0A000 "only top-level primitive columns can be read"). The
premises and controls are green on main.

The fixture is test/fixtures/iceberg/warehouse_nested (pyiceberg-written, committed
with its data files and the crafted files), copied into `server_dir` because the
backend reads it. The level premises run test/craft_parquet_nested_levels.py's
`describe` and `verify` (standard library only), the one writer and reader of the
crafted files for both twins. The hand-edited variants are written here at test time.
ON A PRIVATE DATABASE. The object-storage arms run on a private cluster restarted with
AWS_* in its environment: the hermetic SigV4 fixture always, Garage when
PGC_S3_INTEGRATION_ENDPOINT is set (otherwise they decline as UNAVAILABLE_ENDPOINT).
A BACKEND THAT DIED DOES NOT PASS AS ONE THAT SURVIVED: survival also reads the server
log's count of killed backends.
"""
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import time

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_iceberg_nested"
TEST = pathlib.Path(__file__).resolve().parents[1]
FX = TEST / "fixtures" / "iceberg"
WN = FX / "warehouse_nested"
LEVELS = TEST / "craft_parquet_nested_levels.py"
CRAFTED = ["span_v1", "rgstart", "absent_el", "absent_key", "sibling", "optkey", "leftover", "corrupt_b",
           "twolevel", "amp1", "amp50", "nm"]

TYPES = [
    "CREATE TYPE sin AS (x bigint)",
    'CREATE TYPE sfull AS (a int, b text, "inner" sin)',
    "CREATE TYPE sba AS (b text, a int)",
    "CREATE TYPE sa AS (a int)",
    "CREATE TYPE sab AS (a int, b text)",
    "CREATE TYPE satext AS (a text)",
    "CREATE TYPE sflat AS (a int, b text, x bigint)",
    "CREATE TYPE szzz AS (zzz int)",
    "CREATE TYPE sc AS (c int)",
    "CREATE TYPE sd AS (d int)",
    "CREATE TYPE salpha AS (alpha int)",
    "CREATE TYPE sbonly AS (b text)",
    'CREATE TYPE salin AS (alpha int, "inner" sin)',
    "CREATE TYPE pq AS (p int, q text)",
    "CREATE TYPE pq2 AS (p int, q int)",
    "CREATE TYPE kv AS (key text, value bigint)",
    "CREATE TYPE vk AS (value text, key text)",
    "CREATE TYPE kvonly AS (value bigint)",
    "CREATE TYPE kvx AS (key text, value bigint, extra int)",
    "CREATE TYPE kvarr AS (key text, value int[])",
    "CREATE TYPE sv AS (v int[])",
    "CREATE TYPE stags AS (tags text[])",
    "CREATE TYPE srs AS (a int, b int)",
    "CREATE TYPE sos AS (rs srs)",
    "CREATE TYPE sx AS (x int)",
    "CREATE TYPE sk AS (k1 int, k2 text)",
    "CREATE TYPE kvsk AS (key sk, value bigint)",
    "CREATE DOMAIN intarr AS int[]",
    "CREATE DOMAIN posint AS int CHECK (VALUE > 0)",
    "CREATE TYPE sposint AS (a posint)",
    "CREATE TYPE kvpos AS (key text, value posint)",
    "CREATE SERVER ice FOREIGN DATA WRAPPER pgcolumnar_iceberg",
]

# ---- the check list, by plan section, each name as the shell spells it ----------------
PREMISE_FIXTURE = ["premise: the nested warehouse is present with every table's metadata and data file"]
PREMISES = [
    "premise: nested fixture carries a field id on every nested node",
    "premise: nested_req holds REQUIRED nodes where it claims",
    "premise: nested_big spans three row groups and its long row has one page",
    "premise: span_v1 splits a row across two DATA_PAGE pages",
    "premise: nested_wit row 1 has two tags, and sl.c postdates the file",
    "premise: reqflag metadata marks n required and li's element required over an OPTIONAL file",
    "premise: nested fixture evolved after the first data file",
    "premise: nested fixture deletes apply",
    "premise: each crafted nested file holds the fault it claims",
    "premise: crafted nested files read with their nested column left out",
    "premise: corrupted st.b chunk is refused when b is read (read_parquet)",
    "premise: nested_v1 row 2 is NULL on every list leaf but ls and lsl, which are empty",
    "premise: every value arm's expected text matches an independent reader of the fixture",
    "premise: the sibling_null variant's leaves disagree on row 0's list presence with equal counts",
]
CONTROLS = [
    "control: the id column alone reads the nested table before and after evolution",
    "control: read_parquet reads file 1's li and flattened st as the fixture says",
    "control: read_parquet reads nested_big's li and st to the pyarrow md5",
    "control: read_parquet reads span_v1's split row whole",
    "control: a top-level NULL under a required flag reads NULL (iceberg_scan and the foreign table)",
    "control: a top-level domain column is refused with 42804",
    "control: a 100,000-deep schema is refused by the JSON parser (54001) and the server survives",
    "backend still up after the schema refusals",
    "backend still up after the foreign-table arms",
    "backend still up after the malformed nested files",
]
MAPPING = [
    "struct reads into a composite with NULL struct distinct from all-NULL fields",
    "struct inside struct reads into a nested composite",
    "composite binds struct fields by name in any order and subset",
    "list reads into an array: NULL, empty and NULL element distinct",
    "list of struct reads into an array of composites",
    "struct holding a list reads into a composite with an array field",
    "map reads into key-value composites, bound by attribute name",
    "map with a struct key reads into key-value composites",
    "REQUIRED struct under an optional struct reads by the file's def levels",
    "list with a REQUIRED element and map with a REQUIRED value read by def levels",
    "REQUIRED struct with no nullable ancestor is never NULL",
    "a NULL in an OPTIONAL file element reads NULL though the schema says element-required",
    "witness under a struct whose only leaf is repeated is read once per row",
]
REFUSALS = [
    "two repeated levels are refused before any data file is opened",
    "list of map, map of list and list of struct of list are refused",
    "a nested declaration of the wrong kind is refused with 42804",
    "a composite attribute that names no struct field is refused with 42703",
    "a domain-typed nested leaf is refused with 42804, also under a pruning filter",
    "initial-default on a nested field is refused",
    "a deeply nested schema is refused without a crash",
]
FDW = [
    "foreign table refuses an unsupported nested column only when the query reads it",
    "foreign table and iceberg_scan read the same nested rows",
    "foreign table refuses a wrongly typed nested leaf before pruning",
    "filters on a nested column are applied above the scan",
]
EVOLUTION = [
    "renamed nested field reads by id in an older file",
    "nested field added later reads NULL in an older file under a present struct",
    "nested field dropped and re-added reads NULL in older files",
    "promoted list element and map value widen in older files",
    "reordered struct fields read by id",
    "a nested column in an id-less file is refused under name mapping",
    "legacy two-level list in a data file is refused",
]
DELETES = [
    "position delete at a row-group boundary keeps nested values aligned",
    "equality delete and DV keep later rows' nested values aligned",
    "a deleted row's nested value is not coerced to the typmod",
    "nested columns across three row groups match the pyarrow oracle",
    "a list row spanning a DATA_PAGE boundary reads whole",
]
MALFORMED = [
    "malformed nested file: continuation at row-group start is refused",
    "malformed nested file: element of an absent list is refused",
    "malformed nested file: sibling leaves that disagree are refused",
    "a map whose key is OPTIONAL in the file is refused",
    "malformed nested file: leftover entries in a row group are refused",
    "an undeclared struct child is never decoded",
]
MEMORY = ["peak memory of a long list of composites does not grow with the row count"]
REST = ["premise: the nested REST fixture server is up",
        "iceberg_rest_scan reads nested columns through the REST catalog"]
S3_NAMES = ["premise: the nested S3 fixture server is up",
            "nested warehouse over the hermetic S3 fixture matches the local oracle"]
S3_PREMISE, S3_ARM = S3_NAMES
GARAGE_SCAN = "PGC_S3_INTEGRATION: nested warehouse on Garage reads the local oracle"
GARAGE_FDW = "PGC_S3_INTEGRATION: foreign table over a nested Garage table reads the local oracle"

ALLCOLS = ("coalesce(st::text, 'N') || ';' || coalesce(li::text, 'N') || ';' || coalesce(mp::text, 'N') || ';' || "
           "coalesce(ls::text, 'N') || ';' || coalesce(sl::text, 'N')")
THREE = "coalesce(st::text, 'N') || ';' || coalesce(li::text, 'N') || ';' || coalesce(mp::text, 'N')"
BIGMD5 = "md5(string_agg(id || ':' || coalesce(li::text, 'N') || ':' || coalesce(st::text, 'N'), ';' ORDER BY id))"
SPAN = ("string_agg(id || ':' || coalesce(cardinality(li)::text, 'N') || ':' || coalesce(li[1:2]::text, 'N') || ':' "
        "|| coalesce(li[cardinality(li)-1:cardinality(li)]::text, 'N'), ' ' ORDER BY id)")
# ---- every value arm's expected text, in one place ---------------------------------------
# Each is handed, under its key, to fixtures/iceberg/crosscheck_nested.py, which reads the
# same tables without pgcolumnar and renders them as record_out and array_out would (the
# crosscheck premise). Row 2 of nested_v1 was written as {"id": 2}, but the writer stored
# ls (and lsl) as PRESENT AND EMPTY: def level 1, not 0 (the row-2 level premise pins it).
# So ls reads '{}' in row 2, not NULL (#2118, B1).
W = {
    "A1": '(5,x,"(7)") | NULL | (,,) | (1,y,"()")',
    "A2": "(7) | NULL | NULL | ()",
    "A3": "(x,5) | NULL | (,) | (y,1)",
    "A4": "{1,2} | NULL | {} | {NULL,3}",
    "A5": '{"(1,p)"} | {} | {} | {NULL,"(,)"}',
    "A6": '("{t1,t2}") | NULL | ({}) | ()',
    "A7_MP": '{"(a,1)","(b,)"} | NULL | {} | {"(z,)"}',
    "A7_MS": '{"(v,k)"} | NULL | {} | {"(,k2)"}',
    "A42": '{"(\\"(1,a)\\",10)","(\\"(,b)\\",)"} | NULL',
    "A36": '("(1,2)") | NULL | ("(3,)")',
    "A37_RL": "{1,2} | NULL | {}",
    "A37_RM": '{"(a,1)","(b,2)"} | NULL | {}',
    "A38": "(1) | () | (3)",
    "A43": "{NULL,3} | {1}",
    "A17B": "() | NULL | () | ()",
    "A11": ('(5,x,"(7)");{1,2};{"(a,1)","(b,)"};{"(1,p)"};("{t1,t2}") | N;N;N;{};N | (,,);{};{};{};({}) | '
            '(1,y,"()");{NULL,3};{"(z,)"};{NULL,"(,)"};()'),
    "THREE": '(5,x,"(7)");{1,2};{"(a,1)","(b,)"} | N;N;N | (,,);{};{} | (1,y,"()");{NULL,3};{"(z,)"}',
    "A16": "(5) | NULL | () | (1) | (50) | NULL",
    "A17": "() | NULL | () | () | (8) | NULL",
    "A18": "() | NULL | () | () | (nb) | NULL",
    "A19_LI": "{1,2} | NULL | {} | {NULL,3} | {5000000000} | NULL",
    "A19_MI": '{"(a,1)"} | NULL | {} | {"(b,)"} | {"(c,5000000000)"} | NULL',
    "A20": '(5,"(7)") | NULL | (,) | (1,"()") | (50,"(70)") | NULL',
    "NWANT": 'N;{};N | {};{};{} | {NULL,3};{NULL,"(,)"};{"(z,)"}',
    "A24_DELETED": "NULL | {} | {b,NULL}",
    "SPAN": "1:3000:{0,1}:{2998,2999} 2:2:{7,NULL}:{7,NULL} 3:N:N:N 4:0:{}:{} 5:1:{42}:{42}",
}
ORACLE_ALL, THREE_WANT, SPAN_WANT = W["A11"], W["THREE"], W["SPAN"]
ROW2_LEVELS = ("li.list.element=(0,0) mp.key_value.key=(0,0) mp.key_value.value=(0,0) ls.list.element.p=(0,1) "
               "ls.list.element.q=(0,1) ll.list.element.list.element=(0,0) sl.tags.list.element=(0,0) "
               "ms.key_value.key=(0,0) ms.key_value.value=(0,0) mi.key_value.key=(0,0) mi.key_value.value=(0,0) "
               "lv.list.element=(0,0) lm.list.element.key_value.key=(0,0) lm.list.element.key_value.value=(0,0) "
               "ml.key_value.key=(0,0) ml.key_value.value.list.element=(0,0) lsl.list.element.v.list.element=(0,1)")
CROSSCHECK = FX / "crosscheck_nested.py"


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _cell(v):
    return "" if v is None else str(v)


def _run(dsn, sql, setup=()):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            for s in setup:
                conn.execute(s)
            cur = conn.execute(sql)
            return "rows", [_cell(r[0]) for r in cur.fetchall()] if cur.description else []
    except psycopg.Error as exc:
        return "raised", exc


def _rows(dsn, sql, setup=()):
    kind, v = _run(dsn, sql, setup)
    if kind == "raised":
        if not v.sqlstate:
            return query_error(_message(v))
        return f"ERROR {v.sqlstate}: {v.diag.message_primary}"
    return " ".join(v) or "(empty)"


def _state(dsn, sql, setup=()):
    kind, v = _run(dsn, sql, setup)
    if kind == "raised":
        return v.sqlstate or query_error(_message(v))
    return "ok"


def _refused(dsn, sql, want, regex):
    """-> "<want> (matches)" when sql raised `want` and its message or detail matches
    `regex`; otherwise the state and the message."""
    kind, v = _run(dsn, sql)
    if kind == "rows":
        return "no error: " + " ".join(v)
    if not v.sqlstate:
        return query_error(_message(v))
    text = (v.diag.message_primary or "") + "\n" + (v.diag.message_detail or "")
    if v.sqlstate == want and re.search(regex, text):
        return f"{want} (matches)"
    return f"{v.sqlstate}: [{v.diag.message_primary}]"


def _scan(md, cols):
    return f"pgcolumnar.iceberg_scan('{md}') AS t({cols})"


def _col(dsn, from_item, expr, setup=()):
    return _rows(dsn, f"SELECT string_agg(coalesce(({expr})::text, 'NULL'), ' | ' ORDER BY id) FROM {from_item}", setup)


def _ids(dsn, from_item):
    return _rows(dsn, f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {from_item}")


def _crashes(log):
    try:
        return pathlib.Path(log).read_text(errors="replace").count("terminated by signal")
    except OSError as exc:
        return query_error(f"crash count unreadable: {exc}")


def _survived(dsn, log, before):
    up, now = _rows(dsn, "SELECT 1"), _crashes(log)
    if not isinstance(before, int) or not isinstance(now, int):
        return f"no (crash count unreadable: {before} / {now})"
    return "1" if up == "1" and now == before else f"no ([{up}], {now - before} backend crashes)"


def _open_tree(root):
    for p in [root, *root.rglob("*")]:
        if not p.is_symlink():
            p.chmod(0o777 if p.is_dir() else 0o666)


def _objstore_installed(pg_config):
    try:
        lib = subprocess.run([pg_config, "--pkglibdir"], capture_output=True, text=True).stdout.strip()
    except OSError:
        return False
    return bool(lib) and (pathlib.Path(lib) / "pgcolumnar_objstore.so").is_file()


def _describe(path, levels=True):
    args = [sys.executable, str(LEVELS), "describe", str(path)] + ([] if levels else ["--no-levels"])
    out = subprocess.run(args, capture_output=True, text=True)
    if out.returncode != 0:
        raise RuntimeError(f"describe {path}: {out.stderr.strip()}")
    return json.loads(out.stdout)


def _iceberg_ids(t, out):
    """Every field, element, key and value id under an Iceberg type."""
    if isinstance(t, dict):
        if t["type"] == "struct":
            for f in t["fields"]:
                out.add(f["id"])
                _iceberg_ids(f["type"], out)
        elif t["type"] == "list":
            out.add(t["element-id"])
            _iceberg_ids(t["element"], out)
        elif t["type"] == "map":
            out.update((t["key-id"], t["value-id"]))
            _iceberg_ids(t["key"], out)
            _iceberg_ids(t["value"], out)
    return out


def _current(m):
    return next(s for s in m["schemas"] if s["schema-id"] == m["current-schema-id"])


def _deep(v1, depth, dst):
    m = json.loads(v1.read_text())
    for sc in m["schemas"]:
        for f in sc["fields"]:
            if f["name"] == "st":
                f["type"] = "__DEEP__"
    s = json.dumps(m)
    lvl = '{"type": "struct", "fields": [{"id": %d, "name": "d", "required": false, "type": '
    dst.write_text(s.replace('"__DEEP__"', "".join(lvl % (100000 + i) for i in range(depth)) + '"int"' + "}]}" * depth))


def _premises(r, dsn, D, mdp, cmd, cfile, f1, f2, fbig):
    put = r.__setitem__
    V1, EV, WIT, RFREQ = mdp("nested", "nested_v1"), mdp("nested", "nested"), mdp("nested_wit", "nested_wit"), \
        mdp("reqflag", "reqflag_req")
    # 2: field ids
    try:
        d = _describe(f1, levels=False)
        m = json.loads(V1.read_text())
        ice = _iceberg_ids(next(s for s in m["schemas"] if s["schema-id"] == 0), set())
        pqids = {n["field_id"] for n in d["schema"] if n["field_id"] is not None}
        rep = [n["path"] for n in d["schema"] if n["repetition"] == "REPEATED" and n["children"]
               and n["field_id"] is not None]
        put(PREMISES[0], (f"{len(ice)} {ice == pqids} {rep == []}", "41 True True"))
    except (OSError, ValueError, RuntimeError, StopIteration) as exc:
        put(PREMISES[0], (f"unreadable: {exc}", "41 True True"))
    # 3: nested_req max_def
    want3 = "os.rs.a=1 os.rs.b=2 rl.list.element=2 rm.key_value.value=2 rq.x=1"
    try:
        s = {n["path"]: n for n in _describe(next((D / "nested_req" / "data").glob("*.parquet")), False)["schema"]}
        put(PREMISES[1], (" ".join(f"{p}={s[p]['max_def']}" for p in
                                   ("os.rs.a", "os.rs.b", "rl.list.element", "rm.key_value.value", "rq.x")), want3))
    except (OSError, ValueError, RuntimeError, StopIteration, KeyError) as exc:
        put(PREMISES[1], (f"unreadable: {exc}", want3))
    # 4: nested_big row groups and the long row's page
    want4 = "3 [100, 100, 100] 3000 True"
    try:
        rg = _describe(fbig)["row_groups"]
        c = rg[1]["columns"]["li.list.element"]
        starts = [i for i, (rep_, _) in enumerate(c["levels"]) if rep_ == 0]
        lo, hi = starts[50], starts[51]
        edges, n = [], 0
        for p in c["pages"]:
            if p["type"].startswith("DATA_PAGE"):
                edges.append((n, n + p["num_values"]))
                n += p["num_values"]
        put(PREMISES[2], (f"{len(rg)} {[g['num_rows'] for g in rg]} {hi - lo} "
                          f"{any(a <= lo and hi <= b for a, b in edges)}", want4))
    except (OSError, ValueError, RuntimeError, KeyError, IndexError) as exc:
        put(PREMISES[2], (f"unreadable: {exc}", want4))
    # 5: span_v1 pages
    want5 = "[('DATA_PAGE', 0), ('DATA_PAGE', 1)]"
    try:
        c = _describe(cfile("span_v1"))["row_groups"][0]["columns"]["li.list.element"]
        put(PREMISES[3], (str([(p["type"], p["first_rep"]) for p in c["pages"]]), want5))
    except (OSError, ValueError, RuntimeError, KeyError) as exc:
        put(PREMISES[3], (f"unreadable: {exc}", want5))
    # 6: nested_wit
    want6 = "(0,4)(1,4)(0,0)(0,2)(0,1) True"
    try:
        d = _describe(next((D / "nested_wit" / "data").glob("*.parquet")))
        lv = d["row_groups"][0]["columns"]["sl.tags.list.element"]["levels"]
        sl = next(f for f in _current(json.loads(WIT.read_text()))["fields"] if f["name"] == "sl")
        c = next(f["id"] for f in sl["type"]["fields"] if f["name"] == "c")
        put(PREMISES[4], ("".join(f"({a},{b})" for a, b in lv) + f" {c not in {n['field_id'] for n in d['schema']}}",
                          want6))
    except (OSError, ValueError, RuntimeError, KeyError, StopIteration) as exc:
        put(PREMISES[4], (f"unreadable: {exc}", want6))
    # 7: reqflag
    want7 = "True True OPTIONAL OPTIONAL"
    try:
        s = {n["path"]: n["repetition"] for n in
             _describe(next((D / "reqflag" / "data").glob("*.parquet")), False)["schema"]}
        f = {x["name"]: x for x in _current(json.loads(RFREQ.read_text()))["fields"]}
        put(PREMISES[5], (f"{f['n']['required']} {f['li']['type']['element-required']} {s['n']} "
                          f"{s['li.list.element']}", want7))
    except (OSError, ValueError, RuntimeError, KeyError, StopIteration) as exc:
        put(PREMISES[5], (f"unreadable: {exc}", want7))
    # 8: evolution
    want8 = "True True True True True True"
    try:
        m = json.loads(EV.read_text())
        sc = {s["schema-id"]: {f["name"]: f for f in s["fields"]} for s in m["schemas"]}
        s0, cur = sc[0], sc[m["current-schema-id"]]
        st0 = {f["name"]: f for f in s0["st"]["type"]["fields"]}
        stc = {f["name"]: f for f in cur["st"]["type"]["fields"]}
        i1 = {n["field_id"] for n in _describe(f1, False)["schema"]}
        i2 = {n["field_id"] for n in _describe(f2, False)["schema"]}
        got = [m["current-schema-id"] > 0,
               "a" not in stc and stc["alpha"]["id"] == st0["a"]["id"],
               stc["c"]["id"] not in i1 and stc["c"]["id"] in i2 and cur["added"]["id"] not in i1
               and cur["added"]["id"] in i2,
               s0["li"]["type"]["element"] == "int" and cur["li"]["type"]["element"] == "long"
               and s0["mi"]["type"]["value"] == "int" and cur["mi"]["type"]["value"] == "long",
               stc["b"]["id"] != st0["b"]["id"] and st0["b"]["id"] in i1,
               cur["st"]["type"]["fields"][0]["name"] == "inner"]
        put(PREMISES[6], (" ".join(map(str, got)), want8))
    except (OSError, ValueError, RuntimeError, KeyError) as exc:
        put(PREMISES[6], (f"unreadable: {exc}", want8))
    # 9: deletes
    n3 = " ".join(_ids(dsn, _scan(mdp("nested", f"nested_{k}"), "id bigint")) for k in ("pos", "eq", "dv"))
    b3 = " ".join(_rows(dsn, "SELECT count(*) || ':' || count(*) FILTER (WHERE id IN (99, 100)) FROM "
                        + _scan(mdp("nested_big", f"nested_big_{k}"), "id bigint")) for k in ("pos", "eq", "dv"))
    put(PREMISES[7], (f"{n3} / {b3}", "2,3,4 2,3,4 2,3,4 / 298:0 298:0 298:0"))
    # 10: crafted faults
    chk = D.parent / "craftcheck"
    chk.mkdir(exist_ok=True)
    shutil.copy(WN / "crafted_manifest.json", chk / "manifest.json")
    for c in CRAFTED:
        if cfile(c) is not None:
            shutil.copy(cfile(c), chk / ("nm_noids.parquet" if c == "nm" else f"{c}.parquet"))
    out = subprocess.run([sys.executable, str(LEVELS), "verify", str(chk)], capture_output=True, text=True)
    put(PREMISES[8], (" ".join((out.stdout + out.stderr).split()),
                      "absent_el=ok absent_key=ok amp1=ok amp50=ok corrupt_b=ok leftover=ok nm_noids=ok optkey=ok "
                      "rgstart=ok sibling=ok span_v1=ok twolevel=ok"))
    # 11: id-only reads of the crafted tables
    put(PREMISES[9], (" ".join(f"{c}={_rows(dsn, 'SELECT count(*) FROM ' + _scan(cmd(c), 'id bigint'))}"
                                for c in CRAFTED),
                       "span_v1=5 rgstart=2 absent_el=2 absent_key=2 sibling=2 optkey=2 leftover=2 corrupt_b=4 "
                       "twolevel=2 amp1=1 amp50=50 nm=2"))
    # 12: P4
    cb = cfile("corrupt_b")
    put(PREMISES[10], (_state(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{cb}') AS t(id bigint, st sab)") + " " +
                       _rows(dsn, f"SELECT count(*) FROM pgcolumnar.read_parquet('{cb}') AS t(id bigint)"), "XX001 4"))
    # 13: B1, row 2's levels on every list leaf
    try:
        d = _describe(f1)
        rep_ = {n["path"] for n in d["schema"] if n["max_rep"] >= 1 and not n["children"]}
        out13 = []
        for path, col_ in d["row_groups"][0]["columns"].items():
            if path in rep_:
                lv = col_["levels"]
                st0 = [i for i, (rr, _) in enumerate(lv) if rr == 0]
                out13.append(path + "=" + "".join(f"({a},{b})" for a, b in lv[st0[1]:st0[2]]))
        put(PREMISES[11], (" ".join(out13), ROW2_LEVELS))
    except (OSError, ValueError, RuntimeError, KeyError, IndexError) as exc:
        put(PREMISES[11], (f"unreadable: {exc}", ROW2_LEVELS))
    # 14: departure 8, every value arm's literal against an independent reader
    orc = json.loads((WN / "expected_nested.json").read_text())["nested_big"]
    wants = {k: v for k, v in W.items() if k != "NWANT"}
    wants.update(NWANT_POS=W["NWANT"], NWANT_EQ=W["NWANT"], NWANT_DV=W["NWANT"],
                 BIG_MD5_ALL=orc["md5_all"], BIG_MD5_POS=orc["md5_without_99_100"],
                 BIG_MD5_EQ=orc["md5_without_99_100"], BIG_MD5_DV=orc["md5_without_99_100"],
                 BIG_ROW_98=orc["row_98"], BIG_ROW_101=orc["row_101"], BIG_ST_98=orc["st_98"],
                 BIG_ST_101=orc["st_101"])
    wf = D.parent / "wants.json"
    wf.write_text(json.dumps(wants))
    # Run whether or not pyarrow is here: test_premise declines this premise BY NAME
    # when it is absent (#2394), so a 66 recorded here is read only where pyarrow is
    # present, and there it is a FAIL, as in the shell.
    xc = subprocess.run([sys.executable, str(CROSSCHECK), str(wf), str(WN)], capture_output=True, text=True)
    print("note: " + (xc.stderr.strip().splitlines() or [""])[-1])
    put(PREMISES[12], (f"{xc.stdout.strip()} (rc {xc.returncode})", "mismatches: none (rc 0)"))
    # 15: the sibling_null variant
    sn = next(iter(sorted((D / "c_sibnull" / "data").glob("*.parquet"))), None)
    try:
        cols = _describe(sn)["row_groups"][0]["columns"]
        got = " ".join(f"{k}=" + ",".join(f"({r},{d})" for r, d in cols[f"ls.list.element.{k}"]["levels"])
                       for k in ("p", "q"))
    except (OSError, ValueError, RuntimeError, KeyError, IndexError, TypeError) as exc:
        got = f"unreadable: {exc}"
    put(PREMISES[13], (got, "p=(0,4),(0,4) q=(0,0),(0,4)"))


def _hwm_growth(dsn, md):
    """-> "<kB grown> <elements read>" for one read of md in a fresh session, or the error."""
    hwm = "SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\\s+(\\d+) kB')::bigint"
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SELECT count(*) FROM " + _scan(md, "id bigint")).fetchall()
            before = conn.execute(hwm).fetchone()[0]
            n = conn.execute("SELECT sum(cardinality(ls)) FROM " + _scan(md, "id bigint, ls pq2[]")).fetchone()[0]
            after = conn.execute(hwm).fetchone()[0]
            return f"{after - before} {n}"
    except psycopg.Error as exc:
        return f"{exc.sqlstate}: {exc.diag.message_primary}"


@pytest.fixture(scope="module")
def nest(pgc_cluster, server_dir):
    if not (WN / "db/nested/metadata/nested_v1.metadata.json").is_file() or \
            not (WN / "expected_nested.json").is_file():
        yield None
        return
    dest = server_dir / "wn"
    shutil.copytree(WN / "db", dest / "db")
    D = dest / "db"

    def mdp(t, name):
        return D / t / "metadata" / f"{name}.metadata.json"

    def cmd(c):
        return D / f"c_{c}" / "metadata" / f"c_{c}.metadata.json"

    def cfile(c):
        return next(iter(sorted((D / f"c_{c}" / "data").glob("*.parquet"))), None)

    V1, EV = mdp("nested", "nested_v1"), mdp("nested", "nested")
    NPOS, NEQ, NDV = (mdp("nested", f"nested_{k}") for k in ("pos", "eq", "dv"))
    BIG = mdp("nested_big", "nested_big")
    BPOS, BEQ, BDV = (mdp("nested_big", f"nested_big_{k}") for k in ("pos", "eq", "dv"))
    REQ, WIT, SKEY = mdp("nested_req", "nested_req"), mdp("nested_wit", "nested_wit"), mdp("nested_skey", "nested_skey")
    NEG, RF, RFREQ = mdp("nested_neg", "nested_neg"), mdp("reqflag", "reqflag"), mdp("reqflag", "reqflag_req")
    datafiles = sorted((D / "nested" / "data").glob("0*.parquet"))
    f1 = next((f for f in datafiles if any(n["path"] == "st.a" for n in _describe(f, False)["schema"])), None)
    f2 = next((f for f in datafiles if f != f1), None)
    fbig = next(iter(sorted((D / "nested_big" / "data").glob("0*.parquet"))), None)
    # the test-time variants
    nofile = D / "nested_nofile" / "metadata"
    shutil.copytree(D / "nested" / "metadata", nofile)
    NOFILE = nofile / "nested_v1.metadata.json"
    m = json.loads(EV.read_text())
    m["format-version"], m["next-row-id"] = 3, 0
    for f in _current(m)["fields"]:
        if f["name"] == "st":
            for c in f["type"]["fields"]:
                if c["name"] == "c":
                    c["initial-default"] = 9
    INITDEF = D / "nested" / "metadata" / "x_initdef.metadata.json"
    INITDEF.write_text(json.dumps(m))
    # sibling_null (A27): c_sibling's metadata over a data file of the same name whose
    # leaves disagree on whether row 0's list is NULL, with equal counts
    shutil.copytree(D / "c_sibling" / "metadata", D / "c_sibnull" / "metadata")
    (D / "c_sibnull" / "data").mkdir()
    if cfile("sibling") is not None:
        subprocess.run([sys.executable, str(LEVELS), "variant", "sibling_null",
                        str(D / "c_sibnull" / "data" / cfile("sibling").name)], check=True)
    SIBNULL = D / "c_sibnull" / "metadata" / "c_sibling.metadata.json"
    DEEP5K, DEEP100K = D / "nested" / "metadata" / "x_deep5k.metadata.json", \
        D / "nested" / "metadata" / "x_deep100k.metadata.json"
    _deep(V1, 5000, DEEP5K)
    _deep(V1, 100000, DEEP100K)
    _open_tree(dest)
    orc = json.loads((WN / "expected_nested.json").read_text())["nested_big"]

    admin = pgc_cluster.dsn()
    log = pgc_cluster.datadir / "server.log"
    with psycopg.connect(admin, autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    srv = None
    r = {}
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            for t in TYPES:
                c.execute(t)
        before = _crashes(log)

        def put(name, got, want):
            r[name] = (got, want)

        def col(md, cols, expr):
            return _col(dsn, _scan(md, cols), expr)

        def st(sql):
            return _state(dsn, sql)

        # ---- premises
        missing = [p.name for p in (V1, EV, NPOS, NEQ, NDV, BIG, BPOS, BEQ, BDV, REQ, WIT, SKEY, NEG, RF, RFREQ)
                   if not p.is_file()]
        missing += [f"c_{c}" for c in CRAFTED if not cmd(c).is_file() or cfile(c) is None]
        put(PREMISE_FIXTURE[0], " ".join(missing) or "none missing", "none missing")
        _premises(r, dsn, D, mdp, cmd, cfile, f1, f2, fbig)

        # ---- controls
        put(CONTROLS[0], _ids(dsn, _scan(V1, "id bigint")) + " / " + _ids(dsn, _scan(EV, "id bigint")),
            "1,2,3,4 / 1,2,3,4,5,6")
        put(CONTROLS[1], _col(dsn, f"pgcolumnar.read_parquet('{f1}') AS t(id bigint, li int[])", "li") + " / " +
            _col(dsn, f"pgcolumnar.read_parquet('{f1}') AS t(id bigint, st sflat)", "st"),
            "{1,2} | NULL | {} | {NULL,3} / (5,x,7) | NULL | (,,) | (1,y,)")
        put(CONTROLS[2], _rows(dsn, f"SELECT {BIGMD5} FROM pgcolumnar.read_parquet('{fbig}') "
                                    "AS t(id bigint, li int[], st sab)"), orc["md5_all"])
        put(CONTROLS[3], _rows(dsn, f"SELECT {SPAN} FROM pgcolumnar.read_parquet('{cfile('span_v1')}') "
                                    "AS t(id bigint, li int[])"), SPAN_WANT)
        st(f"CREATE FOREIGN TABLE f_rf (id bigint, n int) SERVER ice OPTIONS (metadata_path '{RFREQ}')")
        put(CONTROLS[4], col(RFREQ, "id bigint, n int", "n IS NULL") + " / " + _col(dsn, "f_rf", "n IS NULL"),
            "true | false / true | false")
        put(CONTROLS[5], st("SELECT * FROM " + _scan(RF, "id bigint, n posint")), "42804")
        b = _crashes(log)
        put(CONTROLS[6], st("SELECT count(*) FROM " + _scan(DEEP100K, "id bigint")) + " " + _survived(dsn, log, b),
            "54001 1")

        # ---- D3/D4
        put(MAPPING[0], col(V1, "id bigint, st sfull", "st"), W["A1"])
        put(MAPPING[1], col(V1, "id bigint, st sfull", '(st)."inner"'), W["A2"])
        put(MAPPING[2], col(V1, "id bigint, st sba", "st"), W["A3"])
        put(MAPPING[3], col(V1, "id bigint, li int[]", "li"), W["A4"])
        put(MAPPING[4], col(V1, "id bigint, ls pq[]", "ls"), W["A5"])
        put(MAPPING[5], col(V1, "id bigint, sl stags", "sl"), W["A6"])
        put(MAPPING[6], col(V1, "id bigint, mp kv[]", "mp") + " / " + col(V1, "id bigint, ms vk[]", "ms"),
            W["A7_MP"] + " / " + W["A7_MS"])
        put(MAPPING[7], col(SKEY, "id bigint, m kvsk[]", "m"), W["A42"])
        put(MAPPING[8], col(REQ, "id bigint, os sos", "os"), W["A36"])
        put(MAPPING[9], col(REQ, "id bigint, rl int[]", "rl") + " / " + col(REQ, "id bigint, rm kv[]", "rm"),
            W["A37_RL"] + " / " + W["A37_RM"])
        put(MAPPING[10], col(REQ, "id bigint, rq sx", "rq"), W["A38"])
        put(MAPPING[11], col(RFREQ, "id bigint, li int[]", "li"), W["A43"])
        put(MAPPING[12], col(WIT, "id bigint, sl sc", "sl"), W["A17B"])

        # ---- D2/D5/D6
        rep = "repeated level"
        put(REFUSALS[0], f"idonly={st('SELECT count(*) FROM ' + _scan(NOFILE, 'id bigint'))} "
                         f"ll={_refused(dsn, 'SELECT * FROM ' + _scan(NOFILE, 'id bigint, ll int[]'), '0A000', rep)}",
            "idonly=58P01 ll=0A000 (matches)")
        put(REFUSALS[1], " ".join(f"{c}={_refused(dsn, 'SELECT * FROM ' + _scan(V1, f'id bigint, {c} {t}'), '0A000', rep)}"
                                  for c, t in (("lm", "kv[]"), ("ml", "kvarr[]"), ("lsl", "sv[]"))),
            "lm=0A000 (matches) ml=0A000 (matches) lsl=0A000 (matches)")
        kinds = (("st:int", "st int"), ("li:composite", "li sa"), ("mp:text[]", "mp text[]"),
                 ("mp:no-key", "mp kvonly[]"), ("mp:extra", "mp kvx[]"), ("li:domain", "li intarr"))
        put(REFUSALS[2], " ".join(f"{k}={st('SELECT * FROM ' + _scan(V1, 'id bigint, ' + d))}" for k, d in kinds),
            " ".join(f"{k}=42804" for k, _ in kinds))
        put(REFUSALS[3], st("SELECT * FROM " + _scan(V1, "id bigint, st szzz")), "42703")
        st(f"CREATE FOREIGN TABLE f_dom (id bigint, st sposint) SERVER ice OPTIONS (metadata_path '{NEG}')")
        put(REFUSALS[4], f"st={st('SELECT * FROM ' + _scan(NEG, 'id bigint, st sposint'))} "
                         f"li={st('SELECT * FROM ' + _scan(NEG, 'id bigint, li posint[]'))} "
                         f"mi={st('SELECT * FROM ' + _scan(NEG, 'id bigint, mi kvpos[]'))} "
                         f"fdw-pruned={st('SELECT * FROM f_dom WHERE id > 100')}",
            "st=42804 li=42804 mi=42804 fdw-pruned=42804")
        put(REFUSALS[5], _refused(dsn, "SELECT * FROM " + _scan(INITDEF, "id bigint, st sc"), "0A000", "initial-default"),
            "0A000 (matches)")
        b = _crashes(log)
        s30 = st("SELECT * FROM " + _scan(DEEP5K, "id bigint, st sd"))
        d30 = "refused (54001 or 42804)" if s30 in ("54001", "42804") else s30
        put(REFUSALS[6], f"{d30} {_survived(dsn, log, b)}", "refused (54001 or 42804) 1")
        put(CONTROLS[7], _survived(dsn, log, before), "1")

        # ---- the foreign table
        st(f"CREATE FOREIGN TABLE fn (id bigint, li int[], ll int[]) SERVER ice OPTIONS (metadata_path '{V1}')")
        put(FDW[0], f"id={_ids(dsn, 'fn')} count={_rows(dsn, 'SELECT count(*) FROM fn')} "
                    f"one={_rows(dsn, 'SELECT 1 FROM fn')} ll={st('SELECT ll FROM fn')} "
                    f"whole={st('SELECT t FROM fn t')} json={st('SELECT row_to_json(t) FROM fn t')}",
            "id=1,2,3,4 count=4 one=1 1 1 1 ll=0A000 whole=0A000 json=0A000")
        st("CREATE FOREIGN TABLE fa (id bigint, st sfull, li int[], mp kv[], ls pq[], sl stags) SERVER ice "
           f"OPTIONS (metadata_path '{V1}')")
        put(FDW[1], f"fdw={_col(dsn, 'fa', ALLCOLS)} "
                    f"scan={col(V1, 'id bigint, st sfull, li int[], mp kv[], ls pq[], sl stags', ALLCOLS)}",
            f"fdw={ORACLE_ALL} scan={ORACLE_ALL}")
        st(f"CREATE FOREIGN TABLE f_lt (id bigint, st satext) SERVER ice OPTIONS (metadata_path '{V1}')")
        put(FDW[2], st("SELECT * FROM f_lt WHERE id > 100"), "42804")
        st(f"CREATE FOREIGN TABLE f_st (id bigint, st sfull) SERVER ice OPTIONS (metadata_path '{V1}')")

        def removed(sql):
            kind, v = _run(dsn, f"EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) {sql}")
            if kind == "raised":
                return f"ERROR {v.sqlstate}"
            return next((ln.strip() for ln in v if re.match(r"\s*Rows Removed by Filter: \d+$", ln)), "")
        w1, w2 = "(st).a = 5", "st = ROW(5, 'x', ROW(7)::sin)::sfull"
        put(FDW[3], f"fdw a: {_ids(dsn, 'f_st WHERE ' + w1)} [{removed('SELECT * FROM f_st WHERE ' + w1)}]; "
                    f"fdw row: {_ids(dsn, 'f_st WHERE ' + w2)} [{removed('SELECT * FROM f_st WHERE ' + w2)}]; "
                    f"scan: {_ids(dsn, _scan(V1, 'id bigint, st sfull') + ' WHERE ' + w1)}",
            "fdw a: 1 [Rows Removed by Filter: 3]; fdw row: 1 [Rows Removed by Filter: 3]; scan: 1")
        put(CONTROLS[8], _survived(dsn, log, before), "1")

        # ---- evolution and ids per file
        put(EVOLUTION[0], col(EV, "id bigint, st salpha", "st"), W["A16"])
        put(EVOLUTION[1], col(EV, "id bigint, st sc", "st"), W["A17"])
        put(EVOLUTION[2], col(EV, "id bigint, st sbonly", "st"), W["A18"])
        put(EVOLUTION[3], col(EV, "id bigint, li bigint[]", "li") + " / " + col(EV, "id bigint, mi kv[]", "mi"),
            W["A19_LI"] + " / " + W["A19_MI"])
        put(EVOLUTION[4], col(EV, "id bigint, st salin", "st"), W["A20"])
        nm = cfile("nm")
        put(EVOLUTION[5], f"st={_refused(dsn, 'SELECT * FROM ' + _scan(cmd('nm'), 'id bigint, st sab'), '0A000', re.escape(nm.name))} "
                          f"li={col(cmd('nm'), 'id bigint, li int[]', 'li')}",
            "st=0A000 (matches) li=NULL | NULL")
        put(EVOLUTION[6], _refused(dsn, "SELECT * FROM " + _scan(cmd("twolevel"), "id bigint, li int[]"), "0A000",
                                   re.escape(cfile("twolevel").name)), "0A000 (matches)")

        # ---- deletes
        nrows = "coalesce(li::text, 'N') || ';' || coalesce(ls::text, 'N') || ';' || coalesce(mp::text, 'N')"
        ncols = "id bigint, li int[], ls pq[], mp kv[]"
        nwant = W["NWANT"]

        def big_after(md):
            edge = _rows(dsn, "SELECT string_agg(id || '=' || coalesce(li::text, 'N') || '/' || coalesce(st::text, 'N'), "
                              "' ' ORDER BY id) FROM " + _scan(md, "id bigint, li int[], st sab") +
                         " WHERE id IN (98, 101)")
            return f"{edge} md5={_rows(dsn, f'SELECT {BIGMD5} FROM ' + _scan(md, 'id bigint, li int[], st sab'))}"
        bigwant = f"98={orc['row_98']}/{orc['st_98']} 101={orc['row_101']}/{orc['st_101']} " \
                  f"md5={orc['md5_without_99_100']}"
        put(DELETES[0], f"big: {big_after(BPOS)} nested: {col(NPOS, ncols, nrows)}", f"big: {bigwant} nested: {nwant}")
        put(DELETES[1], f"big eq: {big_after(BEQ)} big dv: {big_after(BDV)} nested eq: {col(NEQ, ncols, nrows)} "
                        f"nested dv: {col(NDV, ncols, nrows)}",
            f"big eq: {bigwant} big dv: {bigwant} nested eq: {nwant} nested dv: {nwant}")
        put(DELETES[2], f"deleted: {col(NPOS, 'id bigint, lv varchar(1)[]', 'lv')} "
                        f"live: {st('SELECT * FROM ' + _scan(V1, 'id bigint, lv varchar(1)[]'))}",
            f"deleted: {W['A24_DELETED']} live: 22001")
        put(DELETES[3], _rows(dsn, f"SELECT {BIGMD5} FROM " + _scan(BIG, "id bigint, li int[], st sab")),
            orc["md5_all"])
        put(DELETES[4], _rows(dsn, f"SELECT {SPAN} FROM " + _scan(cmd("span_v1"), "id bigint, li int[]")), SPAN_WANT)

        # ---- malformed files
        b = _crashes(log)
        put(MALFORMED[0], _refused(dsn, "SELECT * FROM " + _scan(cmd("rgstart"), "id bigint, li int[]"), "XX001",
                                   "starts row group 0 with a continuation"), "XX001 (matches)")
        put(MALFORMED[1], f"list={st('SELECT * FROM ' + _scan(cmd('absent_el'), 'id bigint, li int[]'))} "
                          f"map-key={st('SELECT * FROM ' + _scan(cmd('absent_key'), 'id bigint, m kv[]'))}",
            "list=XX001 map-key=XX001")
        put(MALFORMED[2], "count: " + _refused(dsn, "SELECT * FROM " + _scan(cmd("sibling"), "id bigint, ls pq[]"),
                                               "XX001", "hold 2 and 3 elements in one row")
            + " presence: " + _refused(dsn, "SELECT * FROM " + _scan(SIBNULL, "id bigint, ls pq[]"),
                                       "XX001", "disagree on whether a group is NULL"),
            "count: XX001 (matches) presence: XX001 (matches)")
        put(MALFORMED[3], _refused(dsn, "SELECT * FROM " + _scan(cmd("optkey"), "id bigint, m kv[]"), "XX001",
                                   re.escape(cfile("optkey").name)), "XX001 (matches)")
        put(MALFORMED[4], _refused(dsn, "SELECT * FROM " + _scan(cmd("leftover"), "id bigint, li int[]"), "XX001",
                                   "holds 3 rows in row group 0, which has 2"), "XX001 (matches)")
        put(MALFORMED[5], f"a only: {col(cmd('corrupt_b'), 'id bigint, st sa', 'st')} "
                          f"a and b: {st('SELECT * FROM ' + _scan(cmd('corrupt_b'), 'id bigint, st sab'))}",
            "a only: (5) | NULL | () | (1) a and b: XX001")
        put(CONTROLS[9], _survived(dsn, log, b), "1")

        # ---- memory (A45): same entries per row group, 1 row against 50. Measured
        # ratio 5.70 to 5.76 (PG 18 cassert); threshold 4, about 30% margin.
        g1, g50 = _hwm_growth(dsn, cmd("amp1")), _hwm_growth(dsn, cmd("amp50"))
        print(f"A45 measured: amp1 grew {g1.split()[0]} kB, amp50 grew {g50.split()[0]} kB")
        ok = all(re.fullmatch(r"\d+ 1000000", g) for g in (g1, g50)) and \
            int(g1.split()[0]) > 0 and int(g50.split()[0]) * 4 < int(g1.split()[0])
        put(MEMORY[0], "yes" if ok else f"no (amp1: {g1}; amp50: {g50})", "yes")

        # ---- REST
        if _objstore_installed(pgc_cluster.pg_config):
            from pgc_cluster import pick_port
            port = pick_port(41)
            out = server_dir / "rest_server.out"
            srv = subprocess.Popen([sys.executable, str(TEST / "iceberg_rest_server.py"), "--port", str(port),
                                    "--log", str(server_dir / "rest.log"), "--namespace", "db", "--table", "nested",
                                    "--metadata-location", f"file://{V1}"],
                                   stdout=open(out, "w"), stderr=subprocess.STDOUT)
            for _ in range(50):
                if out.is_file() and "READY" in out.read_text(errors="replace"):
                    break
                time.sleep(0.1)
            put(REST[0], str(out.read_text(errors="replace").count("READY")), "1")
            # a local metadata-location from a catalog needs the opt-in (#2435)
            allow = ("SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1'",
                     "SET pgcolumnar.iceberg_rest_allow_local_metadata = on")
            put(REST[1], _rows(dsn, f"SELECT string_agg({THREE}, ' | ' ORDER BY id) FROM pgcolumnar.iceberg_rest_scan("
                                    f"'http://127.0.0.1:{port}', 'db', 'nested') AS t(id bigint, st sfull, li int[], mp kv[])",
                               allow), THREE_WANT)
        else:
            r["objstore missing"] = True
        r["dest"] = D
        yield r
    finally:
        if srv is not None:
            srv.kill()
            srv.wait()
        with psycopg.connect(admin, autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _declined(nest, expect):
    if nest is not None:
        return False
    expect.cannot_run("ABSENT_FIXTURE", "the nested warehouse (warehouse_nested) is missing")
    return True


def _assert(nest, expect, name):
    got, want = nest[name]
    expect.text(str(got), str(want), name)


@pytest.mark.parametrize("name", PREMISE_FIXTURE)
def test_the_nested_fixture_is_present(nest, expect, name):
    expect.require_module("json", name="python3 is needed")
    if nest is None:
        expect.text("missing", "present", "the nested warehouse (warehouse_nested) is missing")
        return
    _assert(nest, expect, name)


@pytest.mark.parametrize("name", PREMISES)
def test_premise(nest, expect, name):
    if _declined(nest, expect):
        return
    # PYARROW, PROBED HERE AS IN THE SHELL (#2394): the crosscheck's reference reader
    # is pyarrow, so without it this one premise declines under its own name, the
    # shell's per-arm SKIP, and every other premise still runs.
    if name == PREMISES[12] and expect.require_module("pyarrow.parquet", name=name) is None:
        return
    _assert(nest, expect, name)


@pytest.mark.parametrize("name", CONTROLS)
def test_control(nest, expect, name):
    if not _declined(nest, expect):
        _assert(nest, expect, name)


@pytest.mark.parametrize("name", MAPPING)
def test_d3_d4_mapping_and_nulls(nest, expect, name):
    if not _declined(nest, expect):
        _assert(nest, expect, name)


@pytest.mark.parametrize("name", REFUSALS)
def test_d5_d6_refusals(nest, expect, name):
    if not _declined(nest, expect):
        _assert(nest, expect, name)


@pytest.mark.parametrize("name", FDW)
def test_foreign_table(nest, expect, name):
    if not _declined(nest, expect):
        _assert(nest, expect, name)


@pytest.mark.parametrize("name", EVOLUTION)
def test_d7_d8_ids_and_evolution(nest, expect, name):
    if not _declined(nest, expect):
        _assert(nest, expect, name)


@pytest.mark.parametrize("name", DELETES)
def test_d9_deletes_and_boundaries(nest, expect, name):
    if not _declined(nest, expect):
        _assert(nest, expect, name)


@pytest.mark.parametrize("name", MALFORMED)
def test_d10_malformed(nest, expect, name):
    if not _declined(nest, expect):
        _assert(nest, expect, name)


@pytest.mark.parametrize("name", MEMORY)
def test_d11_memory(nest, expect, name):
    if not _declined(nest, expect):
        _assert(nest, expect, name)


@pytest.mark.parametrize("name", REST)
def test_rest_path(nest, expect, name):
    if _declined(nest, expect):
        return
    if nest.get("objstore missing"):
        expect.cannot_run("MISSING_DEPENDENCY", "pgcolumnar_objstore.so is not installed", name=name)
        return
    _assert(nest, expect, name)


# ---- object storage: a private cluster, restarted with AWS_* in its environment --------
def _pg_ctl(cluster, args, extra_env):
    unset = [a for k in os.environ if k.startswith("AWS_") for a in ("-u", k)]
    cmd = ["env"] + unset + [f"{k}={v}" for k, v in extra_env.items()] + \
          [os.path.join(cluster.bindir, "pg_ctl")] + args
    if os.geteuid() == 0:
        cmd = ["runuser", "-u", "postgres", "--"] + cmd
    return subprocess.run(cmd, capture_output=True, text=True)


def _restart(cluster, datadir, log, env):
    _pg_ctl(cluster, ["-D", str(datadir), "-m", "fast", "-w", "stop"], {})
    started = _pg_ctl(cluster, ["-D", str(datadir), "-l", log, "-w", "start"], env)
    for _ in range(30):
        if started.returncode == 0 and _rows(cluster.dsn(), "SELECT 1") == "1":
            return True
        time.sleep(0.5)
    return False


def _s3_reads(dsn, url, allow, table):
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"DROP FOREIGN TABLE IF EXISTS {table}")
        c.execute(f"CREATE FOREIGN TABLE {table} (id bigint, st sfull, li int[], mp kv[]) SERVER ice "
                  f"OPTIONS (metadata_path '{url}')")
    scan = _rows(dsn, f"SELECT string_agg({THREE}, ' | ' ORDER BY id) FROM pgcolumnar.iceberg_scan('{url}') "
                      "AS t(id bigint, st sfull, li int[], mp kv[])", allow)
    fdw = _rows(dsn, f"SELECT string_agg({THREE}, ' | ' ORDER BY id) FROM {table}", allow)
    return scan, fdw


@pytest.fixture(scope="module")
def objs(nest, pgc_cluster):
    if nest is None or nest.get("objstore missing"):
        yield None
        return
    from pgc_cluster import Cluster, pick_port
    akid, secret, region, bucket = "PGCTESTKEYID", "pgctest-secret-shhh", "pgc-test-1", "pgc-bucket"
    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-icenest-"))
    os.chmod(work, 0o777)
    shutil.copytree(nest["dest"] / "nested", work / "s3" / bucket / "db" / "nested")
    _open_tree(work)
    port = pick_port(42)
    out = work / "s3_server.out"
    srv = subprocess.Popen([sys.executable, str(TEST / "objstore_http_server.py"), "--dir", str(work / "s3"),
                            "--port", str(port), "--log", str(work / "s3.log"), "--sigv4-key", akid,
                            "--sigv4-secret", secret, "--sigv4-region", region],
                           stdout=open(out, "w"), stderr=subprocess.STDOUT)
    for _ in range(50):
        if out.is_file() and "READY" in out.read_text(errors="replace"):
            break
        time.sleep(0.1)
    datadir = work / "data"
    datadir.mkdir()
    log = str(work / "server.log")
    cluster = Cluster(pgc_cluster.pg_config, "icenest", datadir, pick_port(43))
    r = {S3_PREMISE: (str(out.read_text(errors="replace").count("READY")), "1")}
    ep = os.environ.get("PGC_S3_INTEGRATION_ENDPOINT", "")
    ib = os.environ.get("PGC_S3_INTEGRATION_BUCKET", "pgcolumnar-test")
    key, isecret = os.environ.get("PGC_S3_INTEGRATION_KEY", ""), os.environ.get("PGC_S3_INTEGRATION_SECRET", "")
    iregion = os.environ.get("PGC_S3_INTEGRATION_REGION", "garage")
    irun = f"pgc-nested-py-{os.getpid()}-{int(time.time())}"
    awsenv = dict(os.environ, AWS_ACCESS_KEY_ID=key, AWS_SECRET_ACCESS_KEY=isecret, AWS_DEFAULT_REGION=iregion)
    uploaded = False
    try:
        cluster.initdb()
        started = _pg_ctl(cluster, ["-D", str(datadir), "-l", log, "-w", "start"], {})
        if started.returncode != 0:
            raise RuntimeError(f"the private cluster did not start: {started.stderr}")
        dsn = cluster.dsn()
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            for t in TYPES:
                c.execute(t)
        if _restart(cluster, datadir, log, {"AWS_ENDPOINT_URL": f"http://127.0.0.1:{port}", "AWS_ACCESS_KEY_ID": akid,
                                            "AWS_SECRET_ACCESS_KEY": secret, "AWS_REGION": region}):
            scan, fdw = _s3_reads(dsn, f"s3://{bucket}/db/nested/metadata/nested_v1.metadata.json",
                                  ("SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1'",), "f_s3")
            r[S3_ARM] = (f"scan={scan} fdw={fdw}", f"scan={THREE_WANT} fdw={THREE_WANT}")
        else:
            r[S3_ARM] = ("the cluster did not restart", "restarted")
        if ep:
            up = subprocess.run(["aws", "--endpoint-url", ep, "s3", "cp", "--recursive", "--only-show-errors",
                                 str(nest["dest"] / "nested"), f"s3://{ib}/{irun}/db/nested"],
                                env=awsenv, capture_output=True, text=True)
            uploaded = up.returncode == 0
            host = ep.split("://", 1)[-1].split("/")[0].split(":")[0]
            if uploaded and _restart(cluster, datadir, log, {"AWS_ENDPOINT_URL": ep, "AWS_ACCESS_KEY_ID": key,
                                                              "AWS_SECRET_ACCESS_KEY": isecret, "AWS_REGION": iregion}):
                scan, fdw = _s3_reads(dsn, f"s3://{ib}/{irun}/db/nested/metadata/nested_v1.metadata.json",
                                      (f"SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1,{host}'",), "f_garage")
                r[GARAGE_SCAN] = (f"scan={scan}", f"scan={THREE_WANT}")
                r[GARAGE_FDW] = (fdw, THREE_WANT)
            else:
                r["garage error"] = f"the upload or the restart failed: {up.stderr.strip()}"
        yield r
    finally:
        _pg_ctl(cluster, ["-D", str(datadir), "-m", "immediate", "-w", "stop"], {})
        srv.kill()
        srv.wait()
        if ep and uploaded:
            subprocess.run(["aws", "--endpoint-url", ep, "s3", "rm", "--recursive", "--only-show-errors",
                            f"s3://{ib}/{irun}/"], env=awsenv, capture_output=True)
        shutil.rmtree(work, ignore_errors=True)


@pytest.mark.parametrize("name", S3_NAMES)
def test_hermetic_s3(nest, objs, expect, name):
    if _declined(nest, expect):
        return
    if objs is None:
        expect.cannot_run("MISSING_DEPENDENCY", "pgcolumnar_objstore.so is not installed", name=name)
        return
    got, want = objs[name]
    expect.text(got, want, name)


def _garage(nest, objs, expect, name):
    """-> (got, want) for one Garage arm, or None once the arm has declined. The caller
    asserts under the literal name, so compare_to_bash can read it."""
    if _declined(nest, expect):
        return None
    if objs is None or not os.environ.get("PGC_S3_INTEGRATION_ENDPOINT"):
        expect.cannot_run("UNAVAILABLE_ENDPOINT", "PGC_S3_INTEGRATION_ENDPOINT is unset (or no object-store module)",
                          name=name)
        return None
    return objs.get(name, (objs.get("garage error", "not run"), "run"))


def test_integration_garage_scan(nest, objs, expect):
    r = _garage(nest, objs, expect, GARAGE_SCAN)
    if r is not None:
        expect.text(r[0], r[1], "PGC_S3_INTEGRATION: nested warehouse on Garage reads the local oracle")


def test_integration_garage_foreign_table(nest, objs, expect):
    r = _garage(nest, objs, expect, GARAGE_FDW)
    if r is not None:
        expect.text(r[0], r[1], "PGC_S3_INTEGRATION: foreign table over a nested Garage table reads the local oracle")
