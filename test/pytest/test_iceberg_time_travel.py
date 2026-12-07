"""Iceberg time travel (#2113): the pytest twin of `test/iceberg_time_travel.sh`, every
check by the shell's name.

An Iceberg table is read as it was at a snapshot id, at a point in time, or at a
branch or tag, through iceberg_scan, iceberg_data_files, iceberg_rest_scan and the
pgcolumnar_iceberg foreign table, with the schema that snapshot was written under.
The checks follow the revised plan on #2113 (decisions D1 to D8, arms A1 to A48).
The #2404 checks read nested columns (db.ttnest) as of a snapshot whose schema
differs from the current one.

WRITTEN BEFORE THE CODE. On main every behaviour check is red: the selector overloads
do not exist (42883) and the foreign table refuses the options (HV00D). The premises
and controls are green on main.

The fixture is test/fixtures/iceberg/warehouse_tt (pyiceberg-written, committed with
its data files) and warehouse_del's ttdel.metadata.json, copied into `server_dir`
because the backend reads them; gen_iceberg_timetravel_variants.py writes the
hand-edited variants beside the copy. ON A PRIVATE DATABASE. The integration arms
need a real S3 implementation (PGC_S3_INTEGRATION_ENDPOINT) and, for the catalog arm,
a real Iceberg REST catalog (PGC_ICEBERG_REST_INTEGRATION_URI). They restart a
private cluster with the S3 credentials in its environment, and decline as
UNAVAILABLE_ENDPOINT when the variables are unset. A BACKEND THAT DIED DOES NOT PASS
AS ONE THAT SURVIVED: survival also reads the server log's count of killed backends.
"""
import datetime
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_iceberg_time_travel"
TEST = pathlib.Path(__file__).resolve().parents[1]
FX = TEST / "fixtures" / "iceberg"
WHT = FX / "warehouse_tt"
WHD = FX / "warehouse_del"
VARIANTS = FX / "gen_iceberg_timetravel_variants.py"
FUTURE = "2100-01-01 00:00+00"
REF_V1, REF_AUDIT, REF_MAIN = "ref => 'v1'", "ref => 'audit'", "ref => 'main'"


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _cell(v):
    return "" if v is None else "t" if v is True else "f" if v is False else str(v)


def _run(dsn, sql, setup=()):
    """-> ("rows", [first column of each row]) or ("raised", exc)."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            for s in setup:
                conn.execute(s)
            cur = conn.execute(sql)
            return "rows", [_cell(r[0]) for r in cur.fetchall()] if cur.description else []
    except psycopg.Error as exc:
        return "raised", exc


def _rows(dsn, sql, setup=()):
    """-> the rows joined by " " ("(empty)" for none or a single empty value), or
    "ERROR <SQLSTATE>: <message>"."""
    kind, v = _run(dsn, sql, setup)
    if kind == "raised":
        if not v.sqlstate:
            return query_error(_message(v))
        return f"ERROR {v.sqlstate}: {v.diag.message_primary}"
    return " ".join(v) or "(empty)"


def _state(dsn, sql):
    kind, v = _run(dsn, sql)
    if kind == "raised":
        return v.sqlstate or query_error(_message(v))
    return "ok"


FIELD = {"ERROR": "message_primary", "DETAIL": "message_detail", "HINT": "message_hint",
         "CONTEXT": "context"}


def _refused(dsn, sql, want, field, regex):
    """-> "<want> (<field> matches)" when sql raised `want` and the error's `field`
    matches `regex`; otherwise what it raised and that field, or "no error: <rows>"."""
    kind, v = _run(dsn, sql)
    if kind == "rows":
        return "no error: " + " ".join(v)
    if not v.sqlstate:
        return query_error(_message(v))
    line = (getattr(v.diag, FIELD[field]) or "").splitlines()
    line = line[0] if line else ""
    if v.sqlstate == want and re.search(regex, line):
        return f"{want} ({field} matches)"
    return f"{v.sqlstate}: {field} [{line}]"


def _ids(dsn, from_item, setup=()):
    return _rows(dsn, f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {from_item}", setup)


def _scan(md, sel):
    return f"pgcolumnar.iceberg_scan('{md}', {sel})"


def _pruned(dsn, sql):
    kind, v = _run(dsn, f"EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) {sql}")
    if kind == "raised":
        return f"ERROR {v.sqlstate}: {v.diag.message_primary}"
    for line in v:
        m = re.match(r"\s*Files Pruned: (\d+)$", line)
        if m:
            return m.group(1)
    return "no Files Pruned line"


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


_EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)


def _fn(us):
    """A timestamptz literal, microseconds, UTC."""
    return (_EPOCH + datetime.timedelta(microseconds=us)).strftime("%Y-%m-%d %H:%M:%S.%f") + "+00"


def _iso(ms, off_min=0):
    """The strict ISO form the foreign-table option accepts: milliseconds, then Z or
    a numeric offset, the wall clock moved by that offset."""
    d = _EPOCH + datetime.timedelta(milliseconds=ms, minutes=off_min)
    s = d.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}"
    if off_min == 0:
        return s + "Z"
    return s + ("+" if off_min > 0 else "-") + f"{abs(off_min) // 60:02d}:{abs(off_min) % 60:02d}"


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


# ---- the check list, by plan section, each name as the shell spells it ----------------
FIXTURE_PREMISE = "premise: the time-travel fixture is present with every data file the oracle names"
PREMISES = [
    "premise: Sb is in snapshots and absent from snapshot-log",
    "premise: the oracle holds S1 3, S2 5, Sb 7, S3 7, S4 6 rows",
    "premise: gone is in schema 0 and absent from the current schema",
    "premise: the default spec's source ids are absent from schema 0, whose own k is id 3",
    "premise: the rollback table's snapshot-log is S1, S2, S1",
    "premise: pre2000's log entries are both before 946684800000",
    "premise: stale's current snapshot is S2 under schema 0 and its current schema is another",
    "premise: ttpart's S1 files carry no bounds for k and its default spec is identity on k's id 2",
    "premise: skew's log is not in time order and holds a tie",
]
CONTROLS = [
    "control: no selector reads S4's rows",
    "control: no selector refuses gone (42703)",
    "control: no selector on stale reads the new name as NULL for S2's rows",
    "control: iceberg_scan(NULL) returns zero rows",
    "control: ttdel's current snapshot Sd drops rows 2 and 4",
    "control: ttdel's Sa read as the current snapshot keeps rows 2 and 4 and lists one file",
]
D1 = [
    "D1: twelve selector overloads with these names and types, none STRICT",
    "D1: a positional bigint picks snapshot_id and a positional timestamptz picks as_of",
    "D1: as_of takes a date, a timestamp and a timestamptz (each in the future reads S4)",
    "D1: under TimeZone Pacific/Kiritimati a timestamp as_of is wall time there: S2's UTC wall time is 14 h before S2 (22023), and 14 h later reads S2",
    "D1: two named selectors are 42883 while either alone reads",
]
D4_SNAPSHOT_ID = [
    "snapshot_id S1 returns S1's rows",
]
D4_AS_OF = [
    "as_of between S2 and Sb returns S2",
    "as_of exactly at S2's timestamp-ms returns S2",
    "as_of 0.4 ms before S2 returns S1",
    "as_of after Sb and before S3 returns S2, not the branch commit Sb",
    "skew: the greatest timestamp at or before as_of wins, and the first entry on a tie",
    "as_of in the future and infinity return the latest snapshot",
    "as_of before S1, and -infinity, are refused (22023)",
    "nolog: as_of is refused (22023)",
    "dangling: as_of landing on the expired entry is refused (42704, expired)",
    "pre2000: as_of 0.4 ms before the S2 entry returns S1 (floor, not truncation)",
    "pre2000: as_of 0.4 ms before the S1 entry is refused (22023)",
    "rollback: as_of after the third entry reads S1, between the second and third reads S2",
]
D4_REF = [
    "ref v1 (a tag) reads S1 through schema 0",
    "ref audit (a branch) reads Sb through the current schema",
    "ref main equals the no-selector read, row for row",
    "norefs: ref main is synthesized from current-snapshot-id",
    "ref V1 is refused (42704) where v1 is a tag: the lookup is case-sensitive",
    "an untyped '2026-01-01' resolves to ref and is refused (42704) with an as_of hint",
    "an untyped '5' resolves to ref and is refused (42704) with a snapshot_id hint",
]
D5 = [
    "snapshot_id S1 binds name through schema 0",
    "stale: snapshot_id equal to the current id binds schema 0",
    "norefs: a snapshot with no schema-id reads through the current schema",
    "snapshot_id S1 reads S1's columns though the default spec's sources are not in schema 0",
    "snapshot_id S1 reads the dropped column gone",
    "ref audit refuses the dropped column gone (42703)",
    "ref v1 reads the dropped column gone",
    "snapshot_id S1 refuses p, a column only the current schema has (42703)",
]
D6 = [
    "an unknown snapshot_id is refused (42704)",
    "dangling: snapshot_id S1 is refused (42704) with an expired detail",
    "a NULL selector with a path is refused (22004) for each of the three forms",
    "a NULL metadata_path with each selector, a NULL selector too, returns zero rows",
    "nomlist: snapshot_id S1 is refused (58P01) with a context naming the snapshot",
    "each corrupt variant is refused (XX001)",
    "backend still up after the selector refusals",
]
D7 = [
    "D7: iceberg_snapshots and iceberg_refs exist with their documented columns, STRICT",
    "iceberg_snapshots: 5 rows, is_current only on S4, in_snapshot_log false only for Sb",
    "iceberg_refs: main and audit are branches, v1 is a tag, each at its snapshot",
    "norefs: iceberg_refs synthesizes main at the current snapshot",
]
LISTER_DELETES = [
    "ttdel: Sa keeps the rows Sd's position delete drops",
    "iceberg_data_files with snapshot_id S1 lists exactly S1's files",
    "iceberg_data_files with ref audit lists exactly Sb's files",
    "ttdel: iceberg_data_files lists Sa's one file and refuses Sd (0A000)",
]
FDW = [
    "FDW snapshot_id S1, ref v1 and as_of at S1's instant each read S1's rows",
    "FDW snapshot_id S1, WHERE k = 100: every S1 file is pruned by its k bounds",
    "FDW snapshot_id S1, WHERE k = 10, returns id 1",
    "FDW ttpart snapshot_id S1, WHERE k = 10: the partition map prunes the other two files",
    "FDW estimate for snapshot_id S1 equals S1's record count",
    "FDW: two selectors at CREATE, and a second added by ALTER, are refused (HV024)",
    "FDW: a snapshot_id that is not a base-10 int64 is refused (HV024)",
    "FDW: as_of refuses every special word but infinity (HV024)",
    "FDW: as_of refuses a non-ISO date order (HV024)",
    "FDW: as_of refuses a zone name or abbreviation (HV024)",
    "FDW: as_of refuses out-of-range fields (HV024) and accepts 2024-02-29 and 2000-02-29",
    "FDW: as_of at S2's instant written with -07:00 reads S2, as its Z form does",
    "control: FDW as_of at S2's instant with +05:30 reads S2 under 3 DateStyles, 2 TimeZones and 2 abbreviation sets",
    "FDW: S2's instant with a space for T, as +0530, as +05 and as +15:00 each reads S2, as its Z form does",
    "control: 30 minutes after S2's instant, what its +0530 form read as +05:00 names, reads S4",
]
D3_PIN = [
    "FDW: a generic plan rescans through a retargeted symlink and reads what the new file selects",
    "backend still up after the foreign-table arms",
]
# #2404: a nested column as of an older schema, on db.ttnest. Each arm names the
# mutant it kills, as the shell's comments do: RESOLVECUR binds every column through
# the current schema, NESTCUR hands the nested binder the current schema's field,
# FDWCUR pins the foreign table to the current schema.
NESTED = [
    "premise: ttnest's S2 is under schema 0 and its current schema is another",
    "premise: ttnest's schema 0 has s(a, b) and element (x, y); its current schema has s(a, b_old, b, c), element (x) and added",
    "premise: ttnest's current b_old is schema 0's b by id, and its current b and c are ids schema 0 does not have",
    "premise: pyiceberg reads ttnest as of S2 as the values the arms expect",
    "control: ttnest with no selector reads the current shape: s(a, b_old, b, c), element x and added",
    "control: ttnest with no selector binds b of S2's struct shape to the later child, NULL for S2's rows",
    "control: ttnest with no selector refuses S2's element shape, whose y was dropped (42703)",
    "nested: snapshot_id S2 with S2's struct shape reads S2's values of s",
    "nested: snapshot_id S2 refuses the current struct shape and one naming only the later child c (42703), "
    "as it refuses the later primitive added",
    "nested: snapshot_id S2 reads y, a field later dropped from l's element struct",
    "nested FDW: snapshot_id S2 and as_of at S2's instant each read S2's values of s",
    "nested FDW: snapshot_id S2 and as_of at S2's instant each refuse the current struct shape (42703)",
    "nested FDW: snapshot_id S2 and as_of at S2's instant each read y, the dropped element field",
    "backend still up after the nested arms",
]
# #2405: a nested refusal names the schema it bound, as the primitive refusal does.
# The shell's comments name each arm's mutant: ALWAYSCUR (every nested refusal says
# "current", the defect), ALWAYSSNAP, INVERT, PINFLAG (the flag from the bound's
# schema_current alone, so the foreign table says "snapshot" with no option),
# PRIMFLAG (the same for the primitive refusal), and DEEPCUR and DEEPSNAP (a fixed
# wording instead of the flag at one recursive call). ttnest_var is ttnest with a
# tag n2 at S2 and three data-less columns in schema 0 and the current schema.
NESTED_MSG = [
    "nested refusal: snapshot_id S2 and as_of at S2's instant each name the schema of the snapshot being read "
    "for the later child c (42703)",
    "nested refusal FDW: snapshot_id S2 and as_of at S2's instant each name the schema of the snapshot being read "
    "for the later child c (42703)",
    "nested refusal: a tag at S2, through iceberg_scan and the foreign table, names the schema of the snapshot "
    "being read for the later child c (42703)",
    "control: ttnest with no selector names the table's current schema for a child no schema has (42703)",
    "nested refusal FDW: with no option the foreign table names the table's current schema for a child no schema "
    "has (42703)",
    "FDW refusal: with no option the foreign table names the table's current schema for a primitive column no "
    "schema has, and snapshot_id S2 the schema of the snapshot being read for the later primitive added (42703)",
    "nested refusal: snapshot_id S2 names the schema of the snapshot being read for an attribute no schema has "
    "under a list element, a struct, a map key and a map value (42703)",
    "control: ttnest_var with no selector names the table's current schema for an attribute no schema has under "
    "a list element, a struct, a map key and a map value (42703)",
    "backend still up after the nested refusal arms",
]
M_SNAP_C = 'iceberg: attribute "c" of nested column "s" is not a field of struct "s" in the schema of the snapshot being read$'
M_CUR_Z = 'iceberg: attribute "z" of nested column "s" is not a field of struct "s" in the table\'s current schema$'
NEST_TYPES = ("CREATE TYPE tn_s2 AS (a bigint, b text)",
              "CREATE TYPE tn_scur AS (a bigint, b_old text, b text, c bigint)",
              "CREATE TYPE tn_sac AS (a bigint, c bigint)",
              "CREATE TYPE tn_xy AS (x bigint, y text)",
              "CREATE TYPE tn_x AS (x bigint)")
NS2_S = "1:10:b1,2:20:b2,3:30:b3"
NS2_L = "1:y1a|y1b,2:y2,3:y3"
REST = [
    "premise: the time-travel REST fixture server is up",
    "control: iceberg_rest_scan with no selector reads the current snapshot",
    "iceberg_rest_scan reads S1 by id, as_of and tag, with a text and a text[] namespace",
]
S3_ARM = "integration time travel over s3 reads S1 by id, as_of and tag"
CATALOG_ARM = "integration rest catalog time travel reads S1 by id and tag"

BADIDS = ["1.5", "+5", " 5", "5x", "9223372036854775808"]
SPECIAL = ["now", "Now", " NOW ", "today", "tomorrow", "yesterday", "allballs", "epoch", "zulu",
           "+infinity", "Infinity", "-infinity", "today 12:00+00", "12:00+00 today", "tomorrow 00:00Z",
           "yesterday 00:00+00", "2026-01-02 allballs", "2026-01-02 z"]
NONISO = ["01/02/2026 00:00+00", "02.01.2026 00:00+00", "Jan 2 2026 00:00+00", "20260102T000000Z",
          "J2461043 00:00+00", "2026-1-2 00:00+00"]
ZONES = ["2026-01-02 00:00 EST", "2026-01-02 00:00 IST", "2026-01-02 00:00 UTC",
         "2026-01-02 00:00 America/Denver", "2026-01-02 00:00 +00"]
RANGE = ["2026-02-30T00:00Z", "2100-02-29T00:00Z", "1900-02-29T00:00Z", "2026-01-02T24:00Z",
         "2026-01-02T23:59:60Z", "2026-01-02T00:00+16", "2026-01-02T00:00+16:00", "2026-01-02T00:00+15:01",
         "2026-01-02T00:00+05:60", "2026-01-02T00:00:00.1234567Z", "0000-01-01T00:00Z"]

D1_OVERLOADS = "; ".join([
    "pgcolumnar.iceberg_data_files(text,bigint) metadata_path,snapshot_id f",
    "pgcolumnar.iceberg_data_files(text,text) metadata_path,ref f",
    "pgcolumnar.iceberg_data_files(text,timestamp with time zone) metadata_path,as_of f",
    "pgcolumnar.iceberg_rest_scan(text,text,text,bigint) catalog_uri,namespace,table_name,snapshot_id f",
    "pgcolumnar.iceberg_rest_scan(text,text,text,text) catalog_uri,namespace,table_name,ref f",
    "pgcolumnar.iceberg_rest_scan(text,text,text,timestamp with time zone) catalog_uri,namespace,table_name,as_of f",
    "pgcolumnar.iceberg_rest_scan(text,text[],text,bigint) catalog_uri,namespace,table_name,snapshot_id f",
    "pgcolumnar.iceberg_rest_scan(text,text[],text,text) catalog_uri,namespace,table_name,ref f",
    "pgcolumnar.iceberg_rest_scan(text,text[],text,timestamp with time zone) catalog_uri,namespace,table_name,as_of f",
    "pgcolumnar.iceberg_scan(text,bigint) metadata_path,snapshot_id f",
    "pgcolumnar.iceberg_scan(text,text) metadata_path,ref f",
    "pgcolumnar.iceberg_scan(text,timestamp with time zone) metadata_path,as_of f",
])
D7_LISTING = "; ".join([
    "pgcolumnar.iceberg_refs(text) TABLE(name text, type text, snapshot_id bigint, max_ref_age_ms bigint, "
    "min_snapshots_to_keep integer, max_snapshot_age_ms bigint) t",
    "pgcolumnar.iceberg_snapshots(text) TABLE(snapshot_id bigint, parent_snapshot_id bigint, sequence_number bigint, "
    "timestamp_ms bigint, operation text, manifest_list text, schema_id integer, is_current boolean, "
    "in_snapshot_log boolean) t",
])


def _try_opts(dsn, opt, tt, values):
    """-> "VALUE=STATE | ..." for a foreign table made with each value of `opt`."""
    out = []
    for v in values:
        st = _state(dsn, f"CREATE FOREIGN TABLE f_try (id bigint) SERVER tts "
                         f"OPTIONS (metadata_path '{tt}', {opt} '{v}')")
        if st == "ok":
            _state(dsn, "DROP FOREIGN TABLE f_try")
        out.append(f"{v}={st}")
    return " | ".join(out)


def _want_all(state, values):
    return " | ".join(f"{v}={state}" for v in values)


def _values(tt, orc, roll, part, ttdel):
    v = {}
    for i, e in enumerate(tt["snapshot-log"], 1):
        v[f"S{i}"], v[f"T{i}"] = e["snapshot-id"], e["timestamp-ms"]
    v["SB"] = tt["refs"]["audit"]["snapshot-id"]
    v["TB"] = next(s["timestamp-ms"] for s in tt["snapshots"] if s["snapshot-id"] == v["SB"])
    rl = roll["snapshot-log"]
    v["R"] = [e["snapshot-id"] for e in rl]
    v["RT"] = [e["timestamp-ms"] for e in rl]
    v["P1"] = part["snapshot-log"][0]["snapshot-id"]
    v["SA"], v["SD"] = ttdel["snapshots"][0]["snapshot-id"], ttdel["snapshots"][1]["snapshot-id"]
    for lab in ("S1", "S2", "Sb", "S3", "S4"):
        v["IDS_" + lab.upper()] = ",".join(str(r["1"]) for r in orc["tt"][lab]["rows"])
    return v


@pytest.fixture(scope="module")
def tt(pgc_cluster, server_dir):
    if not (WHT / "db/tt/metadata/tt.metadata.json").is_file() or \
            not (WHD / "db/t/metadata/ttdel.metadata.json").is_file():
        yield None
        return
    dest, ddest = server_dir / "tt", server_dir / "del"
    shutil.copytree(WHT / "db", dest / "db")
    shutil.copytree(WHD / "db", ddest / "db")
    _open_tree(dest)
    _open_tree(ddest)
    mddir = dest / "db/tt/metadata"
    TT, STALE = mddir / "tt.metadata.json", mddir / "tt_stale.metadata.json"
    ROLL = dest / "db/ttroll/metadata/ttroll.metadata.json"
    PART = dest / "db/ttpart/metadata/ttpart.metadata.json"
    TTDEL = ddest / "db/t/metadata/ttdel.metadata.json"
    gen = subprocess.run([sys.executable, str(VARIANTS), str(mddir), str(ddest / "db/t/metadata")],
                         capture_output=True, text=True)
    var = dict(line.split("=", 1) for line in gen.stdout.splitlines() if "=" in line)

    def vp(name):
        return var.get(name, f"no-variant-{name}")

    orc = json.loads((WHT / "expected_tt.json").read_text())
    tj, rj, pj, dj = (json.loads(p.read_text()) for p in (TT, ROLL, PART, TTDEL))
    v = _values(tj, orc, rj, pj, dj)
    S1, S2, S3, S4, SB = v["S1"], v["S2"], v["S3"], v["S4"], v["SB"]
    T1, T2, T3, TB = v["T1"], v["T2"], v["T3"], v["TB"]
    I1, I2, I3, I4, IB = v["IDS_S1"], v["IDS_S2"], v["IDS_S3"], v["IDS_S4"], v["IDS_SB"]
    as_s1 = _fn(T1 * 1000)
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
        before = _crashes(log)

        def put(name, got, want):
            r[name] = (got, want)

        def ids(sel, md=TT, setup=()):
            return _ids(dsn, f"{_scan(md, sel)} AS t(id bigint)", setup)

        # ---- premises
        ALL_PREMISES = [FIXTURE_PREMISE] + PREMISES
        names = {f["file_basename"] for lab in orc["tt"] for f in orc["tt"][lab]["files"]}
        present = {p.name for p in (dest / "db/tt").rglob("*.parquet")}
        missing = " ".join(sorted(names - present))
        put(ALL_PREMISES[0], missing or "none missing", "none missing")
        put(ALL_PREMISES[1], f"{any(s['snapshot-id'] == SB for s in tj['snapshots'])} "
                         f"{any(e['snapshot-id'] == SB for e in tj['snapshot-log'])}", "True False")
        put(ALL_PREMISES[2], " ".join(f"{lab} {len(orc['tt'][lab]['rows'])}" for lab in ("S1", "S2", "Sb", "S3", "S4")),
            "S1 3 S2 5 Sb 7 S3 7 S4 6")
        sc = {s["schema-id"]: s for s in tj["schemas"]}
        cur_names = [f["name"] for f in sc[tj["current-schema-id"]]["fields"]]
        put(ALL_PREMISES[3], f"{'gone' in [f['name'] for f in sc[0]['fields']]} {'gone' in cur_names}", "True False")
        s0 = {f["id"]: f["name"] for f in sc[0]["fields"]}
        spec = next(p for p in tj["partition-specs"] if p["spec-id"] == tj["default-spec-id"])
        put(ALL_PREMISES[4], f"{sorted(f['source-id'] for f in spec['fields'])} {[i for i in (6, 7) if i in s0]} {s0.get(3)}",
            "[6, 7] [] k")
        put(ALL_PREMISES[5], ",".join(map(str, v["R"])), f"{v['R'][0]},{v['R'][1]},{v['R'][0]}")
        try:
            pre = json.loads(pathlib.Path(vp("pre2000")).read_text())
            put(ALL_PREMISES[6], str([e["timestamp-ms"] for e in pre["snapshot-log"]]), "[946684798000, 946684799000]")
        except (OSError, ValueError) as exc:
            put(ALL_PREMISES[6], f"unreadable: {exc}", "[946684798000, 946684799000]")
        st = json.loads(STALE.read_text())
        cs = next(x for x in st["snapshots"] if x["snapshot-id"] == st["current-snapshot-id"])
        put(ALL_PREMISES[7], f"{st['current-snapshot-id']} {cs['schema-id']} {st['current-schema-id'] != 0}", f"{S2} 0 True")
        pspec = next(p for p in pj["partition-specs"] if p["spec-id"] == pj["default-spec-id"])
        bounds = ";".join(",".join(map(str, f["bounds_field_ids"])) for f in orc["ttpart"]["S1"]["files"])
        put(ALL_PREMISES[8], f"{bounds} {[(f['source-id'], f['transform']) for f in pspec['fields']]}",
            "1;1;1 [(2, 'identity')]")
        try:
            sk = [e["timestamp-ms"] for e in json.loads(pathlib.Path(vp("skew")).read_text())["snapshot-log"]]
            put(ALL_PREMISES[9], f"{sk != sorted(sk)} {len(sk) != len(set(sk))}", "True True")
        except (OSError, ValueError) as exc:
            put(ALL_PREMISES[9], f"unreadable: {exc}", "True True")

        # ---- controls
        put(CONTROLS[0], _ids(dsn, f"pgcolumnar.iceberg_scan('{TT}') AS t(id bigint)"), I4)
        put(CONTROLS[1], _state(dsn, f"SELECT * FROM pgcolumnar.iceberg_scan('{TT}') AS t(id bigint, gone text)"),
            "42703")
        put(CONTROLS[2], _rows(dsn, "SELECT string_agg(coalesce(name, '-'), ',' ORDER BY id) "
                                    f"FROM pgcolumnar.iceberg_scan('{STALE}') AS t(id bigint, name text)"), "-,-,-,-,-")
        put(CONTROLS[3], _rows(dsn, "SELECT count(*) FROM pgcolumnar.iceberg_scan(NULL) AS t(id bigint)"), "0")
        put(CONTROLS[4], _ids(dsn, f"pgcolumnar.iceberg_scan('{TTDEL}') AS t(id bigint)"), "1,3,5")
        sac = vp("sa_current")
        put(CONTROLS[5], _ids(dsn, f"pgcolumnar.iceberg_scan('{sac}') AS t(id bigint)") + " " +
            _rows(dsn, f"SELECT count(*) FROM pgcolumnar.iceberg_data_files('{sac}')"), "1,2,3,4,5 1")

        # ---- D1
        put(D1[0], _rows(dsn, "SELECT string_agg(format('%s %s %s', p.oid::regprocedure, "
                              "array_to_string(p.proargnames[1:p.pronargs], ','), p.proisstrict), '; ' "
                              "ORDER BY p.oid::regprocedure::text COLLATE \"C\") FROM pg_proc p "
                              "WHERE p.pronamespace = 'pgcolumnar'::regnamespace "
                              "AND ((p.proname IN ('iceberg_scan', 'iceberg_data_files') AND p.pronargs = 2) "
                              "OR (p.proname = 'iceberg_rest_scan' AND p.pronargs = 4))"), D1_OVERLOADS)
        put(D1[1], ids(f"{S1}::bigint") + " " + ids(f"'{as_s1}'::timestamptz"), f"{I1} {I1}")
        put(D1[2], " ".join(ids(f"as_of => {lit}") for lit in
                            ("date '2100-01-01'", "timestamp '2100-01-01 00:00'", "timestamptz '2100-01-01 00:00+00'")),
            f"{I4} {I4} {I4}")
        # T2 (jdatcmd on #2113): a timestamp (or date) as_of is wall time in the
        # session's TimeZone, converted by core before the call. At +14 h, S2's UTC
        # wall time is the instant 14 h before S2, before S1 (22023); the same wall
        # time 14 h later is S2's instant exactly. The inverted direction reads S4
        # for both.
        kiri = ("SET timezone = 'Pacific/Kiritimati'",)
        wall = _fn(T2 * 1000)[:-3]
        wall14 = _fn(T2 * 1000 + 14 * 3600 * 1000000)[:-3]
        kind, got = _run(dsn, "SELECT * FROM " + _scan(TT, f"as_of => timestamp '{wall}'") + " AS t(id bigint)", kiri)
        put(D1[3], (got.sqlstate if kind == "raised" else "rows " + " ".join(got)) + " " +
            ids(f"as_of => timestamp '{wall14}'", setup=kiri), f"22023 {I2}")
        put(D1[4], _state(dsn, f"SELECT * FROM pgcolumnar.iceberg_scan('{TT}', snapshot_id => {S1}, ref => 'v1') "
                               "AS t(id bigint)") + " " + ids("ref => 'v1'"), f"42883 {I1}")

        # ---- D4
        put(D4_SNAPSHOT_ID[0], ids(f"snapshot_id => {S1}"), I1)
        put(D4_AS_OF[0], ids(f"as_of => '{_fn(((T2 + TB) // 2) * 1000)}'"), I2)
        put(D4_AS_OF[1], ids(f"as_of => '{_fn(T2 * 1000)}'"), I2)
        put(D4_AS_OF[2], ids(f"as_of => '{_fn(T2 * 1000 - 400)}'"), I1)
        put(D4_AS_OF[3], ids(f"as_of => '{_fn(((TB + T3) // 2) * 1000)}'"), I2)
        skew = vp("skew")
        put(D4_AS_OF[4], ids(f"as_of => '{_fn((T1 + 2500) * 1000)}'", skew) + " / " +
            ids(f"as_of => '{_fn((T1 + 3500) * 1000)}'", skew), f"{I2} / {I3}")
        put(D4_AS_OF[5], ids(f"as_of => '{FUTURE}'") + " " + ids("as_of => 'infinity'"), f"{I4} {I4}")
        before_s1 = _scan(TT, f"as_of => '{_fn((T1 - 1000) * 1000)}'")
        neg_inf = _scan(TT, "as_of => '-infinity'")
        put(D4_AS_OF[6], _state(dsn, f"SELECT * FROM {before_s1} AS t(id bigint)") + " " +
            _state(dsn, f"SELECT * FROM {neg_inf} AS t(id bigint)"), "22023 22023")
        nolog = _scan(vp("nolog"), f"as_of => '{FUTURE}'")
        put(D4_AS_OF[7], _state(dsn, f"SELECT * FROM {nolog} AS t(id bigint)"), "22023")
        dang = _scan(vp("dangling"), f"as_of => '{_fn(((T1 + T2) // 2) * 1000)}'")
        put(D4_AS_OF[8], _refused(dsn, f"SELECT * FROM {dang} AS t(id bigint)", "42704", "ERROR", "expired"),
            "42704 (ERROR matches)")
        put(D4_AS_OF[9], ids("as_of => '1999-12-31 23:59:58.9996+00'", vp("pre2000")), "1,2,3")
        pre_s1 = _scan(vp("pre2000"), "as_of => '1999-12-31 23:59:57.9996+00'")
        put(D4_AS_OF[10], _state(dsn, f"SELECT * FROM {pre_s1} AS t(id bigint)"), "22023")
        put(D4_AS_OF[11], ids(f"as_of => '{_fn((v['RT'][2] + 10) * 1000)}'", ROLL) + " / " +
            ids(f"as_of => '{_fn(((v['RT'][1] + v['RT'][2]) // 2) * 1000)}'", ROLL), "1 / 1,2")
        put(D4_REF[0], _rows(dsn, "SELECT string_agg(id || ':' || coalesce(name, '-'), ',' ORDER BY id) "
                                  f"FROM {_scan(TT, REF_V1)} AS t(id bigint, name text)"),
            "1:a,2:b,3:c")
        put(D4_REF[1], _rows(dsn, "SELECT string_agg(id || ':' || coalesce(label, '-') || ':' || coalesce(name, '-'), ',' "
                                  f"ORDER BY id) FROM {_scan(TT, REF_AUDIT)} "
                                  "AS t(id bigint, label text, name text)"),
            "1:a:-,2:b:-,3:c:-,4:d:-,5:e:-,90:x:-,91:y:-")
        allcols = ("id || ':' || coalesce(label, '-') || ':' || coalesce(k_old::text, '-') || ':' || "
                   "coalesce(name, '-') || ':' || coalesce(k::text, '-') || ':' || coalesce(p::text, '-')")
        alldecl = "AS t(id bigint, label text, k_old bigint, name text, k bigint, p bigint)"
        put(D4_REF[2], _rows(dsn, f"SELECT string_agg({allcols}, ',' ORDER BY id) FROM {_scan(TT, REF_MAIN)} {alldecl}"),
            _rows(dsn, f"SELECT string_agg({allcols}, ',' ORDER BY id) FROM pgcolumnar.iceberg_scan('{TT}') {alldecl}"))
        put(D4_REF[3], ids("ref => 'main'", vp("norefs")), I4)
        upper_v1 = _scan(TT, "ref => 'V1'")
        put(D4_REF[4], _state(dsn, f"SELECT * FROM {upper_v1} AS t(id bigint)"), "42704")
        put(D4_REF[5], _refused(dsn, f"SELECT * FROM pgcolumnar.iceberg_scan('{TT}', '2026-01-01') AS t(id bigint)",
                                "42704", "HINT", "as_of"), "42704 (HINT matches)")
        put(D4_REF[6], _refused(dsn, f"SELECT * FROM pgcolumnar.iceberg_scan('{TT}', '5') AS t(id bigint)",
                                "42704", "HINT", "snapshot_id"), "42704 (HINT matches)")

        # ---- D5
        sel1 = f"snapshot_id => {S1}"
        put(D5[0], _rows(dsn, "SELECT string_agg(id || ':' || coalesce(name, '-'), ',' ORDER BY id) "
                              f"FROM {_scan(TT, sel1)} AS t(id bigint, name text)"), "1:a,2:b,3:c")
        put(D5[1], _rows(dsn, "SELECT string_agg(coalesce(name, '-'), ',' ORDER BY id) "
                              f"FROM {_scan(STALE, f'snapshot_id => {S2}')} AS t(id bigint, name text)"), "a,b,c,d,e")
        put(D5[2], _rows(dsn, "SELECT string_agg(id || ':' || coalesce(label, '-'), ',' ORDER BY id) "
                              f"FROM {_scan(vp('norefs'), sel1)} AS t(id bigint, label text)"), "1:a,2:b,3:c")
        put(D5[3], _rows(dsn, "SELECT string_agg(id || ':' || name || ':' || k, ',' ORDER BY id) "
                              f"FROM {_scan(TT, sel1)} AS t(id bigint, name text, k bigint)"), "1:a:10,2:b:20,3:c:30")
        put(D5[4], _rows(dsn, f"SELECT string_agg(gone, ',' ORDER BY id) FROM {_scan(TT, sel1)} AS t(id bigint, gone text)"),
            "g1,g2,g3")
        put(D5[5], _state(dsn, f"SELECT * FROM {_scan(TT, REF_AUDIT)} AS t(id bigint, gone text)"),
            "42703")
        put(D5[6], _rows(dsn, f"SELECT string_agg(gone, ',' ORDER BY id) FROM {_scan(TT, REF_V1)} "
                              "AS t(id bigint, gone text)"), "g1,g2,g3")
        put(D5[7], _state(dsn, f"SELECT * FROM {_scan(TT, sel1)} AS t(id bigint, p bigint)"), "42703")

        # ---- D6
        put(D6[0], _state(dsn, f"SELECT * FROM {_scan(TT, 'snapshot_id => 1')} AS t(id bigint)"), "42704")
        put(D6[1], _refused(dsn, f"SELECT * FROM {_scan(vp('dangling'), sel1)} AS t(id bigint)", "42704", "DETAIL",
                            "expired"), "42704 (DETAIL matches)")
        put(D6[2], " ".join(_state(dsn, f"SELECT * FROM {_scan(TT, s)} AS t(id bigint)") for s in
                            ("snapshot_id => NULL::bigint", "as_of => NULL::timestamptz", "ref => NULL::text")),
            "22004 22004 22004")
        # A38: only a NULL selector can tell the order of the two NULL checks apart
        put(D6[3], " ".join(_rows(dsn, f"SELECT count(*) FROM pgcolumnar.iceberg_scan(NULL, {s}) AS t(id bigint)") for s in
                            (sel1, f"as_of => '{as_s1}'", "ref => 'v1'", "snapshot_id => NULL::bigint",
                             "as_of => NULL::timestamptz", "ref => NULL::text")), "0 0 0 0 0 0")
        put(D6[4], _refused(dsn, f"SELECT * FROM {_scan(vp('nomlist'), sel1)} AS t(id bigint)", "58P01", "CONTEXT",
                            str(S1)), "58P01 (CONTEXT matches)")
        corrupt = []
        for name, sel in (("c_logts", f"as_of => '{FUTURE}'"), ("c_logid", f"as_of => '{FUTURE}'"),
                          ("c_refid", "ref => 'v1'"), ("c_reftype", "ref => 'v1'"), ("c_refmissing", "ref => 'v1'"),
                          ("c_dupsnap", sel1), ("c_schema", sel1), ("c_main", "ref => 'main'")):
            sql = f"SELECT * FROM {_scan(vp(name), sel)} AS t(id bigint)"
            corrupt.append(f"{name}={_state(dsn, sql)}")
        put(D6[5], " ".join(corrupt), "c_logts=XX001 c_logid=XX001 c_refid=XX001 c_reftype=XX001 "
                                      "c_refmissing=XX001 c_dupsnap=XX001 c_schema=XX001 c_main=XX001")
        put(D6[6], _survived(dsn, log, before), "1")

        # ---- D7
        put(D7[0], _rows(dsn, "SELECT string_agg(format('%s %s %s', p.oid::regprocedure, pg_get_function_result(p.oid), "
                              "p.proisstrict), '; ' ORDER BY p.proname) FROM pg_proc p "
                              "WHERE p.pronamespace = 'pgcolumnar'::regnamespace "
                              "AND p.proname IN ('iceberg_snapshots', 'iceberg_refs')"), D7_LISTING)
        put(D7[1], _rows(dsn, "SELECT count(*) || ' ' || string_agg(snapshot_id::text, ',') FILTER (WHERE is_current) "
                              "|| ' ' || string_agg(snapshot_id::text, ',') FILTER (WHERE NOT in_snapshot_log) "
                              f"FROM pgcolumnar.iceberg_snapshots('{TT}')"), f"5 {S4} {SB}")
        put(D7[2], _rows(dsn, "SELECT string_agg(name || ':' || type || ':' || snapshot_id, ',' ORDER BY name) "
                              f"FROM pgcolumnar.iceberg_refs('{TT}')"), f"audit:branch:{SB},main:branch:{S4},v1:tag:{S1}")
        put(D7[3], _rows(dsn, "SELECT string_agg(name || ':' || type || ':' || snapshot_id, ',' ORDER BY name) "
                              f"FROM pgcolumnar.iceberg_refs('{vp('norefs')}')"), f"main:branch:{S4}")

        # ---- the lister and deletes
        def basenames(sel):
            return _rows(dsn, "SELECT string_agg(regexp_replace(file_path, '^.*/', ''), ',' "
                              "ORDER BY regexp_replace(file_path, '^.*/', '') COLLATE \"C\") "
                              f"FROM pgcolumnar.iceberg_data_files('{TT}', {sel})")
        put(LISTER_DELETES[0], ids(f"snapshot_id => {v['SA']}", TTDEL) + " / " + ids(f"snapshot_id => {v['SD']}", TTDEL),
            "1,2,3,4,5 / 1,3,5")
        put(LISTER_DELETES[1], basenames(sel1), ",".join(f["file_basename"] for f in orc["tt"]["S1"]["files"]))
        put(LISTER_DELETES[2], basenames("ref => 'audit'"), ",".join(f["file_basename"] for f in orc["tt"]["Sb"]["files"]))
        put(LISTER_DELETES[3], _rows(dsn, f"SELECT count(*) FROM pgcolumnar.iceberg_data_files('{TTDEL}', "
                                          f"snapshot_id => {v['SA']})") + " " +
            _state(dsn, f"SELECT * FROM pgcolumnar.iceberg_data_files('{TTDEL}', snapshot_id => {v['SD']})"), "1 0A000")

        # ---- the foreign table
        _state(dsn, "CREATE SERVER tts FOREIGN DATA WRAPPER pgcolumnar_iceberg")

        def ft(name, cols, opts):
            return _state(dsn, f"CREATE FOREIGN TABLE {name} ({cols}) SERVER tts OPTIONS ({opts})")
        ft("f_id", "id bigint, name text", f"metadata_path '{TT}', snapshot_id '{S1}'")
        ft("f_ref", "id bigint, name text", f"metadata_path '{TT}', ref 'v1'")
        ft("f_asof", "id bigint, name text", f"metadata_path '{TT}', as_of '{_iso(T1)}'")
        ft("f_prune", "id bigint, k bigint", f"metadata_path '{TT}', snapshot_id '{S1}'")
        ft("f_part", "id bigint, k bigint", f"metadata_path '{PART}', snapshot_id '{v['P1']}'")
        ft("f_m7", "id bigint", f"metadata_path '{TT}', as_of '{_iso(T2, -7 * 60)}'")
        ft("f_z", "id bigint", f"metadata_path '{TT}', as_of '{_iso(T2)}'")
        ft("f_p530", "id bigint", f"metadata_path '{TT}', as_of '{_iso(T2, 5 * 60 + 30)}'")
        # A49 (B1 on #2395): the space separator, colonless +hhmm, +hh alone, the 15-hour bound
        p530 = _iso(T2, 5 * 60 + 30)
        ft("f_sp", "id bigint", f"metadata_path '{TT}', as_of '{_iso(T2).replace('T', ' ', 1)}'")
        ft("f_p0530", "id bigint", f"metadata_path '{TT}', as_of '{p530[:-3] + p530[-2:]}'")
        ft("f_p05", "id bigint", f"metadata_path '{TT}', as_of '{_iso(T2, 5 * 60)[:-3]}'")
        ft("f_p15", "id bigint", f"metadata_path '{TT}', as_of '{_iso(T2, 15 * 60)}'")
        ft("f_late", "id bigint", f"metadata_path '{TT}', as_of '{_iso(T2 + 30 * 60 * 1000)}'")
        put(FDW[0], " ".join(_ids(dsn, t) for t in ("f_id", "f_ref", "f_asof")), f"{I1} {I1} {I1}")
        put(FDW[1], _pruned(dsn, "SELECT * FROM f_prune WHERE k = 100"), str(len(orc["tt"]["S1"]["files"])))
        put(FDW[2], _ids(dsn, "f_prune WHERE k = 10"), "1")
        put(FDW[3], _pruned(dsn, "SELECT * FROM f_part WHERE k = 10") + " " + _ids(dsn, "f_part WHERE k = 10"),
            f"{len(orc['ttpart']['S1']['files']) - 1} 1")
        kind, plan = _run(dsn, "EXPLAIN SELECT * FROM f_id")
        m = re.search(r"rows=(\d+)", " ".join(plan)) if kind == "rows" else None
        put(FDW[4], m.group(1) if m else f"no estimate: {getattr(plan, 'sqlstate', plan)}", "3")
        two = ft("f_two", "id bigint", f"metadata_path '{TT}', snapshot_id '{S1}', ref 'v1'")
        alter = _state(dsn, "ALTER FOREIGN TABLE f_id OPTIONS (ADD ref 'v1')")
        put(FDW[5], f"create={two} alter={alter}", "create=HV024 alter=HV024")
        put(FDW[6], _try_opts(dsn, "snapshot_id", TT, BADIDS), _want_all("HV024", BADIDS))
        put(FDW[7], _try_opts(dsn, "as_of", TT, SPECIAL), _want_all("HV024", SPECIAL))
        put(FDW[8], _try_opts(dsn, "as_of", TT, NONISO), _want_all("HV024", NONISO))
        put(FDW[9], _try_opts(dsn, "as_of", TT, ZONES), _want_all("HV024", ZONES))
        put(FDW[10], _try_opts(dsn, "as_of", TT, RANGE) + " | " +
            _try_opts(dsn, "as_of", TT, ["2024-02-29T00:00Z", "2000-02-29T00:00Z"]),
            _want_all("HV024", RANGE) + " | 2024-02-29T00:00Z=ok | 2000-02-29T00:00Z=ok")
        put(FDW[13], " / ".join(_ids(dsn, t) for t in ("f_sp", "f_p0530", "f_p05", "f_p15", "f_z")),
            " / ".join([I2] * 5))
        put(FDW[14], _ids(dsn, "f_late"), I4)
        put(FDW[11], _ids(dsn, "f_m7") + " / " + _ids(dsn, "f_z"), f"{I2} / {I2}")
        # A37, a CONTROL (T1, jdatcmd on #2113): strict ISO with an explicit offset
        # names one instant under every DateStyle, TimeZone and abbreviation set
        # even to core's timestamptz_in, so this cannot kill a GUC-reading parse.
        # A33 (date orders) and A34 (zone names, abbreviations) are what kill it.
        gucs = []
        for ds in ("ISO, MDY", "ISO, DMY", "ISO, YMD"):
            for tz in ("UTC", "Pacific/Kiritimati"):
                for ab in ("Default", "Australia"):
                    gucs.append(_ids(dsn, "f_p530", setup=(f"SET datestyle = '{ds}'", f"SET timezone = '{tz}'",
                                                           f"SET timezone_abbreviations = '{ab}'")))
        put(FDW[12], " ".join(gucs), " ".join([I2] * 12))

        # ---- D3: pinning. A generic plan over a symlinked metadata_path, retargeted
        # between two EXECUTEs on one connection.
        link = mddir / "latest.metadata.json"

        def point(target):
            tmp = mddir / "latest.tmp"
            if tmp.is_symlink() or tmp.exists():
                tmp.unlink()
            tmp.symlink_to(target)
            os.replace(tmp, link)
        point("tt_s2.metadata.json")
        ft("f_link", "id bigint", f"metadata_path '{link}', ref 'main'")
        try:
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute("SET plan_cache_mode = force_generic_plan")
                conn.execute("PREPARE pin AS SELECT string_agg(id::text, ',' ORDER BY id) FROM f_link")
                first = _cell(conn.execute("EXECUTE pin").fetchone()[0])
                point("tt.metadata.json")
                second = _cell(conn.execute("EXECUTE pin").fetchone()[0])
            pin = f"{first} {second}"
        except psycopg.Error as exc:
            pin = query_error(f"{exc.sqlstate}: {exc.diag.message_primary}")
        put(D3_PIN[0], pin, f"{I2} {I4}")
        put(D3_PIN[1], _survived(dsn, log, before), "1")

        # ---- #2404: a nested column as of an older schema (db.ttnest)
        NEST = dest / "db/ttnest/metadata/ttnest.metadata.json"
        nj = json.loads(NEST.read_text())
        ns2, nt2 = nj["snapshot-log"][1]["snapshot-id"], nj["snapshot-log"][1]["timestamp-ms"]
        nsch = {x["schema-id"]: x for x in nj["schemas"]}
        ncur = nsch[nj["current-schema-id"]]
        for stmt in NEST_TYPES:
            _state(dsn, stmt)

        def nest_s(from_item):
            return _rows(dsn, "SELECT string_agg(id || ':' || coalesce((s).a::text, '-') || ':' || "
                              f"coalesce((s).b, '-'), ',' ORDER BY id) FROM {from_item}")

        def nest_l(from_item):
            return _rows(dsn, "SELECT string_agg(id || ':' || coalesce((SELECT string_agg(coalesce(e.y, '-'), '|' "
                              "ORDER BY e.o) FROM unnest(l) WITH ORDINALITY AS e(x, y, o)), '-'), ',' ORDER BY id) "
                              f"FROM {from_item}")

        def shape(sc):
            f = {x["name"]: x for x in sc["fields"]}
            return (f"s({','.join(x['name'] for x in f['s']['type']['fields'])}) "
                    f"element({','.join(x['name'] for x in f['l']['type']['element']['fields'])}) "
                    f"top({','.join(sorted(f))})")

        def kids(sc):
            st = next(x for x in sc["fields"] if x["name"] == "s")
            return {x["name"]: x["id"] for x in st["type"]["fields"]}
        snap2 = next(x for x in nj["snapshots"] if x["snapshot-id"] == ns2)
        put(NESTED[0], f"{snap2['schema-id']} {nj['current-schema-id'] != 0}", "0 True")
        put(NESTED[1], f"{shape(nsch[0])} / {shape(ncur)}",
            "s(a,b) element(x,y) top(id,l,s) / s(a,b_old,b,c) element(x) top(added,id,l,s)")
        k0, kc = kids(nsch[0]), kids(ncur)
        put(NESTED[2], f"{kc['b_old'] == k0['b']} {kc['b'] not in k0.values() and kc['c'] not in k0.values()}",
            "True True")
        orows = orc["ttnest"]["S2"]["rows"]
        put(NESTED[3], ",".join(f"{x['id']}:{x['s']['a']}:{x['s']['b']}" for x in orows) + " " +
            ",".join(f"{x['id']}:" + "|".join(e["y"] for e in x["l"]) for x in orows), f"{NS2_S} {NS2_L}")
        put(NESTED[4], _rows(dsn, "SELECT string_agg(concat_ws(':', id, (s).a, coalesce((s).b_old, '-'), "
                                  "coalesce((s).b, '-'), coalesce((s).c::text, '-'), (SELECT string_agg(e.x::text, '|' "
                                  "ORDER BY e.o) FROM unnest(l) WITH ORDINALITY AS e(x, o)), coalesce(added::text, '-')), "
                                  f"',' ORDER BY id) FROM pgcolumnar.iceberg_scan('{NEST}') "
                                  "AS t(id bigint, s tn_scur, l tn_x[], added bigint)"),
            "1:10:b1:-:-:1|2:-,2:20:b2:-:-:3:-,3:30:b3:-:-:4:-,4:40:o4:n4:400:5:4000")
        put(NESTED[5], nest_s(f"pgcolumnar.iceberg_scan('{NEST}') AS t(id bigint, s tn_s2)"),
            "1:10:-,2:20:-,3:30:-,4:40:n4")
        put(NESTED[6], _refused(dsn, f"SELECT * FROM pgcolumnar.iceberg_scan('{NEST}') AS t(id bigint, l tn_xy[])",
                                "42703", "ERROR", 'attribute "y"'), "42703 (ERROR matches)")
        at_ns2 = _scan(NEST, f"snapshot_id => {ns2}")
        put(NESTED[7], nest_s(f"{at_ns2} AS t(id bigint, s tn_s2)"), NS2_S)
        put(NESTED[8], " / ".join([
            _refused(dsn, f"SELECT * FROM {at_ns2} AS t(id bigint, s tn_scur)", "42703", "ERROR", 'nested column "s"'),
            _refused(dsn, f"SELECT * FROM {at_ns2} AS t(id bigint, s tn_sac)", "42703", "ERROR", 'attribute "c"'),
            _state(dsn, f"SELECT * FROM {at_ns2} AS t(id bigint, added bigint)")]),
            "42703 (ERROR matches) / 42703 (ERROR matches) / 42703")
        put(NESTED[9], nest_l(f"{at_ns2} AS t(id bigint, l tn_xy[])"), NS2_L)
        # one foreign table per column, so each arm reddens through its own column
        ft("f_ns_id", "id bigint, s tn_s2", f"metadata_path '{NEST}', snapshot_id '{ns2}'")
        ft("f_ns_asof", "id bigint, s tn_s2", f"metadata_path '{NEST}', as_of '{_iso(nt2)}'")
        ft("f_nl_id", "id bigint, l tn_xy[]", f"metadata_path '{NEST}', snapshot_id '{ns2}'")
        ft("f_nl_asof", "id bigint, l tn_xy[]", f"metadata_path '{NEST}', as_of '{_iso(nt2)}'")
        ft("f_ncur_id", "id bigint, s tn_scur", f"metadata_path '{NEST}', snapshot_id '{ns2}'")
        ft("f_ncur_asof", "id bigint, s tn_scur", f"metadata_path '{NEST}', as_of '{_iso(nt2)}'")
        put(NESTED[10], nest_s("f_ns_id") + " / " + nest_s("f_ns_asof"), f"{NS2_S} / {NS2_S}")
        put(NESTED[11], " / ".join(_refused(dsn, f"SELECT * FROM {t}", "42703", "ERROR", 'nested column "s"')
                                   for t in ("f_ncur_id", "f_ncur_asof")),
            "42703 (ERROR matches) / 42703 (ERROR matches)")
        put(NESTED[12], nest_l("f_nl_id") + " / " + nest_l("f_nl_asof"), f"{NS2_L} / {NS2_L}")
        put(NESTED[13], _survived(dsn, log, before), "1")

        # ---- #2405: a nested refusal names the schema it bound. ttnest_var: a tag n2
        # at S2, and ss struct<sub struct<a>>, mkey map<struct<a>, string> and
        # mval map<string, struct<a>> in schema 0 and the current schema, with no data
        # (a refusal is raised at bind time, before any data file is opened)
        NEST_VAR = NEST.with_name("ttnest_var.metadata.json")
        nj_var = json.loads(NEST.read_text())
        nj_var["refs"]["n2"] = {"snapshot-id": ns2, "type": "tag"}

        def st_a(fid):
            return {"type": "struct", "fields": [{"id": fid, "name": "a", "required": False, "type": "long"}]}
        for sc in nj_var["schemas"]:
            if sc["schema-id"] in (0, nj_var["current-schema-id"]):
                sc["fields"] += [
                    {"id": 901, "name": "ss", "required": False, "type": {"type": "struct", "fields": [
                        {"id": 902, "name": "sub", "required": False, "type": st_a(903)}]}},
                    {"id": 904, "name": "mkey", "required": False, "type": {
                        "type": "map", "key-id": 905, "key": st_a(906), "value-id": 907, "value": "string",
                        "value-required": False}},
                    {"id": 908, "name": "mval", "required": False, "type": {
                        "type": "map", "key-id": 909, "key": "string", "value-id": 910, "value": st_a(911),
                        "value-required": False}}]
        nj_var["last-column-id"] = max(nj_var.get("last-column-id", 0), 911)
        NEST_VAR.write_text(json.dumps(nj_var))
        for stmt in ("CREATE TYPE tn_sz AS (a bigint, z bigint)", "CREATE TYPE tn_xz AS (x bigint, z bigint)",
                     "CREATE TYPE tn_ssz AS (sub tn_sz)", "CREATE TYPE tn_mkz AS (key tn_sz, value text)",
                     "CREATE TYPE tn_mvz AS (key text, value tn_sz)"):
            _state(dsn, stmt)
        ft("f_nc_id", "id bigint, s tn_sac", f"metadata_path '{NEST}', snapshot_id '{ns2}'")
        ft("f_nc_asof", "id bigint, s tn_sac", f"metadata_path '{NEST}', as_of '{_iso(nt2)}'")
        ft("f_nc_tag", "id bigint, s tn_sac", f"metadata_path '{NEST_VAR}', ref 'n2'")
        ft("f_nz_cur", "id bigint, s tn_sz", f"metadata_path '{NEST}'")
        ft("f_nzz_cur", "id bigint, zz bigint", f"metadata_path '{NEST}'")
        ft("f_nadd_id", "id bigint, added bigint", f"metadata_path '{NEST}', snapshot_id '{ns2}'")

        def refc(sql, regex):
            return _refused(dsn, sql, "42703", "ERROR", regex)
        two = "42703 (ERROR matches) / 42703 (ERROR matches)"
        asof_ns2 = _scan(NEST, f"as_of => '{_iso(nt2)}'")
        tag_ns2 = _scan(NEST_VAR, "ref => 'n2'")
        put(NESTED_MSG[0], refc(f"SELECT * FROM {at_ns2} AS t(id bigint, s tn_sac)", M_SNAP_C) + " / " +
            refc(f"SELECT * FROM {asof_ns2} AS t(id bigint, s tn_sac)", M_SNAP_C), two)
        put(NESTED_MSG[1], refc("SELECT * FROM f_nc_id", M_SNAP_C) + " / " + refc("SELECT * FROM f_nc_asof", M_SNAP_C),
            two)
        put(NESTED_MSG[2], refc(f"SELECT * FROM {tag_ns2} AS t(id bigint, s tn_sac)", M_SNAP_C) +
            " / " + refc("SELECT * FROM f_nc_tag", M_SNAP_C), two)
        put(NESTED_MSG[3], refc(f"SELECT * FROM pgcolumnar.iceberg_scan('{NEST}') AS t(id bigint, s tn_sz)", M_CUR_Z),
            "42703 (ERROR matches)")
        put(NESTED_MSG[4], refc("SELECT * FROM f_nz_cur", M_CUR_Z), "42703 (ERROR matches)")
        put(NESTED_MSG[5], refc("SELECT * FROM f_nzz_cur",
                                'iceberg: output column "zz" is not a field in the table\'s current schema$') + " / " +
            refc("SELECT * FROM f_nadd_id",
                 'iceberg: output column "added" is not a field in the schema of the snapshot being read$'), two)

        def deep(sel, wording):
            # the four refusals of z under l's element, ss.sub, mkey's key and mval's value
            out = []
            for c in ("l tn_xz[]", "ss tn_ssz", "mkey tn_mkz[]", "mval tn_mvz[]"):
                f = _scan(NEST_VAR, sel) if sel else f"pgcolumnar.iceberg_scan('{NEST_VAR}')"
                out.append(refc(f"SELECT * FROM {f} AS t(id bigint, {c})",
                                f'iceberg: attribute "z" of nested column "{c.split()[0]}" is not a field of struct '
                                f'"[^"]+" in the {wording}$'))
            return " / ".join(out)
        four = " / ".join(["42703 (ERROR matches)"] * 4)
        put(NESTED_MSG[6], deep(f"snapshot_id => {ns2}", "schema of the snapshot being read"), four)
        put(NESTED_MSG[7], deep("", "table's current schema"), four)
        put(NESTED_MSG[8], _survived(dsn, log, before), "1")

        # ---- REST, against the hermetic fixture catalog
        if _objstore_installed(pgc_cluster.pg_config):
            from pgc_cluster import pick_port
            port = pick_port(36)
            work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-icett-"))
            out = work / "rest_server.out"
            srv = subprocess.Popen([sys.executable, str(TEST / "iceberg_rest_server.py"), "--port", str(port),
                                    "--log", str(work / "rest.log"), "--namespace", "db", "--table", "tt",
                                    "--metadata-location", f"file://{TT}"],
                                   stdout=open(out, "w"), stderr=subprocess.STDOUT)
            for _ in range(50):
                if out.is_file() and "READY" in out.read_text(errors="replace"):
                    break
                time.sleep(0.1)
            cat = f"http://127.0.0.1:{port}"
            # a local metadata-location from a catalog needs the opt-in (#2435)
            allow = ("SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1'",
                     "SET pgcolumnar.iceberg_rest_allow_local_metadata = on")
            put(REST[0], str(out.read_text(errors="replace").count("READY")), "1")
            put(REST[1], _ids(dsn, f"pgcolumnar.iceberg_rest_scan('{cat}', 'db', 'tt') AS t(id bigint)", allow), I4)
            rest = []
            for ns in ("'db'", "ARRAY['db']"):
                for sel in (sel1, f"as_of => '{as_s1}'", "ref => 'v1'"):
                    rest.append(_ids(dsn, f"pgcolumnar.iceberg_rest_scan('{cat}', {ns}, 'tt', {sel}) AS t(id bigint)",
                                     allow))
            put(REST[2], " ".join(rest), " ".join([I1] * 6))
        else:
            r["objstore missing"] = True
        r["vals"] = {"S1": S1, "AS_S1": as_s1, "I1": I1, "dest": dest}
        yield r
    finally:
        if srv is not None:
            srv.kill()
        with psycopg.connect(admin, autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _declined(tt, expect):
    if tt is not None:
        return False
    expect.cannot_run("ABSENT_FIXTURE", "the time-travel warehouse (warehouse_tt) is missing")
    return True


def _assert(tt, expect, name):
    got, want = tt[name]
    expect.text(str(got), str(want), name)


def test_the_time_travel_fixture_is_present(tt, expect):
    expect.require_module("json", name="python3 is needed")
    if tt is None:
        expect.text("missing", "present", "the time-travel warehouse (warehouse_tt) is missing")
        return
    got, want = tt[FIXTURE_PREMISE]
    expect.text(str(got), str(want), "premise: the time-travel fixture is present with every data file the oracle names")


@pytest.mark.parametrize("name", PREMISES)
def test_tt_premise(tt, expect, name):
    if not _declined(tt, expect):
        _assert(tt, expect, name)


@pytest.mark.parametrize("name", CONTROLS)
def test_tt_control(tt, expect, name):
    if not _declined(tt, expect):
        _assert(tt, expect, name)


@pytest.mark.parametrize("name", D1)
def test_d1_sql_surface(tt, expect, name):
    if not _declined(tt, expect):
        _assert(tt, expect, name)


@pytest.mark.parametrize("name", D4_SNAPSHOT_ID)
def test_d4_snapshot_id(tt, expect, name):
    if not _declined(tt, expect):
        _assert(tt, expect, name)


@pytest.mark.parametrize("name", D4_AS_OF)
def test_d4_as_of(tt, expect, name):
    if not _declined(tt, expect):
        _assert(tt, expect, name)


@pytest.mark.parametrize("name", D4_REF)
def test_d4_ref(tt, expect, name):
    if not _declined(tt, expect):
        _assert(tt, expect, name)


@pytest.mark.parametrize("name", D5)
def test_d5_bound_schema(tt, expect, name):
    if not _declined(tt, expect):
        _assert(tt, expect, name)


@pytest.mark.parametrize("name", D6)
def test_d6_refusals(tt, expect, name):
    if not _declined(tt, expect):
        _assert(tt, expect, name)


@pytest.mark.parametrize("name", D7)
def test_d7_listing(tt, expect, name):
    if not _declined(tt, expect):
        _assert(tt, expect, name)


@pytest.mark.parametrize("name", LISTER_DELETES)
def test_lister_and_deletes(tt, expect, name):
    if not _declined(tt, expect):
        _assert(tt, expect, name)


@pytest.mark.parametrize("name", FDW)
def test_d2_foreign_table(tt, expect, name):
    if not _declined(tt, expect):
        _assert(tt, expect, name)


@pytest.mark.parametrize("name", D3_PIN)
def test_d3_pinning(tt, expect, name):
    if not _declined(tt, expect):
        _assert(tt, expect, name)


@pytest.mark.parametrize("name", NESTED)
def test_tt_nested_as_of_an_older_schema(tt, expect, name):
    if not _declined(tt, expect):
        _assert(tt, expect, name)


@pytest.mark.parametrize("name", NESTED_MSG)
def test_tt_nested_refusal_names_the_schema_read(tt, expect, name):
    if not _declined(tt, expect):
        _assert(tt, expect, name)


@pytest.mark.parametrize("name", REST)
def test_tt_rest_path(tt, expect, name):
    if _declined(tt, expect):
        return
    if tt.get("objstore missing"):
        expect.cannot_run("MISSING_DEPENDENCY", "pgcolumnar_objstore.so is not installed", name=name)
        return
    _assert(tt, expect, name)


# ---- integration: a real S3 implementation and a real Iceberg REST catalog -------------
def _pg_ctl(cluster, args, extra_env):
    cmd = ["env"] + [f"{k}={v}" for k, v in extra_env.items()] + [os.path.join(cluster.bindir, "pg_ctl")] + args
    if os.geteuid() == 0:
        cmd = ["runuser", "-u", "postgres", "--"] + cmd
    return subprocess.run(cmd, capture_output=True, text=True)


def _post(url, body):
    req = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return str(resp.status)
    except urllib.error.HTTPError as exc:
        return str(exc.code)
    except OSError as exc:
        return f"unreachable ({exc})"


def _delete(url):
    try:
        urllib.request.urlopen(urllib.request.Request(url, method="DELETE"), timeout=30).close()
    except OSError:
        pass


@pytest.fixture(scope="module")
def integ(tt, pgc_cluster):
    """-> None when PGC_S3_INTEGRATION_ENDPOINT is unset, the fixture is missing or the
    object-store module is absent; else {arm name: (got, want)}, or {"error": why}."""
    ep = os.environ.get("PGC_S3_INTEGRATION_ENDPOINT", "")
    if not ep or tt is None or tt.get("objstore missing"):
        yield None
        return
    from pgc_cluster import Cluster, pick_port
    key, secret = os.environ.get("PGC_S3_INTEGRATION_KEY", ""), os.environ.get("PGC_S3_INTEGRATION_SECRET", "")
    region = os.environ.get("PGC_S3_INTEGRATION_REGION", "garage")
    ib = os.environ.get("PGC_S3_INTEGRATION_BUCKET", "pgcolumnar-test")
    irun = f"pgc-tt-py-{os.getpid()}-{int(time.time())}"
    awsenv = dict(os.environ, AWS_ACCESS_KEY_ID=key, AWS_SECRET_ACCESS_KEY=secret, AWS_DEFAULT_REGION=region)
    vals = tt["vals"]
    s1, as_s1, i1 = vals["S1"], vals["AS_S1"], vals["I1"]
    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-icett-int-"))
    os.chmod(work, 0o777)
    datadir = work / "data"
    datadir.mkdir()
    log = str(work / "server.log")
    cluster = Cluster(pgc_cluster.pg_config, "icett", datadir, pick_port(37))
    r = {}
    try:
        up = subprocess.run(["aws", "--endpoint-url", ep, "s3", "cp", "--recursive", "--only-show-errors",
                             str(vals["dest"] / "db" / "tt"), f"s3://{ib}/{irun}/db/tt"],
                            env=awsenv, capture_output=True, text=True)
        if up.returncode != 0:
            yield {"error": f"the upload failed: {up.stderr.strip()}"}
            return
        cluster.initdb()
        started = _pg_ctl(cluster, ["-D", str(datadir), "-l", log, "-w", "start"],
                          {"AWS_ENDPOINT_URL": ep, "AWS_ACCESS_KEY_ID": key, "AWS_SECRET_ACCESS_KEY": secret,
                           "AWS_REGION": region})
        if started.returncode != 0:
            yield {"error": f"the private cluster did not start: {started.stderr.strip()}"}
            return
        dsn = cluster.dsn()
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        host = ep.split("://", 1)[-1].split("/")[0].split(":")[0]
        allow = (f"SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1,{host}'",)
        s3md = f"s3://{ib}/{irun}/db/tt/metadata/tt.metadata.json"
        r[S3_ARM] = (" ".join(_ids(dsn, f"pgcolumnar.iceberg_scan('{s3md}', {sel}) AS t(id bigint)", allow)
                              for sel in (f"snapshot_id => {s1}", f"as_of => '{as_s1}'", "ref => 'v1'")),
                     f"{i1} {i1} {i1}")
        uri = os.environ.get("PGC_ICEBERG_REST_INTEGRATION_URI", "").rstrip("/")
        if uri:
            ns = f"pgc_tt_py_{os.getpid()}"
            reg = _post(f"{uri}/v1/namespaces", {"namespace": [ns]}) + " " + \
                _post(f"{uri}/v1/namespaces/{ns}/register", {"name": "tt", "metadata-location": s3md})
            rr = " ".join(_ids(dsn, f"pgcolumnar.iceberg_rest_scan('{uri}', '{ns}', 'tt', {sel}) AS t(id bigint)", allow)
                          for sel in (f"snapshot_id => {s1}", "ref => 'v1'"))
            r[CATALOG_ARM] = (f"registered={reg} {rr}", f"registered=200 200 {i1} {i1}")
            _delete(f"{uri}/v1/namespaces/{ns}/tables/tt")
            _delete(f"{uri}/v1/namespaces/{ns}")
        yield r
    finally:
        _pg_ctl(cluster, ["-D", str(datadir), "-m", "immediate", "-w", "stop"], {})
        subprocess.run(["aws", "--endpoint-url", ep, "s3", "rm", "--recursive", "--only-show-errors",
                        f"s3://{ib}/{irun}/"], env=awsenv, capture_output=True)
        shutil.rmtree(work, ignore_errors=True)


def test_integration_time_travel_over_s3(tt, integ, expect):
    if _declined(tt, expect):
        return
    if integ is None:
        expect.cannot_run("UNAVAILABLE_ENDPOINT",
                          "PGC_S3_INTEGRATION_ENDPOINT is unset" if not os.environ.get("PGC_S3_INTEGRATION_ENDPOINT")
                          else "the object-store module is not installed",
                          name="integration time travel over s3 reads S1 by id, as_of and tag")
        return
    got, want = integ.get(S3_ARM, (integ.get("error", "not run"), "run"))
    expect.text(got, want, "integration time travel over s3 reads S1 by id, as_of and tag")


def test_integration_rest_catalog_time_travel(tt, integ, expect):
    if _declined(tt, expect):
        return
    if integ is None or not os.environ.get("PGC_ICEBERG_REST_INTEGRATION_URI"):
        # name what is missing (departure 5 on #2113): the expected_unrunnable row
        # can carry one unless-env condition, the URI, so a run with the URI set and
        # the S3 endpoint unset is refused; its reason must say why
        missing = [v for v in ("PGC_S3_INTEGRATION_ENDPOINT", "PGC_ICEBERG_REST_INTEGRATION_URI")
                   if not os.environ.get(v)]
        why = (" and ".join(missing) + (" is" if len(missing) == 1 else " are") + " unset") if missing \
            else "the object-store module is not installed"
        expect.cannot_run("UNAVAILABLE_ENDPOINT", why,
                          name="integration rest catalog time travel reads S1 by id and tag")
        return
    got, want = integ.get(CATALOG_ARM, (integ.get("error", "not run"), "run"))
    expect.text(got, want, "integration rest catalog time travel reads S1 by id and tag")
