#!/usr/bin/env bash
#
# pgColumnar nested-type Parquet import round-trip (gap 27): export a table with
# array and composite columns to Parquet, import it back into a fresh table, and
# assert the two tables are identical (arrays reconstructed from the LIST
# repetition/definition levels, composites from the group field leaves, including
# NULL arrays/elements/structs and empty arrays). A second case imports a nested
# Parquet file written by pyarrow, to prove interop beyond our own writer.
#
# Usage:  test/parquet_nested_import.sh [PG_CONFIG]
# Written fresh for pgColumnar; it does not reuse any upstream test file.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

PF="$PGC_WORKDIR/ni.parquet"
psql_run "CREATE TYPE pnic AS (x int, y text);"
psql_run "CREATE TABLE pna (id int, ia int[], ta text[], c pnic) USING pgcolumnar;"
psql_run "INSERT INTO pna SELECT g,
    CASE WHEN g % 10 = 0 THEN NULL
         WHEN g % 7 = 0 THEN '{}'::int[]
         ELSE ARRAY[g, NULL, g + 3] END,
    ARRAY['a' || g, 'b' || g],
    CASE WHEN g % 5 = 0 THEN NULL ELSE ROW(g * 2, 'c' || g)::pnic END
  FROM generate_series(1, 5000) g;"

check "export rows" "$(q "SELECT pgcolumnar.export_parquet('pna', '$PF');")" "5000"
psql_run "CREATE TABLE pna2 (id int, ia int[], ta text[], c pnic) USING pgcolumnar;"
check "import rows" "$(q "SELECT pgcolumnar.import_parquet('pna2', '$PF');")" "5000"

# the reconstructed table must equal the original (canonical text of every column)
SEL="SELECT id, ia::text, ta::text, c::text FROM"
check "nested import round-trips (arrays + composite)" \
	"$(pgc_set_hash "$SEL pna2")" \
	"$(pgc_set_hash "$SEL pna")"
# check_num: under check two failed counts were both empty and agreed, so with both
# tables missing this passed (#1341).
check_num "import count matches" "$(q 'SELECT count(*) FROM pna2;')" "$(q 'SELECT count(*) FROM pna;')"

# after a delete on the source, a fresh export+import still round-trips the live set
psql_run "DELETE FROM pna WHERE id BETWEEN 1000 AND 2000;"
psql_run "SELECT pgcolumnar.export_parquet('pna', '$PF');"
psql_run "TRUNCATE pna2;"
psql_run "SELECT pgcolumnar.import_parquet('pna2', '$PF');"
check "round-trips after delete" \
	"$(pgc_set_hash "$SEL pna2")" \
	"$(pgc_set_hash "$SEL pna")"

# ---------------------------------------------------------------------------
# WHY NOT `pgc_skip`, which 25 pyarrow suites use (#1215). It is terminal, and
# only two of these seven arms need pyarrow. Measured on pg18a:
#
#     with pyarrow     7 passed + 0 skipped = 7
#     without pyarrow  5 passed + 2 skipped = 7
#
# Same name set both ways, 7 records either way, and rc=0 without it. The two
# that need the reference writer decline by name below. #2079 added four more
# pyarrow arms at the end, which decline the same way. Measured on PG 18.6:
#
#     with pyarrow     11 passed + 0 skipped = 11
#     without pyarrow   5 passed + 6 skipped = 11
#
# The verifier's review of #2146 added four more, which decline the same way:
#
#     with pyarrow     15 passed + 0 skipped = 15
#     without pyarrow   5 passed + 10 skipped = 15
#
# The second review of #2146 added six more, which decline the same way:
#
#     with pyarrow     21 passed + 0 skipped = 21
#     without pyarrow   5 passed + 16 skipped = 21
#
# Our own re-check of #2146 added one more, which declines the same way:
#
#     with pyarrow     22 passed + 0 skipped = 22
#     without pyarrow   5 passed + 17 skipped = 22
#
# The third review of #2146 added four more, which decline the same way:
#
#     with pyarrow     26 passed + 0 skipped = 26
#     without pyarrow   5 passed + 21 skipped = 26
#
# The fourth review of #2146 added two more, which decline the same way:
#
#     with pyarrow     28 passed + 0 skipped = 28
#     without pyarrow   5 passed + 23 skipped = 28
#
# The fifth review of #2146 added four more, which decline the same way:
#
#     with pyarrow     32 passed + 0 skipped = 32
#     without pyarrow   5 passed + 27 skipped = 32
# pyarrow-written nested Parquet file: list<int32> and struct<x:int,y:string>.
# This proves we read the Dremel levels the reference writer produces, not just
# our own exporter's byte layout.
# ---------------------------------------------------------------------------
PYF="$PGC_WORKDIR/pyarrow_nested.parquet"
if python3 - "$PYF" <<'PY'
import sys
try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except Exception:
    sys.exit(3)
ids = list(range(1, 201))
ia = [None if g % 10 == 0 else ([] if g % 7 == 0 else [g, None, g + 3]) for g in ids]
c = [None if g % 5 == 0 else {"x": g * 2, "y": "c" + str(g)} for g in ids]
t = pa.table({
    "id": pa.array(ids, pa.int32()),
    "ia": pa.array(ia, pa.list_(pa.int32())),
    "c":  pa.array(c, pa.struct([("x", pa.int32()), ("y", pa.string())])),
})
pq.write_table(t, sys.argv[1])
PY
then
	psql_run "CREATE TABLE pna3 (id int, ia int[], c pnic) USING pgcolumnar;"
	check "pyarrow import rows" "$(q "SELECT pgcolumnar.import_parquet('pna3', '$PYF');")" "200"
	# build the same expected set in the heap oracle for comparison
	psql_run "CREATE TABLE pna3_o (id int, ia int[], c pnic);"
	psql_run "INSERT INTO pna3_o SELECT g,
	    CASE WHEN g % 10 = 0 THEN NULL
	         WHEN g % 7 = 0 THEN '{}'::int[]
	         ELSE ARRAY[g, NULL, g + 3] END,
	    CASE WHEN g % 5 = 0 THEN NULL ELSE ROW(g * 2, 'c' || g)::pnic END
	  FROM generate_series(1, 200) g;"
	SEL3="SELECT id, ia::text, c::text FROM"
	check "pyarrow nested file matches oracle" \
		"$(pgc_set_hash "$SEL3 pna3")" \
		"$(pgc_set_hash "$SEL3 pna3_o")"
else
	rc=$?
	if [ "$rc" = 3 ]; then
		# ONE SKIP PER ARM, UNDER THE ARM'S OWN NAME (#1185); a single
		# summary name leaves both of these out of the recorded set.
		for _pni_arm in "pyarrow import rows" "pyarrow nested file matches oracle"
		do
			check_skip "$_pni_arm" \
				"SKIP: $_pni_arm (pyarrow not available for the reference writer)" \
				"pyarrow not available"
		done
	else
		echo "FAIL: pyarrow nested file generation errored (rc=$rc)"
		PGC_FAIL=1
	fi
fi

# ---------------------------------------------------------------------------
# Definition levels that depend on the schema shape (#2079, #1916). The reader
# used fixed levels: def 0 was a NULL list or struct and def 1 an empty list.
# That holds only when the list or struct is OPTIONAL with no OPTIONAL parent.
# A REQUIRED list, a REQUIRED struct, or a list inside a nullable struct moves
# the levels, and the reader returned wrong values with no error. pyarrow wrote
# both files; each check compares with the values pyarrow reads back.
# ---------------------------------------------------------------------------
LVL_STL="$PGC_WORKDIR/lvl_stl.parquet"
LVL_REQ="$PGC_WORKDIR/lvl_req.parquet"
LVL_SUB="$PGC_WORKDIR/lvl_sub.parquet"
LVL_FLAT="$PGC_WORKDIR/lvl_flat.parquet"
LVL_MIR="$PGC_WORKDIR/lvl_mirror.parquet"
LVL_ONE="$PGC_WORKDIR/lvl_one.parquet"
LVL_DEEP="$PGC_WORKDIR/lvl_deep.parquet"
LVL_NEST="$PGC_WORKDIR/lvl_nest.parquet"
LVL_SOS="$PGC_WORKDIR/lvl_sos.parquet"
LVL_DEEP3="$PGC_WORKDIR/lvl_deep3.parquet"
LVL_TWO="$PGC_WORKDIR/lvl_two.parquet"
LVL_REQIN="$PGC_WORKDIR/lvl_reqin.parquet"
LVL_PART="$PGC_WORKDIR/lvl_part.parquet"
LVL_PRE="$PGC_WORKDIR/lvl_pre.parquet"
LVL_TDEEP="$PGC_WORKDIR/lvl_twodeep.parquet"
LVL_FAR="$PGC_WORKDIR/lvl_far.parquet"
LVL_DFIRST="$PGC_WORKDIR/lvl_dfirst.parquet"
LVL_DLAST="$PGC_WORKDIR/lvl_dlast.parquet"
LVL_ARMS=("list in a nullable struct reads like pyarrow"
	"required lists and struct read like pyarrow"
	"required lists and struct import like pyarrow"
	"required lists and struct read like pyarrow through the FDW"
	"list in a nullable struct imports like pyarrow"
	"list in a nullable struct reads like pyarrow through the FDW"
	"a NULL sub-struct keeps its sibling field"
	"a composite over top-level columns is refused"
	"a composite finds its struct when the deep leaf comes first"
	"a one-field composite is NULL only when its struct is"
	"a one-field composite over a top-level column is refused"
	"a list two structs deep is NULL under a NULL outer struct"
	"a composite over a nested struct is NULL only when that struct is"
	"a composite over a struct inside a struct reads like pyarrow"
	"a composite three structs deep is NULL under every NULL parent"
	"a composite over two top-level structs is refused"
	"a composite over a struct and a top-level column is refused"
	"a REQUIRED struct is NULL under a NULL parent"
	"a composite over part of a struct is NULL only when that struct is"
	"a composite over the leading part of a struct is NULL only when that struct is"
	"a composite over a deep leaf stands for its own struct, not the next leaf's"
	"a composite over two structs two levels down is refused"
	"a composite finds a struct two levels above both its leaves"
	"a composite finds its struct when a leaf two levels down comes first"
	"a composite finds its struct when a leaf two levels down comes last"
	"a composite over a top-level column and then a struct is refused"
	"a composite whose first attribute was dropped is NULL when its struct is"
	"a composite whose last attribute was dropped is NULL when its struct is")
# refused SQL -> "refused: not inside one struct", "succeeded", or the other error.
# The refusal counts only with SQLSTATE 42804 (datatype_mismatch), which psql
# prints before the message under VERBOSITY verbose.
# Every statement in this arm runs under a client-side bound of 60 s: lvl_q
# for a value, lvl_run for a statement, lvl_refusal for a refusal. A wrong walk
# up the schema tree can loop in the backend, which then ignores
# statement_timeout and every cancel. Under the bound a hung query is a FAIL,
# not a hung suite (#2146 fifth and sixth reviews).
# lvl_q SQL -- q, bounded: a hung query reads as an empty value.
lvl_q() {
	timeout 60 env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -At -c "$1" 2>/dev/null || true
}
# lvl_run SQL -- psql_run, bounded.
lvl_run() {
	timeout 60 env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -v ON_ERROR_STOP=1 -q -c "$1"
}
lvl_refusal() {
	local out rc=0
	out="$(timeout 60 env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -q -c "$1" 2>&1)" || rc=$?
	if [ "$rc" = 0 ]; then
		echo "succeeded"
		return
	fi
	if [ "$rc" = 124 ]; then
		echo "other error: no answer in 60 s"
		return
	fi
	case "$out" in
	*"42804: "*"binds Parquet columns that are not inside one struct"*) echo "refused: not inside one struct" ;;
	*) echo "other error: $(printf '%s' "$out" | head -n 1)" ;;
	esac
}
if python3 - "$LVL_STL" "$LVL_REQ" "$LVL_SUB" "$LVL_FLAT" \
	"$LVL_MIR" "$LVL_ONE" "$LVL_DEEP" "$LVL_NEST" "$LVL_SOS" "$LVL_DEEP3" \
	"$LVL_TWO" "$LVL_REQIN" "$LVL_PART" "$LVL_PRE" \
	"$LVL_TDEEP" "$LVL_FAR" "$LVL_DFIRST" "$LVL_DLAST" <<'PY'
import sys
try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except Exception:
    sys.exit(3)
# Row 4 is a NULL struct: its list is NULL because a parent is (#2146 review).
stl = pa.array([{"a": 1, "l": [1, 2]}, {"a": None, "l": None},
                {"a": 2, "l": []}, {"a": 3, "l": [None]}, None],
               pa.struct([("a", pa.int32()), ("l", pa.list_(pa.int64()))]))
pq.write_table(pa.table({"id": pa.array([0, 1, 2, 3, 4], pa.int32()), "stl": stl}), sys.argv[1])
s = pa.schema([
    pa.field("id", pa.int32(), nullable=False),
    pa.field("rl", pa.list_(pa.field("item", pa.int32(), nullable=True)), nullable=False),
    pa.field("rlr", pa.list_(pa.field("item", pa.int32(), nullable=False)), nullable=False),
    pa.field("s", pa.struct([pa.field("a", pa.int32()), pa.field("b", pa.string())]), nullable=False),
])
pq.write_table(pa.Table.from_pylist([
    {"id": 0, "rl": [], "rlr": [], "s": {"a": None, "b": "x"}},
    {"id": 1, "rl": [None], "rlr": [5], "s": {"a": 5, "b": "y"}},
    {"id": 2, "rl": [1, None], "rlr": [1, 2], "s": {"a": None, "b": None}},
], schema=s), sys.argv[2])
# A struct holding a field and a nullable sub-struct. A composite (a, b) binds
# s.a and s.inner.b, two leaves at different depths. A NULL inner must leave a.
sub = pa.array([{"a": 1, "inner": {"b": 2}}, {"a": 3, "inner": None}, None,
                {"a": None, "inner": {"b": 4}}],
               pa.struct([("a", pa.int32()), ("inner", pa.struct([("b", pa.int32())]))]))
pq.write_table(pa.table({"id": pa.array([0, 1, 2, 3], pa.int32()), "s": sub}), sys.argv[3])
# Flat top-level columns only: the file holds no struct for a composite.
pq.write_table(pa.table({"id": pa.array([0, 1], pa.int32()),
                         "a": pa.array([1, None], pa.int32()),
                         "b": pa.array([None, 2], pa.int32())}), sys.argv[4])
I = pa.int32()
# The deep leaf first: s struct<inner struct<b>, a>. A composite (b, a) stands
# for s, not for inner, the first leaf's parent.
mir = pa.array([{"inner": {"b": 2}, "a": 1}, {"inner": None, "a": 3}, None,
                {"inner": {"b": 4}, "a": None}],
               pa.struct([("inner", pa.struct([("b", I)])), ("a", I)]))
pq.write_table(pa.table({"id": pa.array([0, 1, 2, 3], I), "s": mir}), sys.argv[5])
# One field: s struct<a>, and a top-level int a1 for the one-column refusal.
one = pa.array([{"a": None}, None, {"a": 7}], pa.struct([("a", I)]))
pq.write_table(pa.table({"id": pa.array([0, 1, 2], I), "s": one,
                         "a1": pa.array([None, 3, 4], I)}), sys.argv[6])
# A list two nullable structs deep: o struct<p struct<l list<int>>>.
deep = pa.array([None, {"p": None}, {"p": {"l": None}}, {"p": {"l": []}},
                 {"p": {"l": [1, None]}}],
                pa.struct([("p", pa.struct([("l", pa.list_(I))]))]))
pq.write_table(pa.table({"id": pa.array([0, 1, 2, 3, 4], I), "o": deep}), sys.argv[7])
# A composite over a nested struct: o struct<x, inner struct<a, b>>.
nest = pa.array([None, {"x": 1, "inner": None}, {"x": 2, "inner": {"a": None, "b": None}},
                 {"x": 3, "inner": {"a": 5, "b": "q"}}],
                pa.struct([("x", I), ("inner", pa.struct([("a", I), ("b", pa.string())]))]))
pq.write_table(pa.table({"id": pa.array([0, 1, 2, 3], I), "o": nest}), sys.argv[8])
# The struct-in-a-struct shape of craft_parquet_nested.py's sos.parquet.
sos = pa.array([{"t": {"a": 1, "b": "x"}}, {"t": {"a": 2, "b": "y"}}],
               pa.struct([("t", pa.struct([("a", pa.int64()), ("b", pa.string())]))]))
pq.write_table(pa.table({"s": sos, "n": pa.array([1, 2], I)}), sys.argv[9])
# A composite three nullable structs deep: o struct<p struct<q struct<a, b>>>.
# Rows 0 to 2 make o, p, then q NULL; q's own def is 3 (#2146 re-check).
deep3 = pa.array([None, {"p": None}, {"p": {"q": None}},
                  {"p": {"q": {"a": None, "b": None}}}, {"p": {"q": {"a": 1, "b": 2}}}],
                 pa.struct([("p", pa.struct([("q", pa.struct([("a", I), ("b", I)]))]))]))
pq.write_table(pa.table({"id": pa.array([0, 1, 2, 3, 4], I), "o": deep3}), sys.argv[10])
# Two top-level structs and a top-level column: s1 struct<a>, s2 struct<b>, b.
# Leaves from two of them sit in no one struct (#2146 third review).
pq.write_table(pa.table({"id": pa.array([0, 1, 2], I),
                         "s1": pa.array([{"a": 1}, None, {"a": None}], pa.struct([("a", I)])),
                         "s2": pa.array([{"b": 2}, {"b": 5}, None], pa.struct([("b", I)])),
                         "b": pa.array([3, None, 6], I)}), sys.argv[11])
# A REQUIRED struct under a nullable parent: o struct<x, inner struct<a, b> not null>.
# A NULL o makes inner NULL too, though inner itself is REQUIRED.
reqin = pa.struct([pa.field("x", I),
                   pa.field("inner", pa.struct([("a", I), ("b", pa.string())]), nullable=False)])
pq.write_table(pa.table({"id": pa.array([0, 1, 2], I),
                         "o": pa.array([None, {"x": 1, "inner": {"a": None, "b": None}},
                                        {"x": 2, "inner": {"a": 5, "b": "q"}}], reqin)}), sys.argv[12])
# s struct<a, b>, for a composite over b alone: part of the struct.
part = pa.array([{"a": 1, "b": 2}, None, {"a": 3, "b": None}], pa.struct([("a", I), ("b", I)]))
pq.write_table(pa.table({"id": pa.array([0, 1, 2], I), "s": part}), sys.argv[13])
# s struct<a, b> again, for a composite over a alone with b bound after it:
# the leading part of the struct (#2146 fourth review).
pre = pa.array([{"a": 1, "b": 2}, None, {"a": None, "b": 3}], pa.struct([("a", I), ("b", I)]))
pq.write_table(pa.table({"id": pa.array([0, 1, 2], I), "s": pre}), sys.argv[14])
# Leaves two levels below the struct that holds them, or below none (#2146
# fifth review). Each walk up the tree must run to the end, not one step.
# s1 struct<p struct<a>> and s2 struct<q struct<b>>: no one struct holds a and b.
pq.write_table(pa.table({"id": pa.array([0, 1], I),
                         "s1": pa.array([{"p": {"a": 1}}, {"p": None}], pa.struct([("p", pa.struct([("a", I)]))])),
                         "s2": pa.array([{"q": {"b": 2}}, None], pa.struct([("q", pa.struct([("b", I)]))]))}),
               sys.argv[15])
# s struct<p struct<x struct<a>>, q struct<y struct<b>>>: s holds both, two levels up.
far = pa.array([{"p": {"x": {"a": 1}}, "q": {"y": {"b": 2}}}, {"p": None, "q": {"y": {"b": 5}}}, None,
                {"p": {"x": None}, "q": {"y": None}}],
               pa.struct([("p", pa.struct([("x", pa.struct([("a", I)]))])),
                          ("q", pa.struct([("y", pa.struct([("b", I)]))]))]))
pq.write_table(pa.table({"id": pa.array([0, 1, 2, 3], I), "s": far}), sys.argv[16])
# s struct<p struct<q struct<b>>, a>: the first leaf is two levels deeper than the last.
dfirst = pa.array([{"p": {"q": {"b": 2}}, "a": 1}, {"p": None, "a": 3}, None, {"p": {"q": None}, "a": None}],
                  pa.struct([("p", pa.struct([("q", pa.struct([("b", I)]))])), ("a", I)]))
pq.write_table(pa.table({"id": pa.array([0, 1, 2, 3], I), "s": dfirst}), sys.argv[17])
# s struct<a, p struct<q struct<b>>>: the last leaf is two levels deeper than the first.
dlast = pa.array([{"a": 1, "p": {"q": {"b": 2}}}, {"a": 3, "p": None}, None, {"a": None, "p": {"q": None}}],
                 pa.struct([("a", I), ("p", pa.struct([("q", pa.struct([("b", I)]))]))]))
pq.write_table(pa.table({"id": pa.array([0, 1, 2, 3], I), "s": dlast}), sys.argv[18])
PY
then
	# These arms pin how the POSITIONAL binder reads a composite over any run of
	# leaves (#2079): part of a struct, a struct two levels down, leaves from two
	# structs. Binding by name, the default since #2109, binds a composite to one
	# struct by name and cannot spell those shapes, so every read here passes
	# match_by 'position'. parquet_bind_by_name.sh covers the by-name binder.
	lvl_run "CREATE TYPE lvl_ab AS (a int, b text);"
	# One line per file: each row as id:value, NULL spelled out.
	REQ_ROWS="string_agg(id || ':' || coalesce(rl::text, 'NULL') || ':' || coalesce(rlr::text, 'NULL') || ':' || coalesce(s::text, 'NULL'), ' ' ORDER BY id)"
	REQ_WANT='0:{}:{}:(,x) 1:{NULL}:{5}:(5,y) 2:{1,NULL}:{1,2}:(,)'
	check "list in a nullable struct reads like pyarrow" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(sa::text, 'NULL') || ':' || coalesce(sl::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_STL', match_by => 'position') AS t(id int, sa int, sl bigint[]);")" \
		'0:1:{1,2} 1:NULL:NULL 2:2:{} 3:3:{NULL} 4:NULL:NULL'
	check "required lists and struct read like pyarrow" \
		"$(lvl_q "SELECT $REQ_ROWS FROM pgcolumnar.read_parquet('$LVL_REQ', match_by => 'position') AS t(id int, rl int[], rlr int[], s lvl_ab);")" \
		"$REQ_WANT"
	lvl_run "CREATE TABLE lvl_heap (id int, rl int[], rlr int[], s lvl_ab);"
	lvl_run "SELECT pgcolumnar.import_parquet('lvl_heap', '$LVL_REQ');"
	check "required lists and struct import like pyarrow" \
		"$(lvl_q "SELECT $REQ_ROWS FROM lvl_heap;")" "$REQ_WANT"
	lvl_run "CREATE SERVER lvl_srv FOREIGN DATA WRAPPER pgcolumnar_parquet;"
	lvl_run "CREATE FOREIGN TABLE lvl_f (id int, rl int[], rlr int[], s lvl_ab)
		SERVER lvl_srv OPTIONS (path '$LVL_REQ', match_by 'position');"
	check "required lists and struct read like pyarrow through the FDW" \
		"$(lvl_q "SELECT $REQ_ROWS FROM lvl_f;")" "$REQ_WANT"
	# The list inside a nullable struct, through the other two read paths.
	STL_ROWS="string_agg(id || ':' || coalesce(sa::text, 'NULL') || ':' || coalesce(sl::text, 'NULL'), ' ' ORDER BY id)"
	lvl_run "CREATE TABLE lvl_stl_heap (id int, sa int, sl bigint[]);"
	lvl_run "SELECT pgcolumnar.import_parquet('lvl_stl_heap', '$LVL_STL');"
	check "list in a nullable struct imports like pyarrow" \
		"$(lvl_q "SELECT $STL_ROWS FROM lvl_stl_heap;")" \
		'0:1:{1,2} 1:NULL:NULL 2:2:{} 3:3:{NULL} 4:NULL:NULL'
	lvl_run "CREATE FOREIGN TABLE lvl_stl_f (id int, sa int, sl bigint[])
		SERVER lvl_srv OPTIONS (path '$LVL_STL', match_by 'position');"
	check "list in a nullable struct reads like pyarrow through the FDW" \
		"$(lvl_q "SELECT $STL_ROWS FROM lvl_stl_f;")" \
		'0:1:{1,2} 1:NULL:NULL 2:2:{} 3:3:{NULL} 4:NULL:NULL'
	# A composite whose fields sit at different depths of one struct. The struct
	# is NULL only when s is; a NULL inner is a NULL field b, not a NULL row.
	lvl_run "CREATE TYPE lvl_ii AS (a int, b int);"
	check "a NULL sub-struct keeps its sibling field" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(s::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_SUB', match_by => 'position') AS t(id int, s lvl_ii);")" \
		'0:(1,2) 1:(3,) 2:NULL 3:(,4)'
	# A composite over two top-level columns stands for no struct in the file, so
	# the reader cannot tell when it is NULL. It must refuse, not guess.
	check "a composite over top-level columns is refused" \
		"$(lvl_refusal "SELECT * FROM pgcolumnar.read_parquet('$LVL_FLAT', match_by => 'position') AS t(id int, c lvl_ii);")" \
		"refused: not inside one struct"
	# The deep leaf first. The composite stands for s, the group holding both
	# leaves, not for inner, the first leaf's parent.
	lvl_run "CREATE TYPE lvl_ba AS (b int, a int);"
	check "a composite finds its struct when the deep leaf comes first" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(s::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_MIR', match_by => 'position') AS t(id int, s lvl_ba);")" \
		'0:(2,1) 1:(,3) 2:NULL 3:(4,)'
	# One field. The composite stands for s, the field's parent, so a NULL a
	# is (), not NULL. Over a top-level column it stands for no struct.
	lvl_run "CREATE TYPE lvl_one AS (a int);"
	check "a one-field composite is NULL only when its struct is" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(s::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_ONE', match_by => 'position') AS t(id int, s lvl_one, a1 int);")" \
		'0:() 1:NULL 2:(7)'
	check "a one-field composite over a top-level column is refused" \
		"$(lvl_refusal "SELECT * FROM pgcolumnar.read_parquet('$LVL_ONE', match_by => 'position') AS t(id int, s lvl_one, c lvl_one);")" \
		"refused: not inside one struct"
	# A list is NULL when the list or any parent struct is NULL, not only at
	# the list's own level.
	check "a list two structs deep is NULL under a NULL outer struct" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(l::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_DEEP', match_by => 'position') AS t(id int, l int[]);")" \
		'0:NULL 1:NULL 2:NULL 3:{} 4:{1,NULL}'
	# A composite over inner, one level down. It is NULL when inner or o is.
	check "a composite over a nested struct is NULL only when that struct is" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(x::text, 'NULL') || ':' || coalesce(c::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_NEST', match_by => 'position') AS t(id int, x int, c lvl_ab);")" \
		'0:NULL:NULL 1:1:NULL 2:2:(,) 3:3:(5,q)'
	lvl_run "CREATE TYPE lvl_lt AS (a bigint, b text);"
	check "a composite over a struct inside a struct reads like pyarrow" \
		"$(lvl_q "SELECT string_agg(coalesce(c::text, 'NULL'), ' ' ORDER BY n)
		      FROM pgcolumnar.read_parquet('$LVL_SOS', match_by => 'position') AS t(c lvl_lt, n int);")" \
		'(1,x) (2,y)'
	# A composite over q, three structs down. It is NULL when q, p or o is,
	# so every def below q's own def 3 is a NULL row, not only 0 and 2.
	check "a composite three structs deep is NULL under every NULL parent" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(c::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_DEEP3', match_by => 'position') AS t(id int, c lvl_ii);")" \
		'0:NULL 1:NULL 2:NULL 3:(,) 4:(1,2)'
	# Leaves from two top-level structs, or from a struct and a top-level
	# column, sit in no one struct. Both must be refused, not only a composite
	# whose first leaf is top-level.
	check "a composite over two top-level structs is refused" \
		"$(lvl_refusal "SELECT * FROM pgcolumnar.read_parquet('$LVL_TWO', match_by => 'position') AS t(id int, c lvl_ii, b int);")" \
		"refused: not inside one struct"
	check "a composite over a struct and a top-level column is refused" \
		"$(lvl_refusal "SELECT * FROM pgcolumnar.read_parquet('$LVL_TWO', match_by => 'position') AS t(id int, a int, c lvl_ii);")" \
		"refused: not inside one struct"
	# inner is REQUIRED, but o is not. A NULL o makes inner NULL, as it makes x.
	check "a REQUIRED struct is NULL under a NULL parent" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(x::text, 'NULL') || ':' || coalesce(c::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_REQIN', match_by => 'position') AS t(id int, x int, c lvl_ab);")" \
		'0:NULL:NULL 1:1:(,) 2:2:(5,q)'
	# x binds s.a and the composite binds s.b alone. It still stands for s.
	lvl_run "CREATE TYPE lvl_b AS (b int);"
	check "a composite over part of a struct is NULL only when that struct is" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(x::text, 'NULL') || ':' || coalesce(c::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_PART', match_by => 'position') AS t(id int, x int, c lvl_b);")" \
		'0:1:(2) 1:NULL:NULL 2:3:()'
	# The composite binds s.a alone and y binds s.b after it. The next leaf is
	# still inside s, but the composite's own leaves are, too: it stands for s.
	check "a composite over the leading part of a struct is NULL only when that struct is" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(c::text, 'NULL') || ':' || coalesce(y::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_PRE', match_by => 'position') AS t(id int, c lvl_one, y int);")" \
		'0:(1):2 1:NULL:NULL 2:():3'
	# In s struct<inner struct<b>, a>, a composite over inner.b alone stands for
	# inner, its own leaves' struct, not for s, which also holds the next leaf a.
	# A NULL inner is a NULL composite.
	check "a composite over a deep leaf stands for its own struct, not the next leaf's" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(c::text, 'NULL') || ':' || coalesce(a::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_MIR', match_by => 'position') AS t(id int, c lvl_b, a int);")" \
		'0:(2):1 1:NULL:3 2:NULL:NULL 3:(4):NULL'
	# The struct that holds both leaves is two levels above each of them, or
	# there is none. Each check reads like pyarrow only if every walk up the
	# tree runs to the end (#2146 fifth review).
	check "a composite over two structs two levels down is refused" \
		"$(lvl_refusal "SELECT * FROM pgcolumnar.read_parquet('$LVL_TDEEP', match_by => 'position') AS t(id int, c lvl_ii);")" \
		"refused: not inside one struct"
	check "a composite finds a struct two levels above both its leaves" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(c::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_FAR', match_by => 'position') AS t(id int, c lvl_ii);")" \
		'0:(1,2) 1:(,5) 2:NULL 3:(,)'
	check "a composite finds its struct when a leaf two levels down comes first" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(c::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_DFIRST', match_by => 'position') AS t(id int, c lvl_ba);")" \
		'0:(2,1) 1:(,3) 2:NULL 3:(,)'
	check "a composite finds its struct when a leaf two levels down comes last" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(c::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_DLAST', match_by => 'position') AS t(id int, c lvl_ii);")" \
		'0:(1,2) 1:(3,) 2:NULL 3:(,)'
	# The first leaf is top-level (id) and the last is inside s, so the walk
	# from the first leaf starts at the root. It must stop there and refuse,
	# not step past the root (#2218).
	check "a composite over a top-level column and then a struct is refused" \
		"$(lvl_refusal "SELECT * FROM pgcolumnar.read_parquet('$LVL_ONE', match_by => 'position') AS t(c lvl_ii, a1 int);")" \
		"refused: not inside one struct"
	# A dropped attribute binds no leaf, so the struct NULL test never sees it.
	# Every live field must still mark the composite NULL, not only field 0 or
	# the last field: s struct<a, b> read through (z, a, b) with z dropped, and
	# through (a, b, z) with z dropped (#2197).
	lvl_run "CREATE TYPE lvl_dropfirst AS (z int, a int, b int);"
	lvl_run "ALTER TYPE lvl_dropfirst DROP ATTRIBUTE z;"
	check "a composite whose first attribute was dropped is NULL when its struct is" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(c::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_PART', match_by => 'position') AS t(id int, c lvl_dropfirst);")" \
		'0:(1,2) 1:NULL 2:(3,)'
	lvl_run "CREATE TYPE lvl_droplast AS (a int, b int, z int);"
	lvl_run "ALTER TYPE lvl_droplast DROP ATTRIBUTE z;"
	check "a composite whose last attribute was dropped is NULL when its struct is" \
		"$(lvl_q "SELECT string_agg(id || ':' || coalesce(c::text, 'NULL'), ' ' ORDER BY id)
		      FROM pgcolumnar.read_parquet('$LVL_PART', match_by => 'position') AS t(id int, c lvl_droplast);")" \
		'0:(1,2) 1:NULL 2:(3,)'
else
	rc=$?
	if [ "$rc" = 3 ]; then
		for _lvl_arm in "${LVL_ARMS[@]}"
		do
			check_skip "$_lvl_arm" \
				"SKIP: $_lvl_arm (pyarrow not available for the reference writer)" \
				"pyarrow not available"
		done
	else
		echo "FAIL: pyarrow definition-level file generation errored (rc=$rc)"
		PGC_FAIL=1
	fi
fi

pgc_summary
