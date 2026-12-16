#!/usr/bin/env bash
#
# pgColumnar: add_projection refuses a PostgreSQL 18+ VIRTUAL generated column
# (#2494).
#
# pgColumnar stores no column data for a virtual generated column
# (attgenerated = 'v', src/columnar_write_state.c). The rewriter expands one into
# its expression before planning, so a query on the table is right. A projection
# is read directly, though: add_projection accepted a virtual column, as a stored
# column or as the sort key, and the projection then held NULL for it in every
# row, and a virtual sort key ordered nothing. read_projection and
# reconstruct_via_projection returned those NULLs.
#
# add_projection now refuses one with 0A000 (feature_not_supported), naming the
# column, the way PostgreSQL 18 refuses an index on a virtual generated column.
# The check runs before the sort-key subset check, so a virtual sort key that is
# also missing from the column list gets 0A000, not 22023. That is what lets the
# sort-key arms below fail when only the column list is checked.
#
# Controls on every major: a STORED generated column is still accepted and its
# projection holds the computed values, including for rows written after it
# exists; and an ordinary projection on the same table still works, after the
# refusals.
#
# A declaration naming a virtual column that an earlier build recorded, carried
# by a dump, is skipped by rebuild_projections() with a WARNING, and the other
# declarations are still built. It used to raise 0A000 and build nothing for any
# table. drop_projection then removes the skipped declaration, which has no
# storage behind it; it used to refuse with 42704.
#
# The repair after a rewrite and the crash reset of an unlogged table build a
# projection straight from its declaration, without add_projection (#2503).
# Both built the stale one, with NULL for the virtual column. Each now skips it
# with rebuild_projections()'s WARNING, and still builds the good declaration on
# the same table. The crash arm stops this suite's server with -m immediate.
#
# On PostgreSQL 15 to 17 there are no virtual generated columns, so every
# virtual arm is recorded as a SKIP under its own name.
#
# The pytest twin is test/pytest/test_projection_virtual_generated.py, with the
# same check names.
#
# Usage:  test/projection_virtual_generated.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg18/bin/pg_config}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null

# The SQLSTATE and the primary message of one statement, as "STATE|message";
# "00000|" when it succeeded. Verbose, so the SQLSTATE is a typed field rather
# than inferred from the text.
attempt() {
	local out code msg
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -X -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" -Atq -v VERBOSITY=verbose -c "$1" 2>&1)"
	code="$(sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | head -1)"
	msg="$(sed -n 's/^.*ERROR:[[:space:]]*[0-9A-Z]\{5\}:[[:space:]]*//p' <<<"$out" | head -1)"
	printf '%s|%s\n' "${code:-00000}" "$msg"
}
state_of() { printf '%s\n' "${1%%|*}"; }

counted_hash() { echo "$(q "SELECT count(*) FROM ($1) _c"):$(pgc_set_hash "$1")"; }

# An immediate stop and a start, as test/unlogged.sh does it: core resets every
# unlogged table on the way up.
restart_immediate() {
	pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m immediate -w" >/dev/null 2>&1
	for _a in 1 2 3 4 5 6; do
		pgc_pg "pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1 && break
		sleep 2
	done
	for _a in $(seq 1 60); do
		[ "$(q "SELECT 1")" = "1" ] && break
		sleep 0.5
	done
}

# Every "could not rebuild projection" WARNING in verbose psql output, one
# "SQLSTATE|message" line each.
rebuild_warnings() {
	sed -n 's/^WARNING:[[:space:]]*\([0-9A-Z]\{5\}\):[[:space:]]*\(could not rebuild projection.*\)/\1|\2/p' <<<"$1"
}

# Readings for a path that builds projections from their declarations, taken
# after the statement that ran it (#2503). Each path's checks below are written
# out with literal names, so the twin's names can be matched one for one.
#   stale_stays T STALE   -> "declarations/projections" named STALE on T
#   drop_stale T STALE    -> drop_projection's SQLSTATE, then the declarations left
stale_stays() {
	q "SELECT (SELECT count(*) FROM pgcolumnar.projection_declaration
	            WHERE rel = '$1'::regclass AND name = '$2') || '/' ||
	           (SELECT count(*) FROM pgcolumnar.projection
	            WHERE storage_id = pgcolumnar.get_storage_id('$1') AND name = '$2');"
}
drop_stale() {
	echo "$(state_of "$(attempt "SELECT pgcolumnar.drop_projection('$1', '$2');")")|$(q "SELECT count(*)
		FROM pgcolumnar.projection_declaration WHERE rel = '$1'::regclass AND name = '$2';")"
}

if ! pgc_is_number "${PGC_MAJOR:-}"; then
	pgc_fail "could not read the server major, so the virtual arms cannot be gated" \
		"got [${PGC_MAJOR:-<none>}]"
	pgc_summary
fi

# One table on every major. On 18+ it also carries a virtual column, so the
# ordinary control runs on the very table the refusals were raised against.
virtual_col=""
[ "$PGC_MAJOR" -ge 18 ] && virtual_col=", v bigint GENERATED ALWAYS AS (a * 3) VIRTUAL"
psql_run "CREATE TABLE pvg (a int, k int,
	s bigint GENERATED ALWAYS AS (a * 2) STORED$virtual_col) USING pgcolumnar;
INSERT INTO pvg (a, k) SELECT g, g % 5 FROM generate_series(1, 500) g;" >/dev/null

# ---- STORED generated column control (every major) ------------------------
check "stored generated: add_projection accepts a STORED generated column" \
	"$(state_of "$(attempt "SELECT pgcolumnar.add_projection('pvg', 'ps', ARRAY['a','s'], ARRAY['s']);")")" \
	"00000"
# Rows written after the projection exists reach it through the write path, not
# the back-fill, so both halves are compared.
psql_run "INSERT INTO pvg (a, k) SELECT g, g % 5 FROM generate_series(501, 800) g;" >/dev/null
check_text "stored generated: the projection holds the computed values" \
	"$(counted_hash "SELECT r FROM pgcolumnar.read_projection('pvg', 'ps') r")" \
	"$(counted_hash "SELECT a || '|' || s AS r FROM pvg")"

# ---- VIRTUAL generated columns (PostgreSQL 18+) ----------------------------
# The names are literal in the loop header, so the skip-loop sweep
# (.github/scripts/skip-loop-arms.py) can compare them with the arms below.
if [ "$PGC_MAJOR" -lt 18 ]; then
	for name in \
		"premise: v is a virtual generated column" \
		"virtual generated: a virtual column in columns is refused (0A000)" \
		"virtual generated: the refusal names the column" \
		"virtual generated: a virtual column in columns and sort_key is refused (0A000)" \
		"virtual generated: a virtual column as the only sort key is refused (0A000)" \
		"virtual generated: a virtual column among several sort keys is refused (0A000)" \
		"virtual generated: no projection is left after the refusals" \
		"virtual generated: no declaration is left after the refusals" \
		"premise: the stale declaration and the other one are both unbuilt" \
		"premise: the sort-key-only stale declaration names v only in sort_key" \
		"stale declaration: rebuild_projections() returns normally" \
		"stale declaration: rebuild_projections() rebuilds the other declaration" \
		"stale declaration: the other table's projection is rebuilt and readable" \
		"stale declaration: the WARNING names the table and projection" \
		"stale declaration: the HINT says to drop it with drop_projection" \
		"stale declaration: the WARNING names the sort-key-only declaration" \
		"stale declaration: drop_projection removes the stale declaration" \
		"stale declaration: no declaration is left for it afterwards" \
		"stale declaration: dropping one stale declaration leaves the table's other" \
		"premise: the rewrite table has two stale declarations and a good one, none built" \
		"premise: the rewriting ALTER TABLE succeeds" \
		"rewrite: the stale declaration stays, with no projection built for it" \
		"rewrite: the WARNING names the table, projection and virtual column" \
		"rewrite: the WARNING is SQLSTATE 0A000" \
		"rewrite: the HINT says to drop it with drop_projection" \
		"rewrite: a declaration with v only in its sort key is skipped with the WARNING too" \
		"rewrite control: the good declaration is rebuilt and holds the table's rows" \
		"rewrite control: a query of v gives the heap answer" \
		"rewrite control: drop_projection removes the stale declaration" \
		"premise: before the crash the stale declaration is unbuilt and the good one built" \
		"premise: the crash reset emptied the unlogged table" \
		"premise: the first write after the crash succeeds" \
		"crash reset: the stale declaration stays, with no projection built for it" \
		"crash reset: the WARNING names the table, projection and virtual column" \
		"crash reset: the WARNING is SQLSTATE 0A000" \
		"crash reset: the HINT says to drop it with drop_projection" \
		"crash reset control: the good declaration is rebuilt and holds the table's rows" \
		"crash reset control: a query of v gives the heap answer" \
		"crash reset control: drop_projection removes the stale declaration"; do
		check_skip "$name" \
			"SKIP  $name (VIRTUAL generated columns arrived in PostgreSQL 18; this server is $PGC_MAJOR)" \
			"needs VIRTUAL generated columns, PG18+"
	done
else
	check "premise: v is a virtual generated column" \
		"$(q "SELECT attgenerated FROM pg_attribute WHERE attrelid = 'pvg'::regclass AND attname = 'v';")" \
		"v"

	r_cols="$(attempt "SELECT pgcolumnar.add_projection('pvg', 'pv_cols', ARRAY['a','v']);")"
	check "virtual generated: a virtual column in columns is refused (0A000)" \
		"$(state_of "$r_cols")" "0A000"
	check_text "virtual generated: the refusal names the column" \
		"${r_cols#*|}" \
		'cannot use virtual generated column "v" in a projection'

	check "virtual generated: a virtual column in columns and sort_key is refused (0A000)" \
		"$(state_of "$(attempt "SELECT pgcolumnar.add_projection('pvg', 'pv_both', ARRAY['a','v'], ARRAY['v']);")")" \
		"0A000"
	# The virtual column is a sort key and NOT in the column list, so only a check
	# of sort_key can give 0A000 here; without it the subset check gives 22023.
	check "virtual generated: a virtual column as the only sort key is refused (0A000)" \
		"$(state_of "$(attempt "SELECT pgcolumnar.add_projection('pvg', 'pv_sort1', ARRAY['a','k'], ARRAY['v']);")")" \
		"0A000"
	check "virtual generated: a virtual column among several sort keys is refused (0A000)" \
		"$(state_of "$(attempt "SELECT pgcolumnar.add_projection('pvg', 'pv_sort2', ARRAY['a','k'], ARRAY['k','v']);")")" \
		"0A000"

	check "virtual generated: no projection is left after the refusals" \
		"$(q "SELECT count(*) FROM pgcolumnar.projection
		      WHERE storage_id = pgcolumnar.get_storage_id('pvg') AND name LIKE 'pv\_%';")" \
		"0"
	check "virtual generated: no declaration is left after the refusals" \
		"$(q "SELECT count(*) FROM pgcolumnar.projection_declaration
		      WHERE rel = 'pvg'::regclass AND name LIKE 'pv\_%';")" \
		"0"

	# ---- a stale declaration, as a restore from a pre-fix dump leaves it -----
	# A build before #2494 recorded a declaration naming a virtual column, and
	# pg_dump carries pgcolumnar.projection_declaration (#266) but not the
	# projection's storage. After pg_restore the declaration is there and the
	# projection is not, and the documented next step is rebuild_projections(),
	# which then raised 0A000 and rebuilt nothing for ANY table. The declaration
	# rows are inserted directly here: that is exactly the state the restore
	# leaves, and this build's add_projection can no longer write the stale one.
	# pvr_bad sorts before pvr_good, so the stale ones are met first.
	#
	# pvr_bad has a second stale declaration, pv_sk, whose virtual column is
	# in sort_key only: a skip that looked only at columns would pass it on
	# to add_projection, whose 0A000 aborts the whole rebuild (#2499 review,
	# B2). pv_sk sorts before pv_stale, so it is the first declaration of
	# pvr_bad in the catalog's primary-key order and, inserted first, in
	# heap order too: a drop_projection that removed whichever declaration
	# of the table came first, not the one named, removes it (B3).
	psql_run "CREATE TABLE pvr_bad (a int, v bigint GENERATED ALWAYS AS (a * 3) VIRTUAL) USING pgcolumnar;
CREATE TABLE pvr_good (a int, k int) USING pgcolumnar;
INSERT INTO pvr_bad (a) SELECT g FROM generate_series(1, 200) g;
INSERT INTO pvr_good SELECT g, g % 7 FROM generate_series(1, 200) g;
INSERT INTO pgcolumnar.projection_declaration (rel, name, columns, sort_key) VALUES
	('pvr_bad', 'pv_sk', ARRAY['a'], ARRAY['v']),
	('pvr_bad', 'pv_stale', ARRAY['a','v'], ARRAY['a']),
	('pvr_good', 'pr_ok', ARRAY['a','k'], ARRAY['k']);" >/dev/null

	check "premise: the stale declaration and the other one are both unbuilt" \
		"$(q "SELECT (SELECT count(*) FROM pgcolumnar.projection p
		               WHERE p.name IN ('pv_stale', 'pr_ok')) || '/' ||
		              (SELECT count(*) FROM pgcolumnar.projection_declaration d
		               WHERE d.name IN ('pv_stale', 'pr_ok'));")" \
		"0/2"
	check "premise: the sort-key-only stale declaration names v only in sort_key" \
		"$(q "SELECT (SELECT count(*) FROM pgcolumnar.projection p WHERE p.name = 'pv_sk')
		             || '|' || ('v' = ANY (d.columns)) || '|' || ('v' = ANY (d.sort_key))
		        FROM pgcolumnar.projection_declaration d WHERE d.name = 'pv_sk';")" \
		"0|false|true"

	rb_out="$(env PATH="$PGC_BINDIR:$PATH" psql -X -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" -At -v VERBOSITY=verbose \
		-c "SELECT pgcolumnar.rebuild_projections();" 2>&1)"
	rb_state="$(sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\):.*/\1/p' <<<"$rb_out" | head -1)"
	rb_value="$(grep -E '^[0-9]+$' <<<"$rb_out" | head -1)"
	rb_warns="$(sed -n 's/^WARNING:[[:space:]]*[0-9A-Z]\{5\}:[[:space:]]*//p' <<<"$rb_out")"
	rb_warn="$(grep -F '"pv_stale"' <<<"$rb_warns" | head -1)"
	rb_warn_sk="$(grep -F '"pv_sk"' <<<"$rb_warns" | head -1)"
	rb_hint="$(sed -n 's/^HINT:[[:space:]]*//p' <<<"$rb_out" | grep -F "'pv_stale'" | head -1)"

	check "stale declaration: rebuild_projections() returns normally" \
		"${rb_state:-00000}" "00000"
	check "stale declaration: rebuild_projections() rebuilds the other declaration" \
		"${rb_value:-<none>}" "1"
	check_text "stale declaration: the other table's projection is rebuilt and readable" \
		"$(counted_hash "SELECT r FROM pgcolumnar.read_projection('pvr_good', 'pr_ok') r")" \
		"$(counted_hash "SELECT a || '|' || k AS r FROM pvr_good")"
	check_text "stale declaration: the WARNING names the table and projection" \
		"$rb_warn" \
		'could not rebuild projection "pv_stale" on public.pvr_bad: column "v" is a virtual generated column'
	check_text "stale declaration: the HINT says to drop it with drop_projection" \
		"$rb_hint" \
		"Drop it with pgcolumnar.drop_projection('public.pvr_bad', 'pv_stale')."
	check_text "stale declaration: the WARNING names the sort-key-only declaration" \
		"$rb_warn_sk" \
		'could not rebuild projection "pv_sk" on public.pvr_bad: column "v" is a virtual generated column'

	check "stale declaration: drop_projection removes the stale declaration" \
		"$(state_of "$(attempt "SELECT pgcolumnar.drop_projection('pvr_bad', 'pv_stale');")")" \
		"00000"
	check "stale declaration: no declaration is left for it afterwards" \
		"$(q "SELECT count(*) FROM pgcolumnar.projection_declaration WHERE name = 'pv_stale';")" \
		"0"
	check "stale declaration: dropping one stale declaration leaves the table's other" \
		"$(q "SELECT count(*) FROM pgcolumnar.projection_declaration
		      WHERE rel = 'pvr_bad'::regclass AND name = 'pv_sk';")" \
		"1"

	# ---- the same stale declaration, met by the repair after a rewrite --------
	# A rewrite re-records every declared projection under the new storage id,
	# straight from the declaration and without add_projection (#2503). It
	# materialised the stale one, with NULL for v in every row, although
	# rebuild_projections() had warned it could not. It now skips it with
	# rebuild_projections()'s WARNING, and still builds the good one. ALTER
	# COLUMN ... TYPE on k is the rewrite; v does not depend on k. pw_stale_sort
	# names v only in its sort key, which rebuild_projections() also skips. The
	# good declaration holds the STORED column s, so a skip of every generated
	# column fails its control. pvw_heap is a heap table with the same rows.
	psql_run "CREATE TABLE pvw (a int, k int, s bigint GENERATED ALWAYS AS (a * 2) STORED, v bigint GENERATED ALWAYS AS (a * 3) VIRTUAL) USING pgcolumnar;
CREATE TABLE pvw_heap (a int, k int, v bigint GENERATED ALWAYS AS (a * 3) VIRTUAL);
INSERT INTO pvw (a, k) SELECT g, g % 7 FROM generate_series(1, 200) g;
INSERT INTO pvw_heap (a, k) SELECT g, g % 7 FROM generate_series(1, 200) g;
INSERT INTO pgcolumnar.projection_declaration (rel, name, columns, sort_key) VALUES
	('pvw', 'pw_stale', ARRAY['a','v'], ARRAY['a']),
	('pvw', 'pw_stale_sort', ARRAY['a','k'], ARRAY['v']),
	('pvw', 'pw_ok', ARRAY['a','k','s'], ARRAY['k']);" >/dev/null

	check "premise: the rewrite table has two stale declarations and a good one, none built" \
		"$(q "SELECT (SELECT count(*) FROM pgcolumnar.projection p
		               WHERE p.name IN ('pw_stale', 'pw_stale_sort', 'pw_ok')) || '/' ||
		              (SELECT count(*) FROM pgcolumnar.projection_declaration d
		               WHERE d.rel = 'pvw'::regclass AND d.name IN ('pw_stale', 'pw_stale_sort', 'pw_ok'));")" \
		"0/3"

	rw_sid0="$(q "SELECT pgcolumnar.get_storage_id('pvw');")"
	rw_out="$(env PATH="$PGC_BINDIR:$PATH" psql -X -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" -At -v VERBOSITY=verbose \
		-c "ALTER TABLE pvw ALTER COLUMN k TYPE bigint;" 2>&1)"
	rw_state="$(sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\):.*/\1/p' <<<"$rw_out" | head -1)"
	# a new storage id is what makes it a rewrite, and the repair's job
	check "premise: the rewriting ALTER TABLE succeeds" \
		"${rw_state:-00000}|$(q "SELECT format_type(atttypid, atttypmod) FROM pg_attribute
		      WHERE attrelid = 'pvw'::regclass AND attname = 'k';")|$(q "SELECT CASE
		      WHEN pgcolumnar.get_storage_id('pvw') <> ${rw_sid0:-0} THEN 'rewritten' ELSE 'same storage' END;")" \
		"00000|bigint|rewritten"
	rw_warn="$(rebuild_warnings "$rw_out" | head -1)"
	check "rewrite: the stale declaration stays, with no projection built for it" \
		"$(stale_stays pvw pw_stale)" "1/0"
	check_text "rewrite: the WARNING names the table, projection and virtual column" \
		"${rw_warn#*|}" \
		'could not rebuild projection "pw_stale" on public.pvw: column "v" is a virtual generated column'
	check "rewrite: the WARNING is SQLSTATE 0A000" "${rw_warn%%|*}" "0A000"
	check_text "rewrite: the HINT says to drop it with drop_projection" \
		"$(sed -n 's/^HINT:[[:space:]]*\(Drop it with .*\)/\1/p' <<<"$rw_out" | head -1)" \
		"Drop it with pgcolumnar.drop_projection('public.pvw', 'pw_stale')."
	check_text "rewrite control: the good declaration is rebuilt and holds the table's rows" \
		"$(counted_hash "SELECT r FROM pgcolumnar.read_projection('pvw', 'pw_ok') r")" \
		"$(counted_hash "SELECT a || '|' || k || '|' || s AS r FROM pvw")"
	check_text "rewrite control: a query of v gives the heap answer" \
		"$(counted_hash "SELECT a || '|' || v AS r FROM pvw")" \
		"$(counted_hash "SELECT a || '|' || v AS r FROM pvw_heap")"
	check "rewrite control: drop_projection removes the stale declaration" \
		"$(drop_stale pvw pw_stale)" "00000|0"
	# add_projection's subset check never records a sort key outside columns, so
	# this pins only that the sort key is checked, as rebuild_projections() checks
	# it. Here alone: on the crash path materialising it raises 22023, which
	# fails the write, and the rewrite catches that in a subtransaction.
	check "rewrite: a declaration with v only in its sort key is skipped with the WARNING too" \
		"$(stale_stays pvw pw_stale_sort)/$(
			grep -qxF '0A000|could not rebuild projection "pw_stale_sort" on public.pvw: column "v" is a virtual generated column' \
				<<<"$(rebuild_warnings "$rw_out")" && echo warned || echo "not warned")" \
		"1/0/warned"

	# ---- and by the crash reset of an unlogged table ---------------------------
	# After an immediate stop an unlogged table is reset, and its first write
	# moves it to new storage and records every declared projection there,
	# again straight from the declaration (#2105, #2503). The good projection is
	# built with add_projection before the crash, as a user would have it.
	psql_run "CREATE UNLOGGED TABLE pvu (a int, k int, s bigint GENERATED ALWAYS AS (a * 2) STORED, v bigint GENERATED ALWAYS AS (a * 3) VIRTUAL) USING pgcolumnar;
CREATE TABLE pvu_heap (a int, k int, v bigint GENERATED ALWAYS AS (a * 3) VIRTUAL);
INSERT INTO pvu (a, k) SELECT g, g % 7 FROM generate_series(1, 200) g;
SELECT pgcolumnar.add_projection('pvu', 'pu_ok', ARRAY['a','k','s'], ARRAY['k']);
INSERT INTO pgcolumnar.projection_declaration (rel, name, columns, sort_key) VALUES
	('pvu', 'pu_stale', ARRAY['a','v'], ARRAY['a']);" >/dev/null

	check "premise: before the crash the stale declaration is unbuilt and the good one built" \
		"$(q "SELECT (SELECT count(*) FROM pgcolumnar.projection p
		               WHERE p.storage_id = pgcolumnar.get_storage_id('pvu') AND p.name = 'pu_stale') || '/' ||
		              (SELECT count(*) FROM pgcolumnar.projection_declaration d
		               WHERE d.rel = 'pvu'::regclass AND d.name = 'pu_stale') || '/' ||
		              (SELECT count(*) FROM pgcolumnar.projection p
		               WHERE p.storage_id = pgcolumnar.get_storage_id('pvu') AND p.name = 'pu_ok');")" \
		"0/1/1"

	restart_immediate
	check "premise: the crash reset emptied the unlogged table" \
		"$(q "SELECT count(*) FROM pvu;")" "0"

	cr_out="$(env PATH="$PGC_BINDIR:$PATH" psql -X -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" -At -v VERBOSITY=verbose \
		-c "INSERT INTO pvu (a, k) SELECT g, g % 7 FROM generate_series(1, 150) g;" 2>&1)"
	psql_run "INSERT INTO pvu_heap (a, k) SELECT g, g % 7 FROM generate_series(1, 150) g;" >/dev/null
	cr_state="$(sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\):.*/\1/p' <<<"$cr_out" | head -1)"
	check "premise: the first write after the crash succeeds" "${cr_state:-00000}" "00000"
	cr_warn="$(rebuild_warnings "$cr_out" | head -1)"
	check "crash reset: the stale declaration stays, with no projection built for it" \
		"$(stale_stays pvu pu_stale)" "1/0"
	check_text "crash reset: the WARNING names the table, projection and virtual column" \
		"${cr_warn#*|}" \
		'could not rebuild projection "pu_stale" on public.pvu: column "v" is a virtual generated column'
	check "crash reset: the WARNING is SQLSTATE 0A000" "${cr_warn%%|*}" "0A000"
	check_text "crash reset: the HINT says to drop it with drop_projection" \
		"$(sed -n 's/^HINT:[[:space:]]*\(Drop it with .*\)/\1/p' <<<"$cr_out" | head -1)" \
		"Drop it with pgcolumnar.drop_projection('public.pvu', 'pu_stale')."
	check_text "crash reset control: the good declaration is rebuilt and holds the table's rows" \
		"$(counted_hash "SELECT r FROM pgcolumnar.read_projection('pvu', 'pu_ok') r")" \
		"$(counted_hash "SELECT a || '|' || k || '|' || s AS r FROM pvu")"
	check_text "crash reset control: a query of v gives the heap answer" \
		"$(counted_hash "SELECT a || '|' || v AS r FROM pvu")" \
		"$(counted_hash "SELECT a || '|' || v AS r FROM pvu_heap")"
	check "crash reset control: drop_projection removes the stale declaration" \
		"$(drop_stale pvu pu_stale)" "00000|0"
fi

# ---- ordinary projection on the same table (every major) -------------------
# After the refusals on 18+, so a refusal that left the table in a bad state
# shows here too.
check "ordinary projection: add_projection accepts plain columns" \
	"$(state_of "$(attempt "SELECT pgcolumnar.add_projection('pvg', 'po', ARRAY['a','k'], ARRAY['k']);")")" \
	"00000"
psql_run "INSERT INTO pvg (a, k) SELECT g, g % 5 FROM generate_series(801, 900) g;" >/dev/null
check_text "ordinary projection: the projection holds the table's values" \
	"$(counted_hash "SELECT r FROM pgcolumnar.read_projection('pvg', 'po') r")" \
	"$(counted_hash "SELECT a || '|' || k AS r FROM pvg")"

pgc_summary
