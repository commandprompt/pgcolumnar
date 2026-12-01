#!/usr/bin/env bash
#
# pgColumnar #2093: every ```sql block in docs/how-to.md, docs/user-guide.md and
# docs/sql-reference.md runs as written, or says what outside resource it needs.
#
# WHY. A reader copies an example into psql. When it fails, the reader cannot
# tell whether the extension or the page is wrong. #2093 listed eight examples
# that failed on a fresh database, and #2159 fixed those eight with a check for
# each. Nothing ran the other blocks, so the next drift would go unseen. This
# suite runs all of them.
#
# HOW A PAGE RUNS. Each page gets a fresh database with the extension created.
# Its blocks run in page order, each in its own psql session, so a later block
# sees what an earlier one made, as a reader's session would. A block is judged
# by psql's exit status, through psql_block in lib.sh (selftest part 650), so a
# block that crashes the backend fails too.
#
# A PAGE STATES WHAT A BLOCK NEEDS with an HTML comment on the line above its
# fence. A reader of the rendered page does not see it; a writer editing the
# block does.
#
#   <!-- doc-run: needs: an Iceberg REST catalog -->
#       The block needs something a fresh database does not have: an object
#       store, a catalog, another extension, a role. It is not run.
#
#   <!-- doc-run: needs: PostgreSQL 18 or later -->
#       The one need a server can answer: the block runs on 18 and later, and
#       not before.
#
#   <!-- doc-run: fixture
#   CREATE TABLE h (a int, b int) USING pgcolumnar;
#   -->
#       The SQL runs first, then the block. It makes the tables and files the
#       block reads and the page does not create.
#
# Any other `doc-run:` comment, or one that is not directly above a sql fence,
# is refused, so a misspelt marker does not hide a block.
#
# PATHS. A block's '/data/ and '/tmp/ paths are moved into a directory of this
# run's own that the server can write, one per page. Nothing else in a block is
# changed.
#
# The pytest twin is test/pytest/test_docs_sql_blocks.py, with the same check
# names. It reads the pages with its own reader and runs the blocks through
# psycopg.
#
# Usage:  test/docs_sql_blocks.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

# parallel_copy prepares one transaction per worker. The pages ask for at least
# the worker count, and their largest is 4.
export PGC_EXTRA_CONF=$'max_prepared_transactions=4'
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

DOCS="$PGC_SRCDIR/docs"
DR_ROOT="$PGC_WORKDIR/doc_run"
mkdir -p "$DR_ROOT"

# doc_blocks PAGE DIR: split PAGE's sql fences into DIR, one set of files per
# block K: K.line (the fence's line), K.kind (run, needs, fixture or bad), K.sql
# (the body, the fence's indent taken off) and K.fix (a fixture's SQL). Writes
# DIR/count (the number of sql fences) and DIR/orphans (a doc-run comment that is
# not directly above a sql fence, one line each).
doc_blocks() {
	awk -v out="$2" '
	function trim(s) { gsub(/^[[:space:]]+|[[:space:]]+$/, "", s); return s }
	inblk {
		if ($0 ~ /^[[:space:]]*```[[:space:]]*$/) { inblk = 0; close(f); lastnb = NR; next }
		if (!issql) next
		l = $0; k = 0
		while (k < ind && substr(l, 1, 1) ~ /[[:space:]]/) { l = substr(l, 2); k++ }
		print l > f; next
	}
	incom {
		ctext = ctext "\n" $0
		if (index($0, "-->")) { incom = 0; cend = NR }
		lastnb = NR; next
	}
	/^[[:space:]]*<!--/ {
		ctext = $0; cstart = NR
		if ($0 ~ /<!--[[:space:]]*doc-run:/) starts[NR] = 1
		if (index($0, "-->")) cend = NR; else incom = 1
		lastnb = NR; next
	}
	/^[[:space:]]*```/ {
		ind = index($0, "```") - 1
		info = tolower(trim(substr($0, ind + 4)))
		inblk = 1; issql = (info == "sql")
		if (!issql) next
		n++; f = out "/" n ".sql"; printf "" > f
		print NR > (out "/" n ".line"); close(out "/" n ".line")
		kind = "run"
		if (cend && cend == lastnb && ctext ~ /<!--[[:space:]]*doc-run:/) {
			used[cstart] = 1
			m = ctext; sub(/^[[:space:]]*<!--[[:space:]]*doc-run:/, "", m); sub(/-->[[:space:]]*$/, "", m)
			if (m ~ /^[[:space:]]*needs:/) {
				sub(/^[[:space:]]*needs:/, "", m)
				kind = (trim(m) != "") ? "needs" : "bad"
				if (kind == "needs") { print trim(m) > (out "/" n ".need"); close(out "/" n ".need") }
			} else if (m ~ /^[[:space:]]*fixture[[:space:]]/) {
				sub(/^[[:space:]]*fixture/, "", m)
				kind = (trim(m) != "") ? "fixture" : "bad"
				if (kind == "fixture") { print m > (out "/" n ".fix"); close(out "/" n ".fix") }
			} else kind = "bad"
		}
		print kind > (out "/" n ".kind"); close(out "/" n ".kind")
		next
	}
	NF { lastnb = NR }
	END {
		print n + 0 > (out "/count")
		# a doc-run comment start that no sql fence took
		o = out "/orphans"; printf "" > o
		for (s in starts) if (!(s in used)) print s > o
		close(o)
	}' "$DOCS/$1"
}

# doc_markers PAGE -> "none", or each refused marker as "PAGE:LINE: why"
doc_markers() {
	local page="$1" dir="$DR_ROOT/${1%.md}.blocks" k acc=""
	for k in $(seq 1 "$(cat "$dir/count")"); do
		[ "$(cat "$dir/$k.kind")" = bad ] && acc="$acc${acc:+ }$page:$(cat "$dir/$k.line"): a doc-run comment that is neither needs: WHAT nor fixture SQL"
	done
	for k in $(sort -n "$dir/orphans"); do
		acc="$acc${acc:+ }$page:$k: a doc-run comment not directly above a sql fence"
	done
	echo "${acc:-none}"
}

# doc_run PAGE -> "none", or each block that failed as "PAGE:LINE: psql rc=N: error"
doc_run() {
	local page="$1" dir="$DR_ROOT/${1%.md}.blocks" data="$DR_ROOT/${1%.md}.data"
	local db="doc_${1%.md}" k kind line v sql need acc=""
	db="${db//-/_}"
	mkdir -p "$data"; chmod 777 "$data"
	if [ "$(id -u)" = "0" ]; then chown postgres "$data"; fi
	psql_admin "DROP DATABASE IF EXISTS $db;" >/dev/null 2>&1
	psql_admin "CREATE DATABASE $db;" >/dev/null
	PGC_DB="$db" psql_run "CREATE EXTENSION pgcolumnar;"
	for k in $(seq 1 "$(cat "$dir/count")"); do
		kind="$(cat "$dir/$k.kind")"; line="$(cat "$dir/$k.line")"
		if [ "$kind" = needs ]; then
			# A need of a server version is met or not by this server.
			need="$(cat "$dir/$k.need")"
			[[ "$need" =~ ^PostgreSQL\ ([0-9]+)\ or\ later$ ]] && [ "$DR_MAJOR" -ge "${BASH_REMATCH[1]}" ] || continue
		fi
		if [ "$kind" = fixture ]; then
			sql="$(sed -E "s#'/(data|tmp)/#'$data/#g" "$dir/$k.fix")"
			v="$(PGC_DB="$db" psql_block "$sql")"
			if [ "$v" != ok ]; then acc="$acc${acc:+ | }$page:$line: fixture: $v"; continue; fi
		fi
		sql="$(sed -E "s#'/(data|tmp)/#'$data/#g" "$dir/$k.sql")"
		v="$(PGC_DB="$db" psql_block "$sql")"
		[ "$v" = ok ] || acc="$acc${acc:+ | }$page:$line: $v"
	done
	echo "${acc:-none}"
}

# The server's major, for a block that needs a later one.
DR_MAJOR="$(q "SELECT current_setting('server_version_num')::int / 10000")"
check "premise: the server reports its major" "$([ -n "$DR_MAJOR" ] && [ "$DR_MAJOR" -ge 13 ] && echo yes || echo "no ($DR_MAJOR)")" "yes"

for _p in how-to.md user-guide.md sql-reference.md; do
	mkdir -p "$DR_ROOT/${_p%.md}.blocks"
	doc_blocks "$_p" "$DR_ROOT/${_p%.md}.blocks"
done

# The reader must see every sql fence, or a block it misses is a block nobody
# runs. The count to match is grep's, over the same rule: a fence at any indent
# whose info string is sql in any case.
fences() { grep -cE '^[[:space:]]*```[Ss][Qq][Ll][[:space:]]*$' "$DOCS/$1"; }
check "premise: the runner reads every sql fence of how-to.md" \
	"$(cat "$DR_ROOT/how-to.blocks/count")" "$(fences how-to.md)"
check "premise: the runner reads every sql fence of user-guide.md" \
	"$(cat "$DR_ROOT/user-guide.blocks/count")" "$(fences user-guide.md)"
check "premise: the runner reads every sql fence of sql-reference.md" \
	"$(cat "$DR_ROOT/sql-reference.blocks/count")" "$(fences sql-reference.md)"

check "every doc-run marker in how-to.md is needs or fixture, directly above a sql fence" \
	"$(doc_markers how-to.md)" "none"
check "every doc-run marker in user-guide.md is needs or fixture, directly above a sql fence" \
	"$(doc_markers user-guide.md)" "none"
check "every doc-run marker in sql-reference.md is needs or fixture, directly above a sql fence" \
	"$(doc_markers sql-reference.md)" "none"

check "every sql block in how-to.md runs as written, or names what it needs" \
	"$(doc_run how-to.md)" "none"
check "every sql block in user-guide.md runs as written, or names what it needs" \
	"$(doc_run user-guide.md)" "none"
check "every sql block in sql-reference.md runs as written, or names what it needs" \
	"$(doc_run sql-reference.md)" "none"

# The how-to and the SQL reference run ALTER SYSTEM. This cluster is about to go,
# but put back what the pages set rather than leave it.
for _n in $(q "SELECT name FROM pg_file_settings WHERE sourcefile LIKE '%/postgresql.auto.conf'"); do
	psql_run "ALTER SYSTEM RESET \"$_n\";"
done
psql_run "SELECT pg_reload_conf();" >/dev/null

pgc_summary
