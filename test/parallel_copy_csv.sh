#!/usr/bin/env bash
#
# pgColumnar #2110: pgcolumnar.parallel_copy reads CSV and takes COPY's options.
#
# THE DEFECT. parallel_copy read COPY text format only and had no options, so a
# CSV file that COPY FROM ... (FORMAT csv) loads failed on its first row, and a
# file with a header line could not be loaded at all.
#
# THE HARD PART IS THE SPLIT. Each worker runs core COPY over a byte range of the
# file, so the options themselves pass straight through. The cut between two
# ranges must fall between two records, and in CSV a quoted field can hold a raw
# newline, so "the first newline after the even split point" can be inside a
# record. The fixture here is built so that the text splitter's cut points
# (pgcolumnar.file_split_offsets, unchanged) DO fall inside quoted fields, and
# the premise below proves it: COPY refuses each prefix the text splitter would
# cut as an unterminated quoted field. The fix scans the file once from byte 0
# with COPY's own quote and escape rules, so every cut is a record boundary.
#
# THE ORACLE IS CORE COPY. Every load is compared with the same file loaded by
# COPY FROM with the same options into a heap table, row for row (an md5 over the
# sorted row texts, where NULL and the empty string differ). Errors are compared
# by SQLSTATE with the error COPY raises for the same file and options.
#
# THE HEADER. Only the first range can hold the header line, and only its worker
# skips it. A header skipped by every worker drops the first row of every later
# range; a header skipped by none loads it as data. Both are checked with 4
# workers, and the 1-worker load is checked too.
#
# A PRIVATE UTF8 DATABASE. The SJIS arm needs a database that is not SQL_ASCII,
# because only then does COPY convert the file and the split step over whole
# characters (#2188). The suite creates its own database with ENCODING 'UTF8'
# and runs every check in it.
#
# The pytest twin is test/pytest/test_parallel_copy_csv.py, with the same check
# names.
#
# Usage:  test/parallel_copy_csv.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
export PGC_EXTRA_CONF=$'max_prepared_transactions=8'
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

psql_admin "CREATE DATABASE pcsv ENCODING 'UTF8' LOCALE 'C' TEMPLATE template0;" >/dev/null
PGC_DB=pcsv
psql_run "CREATE EXTENSION pgcolumnar;" >/dev/null

DATADIR="$PGC_WORKDIR/pcsv"
mkdir -p "$DATADIR"; chmod 777 "$DATADIR"
if [ "$(id -u)" = "0" ]; then chown postgres "$DATADIR"; fi

ROWS=2000
CROWS=3000   # the custom file's own row count: its cut points fall inside quotes too
W=4

# the SQLSTATE a statement raised, or "noerror (output)"
sqlstate_of() {
	local out s
	out="$(env PGOPTIONS='-c statement_timeout=60s' PATH="$PGC_BINDIR:$PATH" psql \
		-h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA 2>&1 <<SQLEOF
\\set VERBOSITY sqlstate
$1;
SQLEOF
)"
	s="$(printf '%s\n' "$out" | sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\).*/\1/p' | head -1)"
	echo "${s:-noerror ($out)}"
}

# mk NAME COLUMNS: a heap table hNAME and a columnar table cNAME with those columns
mk() {
	psql_run "DROP TABLE IF EXISTS h$1, c$1;
	          CREATE TABLE h$1 ($2);
	          CREATE TABLE c$1 ($2) USING pgcolumnar;" >/dev/null
}
COLS="id int, a text, b text, v float8"

# cuts_inside FILE OPTS: how many of the text splitter's interior cut points for
# W ranges fall inside a quoted field. COPY with OPTS is given the bytes before
# each cut, and refuses them as an unterminated quoted field (22P04) exactly when
# the cut is inside one.
cuts_inside() {
	local f="$1" opts="$2" n=0 o i=0 p
	psql_run "DROP TABLE IF EXISTS cut_probe; CREATE TABLE cut_probe ($COLS);" >/dev/null
	for o in $(q "SELECT array_to_string(pgcolumnar.file_split_offsets('$f', $W), ' ')"); do
		i=$((i + 1))
		[ "$i" = 1 ] && continue
		[ "$i" = $((W + 1)) ] && continue
		p="$DATADIR/prefix_$i"
		head -c "$o" "$f" > "$p"
		chmod 644 "$p"
		case "$(sqlstate_of "COPY cut_probe FROM '$p' WITH ($opts)")" in
			22P04) n=$((n + 1)) ;;
		esac
	done
	echo "$n"
}

# The main fixture. Field a holds several lines, each with a comma and a quote,
# so most of the file's bytes are inside quoted fields. Field b is NULL, the
# empty string, or a value, which COPY writes as nothing, "" and the value.
SRC="SELECT g AS id, repeat('line, \"q\" ' || g || E'\\n', 3 + g % 7) AS a,
            CASE g % 5 WHEN 0 THEN NULL WHEN 1 THEN '' ELSE 'b' || g END AS b,
            g * 1.5 AS v
       FROM generate_series(1, $ROWS) g"
F_CSV="$DATADIR/main.csv"
F_HDR="$DATADIR/header.csv"
psql_run "COPY ($SRC) TO '$F_CSV' WITH (FORMAT csv)" >/dev/null
psql_run "COPY ($SRC) TO '$F_HDR' WITH (FORMAT csv, HEADER true)" >/dev/null

# ---- quoted newlines, delimiters and quotes, with naive cuts inside quotes ----
mk 1 "$COLS"
psql_run "COPY h1 FROM '$F_CSV' WITH (FORMAT csv)" >/dev/null
check_num "premise: the CSV fixture has quoted fields holding newlines, delimiters and quotes" \
	"$(q "SELECT count(*) FROM h1 WHERE a LIKE E'%\\n%' AND a LIKE '%,%' AND a LIKE '%\"%'")" "$ROWS"
check_num "premise: each of the text splitter's 3 cut points falls inside a quoted CSV field" \
	"$(cuts_inside "$F_CSV" "FORMAT csv")" 3
r1="$(q "SELECT pgcolumnar.parallel_copy('c1', '$F_CSV', $W, format => 'csv')")"
check_text "a CSV with quoted newlines loads with 4 workers, row for row as COPY loads it (#2110)" \
	"$(pgc_set_hash "SELECT * FROM c1")" "$(pgc_set_hash "SELECT * FROM h1")"
check_num "and returns COPY's row count" "$r1" "$(q "SELECT count(*) FROM h1")"
check_num "and its 4 workers each loaded a range" \
	"$(q "SELECT count(DISTINCT stripeid) FROM pgcolumnar.stats('c1'::regclass)")" 4

# ---- NULL and the empty string ----------------------------------------------
check "premise: the fixture holds both NULL and empty strings" \
	"$(q "SELECT (count(*) FILTER (WHERE b IS NULL) > 0)::int || '/' ||
	             (count(*) FILTER (WHERE b = '') > 0)::int FROM h1")" "1/1"
nulls() { q "SELECT count(*) FILTER (WHERE b IS NULL) || '/' || count(*) FILTER (WHERE b = '') FROM $1"; }
check_text "NULL and empty strings load as COPY loads them" "$(nulls c1)" "$(nulls h1)"

mk fnn "$COLS"
psql_run "COPY hfnn FROM '$F_CSV' WITH (FORMAT csv, FORCE_NOT_NULL (b))" >/dev/null
q "SELECT pgcolumnar.parallel_copy('cfnn', '$F_CSV', $W, format => 'csv', force_not_null => '{b}')" >/dev/null
check_text "force_not_null loads as COPY loads it, with 4 workers" \
	"$(pgc_set_hash "SELECT * FROM cfnn")" "$(pgc_set_hash "SELECT * FROM hfnn")"
mk fn "$COLS"
psql_run "COPY hfn FROM '$F_CSV' WITH (FORMAT csv, FORCE_NULL (b))" >/dev/null
q "SELECT pgcolumnar.parallel_copy('cfn', '$F_CSV', $W, format => 'csv', force_null => '{b}')" >/dev/null
check_text "force_null loads as COPY loads it, with 4 workers" \
	"$(pgc_set_hash "SELECT * FROM cfn")" "$(pgc_set_hash "SELECT * FROM hfn")"

# ---- the header line ---------------------------------------------------------
mk hdr "$COLS"
psql_run "COPY hhdr FROM '$F_HDR' WITH (FORMAT csv, HEADER true)" >/dev/null
psql_run "CREATE TABLE chdr4 ($COLS) USING pgcolumnar" >/dev/null
q "SELECT pgcolumnar.parallel_copy('chdr', '$F_HDR', 1, format => 'csv', header => true)" >/dev/null
r4="$(q "SELECT pgcolumnar.parallel_copy('chdr4', '$F_HDR', $W, format => 'csv', header => true)")"
check_text "a header line is skipped with 1 worker, as COPY skips it" \
	"$(pgc_set_hash "SELECT * FROM chdr")" "$(pgc_set_hash "SELECT * FROM hhdr")"
check_text "a header line is skipped once with 4 workers, as COPY skips it" \
	"$(pgc_set_hash "SELECT * FROM chdr4")" "$(pgc_set_hash "SELECT * FROM hhdr")"
check_num "and the 4-worker header load returns COPY's row count" "$r4" "$(q "SELECT count(*) FROM hhdr")"
psql_run "CREATE TABLE chdrm ($COLS) USING pgcolumnar" >/dev/null
q "SELECT pgcolumnar.parallel_copy('chdrm', '$F_HDR', $W, format => 'csv', header => 'match')" >/dev/null
check_text "header => 'match' loads a file whose header names the columns, with 4 workers" \
	"$(pgc_set_hash "SELECT * FROM chdrm")" "$(pgc_set_hash "SELECT * FROM hhdr")"
mk mm "id int, x text, b text, v float8"
check_text "header => 'match' refuses a header that does not name the columns, with COPY's SQLSTATE" \
	"$(sqlstate_of "SELECT pgcolumnar.parallel_copy('cmm', '$F_HDR', $W, format => 'csv', header => 'match')")" \
	"$(sqlstate_of "COPY hmm FROM '$F_HDR' WITH (FORMAT csv, HEADER match)")"

# ---- custom delimiter, quote, escape and NULL --------------------------------
# Field a holds the quote character, the escape character and newlines. COPY
# writes a quote inside a quoted field as \' here, so a split that ignored the
# escape would take \' for the end of the field.
F_CUS="$DATADIR/custom.csv"
CUS_OPTS="FORMAT csv, DELIMITER '|', QUOTE '''', ESCAPE '\\', NULL 'NUL'"
psql_run "COPY (SELECT g AS id, repeat('it''s | a\\b ' || g || E'\\n', 3 + g % 5) AS a,
                       CASE g % 4 WHEN 0 THEN NULL WHEN 1 THEN '' ELSE 'NUL' END AS b,
                       g / 4.0 AS v
                  FROM generate_series(1, $CROWS) g)
          TO '$F_CUS' WITH ($CUS_OPTS)" >/dev/null
mk cus "$COLS"
psql_run "COPY hcus FROM '$F_CUS' WITH ($CUS_OPTS)" >/dev/null
check_num "premise: each of the text splitter's 3 cut points falls inside a quoted field of the custom file" \
	"$(cuts_inside "$F_CUS" "$CUS_OPTS")" 3
q "SELECT pgcolumnar.parallel_copy('ccus', '$F_CUS', $W, format => 'csv', delimiter => '|',
                                   quote => '''', escape => '\\', null_string => 'NUL')" >/dev/null
check_text "custom delimiter, quote, escape and NULL load with 4 workers, row for row as COPY loads them" \
	"$(pgc_set_hash "SELECT * FROM ccus")" "$(pgc_set_hash "SELECT * FROM hcus")"

# ---- text format with a header, a delimiter and a NULL string ---------------
F_TXT="$DATADIR/text.txt"
TXT_OPTS="FORMAT text, HEADER true, DELIMITER ',', NULL 'none'"
psql_run "COPY (SELECT g AS id, 'x, ' || g || E'\\n\\\\' AS a,
                       CASE WHEN g % 3 = 0 THEN NULL ELSE '' END AS b, g AS v
                  FROM generate_series(1, $ROWS) g)
          TO '$F_TXT' WITH ($TXT_OPTS)" >/dev/null
mk txt "$COLS"
psql_run "COPY htxt FROM '$F_TXT' WITH ($TXT_OPTS)" >/dev/null
q "SELECT pgcolumnar.parallel_copy('ctxt', '$F_TXT', $W, header => true, delimiter => ',',
                                   null_string => 'none')" >/dev/null
check_text "text format with a header line, a custom delimiter and NULL loads with 4 workers as COPY loads it" \
	"$(pgc_set_hash "SELECT * FROM ctxt")" "$(pgc_set_hash "SELECT * FROM htxt")"

# ---- the file's newline style comes from the first unquoted line end ---------
# The first record holds a quoted carriage return. Read as text, the file's first
# line end would be that CR, and the later ranges would be held to CR line ends.
F_CR="$DATADIR/cr.csv"
psql_run "COPY (SELECT g AS id, CASE WHEN g = 1 THEN E'x\\ry' ELSE repeat(E'l\\n', 3) || g END AS a,
                       'b' AS b, g AS v
                  FROM generate_series(1, $ROWS) g)
          TO '$F_CR' WITH (FORMAT csv)" >/dev/null
check_num "premise: a quoted carriage return comes before the CSV file's first line end" \
	"$(q "SELECT (position('\\x0d'::bytea IN pg_read_binary_file('$F_CR'))
	            < position('\\x0a'::bytea IN pg_read_binary_file('$F_CR')))::int")" 1
mk cr "$COLS"
psql_run "COPY hcr FROM '$F_CR' WITH (FORMAT csv)" >/dev/null
q "SELECT pgcolumnar.parallel_copy('ccr', '$F_CR', $W, format => 'csv')" >/dev/null
check_text "a CSV whose first record holds a quoted carriage return loads with 4 workers as COPY loads it" \
	"$(pgc_set_hash "SELECT * FROM ccr")" "$(pgc_set_hash "SELECT * FROM hcr")"

# ---- the file's encoding -----------------------------------------------------
F_L1="$DATADIR/latin1.csv"
psql_run "COPY (SELECT g AS id, repeat('café ' || g || E'\\n', 2) AS a, 'é' AS b, g AS v
                  FROM generate_series(1, $ROWS) g)
          TO '$F_L1' WITH (FORMAT csv, ENCODING 'LATIN1')" >/dev/null
mk l1 "$COLS"
psql_run "COPY hl1 FROM '$F_L1' WITH (FORMAT csv, ENCODING 'LATIN1')" >/dev/null
q "SELECT pgcolumnar.parallel_copy('cl1', '$F_L1', $W, format => 'csv', encoding => 'LATIN1')" >/dev/null
check_text "encoding => 'LATIN1' reads the file as COPY's ENCODING does, with 4 workers" \
	"$(pgc_set_hash "SELECT * FROM cl1")" "$(pgc_set_hash "SELECT * FROM hl1")"

# In SJIS the second byte of a character can be 0x5C, the escape character here.
# The split must step over whole characters, as COPY does after it converts. Each
# field a ends with 表 (95 5C), right before its closing quote, so a split that
# took that 0x5C for the escape would take the closing quote for an escaped one.
F_SJ="$DATADIR/sjis.csv"
SJ_OPTS="FORMAT csv, ESCAPE '\\', ENCODING 'SJIS'"
psql_run "COPY (SELECT g AS id, repeat('ソ表' || E'\\n\"' || g || '\"', 2 + g % 3) || '表' AS a,
                       '表' AS b, g AS v
                  FROM generate_series(1, $ROWS) g)
          TO '$F_SJ' WITH ($SJ_OPTS)" >/dev/null
check_num "premise: in the SJIS file a character whose second byte is 0x5C comes right before a closing quote" \
	"$(q "SELECT (position('\\x955c222c'::bytea IN pg_read_binary_file('$F_SJ')) > 0)::int")" 1
mk sj "$COLS"
psql_run "COPY hsj FROM '$F_SJ' WITH ($SJ_OPTS)" >/dev/null
q "SELECT pgcolumnar.parallel_copy('csj', '$F_SJ', $W, format => 'csv', escape => '\\',
                                   encoding => 'SJIS')" >/dev/null
check_text "an SJIS CSV whose characters end in 0x5C loads with ESCAPE and 4 workers, as COPY loads it" \
	"$(pgc_set_hash "SELECT * FROM csj")" "$(pgc_set_hash "SELECT * FROM hsj")"

# ---- a malformed file: an unterminated quote ---------------------------------
# The quote opens in the last record and never closes, so the ranges before it
# load and prepare, and the whole load must still roll back.
F_BAD="$DATADIR/bad.csv"
{ cat "$F_CSV"; printf '%s\n' '2001,"never closed,x,1'; } > "$F_BAD"
chmod 644 "$F_BAD"
mk bad "$COLS"
bad_copy="$(sqlstate_of "COPY hbad FROM '$F_BAD' WITH (FORMAT csv)")"
check "premise: COPY refuses the file with the unterminated quote with 22P04" "$bad_copy" 22P04
check "an unterminated quote is refused with COPY's SQLSTATE" \
	"$(sqlstate_of "SELECT pgcolumnar.parallel_copy('cbad', '$F_BAD', $W, format => 'csv')")" "$bad_copy"
check_num "and the refused load is atomic: 0 rows" "$(q "SELECT count(*) FROM cbad")" 0
check_num "and leaves no prepared transaction" "$(q "SELECT count(*) FROM pg_prepared_xacts")" 0

# ---- dedup with CSV ----------------------------------------------------------
psql_run "CREATE TABLE cdd ($COLS) USING pgcolumnar" >/dev/null
d1="$(q "SELECT pgcolumnar.parallel_copy('cdd', '$F_CSV', $W, true, format => 'csv')")"
c1="$(q "SELECT count(*) FROM cdd")"
d2="$(q "SELECT pgcolumnar.parallel_copy('cdd', '$F_CSV', $W, true, format => 'csv')")"
c2="$(q "SELECT count(*) FROM cdd")"
check "a dedup CSV load stores every row and reports them" "$d1/$c1" "$ROWS/$ROWS"
check "the second dedup CSV load of the same file stores nothing and reports 0" "$d2/$c2" "0/$ROWS"

# ---- refusals ----------------------------------------------------------------
psql_run "CREATE TABLE cpart ($COLS) PARTITION BY RANGE (id);
          CREATE TABLE cpart_1 PARTITION OF cpart FOR VALUES FROM (MINVALUE) TO (MAXVALUE) USING pgcolumnar;" >/dev/null
check "a CSV load into a partitioned target is refused with 0A000" \
	"$(sqlstate_of "SELECT pgcolumnar.parallel_copy('cpart', '$F_CSV', 2, format => 'csv')")" 0A000
check "format => 'binary' is refused with 0A000" \
	"$(sqlstate_of "SELECT pgcolumnar.parallel_copy('c1', '$F_CSV', 2, format => 'binary')")" 0A000
check_text "an option COPY refuses is refused with COPY's SQLSTATE" \
	"$(sqlstate_of "SELECT pgcolumnar.parallel_copy('c1', '$F_CSV', 2, format => 'csv', delimiter => '||')")" \
	"$(sqlstate_of "COPY h1 FROM '$F_CSV' WITH (FORMAT csv, DELIMITER '||')")"

check_num "no prepared transaction is left after the suite" "$(q "SELECT count(*) FROM pg_prepared_xacts")" 0

pgc_summary
