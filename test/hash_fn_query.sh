#!/usr/bin/env bash
#
# pgColumnar: a column type whose hash or comparison function runs a query
# (#2486).
#
# The writer calls the column type's own support functions while it buffers a
# row: the hash proc for the per-chunk bloom filter, the btree comparison proc
# for the chunk's min/max. When one of those runs a query -- plpgsql PERFORM, a
# SQL function with a subquery -- the query is a nested statement, and its
# ExecutorEnd flushed every write state of the current subtransaction. That
# included the very buffer the row was half-way into: the flush reset the stripe
# context under PgColumnarWriteRow, which went on writing through the freed
# chunk group. A release build died with signal 11 on the second row; an assert
# build spun at 100% CPU and ignored cancel. The flush calls the comparison proc
# too, so a comparison that runs a query re-entered the flush instead, and the
# nested flush wrote the same row group twice (duplicate column_chunk_pkey).
#
# Heap is the oracle, with a hash (or btree) index on the column so that heap
# calls the SAME function at the same point of its insert: PostgreSQL itself
# calls an opclass's support function from inside a write, and that is safe.
# Every arm compares the columnar table's rows with the heap table's, and then
# reads the server log: no backend terminated by signal and no TRAP.
#
# Five types:
#   perform  plpgsql hash proc running PERFORM 1
#   subq     SQL hash proc with a subquery
#   self     plpgsql hash proc reading the very columnar table being written.
#            Heap with a hash index runs the same read at the same point and the
#            statement succeeds, so columnar must too, with the same rows.
#   exc      plpgsql hash proc that catches an error in an EXCEPTION block (a
#            subtransaction aborted inside the write), then runs PERFORM 1
#   cmp      a btree comparison proc running PERFORM 1 (the min/max path)
# And a fifth, wait, whose hash proc sleeps, for the cancellation arm.
#
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

q() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -Atqc "$1" 2>/dev/null
}

# The crash and assertion lines in the server log, as one number.
hq_crashes() {
	local n
	n="$(pgc_pg "grep -c -e 'terminated by signal' -e 'TRAP:' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$n" in '' | *[!0-9]*) echo "(server log unreadable)";; *) echo "$n";; esac
}

# hq_run SQL -> "ok", or "SQLSTATE message" of its error, or "(timed out)".
#
# An unfixed assert build spins inside the write and ignores cancel, so the
# client gives up after HQ_WAIT seconds, SIGKILLs the stuck backend by the
# application_name only these statements use, and waits for the crash restart.
# Otherwise a red run would hang the suite instead of reporting.
HQ_WAIT=30
hq_run() {
	local out rc pid i
	out="$(PGAPPNAME=hq_arm timeout "$HQ_WAIT" env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 \
		-p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At -v ON_ERROR_STOP=1 \
		-v VERBOSITY=verbose -c "$1" 2>&1)"
	rc=$?
	if [ "$rc" -eq 124 ]; then
		for pid in $(q "SELECT pid FROM pg_stat_activity WHERE application_name = 'hq_arm'"); do
			pgc_pg "kill -KILL $pid" >/dev/null 2>&1
		done
	fi
	# a crash restarts the server: wait it out, so the next statement is not
	# refused by recovery and counted against an arm that did nothing wrong
	for i in $(seq 1 100); do
		[ "$(q "SELECT 1")" = "1" ] && break
		sleep 0.3
	done
	if [ "$rc" -eq 124 ]; then
		echo "(timed out)"
		return
	fi
	case "$out" in
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): \(.*\)$/\1 \2/p' <<<"$out" | head -1;;
		*) [ "$rc" -eq 0 ] && echo "ok" || echo "(psql exit $rc) $(tail -1 <<<"$out")";;
	esac
}

# hq_rows TABLE -> an md5 of every row, in a fixed order
hq_rows() {
	q "SELECT count(*) || ':' || md5(coalesce(string_agg((k).a || '/' || id, ',' ORDER BY id, (k).a), '')) FROM $1"
}

# ---- the types -------------------------------------------------------------

# hq_type NAME HASHBODY -> a composite type with an equality operator and a
# default hash opclass whose support function is HASHBODY
hq_hash_type() {
	local t="$1" body="$2"
	psql_run "CREATE TYPE ${t}_t AS (a int);"
	psql_run "CREATE FUNCTION ${t}_eq(${t}_t, ${t}_t) RETURNS bool LANGUAGE sql IMMUTABLE AS \$\$SELECT \$1.a = \$2.a\$\$;"
	psql_run "CREATE OPERATOR === (leftarg = ${t}_t, rightarg = ${t}_t, function = ${t}_eq);"
	psql_run "$body"
	psql_run "CREATE OPERATOR CLASS ${t}_hash DEFAULT FOR TYPE ${t}_t USING hash AS OPERATOR 1 ===, FUNCTION 1 ${t}_h(${t}_t);"
}

hq_hash_type perform \
	"CREATE FUNCTION perform_h(perform_t) RETURNS int LANGUAGE plpgsql IMMUTABLE AS \$\$BEGIN PERFORM 1; RETURN hashint4(\$1.a); END\$\$;"
hq_hash_type subq \
	"CREATE FUNCTION subq_h(subq_t) RETURNS int LANGUAGE sql IMMUTABLE AS \$\$SELECT hashint4((SELECT \$1.a))\$\$;"
# Reads the columnar table its column lives in. The count is read and dropped:
# the hash must stay a function of the value, or no probe could ever match.
# Schema-qualified: VACUUM FULL runs an index's support functions under a
# search_path of pg_catalog alone.
hq_hash_type self \
	"CREATE FUNCTION self_h(self_t) RETURNS int LANGUAGE plpgsql IMMUTABLE AS \$\$BEGIN PERFORM count(*) FROM public.self_c; RETURN hashint4(\$1.a); END\$\$;"
# Aborts a subtransaction of its own inside the write, then runs a query in the
# write's: the buffer must still count as mid-row after the inner abort.
hq_hash_type exc \
	"CREATE FUNCTION exc_h(exc_t) RETURNS int LANGUAGE plpgsql IMMUTABLE AS \$\$BEGIN BEGIN PERFORM 1 / 0; EXCEPTION WHEN division_by_zero THEN NULL; END; PERFORM 1; RETURN hashint4(\$1.a); END\$\$;"
hq_hash_type wait \
	"CREATE FUNCTION wait_h(wait_t) RETURNS int LANGUAGE plpgsql IMMUTABLE AS \$\$BEGIN PERFORM pg_sleep(0.05); RETURN hashint4(\$1.a); END\$\$;"

# cmp: a btree opclass whose comparison proc runs a query; hashing stays the
# composite's builtin record hash
psql_run "CREATE TYPE cmp_t AS (a int);"
psql_run "CREATE FUNCTION cmp_c(cmp_t, cmp_t) RETURNS int LANGUAGE plpgsql IMMUTABLE AS \$\$BEGIN PERFORM 1; RETURN btint4cmp(\$1.a, \$2.a); END\$\$;"
for op in 'lt <' 'le <=' 'eq =' 'ge >=' 'gt >'; do
	set -- $op
	psql_run "CREATE FUNCTION cmp_$1(cmp_t, cmp_t) RETURNS bool LANGUAGE sql IMMUTABLE AS \$\$SELECT \$1.a $2 \$2.a\$\$;"
done
psql_run "CREATE OPERATOR <<< (leftarg = cmp_t, rightarg = cmp_t, function = cmp_lt);"
psql_run "CREATE OPERATOR <<= (leftarg = cmp_t, rightarg = cmp_t, function = cmp_le);"
psql_run "CREATE OPERATOR === (leftarg = cmp_t, rightarg = cmp_t, function = cmp_eq);"
psql_run "CREATE OPERATOR >>= (leftarg = cmp_t, rightarg = cmp_t, function = cmp_ge);"
psql_run "CREATE OPERATOR >>> (leftarg = cmp_t, rightarg = cmp_t, function = cmp_gt);"
psql_run "CREATE OPERATOR CLASS cmp_btree DEFAULT FOR TYPE cmp_t USING btree AS OPERATOR 1 <<<, OPERATOR 2 <<=, OPERATOR 3 ===, OPERATOR 4 >>=, OPERATOR 5 >>>, FUNCTION 1 cmp_c(cmp_t, cmp_t);"

# Each type gets a columnar table and a heap twin indexed with the same opclass.
for t in perform subq self exc cmp wait; do
	psql_run "CREATE TABLE ${t}_c (k ${t}_t, id int) USING pgcolumnar;"
	psql_run "SELECT pgcolumnar.set_options('${t}_c', stripe_row_limit => 1000);"
	psql_run "CREATE TABLE ${t}_h (k ${t}_t, id int);"
	if [ "$t" = cmp ]; then
		psql_run "CREATE INDEX ON ${t}_h USING btree (k);"
	else
		psql_run "CREATE INDEX ON ${t}_h USING hash (k);"
	fi
done

CRASH0="$(hq_crashes)"

# hq_arm TYPE ARM SQL -> run SQL against the columnar table, then the heap twin
# (%T replaced by each, %Y by the type); check that both statements succeed, that
# the rows match, and the server log. Both must succeed: two identical errors
# would otherwise compare equal and test nothing.
hq_arm() {
	local t="$1" arm="$2" sql="${3//%Y/${1}_t}" got want now
	got="$(hq_run "${sql//%T/${t}_c}")"
	want="$(hq_run "${sql//%T/${t}_h}")"
	check "$t: $arm: the statement succeeds, as heap's does" "$got / $want" "ok / ok"
	check_text "$t: $arm: the rows match heap's" "$(hq_rows "${t}_c")" "$(hq_rows "${t}_h")"
	now="$(hq_crashes)"
	check "$t: $arm: no backend terminated by signal and no TRAP" \
		"$(pgc_is_number "$now" && pgc_is_number "$CRASH0" && echo $(( now - CRASH0 )) || echo "$now")" "0"
	CRASH0="$now"
}

# The two maintenance verbs run on the columnar table only (heap has neither), and
# divide by zero unless they rewrote at least one row group, so an arm that
# rewrote nothing fails as a statement rather than passing vacuously.
COPYROWS="$(seq 3001 3040 | awk '{printf "(%d)\t%d\\n", $1, $1}')"

for t in perform subq self exc cmp; do
	hq_arm "$t" "a single-row INSERT" \
		"INSERT INTO %T VALUES (ROW(1), 1);"
	hq_arm "$t" "a second single-row INSERT" \
		"INSERT INTO %T VALUES (ROW(2), 2);"
	hq_arm "$t" "a 20-row INSERT" \
		"INSERT INTO %T SELECT ROW(g)::%Y, g FROM generate_series(3, 22) g;"
	# the three groups so far hold 1, 1 and 20 rows: under the table's 1000-row
	# limit a min_fill of 0.021 makes each a candidate and their 22 rows a run
	hq_arm "$t" "merge_small_groups" \
		"SELECT CASE WHEN '%T' LIKE '%_c' THEN 1 / (pgcolumnar.merge_small_groups('%T', 0.021) > 0)::int END;"
	# 100-row chunk groups and 1000-row row groups, so these 2500 rows open 25
	# chunk groups and flush two row groups from inside the statement
	hq_arm "$t" "an INSERT crossing chunk-group and row-group flushes" \
		"SET pgcolumnar.chunk_group_row_limit = 100; SET pgcolumnar.stripe_row_limit = 1000; INSERT INTO %T SELECT ROW(g)::%Y, g FROM generate_series(101, 2600) g;"
	hq_arm "$t" "COPY" \
		"COPY %T FROM PROGRAM 'printf \"$COPYROWS\"';"
	hq_arm "$t" "UPDATE" \
		"UPDATE %T SET id = id + 100000 WHERE id % 7 = 0;"
	hq_arm "$t" "a DELETE then compact_rewrite" \
		"DELETE FROM %T WHERE id % 3 = 0; SELECT CASE WHEN '%T' LIKE '%_c' THEN 1 / (pgcolumnar.compact_rewrite('%T', 0.0) > 0)::int END;"
	hq_arm "$t" "VACUUM FULL" \
		"VACUUM FULL %T;"
	hq_arm "$t" "a read back by equality" \
		"SELECT count(*) FROM %T WHERE k = ROW(17)::%Y;"
done

# The arms above must reach the paths they name: the hash types bloom their
# column, and the maintenance verbs rewrite something.
for t in perform subq self exc; do
	check "premise: $t: the columnar table's column carries bloom filters" \
		"$(q "SELECT count(*) > 0 FROM pgcolumnar.bloom WHERE storage_id = pgcolumnar.get_storage_id('${t}_c') AND column_index = 0")" "t"
done

# ---- a support function that writes to its own table -----------------------

# docs/limitations.md promises SQLSTATE 55000 for a support function that writes
# to the very table whose row it is hashing: the row in progress is half in the
# buffer, so a second cannot go in beside it. Heap, through a hash index on the
# same type, takes the write. The same write inside an EXCEPTION block runs in a
# subtransaction with a buffer of its own, and there columnar matches heap.
# Each function inserts one marker row (am 'n'), whose own hash does nothing,
# so the recursion stops after one level. VOLATILE, or PostgreSQL itself refuses
# the INSERT with 0A000, on heap too.
for w in ww wx; do
	if [ "$w" = ww ]; then
		body="IF (\$1).am IN ('c', 'h') THEN EXECUTE format('INSERT INTO public.${w}_%s VALUES (ROW(%s, ''n'')::${w}_t, %s)', (\$1).am, -(\$1).a, -(\$1).a); END IF; RETURN hashint4((\$1).a);"
	else
		body="IF (\$1).am IN ('c', 'h') THEN BEGIN EXECUTE format('INSERT INTO public.${w}_%s VALUES (ROW(%s, ''n'')::${w}_t, %s)', (\$1).am, -(\$1).a, -(\$1).a); EXCEPTION WHEN division_by_zero THEN NULL; END; END IF; RETURN hashint4((\$1).a);"
	fi
	q "CREATE TYPE ${w}_t AS (a int, am text);
CREATE FUNCTION ${w}_eq(${w}_t, ${w}_t) RETURNS bool LANGUAGE sql IMMUTABLE AS \$\$SELECT \$1.a = \$2.a\$\$;
CREATE OPERATOR === (LEFTARG = ${w}_t, RIGHTARG = ${w}_t, FUNCTION = ${w}_eq);
CREATE FUNCTION ${w}_h(${w}_t) RETURNS int LANGUAGE plpgsql VOLATILE AS \$\$BEGIN $body END\$\$;
CREATE OPERATOR CLASS ${w}_hash_ops DEFAULT FOR TYPE ${w}_t USING hash AS OPERATOR 1 ===, FUNCTION 1 ${w}_h(${w}_t);
CREATE TABLE ${w}_c (k ${w}_t, id int) USING pgcolumnar;
CREATE TABLE ${w}_h (k ${w}_t, id int);
CREATE INDEX ON ${w}_h USING hash (k);" >/dev/null
done
ww_c="$(hq_run "INSERT INTO ww_c SELECT ROW(g, 'c')::ww_t, g FROM generate_series(1, 3) g;")"
ww_h="$(hq_run "INSERT INTO ww_h SELECT ROW(g, 'h')::ww_t, g FROM generate_series(1, 3) g;")"
check "premise: write: both hash functions are VOLATILE" \
	"$(q "SELECT string_agg(proname || '=' || provolatile::text, ',' ORDER BY proname) FROM pg_proc WHERE proname IN ('ww_h', 'wx_h')")" "ww_h=v,wx_h=v"
check "write: a hash function that inserts into its own columnar table is refused with 55000" \
	"$ww_c" '55000 cannot write to table "ww_c" from a function called while a row of it is being written'
check "write: the refused statement leaves the columnar table empty" "$(q "SELECT count(*) FROM ww_c")" "0"
check "write: heap takes the same write through its hash index" \
	"$ww_h/$(q "SELECT count(*) FROM ww_h")" "ok/6"
wx_c="$(hq_run "INSERT INTO wx_c SELECT ROW(g, 'c')::wx_t, g FROM generate_series(1, 3) g;")"
wx_h="$(hq_run "INSERT INTO wx_h SELECT ROW(g, 'h')::wx_t, g FROM generate_series(1, 3) g;")"
check "write: inside an EXCEPTION block the same write succeeds on columnar, as on heap" "$wx_c/$wx_h" "ok/ok"
check "write: inside an EXCEPTION block the columnar rows match heap's" \
	"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM wx_c")" \
	"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM wx_h")"
now="$(hq_crashes)"
check "write: no backend terminated by signal and no TRAP" \
	"$(pgc_is_number "$now" && pgc_is_number "$CRASH0" && echo $(( now - CRASH0 )) || echo "$now")" "0"

# ---- what a read inside the write sees: a documented limit ------------------

# The busy guard defers every flush of the buffer while a row goes in, so a
# support function that reads the table being written does not see the rows its
# own statement has buffered. Heap, through a hash index on the same type, calls
# the same function after each row is in, and its read sees every row so far.
# This arm pins the difference, so a change to it is a decision someone makes,
# and docs/limitations.md states it.
q "CREATE TABLE seen_log (am text, id int, n bigint);
CREATE TYPE seen_t AS (a int, am text);
CREATE FUNCTION seen_eq(seen_t, seen_t) RETURNS bool LANGUAGE sql IMMUTABLE AS \$\$SELECT \$1.a = \$2.a\$\$;
CREATE OPERATOR === (LEFTARG = seen_t, RIGHTARG = seen_t, FUNCTION = seen_eq);
CREATE FUNCTION seen_h(seen_t) RETURNS int LANGUAGE plpgsql AS \$\$
DECLARE n bigint;
BEGIN
	IF (\$1).am = 'c' THEN SELECT count(*) INTO n FROM public.seen_c; ELSE SELECT count(*) INTO n FROM public.seen_h; END IF;
	INSERT INTO public.seen_log VALUES ((\$1).am, (\$1).a, n);
	RETURN hashint4((\$1).a);
END \$\$;
CREATE OPERATOR CLASS seen_hash_ops DEFAULT FOR TYPE seen_t USING hash AS OPERATOR 1 ===, FUNCTION 1 seen_h(seen_t);
CREATE TABLE seen_c (k seen_t, id int) USING pgcolumnar;
CREATE TABLE seen_h (k seen_t, id int);
CREATE INDEX ON seen_h USING hash (k);" >/dev/null
q "TRUNCATE seen_log;" >/dev/null
seen_c="$(hq_run "INSERT INTO seen_c SELECT ROW(g, 'c')::seen_t, g FROM generate_series(1, 6) g;")"
seen_h="$(hq_run "INSERT INTO seen_h SELECT ROW(g, 'h')::seen_t, g FROM generate_series(1, 6) g;")"
check "premise: seen: both inserts succeed and the hash function ran once a row on each side" \
	"$seen_c/$seen_h/$(q "SELECT count(*) FILTER (WHERE am = 'c') || '|' || count(*) FILTER (WHERE am = 'h') FROM seen_log")" "ok/ok/6|6"
check "seen: a read inside a hash function sees none of its statement's buffered rows, where heap sees every row so far (documented limit)" \
	"$(q "SELECT 'c=' || string_agg(n::text, ',' ORDER BY id) FILTER (WHERE am = 'c') || ' h=' || string_agg(n::text, ',' ORDER BY id) FILTER (WHERE am = 'h') FROM seen_log")" \
	"c=0,0,0,0,0,0 h=1,2,3,4,5,6"

# ---- a comparison function that changes tables while a flush calls it -------

# The flush at a statement's end, and at commit, calls the comparison function
# too, and no executor holds the table open then. fl_cmp runs fl.act1 at the first
# comparison after the trigger set the step to 1, and fl.act2 at the first after a 2.
# The statement's end leaves nothing for the commit to flush, so fl.act2 must not run.
#   - Taking an earlier buffer out of the list made the walk over the pending
#     buffers skip the next one, and its rows were lost at commit (#2700 review).
#   - The table being flushed could be rewritten under its flush, whose rows then
#     went to the replaced storage (#2702). Heap's write holds the table open.
# Two chunk groups or more, or the flush does not compare. The step is set by an
# assignment: the end of a nested query would flush the other buffers first.
q "CREATE TYPE fl_t AS (v int);
CREATE FUNCTION fl_cmp(fl_t, fl_t) RETURNS int LANGUAGE plpgsql AS \$\$
DECLARE s text := current_setting('fl.step', true); act text;
BEGIN
	IF s IN ('1', '2') THEN
		s := set_config('fl.step', CASE s WHEN '1' THEN 'wait' ELSE 'done' END, false);
		act := current_setting(CASE s WHEN 'wait' THEN 'fl.act1' ELSE 'fl.act2' END);
		IF act <> '' THEN EXECUTE act; END IF;
	END IF;
	RETURN btint4cmp((\$1).v, (\$2).v);
END \$\$;
CREATE FUNCTION fl_lt(fl_t, fl_t) RETURNS bool LANGUAGE sql AS 'SELECT (\$1).v < (\$2).v';
CREATE FUNCTION fl_le(fl_t, fl_t) RETURNS bool LANGUAGE sql AS 'SELECT (\$1).v <= (\$2).v';
CREATE FUNCTION fl_eq(fl_t, fl_t) RETURNS bool LANGUAGE sql AS 'SELECT (\$1).v = (\$2).v';
CREATE FUNCTION fl_ge(fl_t, fl_t) RETURNS bool LANGUAGE sql AS 'SELECT (\$1).v >= (\$2).v';
CREATE FUNCTION fl_gt(fl_t, fl_t) RETURNS bool LANGUAGE sql AS 'SELECT (\$1).v > (\$2).v';
CREATE OPERATOR <<< (LEFTARG = fl_t, RIGHTARG = fl_t, FUNCTION = fl_lt);
CREATE OPERATOR <<= (LEFTARG = fl_t, RIGHTARG = fl_t, FUNCTION = fl_le);
CREATE OPERATOR === (LEFTARG = fl_t, RIGHTARG = fl_t, FUNCTION = fl_eq);
CREATE OPERATOR >>= (LEFTARG = fl_t, RIGHTARG = fl_t, FUNCTION = fl_ge);
CREATE OPERATOR >>> (LEFTARG = fl_t, RIGHTARG = fl_t, FUNCTION = fl_gt);
CREATE OPERATOR CLASS fl_btree DEFAULT FOR TYPE fl_t USING btree AS OPERATOR 1 <<<, OPERATOR 2 <<=, OPERATOR 3 ===, OPERATOR 4 >>=, OPERATOR 5 >>>, FUNCTION 1 fl_cmp(fl_t, fl_t);
CREATE FUNCTION fl_arm() RETURNS trigger LANGUAGE plpgsql AS \$\$
DECLARE s text; BEGIN s := set_config('fl.step', '1', false); RETURN NULL; END \$\$;
CREATE TABLE fl_u (i int) USING pgcolumnar;
CREATE TABLE fl_s1 (i int) USING pgcolumnar;
CREATE TABLE fl_s2 (i int) USING pgcolumnar;
CREATE TABLE fl_c (k int, c fl_t) PARTITION BY LIST (k);
CREATE TABLE fl_c1 PARTITION OF fl_c FOR VALUES IN (1) USING pgcolumnar;
CREATE TABLE fl_c2 PARTITION OF fl_c FOR VALUES IN (2) USING pgcolumnar;
CREATE TABLE fl_c3 PARTITION OF fl_c FOR VALUES IN (3) USING pgcolumnar;
SELECT pgcolumnar.set_options('fl_c1', chunk_group_row_limit => 1000);
SELECT pgcolumnar.set_options('fl_c2', chunk_group_row_limit => 1000);
SELECT pgcolumnar.set_options('fl_c3', chunk_group_row_limit => 1000);
CREATE TRIGGER fl_arm AFTER INSERT ON fl_c FOR EACH STATEMENT EXECUTE FUNCTION fl_arm();
CREATE TABLE fl_h (k int, c fl_t) PARTITION BY LIST (k);
CREATE TABLE fl_h1 PARTITION OF fl_h FOR VALUES IN (1);
CREATE TABLE fl_h2 PARTITION OF fl_h FOR VALUES IN (2);
CREATE TABLE fl_h3 PARTITION OF fl_h FOR VALUES IN (3);
CREATE INDEX ON fl_h USING btree (c);" >/dev/null
fl_two="$(hq_run "SET fl.act1 = 'TRUNCATE fl_s1, fl_s2'; SET fl.act2 = 'TRUNCATE fl_u'; BEGIN; INSERT INTO fl_u VALUES (1); INSERT INTO fl_s1 VALUES (1); INSERT INTO fl_s2 VALUES (1); INSERT INTO fl_c SELECT g % 3 + 1, ROW(g)::fl_t FROM generate_series(1, 9000) g; SET fl.step = '2'; COMMIT;")"
check "flush: a comparison function that truncates other tables during the flushes loses no row of the tables being written" \
	"$fl_two/$(q "SELECT concat_ws(',', (SELECT count(*) FROM fl_c1), (SELECT count(*) FROM fl_c2), (SELECT count(*) FROM fl_c3))")/$(q "SELECT concat_ws(',', (SELECT count(*) FROM fl_s1), (SELECT count(*) FROM fl_u))")" "ok/3000,3000,3000/0,1"
fl_c=""
fl_h=""
for act in 'TRUNCATE fl_%2' 'ALTER TABLE fl_% ADD COLUMN z float8 DEFAULT random()' 'DROP TABLE fl_%2'; do
	q "TRUNCATE fl_c, fl_h" >/dev/null
	got="$(hq_run "SET fl.act1 = '${act//%/c}'; INSERT INTO fl_c SELECT g % 3 + 1, ROW(g)::fl_t FROM generate_series(1, 9000) g;")"
	fl_c="$fl_c ${got%% *}"
	got="$(hq_run "SET fl.act1 = '${act//%/h}'; SET fl.step = '1'; INSERT INTO fl_h SELECT g % 3 + 1, ROW(g)::fl_t FROM generate_series(1, 9000) g;")"
	fl_h="$fl_h ${got%% *}"
done
check "flush: TRUNCATE, ALTER TABLE and DROP TABLE of the table being flushed are refused with 55006, as in heap's write" "$fl_c/$fl_h" " 55006 55006 55006/ 55006 55006 55006"
# columnar only: heap calls the function under a page lock, where an EXCEPTION
# block is not allowed, and an assertion build ends there
q "TRUNCATE fl_c" >/dev/null
fl_c="$(hq_run "SET fl.act1 = 'DO \$z\$ BEGIN TRUNCATE fl_c2; EXCEPTION WHEN object_in_use THEN NULL; END \$z\$'; INSERT INTO fl_c SELECT g % 3 + 1, ROW(g)::fl_t FROM generate_series(1, 9000) g;")"
check "flush: where the function catches that refusal, every row is kept" \
	"$fl_c $(q "SELECT concat_ws(',', (SELECT count(*) FROM fl_c1), (SELECT count(*) FROM fl_c2), (SELECT count(*) FROM fl_c3))")" "ok 3000,3000,3000"
# The abort unwinds a flush that has begun: its buffer was still marked busy, and a busy
# buffer keeps its memory. 25 such blocks kept 69 MB (#2700 review).
q "CREATE TABLE fl_m (id int, c fl_t) USING pgcolumnar;
SELECT pgcolumnar.set_options('fl_m', chunk_group_row_limit => 1000);
SELECT pgcolumnar.add_projection('fl_m', 'p1', ARRAY['id'], ARRAY['id']);
CREATE TRIGGER fl_arm AFTER INSERT ON fl_m FOR EACH STATEMENT EXECUTE FUNCTION fl_arm();" >/dev/null
fl_bytes() {	# fl_bytes N -> "failures bytes" after N blocks whose flush fails, in one transaction
	q "SET fl.act1 = 'SELECT 1/0'; BEGIN; DO \$\$ DECLARE f int := 0; BEGIN FOR i IN 1..$1 LOOP
			BEGIN INSERT INTO fl_m SELECT g, ROW(g)::fl_t FROM generate_series(1, 3000) g;
			EXCEPTION WHEN division_by_zero THEN f := f + 1; END;
		END LOOP; PERFORM set_config('fl.failed', f::text, false); END \$\$;
		SELECT 'got ' || current_setting('fl.failed') || ' ' || sum(total_bytes) FROM pg_backend_memory_contexts
			WHERE name ~ '^columnar (write|stripe|proj)'; ROLLBACK;" | sed -n 's/^got //p'
}
fl_few="$(fl_bytes 5)"
case "$fl_few" in "5 "[1-9]*) fl_few="25 ${fl_few#5 }" ;; *) fl_few="no reading [$fl_few]" ;; esac
check "flush: 25 blocks whose flush fails keep as many bytes of write buffers as 5, on a table with a projection" \
	"$(fl_bytes 25)" "$fl_few"
now="$(hq_crashes)"
check "flush: no backend terminated by signal and no TRAP" \
	"$(pgc_is_number "$now" && pgc_is_number "$CRASH0" && echo $(( now - CRASH0 )) || echo "$now")" "0"

# ---- cancellation ----------------------------------------------------------

# wait's hash proc sleeps 50 ms a row, so 200 rows take 10 s; the timeout must
# end the statement in about one, from inside the write, and leave the session
# and the table usable. The unfixed assert build ignores it and spins.
started=$(date +%s)
got="$(hq_run "SET statement_timeout = '1s'; INSERT INTO wait_c SELECT ROW(g)::wait_t, g FROM generate_series(1, 200) g;")"
elapsed=$(( $(date +%s) - started ))
check "wait: a statement_timeout cancels a write whose hash function runs a query" \
	"$got" "57014 canceling statement due to statement timeout"
check "wait: the cancel lands within 10 seconds" "$(( elapsed < 10 ))" "1"
check "wait: the table is writable and readable after the cancel" \
	"$(hq_run "INSERT INTO wait_c VALUES (ROW(1), 1);")/$(q "SELECT count(*) FROM wait_c")" "ok/1"
now="$(hq_crashes)"
check "wait: no backend terminated by signal and no TRAP" \
	"$(pgc_is_number "$now" && pgc_is_number "$CRASH0" && echo $(( now - CRASH0 )) || echo "$now")" "0"

pgc_summary
