#!/usr/bin/env bash
#
# import_arrow and import_parquet fire the triggers and check the foreign keys a
# COPY FROM fires and checks (#2367).
#
# The importers called ExecARInsertTriggers only from their index maintenance, so
# with no index on the target no foreign key was checked and no AFTER ROW trigger
# fired: a row an INSERT refuses with 23503 was stored. Nothing called
# ExecBRInsertTriggers, ExecBSInsertTriggers or ExecASInsertTriggers, so BEFORE ROW
# and statement triggers never fired, index or not. And with an index and a row
# trigger, the transaction ended with a WARNING that a TupleDesc was not released.
# Each row now goes through what CopyFrom does with it, in its order: the BEFORE ROW
# triggers, which may change the row or skip it, the stored generated columns, the
# constraints, the write, the index entries, and ExecARInsertTriggers, between the
# statement triggers and inside an after-trigger query level of the import's own.
#
# The oracle for each behaviour is COPY FROM of the same rows into a heap table of
# the same shape with the same triggers: the events the triggers log, in order, the
# rows stored and the count. A refusal is compared with an ordinary INSERT of the
# refused row into the same table, as import_constraints does: same SQLSTATE,
# message and DETAIL, nothing stored. Each oracle is asserted as a premise first.
#
# The file holds four rows, (1,10) (2,20) (3,30) (4,40). The BEFORE ROW trigger
# skips id 2 and multiplies v by 100 for id 3, so a correct load stores three rows,
# 1=10 3=3000 4=40, and returns 3. A second file adds a text column, for a BEFORE
# trigger that rewrites it: the rewritten value must be what is stored. A partition's
# own BEFORE trigger that moves a row outside the bound must be refused, as INSERT
# refuses it, since the partition constraint is checked on the row it returned.
#
# Usage:  test/import_triggers.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

DIR="${PGC_TMPDIR:-/tmp}/pgc_it_$$"
mkdir -p "$DIR/two" && chmod -R 777 "$DIR"

# sql SQL -> the output of SQL, tuples only, unaligned; fails as psql fails
sql() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -qtA -v ON_ERROR_STOP=1 -c "$1"
}

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
psql_run "CREATE TABLE src (id int, v int) USING pgcolumnar;
INSERT INTO src VALUES (1, 10), (2, 20), (3, 30), (4, 40);
CREATE TABLE src0 (id int, v int) USING pgcolumnar;
CREATE TABLE src3 (id int, v int, g int) USING pgcolumnar;
INSERT INTO src3 SELECT id, v, 0 FROM src;
CREATE TABLE srct (id int, v int, s text) USING pgcolumnar;
INSERT INTO srct VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c'), (4, 40, 'd');
SELECT pgcolumnar.export_arrow('src', '$DIR/src.arrow');
SELECT pgcolumnar.export_parquet('src', '$DIR/src.parquet');
SELECT pgcolumnar.export_parquet('src', '$DIR/two/a.parquet');
SELECT pgcolumnar.export_parquet('src', '$DIR/two/b.parquet');
SELECT pgcolumnar.export_arrow('src0', '$DIR/empty.arrow');
SELECT pgcolumnar.export_arrow('src3', '$DIR/src3.arrow');
SELECT pgcolumnar.export_parquet('src3', '$DIR/src3.parquet');
SELECT pgcolumnar.export_arrow('srct', '$DIR/srct.arrow');
SELECT pgcolumnar.export_parquet('srct', '$DIR/srct.parquet');
SELECT pgcolumnar.export_parquet('src0', '$DIR/empty.parquet');
COPY (SELECT * FROM src ORDER BY id) TO '$DIR/src.csv' CSV;
COPY src0 TO '$DIR/empty.csv' CSV;
COPY (SELECT * FROM srct ORDER BY id) TO '$DIR/srct.csv' CSV;
CREATE TABLE ev (seq serial, e text);
CREATE FUNCTION it_log() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN
	IF TG_LEVEL = 'ROW' THEN
		INSERT INTO ev (e) VALUES (TG_NAME || ':' || NEW.id || '=' || NEW.v);
	ELSE
		INSERT INTO ev (e) VALUES (TG_NAME);
	END IF;
	RETURN NEW;
END \$\$;
CREATE FUNCTION it_br() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN
	INSERT INTO ev (e) VALUES (TG_NAME || ':' || NEW.id || '=' || NEW.v);
	IF NEW.id = 2 THEN RETURN NULL; END IF;
	IF NEW.id = 3 THEN NEW.v := NEW.v * 100; END IF;
	RETURN NEW;
END \$\$;
CREATE FUNCTION it_txt() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN
	NEW.s := upper(NEW.s) || '-' || repeat(NEW.s, 3) || NEW.id;
	RETURN NEW;
END \$\$;
CREATE FUNCTION it_mv() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN
	IF NEW.id = 3 THEN NEW.id := NEW.id * 100; END IF;
	RETURN NEW;
END \$\$;
CREATE FUNCTION it_nt() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN
	INSERT INTO ev (e) SELECT TG_NAME || ':' || count(*) || '/' || coalesce(sum(v), 0) FROM nt;
	RETURN NULL;
END \$\$;
CREATE TABLE ip (p int PRIMARY KEY);
INSERT INTO ip VALUES (10), (20), (30);
CREATE TABLE ip4 (p int PRIMARY KEY);
INSERT INTO ip4 VALUES (10), (20), (30), (40);" >/dev/null

# every trigger kind on one table: at with no index, ati with one, ht the heap oracle
for t in at ati ht; do
	case $t in
		at) def="(id int, v int) USING pgcolumnar" ;;
		ati) def="(id int PRIMARY KEY, v int) USING pgcolumnar" ;;
		ht) def="(id int, v int)" ;;
	esac
	psql_run "CREATE TABLE $t $def;
CREATE TRIGGER s_bs BEFORE INSERT ON $t FOR EACH STATEMENT EXECUTE FUNCTION it_log();
CREATE TRIGGER r_br BEFORE INSERT ON $t FOR EACH ROW EXECUTE FUNCTION it_br();
CREATE TRIGGER r_ar AFTER INSERT ON $t FOR EACH ROW EXECUTE FUNCTION it_log();
CREATE TRIGGER s_as AFTER INSERT ON $t FOR EACH STATEMENT EXECUTE FUNCTION it_log();
CREATE TRIGGER s_nt AFTER INSERT ON $t REFERENCING NEW TABLE AS nt FOR EACH STATEMENT EXECUTE FUNCTION it_nt();" >/dev/null
done
# foreign keys: fk with no index, fki with one, fkd deferred, fk4 satisfied by every row
psql_run "CREATE TABLE fk (id int, v int REFERENCES ip) USING pgcolumnar;
CREATE TABLE fki (id int PRIMARY KEY, v int REFERENCES ip) USING pgcolumnar;
CREATE TABLE fkd (id int, v int REFERENCES ip DEFERRABLE INITIALLY DEFERRED) USING pgcolumnar;
CREATE TABLE fk4 (id int, v int REFERENCES ip4) USING pgcolumnar;
CREATE TABLE hfk (id int, v int REFERENCES ip);
CREATE TABLE hfkd (id int, v int REFERENCES ip DEFERRABLE INITIALLY DEFERRED);" >/dev/null
# a BEFORE trigger and a CHECK: ckb's trigger raises id 3 past its CHECK, cks's skips
# the one row its CHECK refuses; gb's generated column is computed from the trigger's
# row, its file (src3) carrying a 0 for that column, which COPY cannot name
for t in ckb cks gb hckb hcks hgb; do
	case $t in
		ckb | hckb) cols="(id int, v int CHECK (v < 1000))" ;;
		cks | hcks) cols="(id int, v int CHECK (v <> 20))" ;;
		gb | hgb) cols="(id int, v int, g int GENERATED ALWAYS AS (v + 1) STORED)" ;;
	esac
	am="USING pgcolumnar"
	[ "${t#h}" != "$t" ] && am=""
	psql_run "CREATE TABLE $t $cols $am;
CREATE TRIGGER r_br BEFORE INSERT ON $t FOR EACH ROW EXECUTE FUNCTION it_br();" >/dev/null
done
# a BEFORE trigger that rewrites a text column: the new value lives in the trigger's
# memory until the row is written, so freeing that memory early stores garbage
for t in tb htb; do
	am="USING pgcolumnar"
	[ $t = htb ] && am=""
	psql_run "CREATE TABLE $t (id int, v int, s text) $am;
CREATE TRIGGER r_bt BEFORE INSERT ON $t FOR EACH ROW EXECUTE FUNCTION it_txt();" >/dev/null
done
# a partition whose own BEFORE trigger moves id 3 to 300, outside its bound: the
# partition constraint is checked on the row the trigger returned
for p in pm hpm; do
	am="USING pgcolumnar"
	[ $p = hpm ] && am=""
	psql_run "CREATE TABLE $p (id int, v int) PARTITION BY RANGE (id);
CREATE TABLE ${p}1 PARTITION OF $p FOR VALUES FROM (0) TO (100) $am;
CREATE TRIGGER r_mv BEFORE INSERT ON ${p}1 FOR EACH ROW EXECUTE FUNCTION it_mv();" >/dev/null
done
# a partition: row triggers on the parent, inherited by the partition; a statement
# trigger on the parent and one on the partition
for p in pp hpp; do
	am="USING pgcolumnar"
	[ $p = hpp ] && am=""
	psql_run "CREATE TABLE $p (id int, v int) PARTITION BY RANGE (id);
CREATE TABLE ${p}1 PARTITION OF $p FOR VALUES FROM (0) TO (100) $am;
CREATE TRIGGER s_bs BEFORE INSERT ON $p FOR EACH STATEMENT EXECUTE FUNCTION it_log();
CREATE TRIGGER r_br BEFORE INSERT ON $p FOR EACH ROW EXECUTE FUNCTION it_br();
CREATE TRIGGER r_ar AFTER INSERT ON $p FOR EACH ROW EXECUTE FUNCTION it_log();
CREATE TRIGGER p_bs BEFORE INSERT ON ${p}1 FOR EACH STATEMENT EXECUTE FUNCTION it_log();" >/dev/null
done
# WHEN conditions, and triggers disabled, ALWAYS and REPLICA
for t in wt hwt dt hdt; do
	am="USING pgcolumnar"
	[ "${t#h}" != "$t" ] && am=""
	psql_run "CREATE TABLE $t (id int, v int) $am;" >/dev/null
done
for t in wt hwt; do
	psql_run "CREATE TRIGGER r_bw BEFORE INSERT ON $t FOR EACH ROW WHEN (NEW.id % 2 = 0) EXECUTE FUNCTION it_log();
CREATE TRIGGER r_aw AFTER INSERT ON $t FOR EACH ROW WHEN (NEW.v > 15) EXECUTE FUNCTION it_log();" >/dev/null
done
for t in dt hdt; do
	psql_run "CREATE TRIGGER t_a AFTER INSERT ON $t FOR EACH ROW EXECUTE FUNCTION it_log();
CREATE TRIGGER t_d AFTER INSERT ON $t FOR EACH ROW EXECUTE FUNCTION it_log();
CREATE TRIGGER t_o AFTER INSERT ON $t FOR EACH ROW EXECUTE FUNCTION it_log();
CREATE TRIGGER t_r AFTER INSERT ON $t FOR EACH ROW EXECUTE FUNCTION it_log();
ALTER TABLE $t DISABLE TRIGGER t_d;
ALTER TABLE $t ENABLE ALWAYS TRIGGER t_a;
ALTER TABLE $t ENABLE REPLICA TRIGGER t_r;" >/dev/null
done
# an index and a row trigger: the shape that left a TupleDesc pinned
psql_run "CREATE TABLE li (id int PRIMARY KEY, v int) USING pgcolumnar;
CREATE TRIGGER r_ar AFTER INSERT ON li FOR EACH ROW EXECUTE FUNCTION it_log();" >/dev/null

# load TABLE SQL [PRE] -> N|events|rows: TABLE and ev emptied, then PRE and SQL in one
# psql call. N is what SQL returned (an import's count) or, when it returned nothing
# (a COPY), the rows TABLE holds. The events are what the triggers logged, in order.
load() {
	local out n
	psql_run "TRUNCATE $1; TRUNCATE ev;" >/dev/null
	# A failure is unique to this call, as pgc_set_hash's is, so two failed loads
	# never compare equal.
	out="$(sql "${3:-} $2" 2>&1)" || {
		local seq
		seq=$(( $(cat "$PGC_WORKDIR/.query_error_seq" 2>/dev/null || echo 0) + 1 ))
		echo "$seq" > "$PGC_WORKDIR/.query_error_seq"
		echo "QUERY_ERROR.$seq.$(sed -n 's/^ERROR:  //p' <<<"$out" | head -1)"
		return
	}
	n="$(tail -1 <<<"$out")"
	[ -n "$n" ] || n="$(q "SELECT count(*) FROM $1;")"
	echo "$n|$(q "SELECT coalesce(string_agg(e, ',' ORDER BY seq), '') FROM ev;")|$(q "SELECT coalesce(string_agg(id || '=' || v, ',' ORDER BY id), '') FROM $1;")"
}
# outcome SQL TABLE -> SQLSTATE|message|DETAIL|rows=N, N the rows of TABLE after SQL;
# or ok|rows=N when SQL ran. TABLE is emptied first.
outcome() {
	local out state msg detail
	psql_run "TRUNCATE $2;" >/dev/null
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -qtA -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)" &&
		{ echo "ok|rows=$(q "SELECT count(*) FROM $2;")"; return; }
	state="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | head -1)"
	msg="$(sed -n 's/^ERROR:  [0-9A-Z]\{5\}: //p' <<<"$out" | head -1)"
	detail="$(sed -n 's/^DETAIL:  //p' <<<"$out" | head -1)"
	echo "${state:-none}|$msg|$detail|rows=$(q "SELECT count(*) FROM $2;")"
}
imp() { echo "SELECT pgcolumnar.import_$1('$2', '$DIR/${3:-src}.$1');"; }
copy() { echo "COPY $1 FROM '$DIR/${2:-src}.csv' CSV;"; }

# --- every trigger kind, index or not -------------------------------------------
HT="$(load ht "$(copy ht)")"
check "premise: COPY FROM into a heap table fires the statement, row and transition-table triggers, skipping row 2 and storing row 3 as the trigger changed it" \
	"$HT" "3|s_bs,r_br:1=10,r_br:2=20,r_br:3=30,r_br:4=40,r_ar:1=10,r_ar:3=3000,r_ar:4=40,s_as,s_nt:3/3050|1=10,3=3000,4=40"
for i in arrow parquet; do
	check "import_$i into at, with no index, fires every trigger as COPY FROM does and returns the rows it stored" \
		"$(load at "$(imp $i at)")" "$HT"
	check "import_$i into ati, with an index, fires every trigger as COPY FROM does, each AFTER ROW trigger once" \
		"$(load ati "$(imp $i ati)")" "$HT"
done
HT0="$(load ht "$(copy ht empty)")"
check "premise: COPY FROM an empty file into a heap table fires each statement trigger once" \
	"$HT0" "0|s_bs,s_as,s_nt:0/0|"
for i in arrow parquet; do
	check "import_$i of an empty file fires each statement trigger once, as COPY FROM does" \
		"$(load at "$(imp $i at empty)")" "$HT0"
done
# one call over a directory of two files is one statement: an INSERT ... SELECT of
# both files' rows is the oracle
counts="SELECT count(*) FILTER (WHERE e = 's_bs') || ' ' || count(*) FILTER (WHERE e LIKE 'r_br:%') || ' ' || count(*) FILTER (WHERE e LIKE 'r_ar:%') || ' ' || count(*) FILTER (WHERE e = 's_as') || ' ' || string_agg(e, '') FILTER (WHERE e LIKE 's_nt:%') FROM ev;"
psql_run "TRUNCATE ht; TRUNCATE ev; INSERT INTO ht SELECT * FROM src UNION ALL SELECT * FROM src;" >/dev/null
HT2="$(q "$counts")"
check "premise: an INSERT ... SELECT of two copies of the rows into a heap table fires each statement trigger once and each row trigger per row" \
	"$HT2" "1 8 6 1 s_nt:6/6100"
psql_run "TRUNCATE at; TRUNCATE ev;" >/dev/null
check "import_parquet of a directory of two files fires each statement trigger once, as one INSERT does" \
	"$(q "SELECT pgcolumnar.import_parquet('at', '$DIR/two');")|$(q "$counts")" "6|$HT2"

# --- foreign keys ----------------------------------------------------------------
check "premise: COPY FROM into a heap table refuses the row whose key is not in the referenced table" \
	"$(outcome "$(copy hfk)" hfk | cut -d'|' -f1,4)" "23503|rows=0"
for i in arrow parquet; do
	for t in fk fki; do
		check "import_$i into $t refuses the row with no referenced key as an INSERT does, and stores nothing" \
			"$(outcome "$(imp $i $t)" $t)" "$(outcome "INSERT INTO $t VALUES (4, 40);" $t)"
	done
	check "import_$i into fk4, whose foreign key every row satisfies, stores every row" \
		"$(outcome "$(imp $i fk4)" fk4)" "ok|rows=4"
done
check "premise: a heap table's deferred foreign key refuses COPY FROM at COMMIT, and not when the key arrives before it" \
	"$(outcome "BEGIN; $(copy hfkd) COMMIT;" hfkd | cut -d'|' -f1,4) $(outcome "BEGIN; $(copy hfkd) INSERT INTO ip VALUES (40); COMMIT;" hfkd)" \
	"23503|rows=0 ok|rows=4"
psql_run "TRUNCATE hfkd; DELETE FROM ip WHERE p = 40;" >/dev/null
for i in arrow parquet; do
	check "import_$i into fkd, whose foreign key is deferred, is refused at COMMIT as an INSERT is" \
		"$(outcome "BEGIN; $(imp $i fkd) COMMIT;" fkd)" "$(outcome "BEGIN; INSERT INTO fkd VALUES (4, 40); COMMIT;" fkd)"
	check "import_$i into fkd commits when the missing key is inserted before COMMIT" \
		"$(outcome "BEGIN; $(imp $i fkd) INSERT INTO ip VALUES (40); COMMIT;" fkd)" "ok|rows=4"
	psql_run "TRUNCATE fkd; DELETE FROM ip WHERE p = 40;" >/dev/null
done

# --- a BEFORE trigger runs before the generated columns and the constraints ------
check "premise: COPY FROM into a heap table refuses the row its BEFORE trigger raised past the CHECK" \
	"$(outcome "$(copy hckb)" hckb | cut -d'|' -f1,3,4)" "23514|Failing row contains (3, 3000).|rows=0"
check "premise: COPY FROM into a heap table stores the file when its BEFORE trigger skips the one row the CHECK refuses" \
	"$(outcome "$(copy hcks)" hcks)" "ok|rows=3"
HGB="$(psql_run "TRUNCATE hgb;" >/dev/null; sql "COPY hgb (id, v) FROM '$DIR/src.csv' CSV;" >/dev/null; q "SELECT string_agg(id || '=' || v || '=' || g, ',' ORDER BY id) FROM hgb;")"
check "premise: COPY FROM into a heap table computes the generated column from the row the BEFORE trigger returned" \
	"$HGB" "1=10=11,3=3000=3001,4=40=41"
for i in arrow parquet; do
	check "import_$i into ckb refuses the row its BEFORE trigger raised past the CHECK, as an INSERT does" \
		"$(outcome "$(imp $i ckb)" ckb)" "$(outcome "INSERT INTO ckb VALUES (3, 30);" ckb)"
	check "import_$i into cks stores the file, its BEFORE trigger skipping the one row the CHECK refuses" \
		"$(outcome "$(imp $i cks)" cks)" "ok|rows=3"
	psql_run "TRUNCATE gb;" >/dev/null
	check "import_$i into gb computes the generated column from the row the BEFORE trigger returned, as COPY FROM does" \
		"$(q "$(imp $i gb src3)")|$(q "SELECT string_agg(id || '=' || v || '=' || g, ',' ORDER BY id) FROM gb;")" "3|$HGB"
done

HTB="$(psql_run "TRUNCATE htb;" >/dev/null; sql "$(copy htb srct)" >/dev/null; q "SELECT string_agg(id || '=' || s, ',' ORDER BY id) FROM htb;")"
check "premise: COPY FROM into a heap table stores the text its BEFORE trigger rewrote" \
	"$HTB" "1=A-aaa1,2=B-bbb2,3=C-ccc3,4=D-ddd4"
for i in arrow parquet; do
	psql_run "TRUNCATE tb;" >/dev/null
	check "import_$i into tb stores the text its BEFORE trigger rewrote, as COPY FROM does" \
		"$(q "$(imp $i tb srct)")|$(q "SELECT string_agg(id || '=' || s, ',' ORDER BY id) FROM tb;")" "4|$HTB"
done

# --- a partition, named directly ---------------------------------------------------
HPP="$(load hpp1 "$(copy hpp1)")"
check "premise: COPY FROM into a heap partition fires its own statement trigger and the row triggers it inherited, and not its parent's statement trigger" \
	"$HPP" "3|p_bs,r_br:1=10,r_br:2=20,r_br:3=30,r_br:4=40,r_ar:1=10,r_ar:3=3000,r_ar:4=40|1=10,3=3000,4=40"
for i in arrow parquet; do
	check "import_$i into the partition pp1 fires the triggers COPY FROM into it fires" \
		"$(load pp1 "$(imp $i pp1)")" "$HPP"
done

check "premise: COPY FROM into a heap partition refuses the row its BEFORE trigger moved outside the bound of the partition" \
	"$(outcome "$(copy hpm1)" hpm1 | cut -d'|' -f1,3,4)" "23514|Failing row contains (300, 30).|rows=0"
for i in arrow parquet; do
	check "import_$i into the partition pm1 refuses the row its BEFORE trigger moved outside the bound, as an INSERT does" \
		"$(outcome "$(imp $i pm1)" pm1)" "$(outcome "INSERT INTO pm1 VALUES (3, 30);" pm1)"
done

# --- WHEN, DISABLE TRIGGER, ENABLE ALWAYS and REPLICA, session_replication_role ---
HWT="$(load hwt "$(copy hwt)")"
check "premise: COPY FROM into a heap table fires a row trigger only for the rows its WHEN condition holds for" \
	"$HWT" "4|r_bw:2=20,r_bw:4=40,r_aw:2=20,r_aw:3=30,r_aw:4=40|1=10,2=20,3=30,4=40"
HDT="$(load hdt "$(copy hdt)")"
check "premise: COPY FROM into a heap table fires neither the disabled trigger nor the REPLICA one" \
	"$HDT" "4|t_a:1=10,t_o:1=10,t_a:2=20,t_o:2=20,t_a:3=30,t_o:3=30,t_a:4=40,t_o:4=40|1=10,2=20,3=30,4=40"
REPLICA="SET session_replication_role = replica;"
HDTR="$(load hdt "$(copy hdt)" "$REPLICA")"
check "premise: COPY FROM into a heap table under session_replication_role replica fires the ALWAYS and REPLICA triggers only" \
	"$HDTR" "4|t_a:1=10,t_r:1=10,t_a:2=20,t_r:2=20,t_a:3=30,t_r:3=30,t_a:4=40,t_r:4=40|1=10,2=20,3=30,4=40"
check "premise: COPY FROM into a heap table under session_replication_role replica does not check the foreign key" \
	"$(outcome "$REPLICA $(copy hfk)" hfk)" "ok|rows=4"
for i in arrow parquet; do
	check "import_$i into wt fires a row trigger only where its WHEN condition holds, as COPY FROM does" \
		"$(load wt "$(imp $i wt)")" "$HWT"
	check "import_$i into dt fires neither the disabled trigger nor the REPLICA one, as COPY FROM does" \
		"$(load dt "$(imp $i dt)")" "$HDT"
	check "import_$i into dt under session_replication_role replica fires the triggers COPY FROM fires" \
		"$(load dt "$(imp $i dt)" "$REPLICA")" "$HDTR"
	check "import_$i into fk under session_replication_role replica does not check the foreign key, as COPY FROM does not" \
		"$(outcome "$REPLICA $(imp $i fk)" fk)" "ok|rows=4"
done

# --- an index and a row trigger leave nothing pinned --------------------------------
for i in arrow parquet; do
	off="$(pgc_pg "wc -c < '$PGC_LOGFILE'" 2>/dev/null)"
	psql_run "TRUNCATE li;" >/dev/null
	out="$(sql "$(imp $i li)" 2>&1)"
	client="$(grep -c 'WARNING' <<<"$out")"
	log="$(pgc_pg "tail -c +$((${off:-0} + 1)) '$PGC_LOGFILE' | grep -c 'WARNING'" 2>/dev/null)"
	check "import_$i into a table with an index and a row trigger raises no WARNING, to the client or in the server log" \
		"$out|client=$client|log=${log:-unread}" "4|client=0|log=0"
done

rm -rf "$DIR"
pgc_summary
