#!/usr/bin/env bash
#
# pgColumnar: pgcolumnar.parallel_copy can refuse a load it has already done
# (#403 item 7).
#
# THE DEFECT. A committed load whose acknowledgement the client never sees is
# retried, and the rows go in twice. Measured before this change: the same file
# loaded twice into the same table gives 100,000 rows and then 200,000.
#
# WHY THE UNIT IS THE WHOLE LOAD, not a "part". The paper this comes from keeps
# hashes of the last N inserted PARTS, because there each part commits on its
# own. pgcolumnar.parallel_copy is atomic through 2PC: the loaders PREPARE and a
# coordinator commits all or none, proved by a malformed row at line 50,001
# leaving 0 rows and 0 prepared transactions. Parts never commit independently
# here, so a part hash would deduplicate nothing that is not already
# all-or-nothing. The load is the unit.
#
# WHY IT IS OPT-IN. Discarding rows a client asked to insert is not SQL INSERT
# behaviour. It is off unless asked for, it is scoped to the bulk-load path, and
# it says what it skipped rather than returning a silent 0.
#
# WHAT MAKES TWO LOADS "THE SAME". The SHA-256 of the file's bytes, so a file
# that changed at the same path is a different load and is loaded. Path, size
# and mtime would all call that file the same one.
#
# THE ORDER OF THE TWO WRITES IS THE SAFETY ARGUMENT. The data commits first and
# the fingerprint is recorded after. A crash between them leaves data with no
# fingerprint, so a retry loads again -- which is exactly today's behaviour and
# is the safe direction. The reverse order would leave a fingerprint with no
# data, and a later load would be refused for rows that were never stored.
#
# RUN THIS AGAINST A BUILD WITH OpenSSL. The coordinator fingerprints the file
# from inside a transaction, and that is not tidiness: on a --with-openssl build
# pg_cryptohash_create registers the hash context with CurrentResourceOwner,
# which is NULL outside a transaction, and the coordinator segfaults. A build
# without OpenSSL uses the in-core SHA-2, touches no resource owner, and passes.
# This suite therefore passed on the local source builds and crashed on CI's
# packaged PostgreSQL until the transaction was added.
#
# Usage:  test/parallel_copy_dedup.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
export PGC_EXTRA_CONF=$'max_prepared_transactions=8\nmax_worker_processes=16'
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

DATADIR="$PGC_WORKDIR/pcdedup"
mkdir -p "$DATADIR"; chmod 777 "$DATADIR"
if [ "$(id -u)" = "0" ]; then chown postgres "$DATADIR"; fi

# The coordinator reads the file 256 KiB at a time (PCOPY_FINGERPRINT_BUFSZ). The
# changed file G differs from F ONLY in its last row, and 25,000 rows put that row
# past the first read. When G differed from its first bytes and the file fitted in
# one read, a fingerprint of the first read alone loaded G as a change and this
# suite passed 14 of 14.
ROWS=25000
F="$DATADIR/load.txt"
G="$DATADIR/other.txt"

psql_run "COPY (SELECT g AS id, 'v'||g AS txt FROM generate_series(1,$ROWS) g)
          TO '$F' WITH (FORMAT text);" >/dev/null
psql_run "COPY (SELECT g AS id, CASE WHEN g = $ROWS THEN 'changed' ELSE 'v'||g END AS txt
          FROM generate_series(1,$ROWS) g) TO '$G' WITH (FORMAT text);" >/dev/null

q() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-c "$1" 2>&1 | tail -1
}

# The SHA-256 of each file's bytes, computed by the server from the file itself.
sha() { q "SELECT encode(sha256(pg_read_binary_file('$1')), 'hex')"; }
sha_f="$(sha "$F")"
sha_g="$(sha "$G")"
check_num "premise: the changed row lies past the first 256 KiB of the file" \
	"$(q "SELECT ((SELECT size FROM pg_stat_file('$G'))
	        - octet_length('$ROWS'||E'\tchanged\n') >= 262144)::int")" 1

mk() { psql_run "DROP TABLE IF EXISTS $1; CREATE TABLE $1 (id int, txt text) USING pgcolumnar;" >/dev/null; }

# ---- the control: without dedup the retry doubles the table ----------------
mk pcd_plain
r1="$(q "SELECT pgcolumnar.parallel_copy('pcd_plain','$F',4)")"
r2="$(q "SELECT pgcolumnar.parallel_copy('pcd_plain','$F',4)")"
# Not premises (#1339): dedup is pgcolumnar's own default, and forcing it on reddens
# both of these.
check "without dedup a repeated load doubles the table, which is the defect" \
	"$(q "SELECT count(*) FROM pcd_plain")" "$(( ROWS * 2 ))"
check "and each of those loads reported its rows" "$r1/$r2" "$ROWS/$ROWS"

# ---- the same load twice, with dedup --------------------------------------
mk pcd
d1="$(q "SELECT pgcolumnar.parallel_copy('pcd','$F',4,true)")"
c1="$(q "SELECT count(*) FROM pcd")"
# All of psql's output, NOTICE included: the header promises the skip says so.
o2="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
	-c "SELECT pgcolumnar.parallel_copy('pcd','$F',4,true)" 2>&1)"
d2="$(printf '%s\n' "$o2" | tail -1)"
c2="$(q "SELECT count(*) FROM pcd")"
echo "-- dedup on: load 1 returned $d1 (table $c1), load 2 returned $d2 (table $c2)"

check "the first load stores its rows normally (#403 item 7)" "$c1" "$ROWS"
check "and reports them" "$d1" "$ROWS"
check "the second load of the same file stores nothing (#403 item 7)" "$c2" "$ROWS"
check "and reports 0 rather than claiming it loaded them" "$d2" "0"
check_num "and says in a NOTICE that it skipped the load, rather than returning a silent 0" \
	"$(printf '%s\n' "$o2" | grep -c 'NOTICE:  pgcolumnar.parallel_copy skipped a load already applied to "pcd"')" 1

# ---- a changed file at the same path is a different load -------------------
cp "$G" "$F"
d3="$(q "SELECT pgcolumnar.parallel_copy('pcd','$F',4,true)")"
c3="$(q "SELECT count(*) FROM pcd")"
echo "-- after replacing the file at the same path: returned $d3, table $c3"
check "a changed file at the same path is loaded, not skipped (#403 item 7)" "$c3" "$(( ROWS * 2 ))"
check "and reports the rows it loaded" "$d3" "$ROWS"

# ---- the fingerprint is per table -----------------------------------------
mk pcd_other
d4="$(q "SELECT pgcolumnar.parallel_copy('pcd_other','$F',4,true)")"
check "the same file loads into a DIFFERENT table (the record is per table)" \
	"$(q "SELECT count(*) FROM pcd_other")" "$ROWS"
check "and reports its rows" "$d4" "$ROWS"

# ---- dedup off still loads twice, on the same table ------------------------
d5="$(q "SELECT pgcolumnar.parallel_copy('pcd_other','$F',4,false)")"
check "asking for no dedup loads again even though the file is on record" \
	"$(q "SELECT count(*) FROM pcd_other")" "$(( ROWS * 2 ))"
check "and reports those rows too" "$d5" "$ROWS"

# ---- the record itself -----------------------------------------------------
check "the skipped load left exactly one record for that table and file" \
	"$(q "SELECT count(*) FROM pgcolumnar.load_fingerprint
	      WHERE relation_oid = 'pcd'::regclass")" "2"

# The SHA-256 of the file's bytes, not of some part of them: the two records are
# exactly the two files' digests, in load order.
check_text "the records hold the SHA-256 of each loaded file's bytes" \
	"$(q "SELECT string_agg(encode(fingerprint, 'hex'), ',' ORDER BY loaded_at)
	      FROM pgcolumnar.load_fingerprint WHERE relation_oid = 'pcd'::regclass")" \
	"$sha_f,$sha_g"

check "no prepared transaction leaked through any of it" \
	"$(q "SELECT count(*) FROM pg_prepared_xacts")" "0"

# ---- the fingerprints follow the rows (#2318) ------------------------------
#
# A fingerprint says "this file's rows are in this table". Before #2318 nothing
# deleted it, so it outlived the rows: after TRUNCATE a dedup load of the same
# file loaded 0 rows into an empty table and reported success, and after DROP the
# rows for the dead oid stayed, for any later table that reuses the oid to trip
# over. Now TRUNCATE and DROP delete the table's fingerprints, as catalog deletes,
# so a TRUNCATE or DROP that rolls back keeps them. A rewrite that keeps the rows
# (pgcolumnar.vacuum, pgcolumnar.cluster, compact_rewrite, an ALTER TYPE) keeps
# them too, because the claim is still true. A partition's TRUNCATE or DROP also
# deletes its ancestors' fingerprints, whose rows it removed, and not its
# siblings'.
FP="$DATADIR/fp2318.txt"
HALF=$(( ROWS / 2 ))
LO="$DATADIR/fp2318_lo.txt"
HI="$DATADIR/fp2318_hi.txt"
psql_run "COPY (SELECT g AS id, 'v'||g AS txt FROM generate_series(1,$ROWS) g)
          TO '$FP' WITH (FORMAT text);" >/dev/null
psql_run "COPY (SELECT g AS id, 'v'||g AS txt FROM generate_series(1,$HALF) g)
          TO '$LO' WITH (FORMAT text);" >/dev/null
psql_run "COPY (SELECT g AS id, 'v'||g AS txt FROM generate_series($HALF + 1,$ROWS) g)
          TO '$HI' WITH (FORMAT text);" >/dev/null

ld() { q "SELECT pgcolumnar.parallel_copy('$1','$2',2,true)"; }
fpn() { q "SELECT count(*) FROM pgcolumnar.load_fingerprint WHERE relation_oid = $1"; }
cnt() { q "SELECT count(*) FROM $1"; }
fnode() { q "SELECT pg_relation_filenode('$1')"; }

# TRUNCATE, then the same file again
mk fp_tr
t1="$(ld fp_tr "$FP")"
check "premise: the first dedup load stored its rows and one fingerprint" \
	"$t1/$(cnt fp_tr)/$(fpn "'fp_tr'::regclass")" "$ROWS/$ROWS/1"
psql_run "TRUNCATE fp_tr" >/dev/null
check "TRUNCATE deletes the table's load fingerprints (#2318)" "$(fpn "'fp_tr'::regclass")" "0"
t2="$(ld fp_tr "$FP")"
echo "-- after TRUNCATE: dedup reload returned $t2, table $(cnt fp_tr)"
check "a dedup load after TRUNCATE loads the file again (#2318)" "$(cnt fp_tr)" "$ROWS"
check "and reports its rows, not 0" "$t2" "$ROWS"

# a TRUNCATE that rolls back leaves the rows, so it leaves the claim
mk fp_rb
t1="$(ld fp_rb "$FP")"
psql_run "BEGIN; TRUNCATE fp_rb; ROLLBACK;" >/dev/null
check "a TRUNCATE that rolls back keeps the fingerprint (#2318)" "$(fpn "'fp_rb'::regclass")" "1"
t2="$(ld fp_rb "$FP")"
check "so a dedup reload after it stores nothing, since the rows are still there" \
	"$t1/$(cnt fp_rb)" "$ROWS/$ROWS"
check "and that reload reports 0" "$t2" "0"

# The second TRUNCATE in one transaction takes the non-transactional path
# (relation_nontransactional_truncate), because the first gave the table its
# storage in this transaction. parallel_copy cannot run inside a transaction
# block, so the record between the two is written by hand.
mk fp_nt
check "a second TRUNCATE in one transaction deletes a fingerprint recorded after the first (#2318)" \
	"$(q "BEGIN; TRUNCATE fp_nt;
	      INSERT INTO pgcolumnar.load_fingerprint (relation_oid, fingerprint, rows)
	        VALUES ('fp_nt'::regclass, sha256('x'), 1);
	      TRUNCATE fp_nt; COMMIT;
	      SELECT count(*) FROM pgcolumnar.load_fingerprint WHERE relation_oid = 'fp_nt'::regclass")" "0"

# DROP, rolled back and then for real
mk fp_dr
ld fp_dr "$FP" >/dev/null
dr_oid="$(q "SELECT 'fp_dr'::regclass::oid")"
check "premise: the table to drop has a fingerprint" "$(fpn "$dr_oid")" "1"
psql_run "BEGIN; DROP TABLE fp_dr; ROLLBACK;" >/dev/null
check "a DROP that rolls back keeps it (#2318)" "$(fpn "$dr_oid")" "1"
psql_run "DROP TABLE fp_dr" >/dev/null
check "DROP TABLE deletes the dropped table's load fingerprints (#2318)" "$(fpn "$dr_oid")" "0"

# Rewrites that keep the rows keep the claim. Each verb gets its own table, and
# the reload must store nothing.
mk fp_vac
ld fp_vac "$FP" >/dev/null
n0="$(fnode fp_vac)"
psql_run "SELECT pgcolumnar.vacuum('fp_vac')" >/dev/null
check "premise: pgcolumnar.vacuum gave the table new storage" \
	"$(q "SELECT (pg_relation_filenode('fp_vac') <> $n0)::int")" "1"
r="$(ld fp_vac "$FP")"
check "after pgcolumnar.vacuum the fingerprint stays and a dedup reload stores nothing (#2318)" \
	"$(fpn "'fp_vac'::regclass")/$(cnt fp_vac)/$r" "1/$ROWS/0"

mk fp_cl
ld fp_cl "$FP" >/dev/null
n0="$(fnode fp_cl)"
psql_run "SELECT pgcolumnar.cluster('fp_cl', 'id')" >/dev/null
check "premise: pgcolumnar.cluster gave the table new storage" \
	"$(q "SELECT (pg_relation_filenode('fp_cl') <> $n0)::int")" "1"
r="$(ld fp_cl "$FP")"
check "after pgcolumnar.cluster the fingerprint stays and a dedup reload stores nothing (#2318)" \
	"$(fpn "'fp_cl'::regclass")/$(cnt fp_cl)/$r" "1/$ROWS/0"

# compact_rewrite needs dead rows to rewrite: delete every third row
mk fp_cr
ld fp_cr "$FP" >/dev/null
psql_run "DELETE FROM fp_cr WHERE id % 3 = 0" >/dev/null
live="$(cnt fp_cr)"
check "premise: compact_rewrite rewrote at least one row group" \
	"$(q "SELECT (pgcolumnar.compact_rewrite('fp_cr', 0.2) > 0)::int")" "1"
r="$(ld fp_cr "$FP")"
check "after compact_rewrite the fingerprint stays and a dedup reload stores nothing (#2318)" \
	"$(fpn "'fp_cr'::regclass")/$(cnt fp_cr)/$r" "1/$live/0"

mk fp_at
ld fp_at "$FP" >/dev/null
n0="$(fnode fp_at)"
psql_run "ALTER TABLE fp_at ALTER COLUMN id TYPE bigint" >/dev/null
check "premise: ALTER COLUMN TYPE rewrote the table into new storage" \
	"$(q "SELECT (pg_relation_filenode('fp_at') <> $n0)::int")" "1"
r="$(ld fp_at "$FP")"
check "after an ALTER COLUMN TYPE rewrite the fingerprint stays and a dedup reload stores nothing (#2318)" \
	"$(fpn "'fp_at'::regclass")/$(cnt fp_at)/$r" "1/$ROWS/0"

# A partitioned table. Loads into each partition: TRUNCATE of one deletes its own
# fingerprints and not its sibling's.
mkpart() {
	psql_run "DROP TABLE IF EXISTS $1;
	          CREATE TABLE $1 (id int, txt text) PARTITION BY RANGE (id);
	          CREATE TABLE ${1}_1 PARTITION OF $1 FOR VALUES FROM (1) TO ($HALF + 1) USING pgcolumnar;
	          CREATE TABLE ${1}_2 PARTITION OF $1 FOR VALUES FROM ($HALF + 1) TO (MAXVALUE) USING pgcolumnar;" >/dev/null
}
mkpart fp_pt
ld fp_pt_1 "$LO" >/dev/null
ld fp_pt_2 "$HI" >/dev/null
check "premise: each partition has a fingerprint and its half of the rows" \
	"$(fpn "'fp_pt_1'::regclass")/$(fpn "'fp_pt_2'::regclass")/$(cnt fp_pt)" "1/1/$ROWS"
psql_run "TRUNCATE fp_pt_1" >/dev/null
check "TRUNCATE of one partition deletes that partition's fingerprints (#2318)" \
	"$(fpn "'fp_pt_1'::regclass")" "0"
check "and keeps its sibling's" "$(fpn "'fp_pt_2'::regclass")" "1"
r1="$(ld fp_pt_1 "$LO")"
r2="$(ld fp_pt_2 "$HI")"
check "a dedup reload into the truncated partition loads its rows again" "$r1/$(cnt fp_pt_1)" "$HALF/$HALF"
check "and one into its sibling still stores nothing" "$r2/$(cnt fp_pt_2)" "0/$(( ROWS - HALF ))"

# Loads into the partitioned table itself: its fingerprints go with a TRUNCATE of
# it, which reaches only its partitions' storage, and with a TRUNCATE of any one
# partition, which removes some of the rows they claim.
mkpart fp_pp
ld fp_pp "$FP" >/dev/null
check "premise: a load into the partitioned table recorded a fingerprint on it" \
	"$(fpn "'fp_pp'::regclass")/$(cnt fp_pp)" "1/$ROWS"
psql_run "TRUNCATE fp_pp" >/dev/null
check "TRUNCATE of a partitioned table deletes the fingerprints of loads into it (#2318)" \
	"$(fpn "'fp_pp'::regclass")" "0"
r="$(ld fp_pp "$FP")"
check "and a dedup reload into it loads every row again" "$r/$(cnt fp_pp)" "$ROWS/$ROWS"
psql_run "TRUNCATE fp_pp_1" >/dev/null
check "TRUNCATE of one partition also deletes its parent's fingerprints, whose rows it removed" \
	"$(fpn "'fp_pp'::regclass")" "0"
ld fp_pp "$FP" >/dev/null
pp_oid="$(q "SELECT 'fp_pp'::regclass::oid")"
check "premise: the partitioned table to drop has a fingerprint" "$(fpn "$pp_oid")" "1"
psql_run "DROP TABLE fp_pp" >/dev/null
check "DROP of a partitioned table deletes its load fingerprints (#2318)" "$(fpn "$pp_oid")" "0"

# A partitioned table with no partitions left. Dropping a parent drops its
# partitions too, and each of those deletes its ancestors' fingerprints, so only a
# parent whose partitions were detached first reaches the parent's own DROP.
mkpart fp_pd
ld fp_pd "$FP" >/dev/null
psql_run "ALTER TABLE fp_pd DETACH PARTITION fp_pd_1; ALTER TABLE fp_pd DETACH PARTITION fp_pd_2;" >/dev/null
pd_oid="$(q "SELECT 'fp_pd'::regclass::oid")"
check "premise: a partitioned table with every partition detached keeps the fingerprint of a load into it" \
	"$(fpn "$pd_oid")/$(q "SELECT count(*) FROM pg_inherits WHERE inhparent = $pd_oid")" "1/0"
psql_run "DROP TABLE fp_pd" >/dev/null
check "DROP of a partitioned table with no partitions deletes its load fingerprints (#2318)" "$(fpn "$pd_oid")" "0"

check "no prepared transaction leaked through the #2318 arms" \
	"$(q "SELECT count(*) FROM pg_prepared_xacts")" "0"

pgc_summary
