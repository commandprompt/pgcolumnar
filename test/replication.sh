#!/usr/bin/env bash
#
# pgColumnar physical replication and standby redo (#241).
#
# recovery.sh covers crash redo in place, on the same data directory. This is the
# other half: pg_basebackup to a second cluster, stream a columnar workload, and
# assert the standby's tables match the primary after replay. Nothing before this
# stood up a replica; wal_envelope.sh only greps the C source for the envelope
# around the one direct XLogInsert.
#
# What this suite is really testing, stated precisely, because the issue that
# asked for it got the premise wrong:
#
#   Every WAL record this extension emits is a CORE record type. The data pages
#   go through log_newpage / log_newpage_buffer (RM_XLOG_ID), the truncates are
#   XLogInsert(RM_SMGR_ID, XLOG_SMGR_TRUNCATE), and a reuse of freed space first
#   writes core's XLOG_BTREE_REUSE_PAGE, whose redo only resolves a standby
#   snapshot conflict (#2440). There is no custom
#   resource manager, so redo is core's and a standby does NOT need this module
#   loaded to replay correctly. It needs the module to READ a columnar table,
#   because that requires the table access method handler, which is a different
#   thing from replaying the bytes.
#
# Scenario 3 tests exactly that distinction, and it is the one worth having: it
# is the standing WAL constraint (no new WAL semantics, replay must work on a
# stock binary) turned into an assertion instead of an argument.
#
# Scenario 5 (#2440) is about what a standby reader sees while the primary reuses
# a freed byte range: its old rows, or the 40001 recovery conflict, never other
# rows.
#
# Usage:  test/replication.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

SB_DIR="$PGC_WORKDIR/standby"
SB_LOG="$PGC_WORKDIR/standby.log"
# A second, restore-only cluster. See the "restore in isolation" block: it exists
# to take streaming out of the picture entirely.
RS_DIR="$PGC_WORKDIR/restore"
RS_LOG="$PGC_WORKDIR/restore.log"

# The standby needs a port of its own, and PGC_PORT + 1 is the one choice that
# cannot work. run_all_versions.sh hands each suite a port by walking upward from
# a base, one per suite per major, so PGC_PORT + 1 is the NEXT suite's primary by
# construction. It passes standalone and fails in the matrix, which is exactly
# what it did: green on PG17 alone, red on PG18 inside the matrix.
#
# Draws from below the ephemeral floor, and from a band the matrix's own walk
# does not reach.
#
# The old band was 30000-38999. The ephemeral range on this box starts at 32768,
# so most of that band was inside it, and this is where that cost the most: the
# standby is started LATE, long after the port was chosen, which is the widest
# possible window for an outbound connection to be assigned the same local port.
# The result was
#
#     could not bind IPv4 address "127.0.0.1": Address already in use
#
# with nothing listening before or after -- a standby that never started, checks
# that compared against an empty result, and a failure that moved majors every
# run. portlib.sh carries the full account.
#
# Probing for free is kept, but it is now meaningful: below the floor, a port that
# probes free is still free when the standby binds it, because the kernel does not
# allocate from here.
#
# Delegates to portlib's picker rather than keeping a second copy of the same
# walk. This function WAS that second copy, and it carried the #548 defect the
# original had: no wrap at the ceiling, so a seed landing on hi-1 scanned one
# port and reported the band full with the band empty. Two copies of a walk is
# how one of them gets fixed.
pick_sb_port() {
	pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI"
}
SB_PORT="$(pick_sb_port)"
if [ -z "$SB_PORT" ]; then
	echo "FAIL  no free port for the standby in [$PGC_AUX_PORT_LO,$PGC_AUX_PORT_HI): the picker swept the whole band"
	PGC_FAIL=1
	pgc_summary
fi
RS_PORT="$(pick_sb_port)"
# An empty pick would reach pgc_port_free "" below and probe nothing. Not
# reachable with a dedicated 2000-port band and one replication run at a time,
# but an unreachable branch that silently probes the empty string is the kind of
# thing that stops being unreachable when the band is resized.
if [ -z "$RS_PORT" ]; then
	echo "FAIL  no free port for the restore cluster in [$PGC_AUX_PORT_LO,$PGC_AUX_PORT_HI): the picker swept the whole band"
	PGC_FAIL=1
	pgc_summary
fi
#
# Both draws return the SAME port by construction: $$ inside $( ) is the
# invoking shell's PID, not the subshell's, so pick_sb_port is deterministic
# within a run. This loop exists to step off that collision, and it is expected
# to run at least once.
#
# It WRAPS to the band floor and is bounded by the band width (#548). It used to
# increment and hard-fail at PGC_AUX_PORT_HI, so a seed landing on hi-1 failed
# immediately with all 2000 ports free beneath it: about 1 run in 2000 per
# replication run, which across five majors is roughly 1 CI run in 400 and
# matches the observed "rare, unattributable, moves between majors".
#
# The bound is what makes the failure message honest. Sweeping the whole band
# and finding it full is a different fact from walking off the end of it, and
# they want different responses from whoever reads the log; the old message
# asserted the first when only the second had been established.
_rs_width=$(( PGC_AUX_PORT_HI - PGC_AUX_PORT_LO ))
_rs_tries=0
while [ "$RS_PORT" = "$SB_PORT" ] || ! pgc_port_free "$RS_PORT"; do
	RS_PORT=$(( PGC_AUX_PORT_LO + ((RS_PORT - PGC_AUX_PORT_LO + 1) % _rs_width) ))
	_rs_tries=$(( _rs_tries + 1 ))
	if [ "$_rs_tries" -ge "$_rs_width" ]; then
		echo "FAIL  no free port for the restore: swept all $_rs_width ports in [$PGC_AUX_PORT_LO,$PGC_AUX_PORT_HI) and every one was busy or the standby's"
		PGC_FAIL=1
		pgc_summary
	fi
done
echo "-- primary port $PGC_PORT, standby port $SB_PORT"

# ---------------------------------------------------------------------------
# Standby lifecycle
# ---------------------------------------------------------------------------

sb_q() {   # query the STANDBY
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$SB_PORT" -U postgres \
		-d "$PGC_DB" -At -c "$1" 2>/dev/null || true
}

sb_stop() {
	pgc_pg "pg_ctl -D '$SB_DIR' stop -m immediate -w" >/dev/null 2>&1 || true
}

# Start the standby and wait until it actually answers, rather than trusting
# pg_ctl -w.
#
# pg_ctl -w gives up after 60s by default and its exit status was being
# discarded, so under the full matrix -- six suites and their clusters on one box
# -- the standby sometimes had not reached a consistent state in time, and the
# suite carried on and reported twelve empty-result failures downstream. One
# unreachable standby should say so once, with its log, not cascade.
sb_start() {
	local i
	pgc_pg "pg_ctl -D '$SB_DIR' -l '$SB_LOG' -t 120 start -w" >/dev/null 2>&1
	for i in $(seq 1 120); do
		[ "$(sb_q 'SELECT 1')" = 1 ] && return 0
		sleep 0.5
	done
	echo "  standby did not accept connections; last 15 lines of its log:"
	pgc_pg "tail -15 '$SB_LOG'" 2>/dev/null | sed 's/^/    /'
	return 1
}

rs_q() {   # query the RESTORE-ONLY cluster
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$RS_PORT" -U postgres \
		-d "$PGC_DB" -At -c "$1" 2>/dev/null || true
}

rs_stop() {
	pgc_pg "pg_ctl -D '$RS_DIR' stop -m immediate -w" >/dev/null 2>&1 || true
}

rs_start() {
	local i
	# pg_ctl's own output is kept, not discarded: when it is the thing that
	# failed, sending it to /dev/null leaves nothing to read but an empty query
	# result, and "the cluster did not answer" is not a diagnosis.
	pgc_pg "pg_ctl -D '$RS_DIR' -l '$RS_LOG' -t 180 start -w" >"$PGC_WORKDIR/rs_ctl.log" 2>&1
	for i in $(seq 1 240); do
		[ "$(rs_q 'SELECT 1')" = 1 ] && return 0
		sleep 0.5
	done
	echo "  restore cluster did not accept connections on port $RS_PORT"
	echo "  pg_ctl said:"
	sed 's/^/    /' "$PGC_WORKDIR/rs_ctl.log" 2>/dev/null | tail -10
	echo "  is anything listening on $RS_PORT: $(pgc_port_free "$RS_PORT" && echo no || echo yes)"
	echo "  restore cluster log:"
	pgc_pg "tail -25 '$RS_LOG'" 2>/dev/null | sed 's/^/    /'
	return 1
}

# Stop both extra clusters before the ordinary teardown takes the primary away.
sb_teardown() { sb_stop; rs_stop; pgc_teardown; }
trap sb_teardown EXIT

# Wait until the standby has replayed at least the primary's current LSN.
# Polls rather than sleeping a fixed amount: a fixed sleep is either flaky or
# slow, and on a loaded box it is both.
# The return value is deliberately not ignored by callers -- see sync_or_fail.
#
# 360 half-second attempts (3 minutes), not 60 seconds. Under the six-way matrix
# this box has been observed taking a 34-second checkpoint, and a standby that is
# merely slow is not a standby that is broken. A too-short budget here does not
# report "the standby was slow"; it silently returns 1, every comparison after it
# reads pre-sync state, and the suite fails on a content mismatch that names the
# wrong thing entirely.
sync_standby() {
	local target i replayed
	target="$(q "SELECT pg_current_wal_lsn()")"
	for i in $(seq 1 360); do
		replayed="$(sb_q "SELECT pg_last_wal_replay_lsn()")"
		if [ -n "$replayed" ] && [ -n "$target" ] && \
		   [ "$(sb_q "SELECT '$replayed'::pg_lsn >= '$target'::pg_lsn")" = t ]; then
			return 0
		fi
		sleep 0.5
	done
	return 1
}

# Every caller goes through this. sync_standby returning 1 used to be discarded,
# so a standby that never caught up produced a cascade of downstream content
# mismatches instead of one line saying it never caught up -- the same discarded
# exit status that sb_start had, in the same suite.
sync_or_fail() {
	if sync_standby; then
		return 0
	fi
	echo "FAIL  the standby did not catch up (${1:-unnamed sync point})"
	echo "      primary lsn: $(q "SELECT pg_current_wal_lsn()")"
	echo "      standby replayed: $(sb_q "SELECT pg_last_wal_replay_lsn()")"
	echo "      standby in recovery: $(sb_q "SELECT pg_is_in_recovery()")"
	echo "      walreceiver: $(sb_q "SELECT count(*) FROM pg_stat_wal_receiver")"
	echo "      slot active: $(q "SELECT active FROM pg_replication_slots WHERE slot_name='pgc_standby'")"
	echo "      last 15 lines of the standby log:"
	pgc_pg "tail -15 '$SB_LOG'" 2>/dev/null | sed 's/^/        /'
	PGC_FAIL=1
	return 1
}

# Order-independent content hash, computed the same way on either cluster, so a
# row-order difference is not read as data divergence.
hash_primary() { q "SELECT md5(string_agg(t::text, '' ORDER BY t::text)) FROM $1 t"; }
hash_standby() { sb_q "SELECT md5(string_agg(t::text, '' ORDER BY t::text)) FROM $1 t"; }

# ---------------------------------------------------------------------------
# Base backup
# ---------------------------------------------------------------------------

psql_run "CREATE TABLE r (id int, v text) USING pgcolumnar;
	INSERT INTO r SELECT g, 'row' || g FROM generate_series(1,20000) g;" >/dev/null 2>&1

# Declared BEFORE the backup on purpose. docs/limitations.md (#267) tells users a
# physical backup preserves projections where pg_dump does not, and the claim is
# about the bytewise copy containing them -- so the projection has to exist at
# backup time or the test exercises streaming replay instead and the assertion
# names a mechanism it never ran.
psql_run "SELECT pgcolumnar.add_projection('r', 'r_pre', ARRAY['id','v'], ARRAY['id']);" >/dev/null 2>&1
proj_sql="SELECT count(*) FROM pgcolumnar.projection
	WHERE storage_id = pgcolumnar.get_storage_id('r') AND projection_id > 0"
pri_proj="$(q "$proj_sql;")"
check "the primary has a projection to preserve, before the backup runs" \
	"$pri_proj" "1"
pri_pre_rows="$(q "SELECT count(*) FROM pgcolumnar.read_projection('r','r_pre');")"
check "and it reads on the primary" "$pri_pre_rows" "20000"

# -C -S creates a physical replication slot and writes primary_slot_name into the
# standby's config, so the primary retains WAL until the standby has consumed it.
#
# Without a slot the primary is free to recycle a segment the standby still needs,
# and the standby then loops on
#     ERROR: requested WAL segment ... has already been removed
# until sync_standby gives up, after which every comparison below reads an empty
# result and the suite reports a cascade of failures that say nothing about what
# broke. That is the intermittent replication failure this suite has shown in the
# matrix: it was never a columnar defect, it was WAL retention left to chance and
# decided by checkpoint timing under parallel load.
#
# The restore-only backup further down requests a checkpoint (-c fast), which is
# precisely the event that recycles those segments, so the isolation cluster made
# a latent hole reproducible rather than introducing one.
echo "-- pg_basebackup"
pgc_pg "pg_basebackup -h 127.0.0.1 -p $PGC_PORT -U postgres -D '$SB_DIR' -R -C -S pgc_standby -X stream -c fast" \
	>/dev/null 2>&1
check "pg_basebackup produced a data directory" \
	"$(pgc_pg "test -f '$SB_DIR/PG_VERSION' && echo yes || echo no" 2>/dev/null | tr -d '[:space:]')" \
	"yes"

# The backup copies postgresql.conf, so the standby inherits
# shared_preload_libraries='pgcolumnar'. Only the port has to change.
pgc_pg "sed -i 's/^port=.*/port=$SB_PORT/' '$SB_DIR/postgresql.conf'" >/dev/null 2>&1
sb_start
check "the standby accepts connections" "$(sb_q 'SELECT 1')" "1"

# The retention fix, asserted rather than assumed: a slot that was not created, or
# that the standby is not using, leaves WAL recycling to chance again and the
# failure comes back as an unexplained flake.
check "a physical slot exists to hold WAL for the standby" \
	"$(q "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'pgc_standby' AND slot_type = 'physical'")" \
	"1"
check "and the standby is actually connected through it" \
	"$(q "SELECT active FROM pg_replication_slots WHERE slot_name = 'pgc_standby'")" \
	"t"

# ---------------------------------------------------------------------------
# The controls. Without these the rest can pass while proving nothing.
# ---------------------------------------------------------------------------

# If this were somehow the primary, every comparison below would trivially agree.
check "the standby is in recovery" "$(sb_q 'SELECT pg_is_in_recovery()')" "t"

check "the standby is a different cluster from the primary" \
	"$([ "$(sb_q 'SHOW data_directory')" != "$(q 'SHOW data_directory')" ] && echo yes || echo no)" \
	"yes"

sync_or_fail "sync 1"
check "the base backup carried the initial rows" \
	"$(hash_standby r)" "$(hash_primary r)"

# The claim docs/limitations.md makes: a physical backup preserves projections
# where pg_dump does not.
#
# #266 and #267 established the negative half with a test -- projections are keyed
# by storage_id, which a logical restore regenerates, so pg_dump cannot carry them
# and pg_dump_roundtrip.sh pins the loss. The positive half was reasoning: the
# backup is a bytewise copy, so the projection rows and the storage ids they name
# both come across unchanged. r_pre was declared before pg_basebackup ran, so it
# is genuinely in the backup and this asserts the documented mechanism.
check "pg_basebackup carried the projection catalog row, unlike pg_dump (#266)" \
	"$(sb_q "$proj_sql;")" "$pri_proj"

# Existence is not usability. The catalog row can arrive while the projection's
# own storage did not, which would read as preserved and behave as lost -- the
# same existence-versus-function gap the index point-lookup covers in
# pg_dump_roundtrip.sh. Read it on the standby and compare content, not counts.
check "and the projection's storage came across intact and readable" \
	"$(sb_q "SELECT count(*) FROM pgcolumnar.read_projection('r','r_pre');")" \
	"$pri_pre_rows"
check "with the same content the primary reads" \
	"$(sb_q "SELECT md5(string_agg(x, '' ORDER BY x)) FROM pgcolumnar.read_projection('r','r_pre') x;")" \
	"$(q "SELECT md5(string_agg(x, '' ORDER BY x)) FROM pgcolumnar.read_projection('r','r_pre') x;")"

# A distinct property, worth keeping now that it is no longer mislabelled as the
# backup one: a projection created AFTER the backup reaches the standby by WAL
# replay of the DDL and its back-fill -- the sibling of the SMGR-truncate replay
# this suite covers further down.
psql_run "SELECT pgcolumnar.add_projection('r', 'r_post', ARRAY['id','v'], ARRAY['id']);" >/dev/null 2>&1
check "the primary now has a second, post-backup projection" "$(q "$proj_sql;")" "2"

sync_or_fail "sync 2"
check "streaming replay carried a projection created after the backup" \
	"$(sb_q "$proj_sql;")" "2"
check "and that one reads on the standby too" \
	"$(sb_q "SELECT count(*) FROM pgcolumnar.read_projection('r','r_post');")" \
	"$pri_pre_rows"

# ---------------------------------------------------------------------------
# The same claim, with streaming taken out of the picture
# ---------------------------------------------------------------------------
#
# Everything above runs against a streaming standby, which would hold a
# projection whether it arrived in the backup or by replay afterwards. Declaring
# r_pre before the backup means the backup must contain it, but the assertion
# still cannot see which mechanism delivered it, so on its own it argues rather
# than proves -- the exact failing this PR set out to fix.
#
# So take a second backup and bring it up as a standalone cluster: no -R, no
# standby.signal, no primary_conninfo. It recovers to consistency from its own
# WAL and opens read-write, never connecting to the primary. Anything present in
# it came from the backup bytes, and nothing else. That is the documented claim
# with nothing left to attribute it to.
echo "-- restore in isolation (no streaming)"
# -X stream, not -X fetch. fetch collects the required WAL at the END of the
# backup, so if the primary recycled a segment while the backup ran, the backup
# itself fails -- the same retention problem the standby had, one layer up, and it
# does fail under the parallel matrix. stream opens a second connection and takes
# WAL as it is produced, using a temporary slot, so nothing it needs can be
# recycled underneath it.
#
# This is still a restore, not a standby: no -R, so no standby.signal and no
# primary_conninfo. The temporary slot exists only for the duration of the backup.
pgc_pg "pg_basebackup -h 127.0.0.1 -p $PGC_PORT -U postgres -D '$RS_DIR' -X stream -c fast" \
	>"$PGC_WORKDIR/rs_backup.log" 2>&1

# Distinguish "the backup failed" from "the cluster would not start". Without
# this they are the same empty result, and the previous matrix could not tell
# them apart.
rs_backup_ok="$(pgc_pg "test -f '$RS_DIR/PG_VERSION' && echo yes || echo no" 2>/dev/null | tr -d '[:space:]')"
if [ "$rs_backup_ok" != yes ]; then
	echo "  the restore backup failed; pg_basebackup said:"
	sed 's/^/    /' "$PGC_WORKDIR/rs_backup.log" 2>/dev/null | tail -15
fi
check "the second base backup produced a data directory" "$rs_backup_ok" "yes"

pgc_pg "sed -i 's/^port=.*/port=$RS_PORT/' '$RS_DIR/postgresql.conf'" >/dev/null 2>&1
if ! rs_start; then
	echo "FAIL  the restored cluster did not start"
	PGC_FAIL=1
fi
check "the restored cluster accepts connections" "$(rs_q 'SELECT 1')" "1"

# The control that makes the rest mean anything: if this were still following the
# primary, or were the primary, "the projection is there" would prove nothing.
check "the restored cluster is not in recovery (it is not following anyone)" \
	"$(rs_q 'SELECT pg_is_in_recovery()')" "f"
check "and has no upstream configured" \
	"$(rs_q "SELECT count(*) FROM pg_stat_wal_receiver")" "0"
check "and is a different cluster from the primary and the standby" \
	"$([ "$(rs_q 'SHOW data_directory')" != "$(q 'SHOW data_directory')" ] && \
	   [ "$(rs_q 'SHOW data_directory')" != "$(sb_q 'SHOW data_directory')" ] && \
	   echo yes || echo no)" \
	"yes"

# Both of the next two compare the restored cluster against the primary, and a
# comparison of two empty results passes while proving nothing -- so pin the
# primary side to a literal first. Without these, dropping both projections on the
# primary would turn the pair below green rather than red.
rs_pri_count="$(q "$proj_sql;")"
rs_pri_hash="$(q "SELECT md5(string_agg(x, '' ORDER BY x)) FROM pgcolumnar.read_projection('r','r_pre') x;")"
check "the primary still has both projections when the backup is taken" \
	"$rs_pri_count" "2"
check "and a non-empty projection to compare against" \
	"$([ -n "$rs_pri_hash" ] && echo yes || echo no)" "yes"

# Compared against the primary's count now, not a literal: this backup is a
# snapshot of the primary taken at this point, so both r_pre and r_post are in it.
check "a physical backup alone preserves the projections, unlike pg_dump (#266)" \
	"$(rs_q "$proj_sql;")" "$rs_pri_count"
check "and its storage, readable with the same content" \
	"$(rs_q "SELECT md5(string_agg(x, '' ORDER BY x)) FROM pgcolumnar.read_projection('r','r_pre') x;")" \
	"$rs_pri_hash"

# r_post was declared after the FIRST backup but before this one, so it is in
# these bytes too. Its presence is not the point; its absence would mean this
# backup predates it and the check above was reading a stale copy.
check "and the later projection is in this backup as well, so it is not stale" \
	"$(rs_q "SELECT count(*) FROM pgcolumnar.read_projection('r','r_post');")" \
	"$pri_pre_rows"

rs_stop

# Positive control: with replay paused, a change on the primary must NOT appear.
# This is the check that proves the comparison can fail. Everything after it is
# only meaningful because this one showed a difference is detectable.
sb_q "SELECT pg_wal_replay_pause()" >/dev/null
psql_run "INSERT INTO r SELECT g, 'paused' || g FROM generate_series(90001,90100) g;" >/dev/null 2>&1
sleep 1
check "with replay paused the standby does NOT see the new rows" \
	"$(sb_q "SELECT count(*) FROM r WHERE v LIKE 'paused%'")" "0"
sb_q "SELECT pg_wal_replay_resume()" >/dev/null
sync_or_fail "sync 3"
check "after resuming, the standby sees them" \
	"$(sb_q "SELECT count(*) FROM r WHERE v LIKE 'paused%'")" "100"

# ---------------------------------------------------------------------------
# Scenario 1: the ordinary write paths
# ---------------------------------------------------------------------------

psql_run "INSERT INTO r SELECT g, 'more' || g FROM generate_series(20001,40000) g;
	DELETE FROM r WHERE id % 7 = 0;
	UPDATE r SET v = v || '-u' WHERE id % 11 = 0;" >/dev/null 2>&1
sync_or_fail "sync 4"

check "insert, delete and update replay identically" \
	"$(hash_standby r)" "$(hash_primary r)"
check "and the row counts agree" \
	"$(sb_q 'SELECT count(*) FROM r')" "$(q 'SELECT count(*) FROM r')"

# ---------------------------------------------------------------------------
# Scenario 2: compaction, and the SMGR truncate redo the issue asked for
# ---------------------------------------------------------------------------

# Each replay arm below is about a write the primary actually made (#1341): measured,
# compact here retired nothing, because vacuum had already reclaimed every deleted
# row, so "compact replays identically" compared a state compact never touched.
# vacuum rewrites into a new relfilenode, and compact retires fully deleted row
# groups, so each is asserted to have done that first.
rg_sql="SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('r')"
fn_before="$(q "SELECT pg_relation_filenode('r')")"
psql_run "SELECT pgcolumnar.vacuum('r');" >/dev/null 2>&1
check "vacuum rewrote r into a new relfilenode on the primary" \
	"$([ -n "$fn_before" ] && [ "$(q "SELECT pg_relation_filenode('r')")" != "$fn_before" ] && echo yes || echo no)" "yes"
sync_or_fail "sync 5"
check "vacuum replays identically" "$(hash_standby r)" "$(hash_primary r)"

# A row group of its own (one INSERT is one flush), then every row of it deleted,
# so compact has exactly one group to retire.
#
# WAIT FOR THE HORIZON (#1987). compact retires a dead group only when no
# transaction is older than the DELETE, and truncate below removes a freed range
# only when no transaction is older than the compact. With one call each, a
# snapshot held by another session made them do nothing. pgc_retry_past_horizon
# calls each one again, for up to 30 s. No autovacuum on r or t from here: it
# would retire the dead groups itself, and compact would find none.
psql_run "ALTER TABLE r SET (autovacuum_enabled = false);" >/dev/null 2>&1
psql_run "INSERT INTO r SELECT g, 'doomed' || g FROM generate_series(50001,51000) g;" >/dev/null 2>&1
psql_run "DELETE FROM r WHERE v LIKE 'doomed%';" >/dev/null 2>&1
rg_before="$(q "$rg_sql")"
retired="$(pgc_retry_past_horizon 1 "SELECT pgcolumnar.compact('r');")"
echo "  (compact('r') retired/calls: $retired)"
retired="${retired%/*}"
check "compact retired the fully deleted row group on the primary" \
	"$retired|$(( ${rg_before:-0} - $(q "$rg_sql") ))" "1|1"
sync_or_fail "sync 6"
check "compact replays identically" "$(hash_standby r)" "$(hash_primary r)"

# PgColumnarTruncateMainFork is one of the direct XLogInserts in the tree
# (RM_SMGR_ID / XLOG_SMGR_TRUNCATE). wal_envelope.sh asserts the envelope around
# it by reading the source; nothing has ever executed the record, let alone
# replayed it.
#
# Getting it emitted at all is fiddly and the fixture is copied from
# native_truncate.sh rather than invented: end truncation is opt-in (GUC default
# off), and truncBlock comes from the highest LIVE row group, so a DELETE alone
# leaves the metadata in place and reclaims nothing. The trailing rows have to
# form their own row groups (small stripe and chunk limits) and then be freed by
# compact before there is any trailing region to drop.
#
# My first attempt at this used default limits and 60,000 rows, and truncate
# returned 0 every time; pg_waldump confirmed zero SMGR TRUNCATE records in the
# whole run. An assertion about replaying that record would have passed while the
# record was never written, so the primary-side precondition is asserted here
# before anything is claimed about the standby.
# One statement per call, deliberately. psql -c with several statements wraps
# them in one implicit transaction, and both set_options and compact need to be
# committed before the next step reads their effect; batching them was why the
# first version of this scenario silently reclaimed nothing.
psql_run "ALTER DATABASE $PGC_DB SET pgcolumnar.enable_end_truncation = on;" >/dev/null 2>&1
psql_run "DROP TABLE IF EXISTS t;" >/dev/null 2>&1
psql_run "CREATE TABLE t (id int, v text) USING pgcolumnar WITH (autovacuum_enabled = false);" >/dev/null 2>&1
psql_run "SELECT pgcolumnar.set_options('t', stripe_row_limit => 1000, chunk_group_row_limit => 1000);" >/dev/null 2>&1
psql_run "INSERT INTO t SELECT g, md5(g::text) FROM generate_series(1,30000) g;" >/dev/null 2>&1
sync_or_fail "sync 7"

psql_run "DELETE FROM t WHERE id > 15000;" >/dev/null 2>&1
retired_t="$(pgc_retry_past_horizon 15 "SELECT pgcolumnar.compact('t');")"
echo "  (compact('t') retired/calls: $retired_t)"
check_num "compact retired the 15 trailing row groups of t on the primary" "${retired_t%/*}" "15"
pri_before="$(q "SELECT pg_relation_size('t')")"
trunc="$(pgc_retry_past_horizon 1 "SELECT pgcolumnar.truncate('t');")"
echo "  (truncate('t') returned/calls: $trunc)"
trunc="${trunc%/*}"

# Precondition, not decoration: if this is 0 the record was never emitted and
# every standby assertion below would pass vacuously.
check "the primary actually truncated (record was emitted)" \
	"$([ -n "$trunc" ] && [ "$trunc" -gt 0 ] && echo yes || echo "no (returned ${trunc:-empty})")" \
	"yes"

pri_after="$(q "SELECT pg_relation_size('t')")"
sync_or_fail "sync 8"
sb_after="$(sb_q "SELECT pg_relation_size('t')")"

check "the standby's main fork shrank to match the primary" \
	"$([ -n "$sb_after" ] && [ "$sb_after" = "$pri_after" ] && echo yes || echo "no (primary $pri_before->$pri_after, standby $sb_after)")" \
	"yes"
check "the truncate did not cost rows on the standby" \
	"$(sb_q 'SELECT count(*) FROM t')" "$(q 'SELECT count(*) FROM t')"
check "content still matches after the truncate record" \
	"$(hash_standby t)" "$(hash_primary t)"
check "the standby is still in recovery after the truncate record" \
	"$(sb_q 'SELECT pg_is_in_recovery()')" "t"

# ---------------------------------------------------------------------------
# Scenario 3: a standby WITHOUT the module still replays
#
# This is the claim the standing WAL constraint rests on: every record emitted is
# a core type, so a stock server replays them correctly and only needs the module
# to read the tables. If this ever fails, the extension has grown WAL semantics
# that a plain PostgreSQL cannot replay, which is the thing the project has
# refused to do.
# ---------------------------------------------------------------------------

psql_run "CREATE TABLE r2 (id int, v text) USING pgcolumnar;
	INSERT INTO r2 SELECT g, 'x' || g FROM generate_series(1,5000) g;" >/dev/null 2>&1

sb_stop
pgc_pg "sed -i \"s/^shared_preload_libraries=.*/shared_preload_libraries=''/\" '$SB_DIR/postgresql.conf'" \
	>/dev/null 2>&1
sb_start
check "a standby without pgcolumnar loaded still starts" "$(sb_q 'SELECT 1')" "1"
check "and it is not running the module" \
	"$(sb_q "SELECT count(*) FROM pg_extension WHERE extname='pgcolumnar' AND '' = current_setting('shared_preload_libraries')")" \
	"1"

psql_run "INSERT INTO r2 SELECT g, 'y' || g FROM generate_series(5001,9000) g;" >/dev/null 2>&1
# The replay arm below is only about columnar WAL if the primary wrote some: a
# failed INSERT left the LSN arm and the final hash comparison green.
check "premise: the primary wrote r2's second batch while the standby ran without the module" \
	"$(q 'SELECT count(*) FROM r2')" "9000"
target_lsn="$(q 'SELECT pg_current_wal_lsn()')"
for _i in $(seq 1 120); do
	rep="$(sb_q 'SELECT pg_last_wal_replay_lsn()')"
	[ -n "$rep" ] && [ "$(sb_q "SELECT '$rep'::pg_lsn >= '$target_lsn'::pg_lsn")" = t ] && break
	sleep 0.5
done

check "it replayed columnar WAL past the primary's LSN without the module" \
	"$(sb_q "SELECT pg_last_wal_replay_lsn() >= '$target_lsn'::pg_lsn")" "t"
check "and did not PANIC (still in recovery, still answering)" \
	"$(sb_q 'SELECT pg_is_in_recovery()')" "t"

# The bytes are there; only the access method is missing. Reload the module and
# the same standby can read what it replayed while it could not.
sb_stop
pgc_pg "sed -i \"s/^shared_preload_libraries=.*/shared_preload_libraries='pgcolumnar'/\" '$SB_DIR/postgresql.conf'" \
	>/dev/null 2>&1
sb_start
sync_or_fail "sync 9"

check "with the module back, the replayed table reads correctly" \
	"$(hash_standby r2)" "$(hash_primary r2)"

# ---------------------------------------------------------------------------
# Scenario 5: a standby snapshot older than a rewrite that reuses freed space
# (#2440)
#
# A rewrite on the primary retires a row group and records its byte range in
# free_space. A later rewrite writes its new group into that range once the
# PRIMARY's horizon has passed the freeing transaction. A standby snapshot older
# than the first rewrite still sees the retired group's catalog row, so it reads
# whatever bytes the second rewrite put there: other rows, or a decode error. A
# heap prune record carries a snapshot-conflict horizon, and recovery cancels such
# a snapshot. The columnar reuse must do the same. So each arm accepts exactly two
# answers: the rows the snapshot read before the rewrites, or the 40001 recovery
# conflict. Never other rows.
#
# max_standby_streaming_delay is 1 s here, so a conflict cancels quickly. Feedback
# stays off until the last arm, which turns it on; so this runs before scenario 4,
# which turns it on for good.
#
# EACH ARM IN A FRESH DATABASE. Measured on main: in the suite's own database, with
# the catalogs of every earlier scenario, heap pruning of the pgcolumnar catalogs
# themselves cancelled the old snapshot in some arms, with the freeing rewrite's
# xid as its horizon, while the same arm in a fresh database read other rows. That
# prune depends on how full the catalog pages are, so an arm resting on it would
# pass on main by luck. A database per arm gives each one empty catalogs. And no
# bloom filters: a bloom row is large, so a page of pgcolumnar.bloom fills after a
# few, and its prune cancelled every text arm on main the same way.
# ---------------------------------------------------------------------------

pgc_pg "printf '%s\\n' 'max_standby_streaming_delay = 1s' >> '$SB_DIR/postgresql.conf'" >/dev/null 2>&1
sb_q "SELECT pg_reload_conf()" >/dev/null
sb_log_start="$(pgc_pg "wc -l < '$SB_LOG'" 2>/dev/null | tr -d '[:space:]')"

# A psql session that reads statements from a FIFO, so a snapshot can stay open on
# either cluster across steps. Two are open at once in one arm, which a bash coproc
# does not allow.
SESS_DIR="$PGC_WORKDIR/sessions"
mkdir -p "$SESS_DIR"
declare -A SESS_PID SESS_FD
# sess_open NAME PORT -- open session NAME on PORT, with application_name rp_NAME.
sess_open() {
	local n="$1" fd
	rm -f "${SESS_DIR:?}/${n:?}.in" "${SESS_DIR:?}/${n:?}.out"
	mkfifo "$SESS_DIR/$n.in"
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME="rp_$n" psql -h 127.0.0.1 -p "$2" -U postgres \
		-d "$PGC_DB" -XAtq -v VERBOSITY=verbose <"$SESS_DIR/$n.in" >"$SESS_DIR/$n.out" 2>&1 &
	SESS_PID[$n]=$!
	exec {fd}>"$SESS_DIR/$n.in"
	SESS_FD[$n]=$fd
}
# sess_run NAME SQL -- run SQL in session NAME and print what it printed, on one
# line. Waits up to 30 s, and stops early when the session has ended. Keeps no
# state in the shell, because callers run it inside $( ): the output is the lines
# after the previous marker and before this call's own.
sess_run() {
	local n="$1" m
	m="@@done-$(date +%s%N)"
	# a subshell, so a session that has gone takes the SIGPIPE there, not here
	( printf '%s\n\\echo %s\n' "$2" "$m" >&"${SESS_FD[$n]}" ) 2>/dev/null
	for _ in $(seq 1 120); do
		grep -qx -- "$m" "$SESS_DIR/$n.out" && break
		kill -0 "${SESS_PID[$n]}" 2>/dev/null || break
		sleep 0.25
	done
	awk -v m="$m" '$0 == m { exit } /^@@done-/ { buf = ""; next }
		{ buf = buf (buf == "" ? "" : " ") $0 } END { print buf }' "$SESS_DIR/$n.out"
}
# sess_close NAME -- end session NAME.
sess_close() {
	local n="$1" fd="${SESS_FD[$1]}"
	exec {fd}>&-
	for _ in $(seq 1 40); do
		kill -0 "${SESS_PID[$n]}" 2>/dev/null || break
		sleep 0.25
	done
	kill "${SESS_PID[$n]}" 2>/dev/null
	wait "${SESS_PID[$n]}" 2>/dev/null
}

# rp_db NAME -- create database NAME with the extension and with bloom filters off,
# and point q, psql_run and sb_q at it until rp_db_end.
rp_main_db="$PGC_DB"
rp_db() {
	PGC_DB="$rp_main_db"
	psql_admin "DROP DATABASE IF EXISTS $1;" >/dev/null 2>&1
	psql_admin "CREATE DATABASE $1;" >/dev/null 2>&1
	psql_admin "ALTER DATABASE $1 SET pgcolumnar.enable_bloom_filter = off;" >/dev/null 2>&1
	PGC_DB="$1"
	psql_run "CREATE EXTENSION pgcolumnar;" >/dev/null 2>&1
}
rp_db_end() {
	PGC_DB="$rp_main_db"
}

# rp_verdict BEFORE AFTER -- "old rows or 40001" when AFTER is BEFORE or the
# recovery-conflict error, otherwise what was read. An empty BEFORE never matches.
rp_verdict() {
	if [ -n "$1" ] && [ "$2" = "$1" ]; then
		echo "old rows or 40001"
	elif grep -qE '(ERROR|FATAL): +40001:' <<<"$2"; then
		echo "old rows or 40001"
	else
		echo "other rows: read [$2], before the rewrites [$1]"
	fi
}
# rp_same BEFORE AFTER -- "same rows, not cancelled" when AFTER is BEFORE.
rp_same() {
	if [ -n "$1" ] && [ "$2" = "$1" ]; then
		echo "same rows, not cancelled"
	else
		echo "read [$2], before [$1]"
	fi
}
# rp_table T COLS VALUES COMPRESSION -- T with 5000 rows in 1000-row groups and half
# of group 1 deleted, replayed on the standby.
rp_table() {
	psql_run "DROP TABLE IF EXISTS $1;" >/dev/null 2>&1
	psql_run "CREATE TABLE $1 ($2) USING pgcolumnar WITH (autovacuum_enabled = false);" >/dev/null 2>&1
	psql_run "SELECT pgcolumnar.set_options('$1', stripe_row_limit => 1000, chunk_group_row_limit => 1000, compression => '$4');" >/dev/null 2>&1
	psql_run "INSERT INTO $1 SELECT $3 FROM generate_series(1, 5000) g;" >/dev/null 2>&1
	psql_run "DELETE FROM $1 WHERE id <= 1000 AND id % 2 = 0;" >/dev/null 2>&1
	sync_or_fail "rp_table $1"
}
# rp_rewrite1 T -- the first rewrite: retires group 1 and frees its range.
rp_rewrite1() {
	psql_run "SELECT pgcolumnar.compact_rewrite('$1', 0.1);" >/dev/null 2>&1
}
# rp_rewrite2 T -- delete half of group 2, wait until the primary's horizon has
# passed every freed range of T, and rewrite again. Prints "reused" when a live
# group starts at the lowest offset the first rewrite freed, "not reused" when
# none does, and "no freed range" when the first rewrite freed nothing.
rp_rewrite2() {
	local fo n
	fo="$(q "SELECT min(file_offset) FROM pgcolumnar.free_space WHERE storage_id = pgcolumnar.get_storage_id('$1')")"
	psql_run "DELETE FROM $1 WHERE id BETWEEN 1001 AND 2000 AND id % 2 = 0;" >/dev/null 2>&1
	for _ in $(seq 1 60); do
		[ "$(pgc_freed_range_blockers "$1")" = 0 ] && break
		sleep 0.5
	done
	psql_run "SELECT pgcolumnar.compact_rewrite('$1', 0.1);" >/dev/null 2>&1
	if [ -z "$fo" ]; then
		echo "no freed range"
		return
	fi
	n="$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('$1') AND file_offset = $fo")"
	echo "  ($1: lowest freed offset $fo, live groups starting there: ${n:-none})" >&2
	[ "$n" = 1 ] && echo reused || echo "not reused"
}

# --- arm 1: the repro, int columns, a REPEATABLE READ snapshot -------------------
rp_db rp_int
rp_table rp_int "id int, v int" "g, g" zstd
rp_sel="SELECT count(*), sum(id::bigint) FROM rp_int"
sess_open rr "$SB_PORT"
before="$(sess_run rr "BEGIN ISOLATION LEVEL REPEATABLE READ; $rp_sel;")"
rp_rewrite1 rp_int
reused="$(rp_rewrite2 rp_int)"
sync_or_fail "rp_int rewrites"
after="$(sess_run rr "$rp_sel;")"
sess_close rr
rp_db_end
echo "  (rp_int before [$before] after [$after])"
check "premise: the second rewrite of rp_int wrote into the range the first freed" "$reused" "reused"
check "a standby REPEATABLE READ snapshot older than two reusing rewrites reads its old rows or gets 40001 (int columns)" \
	"$(rp_verdict "$before" "$after")" "old rows or 40001"

# --- arm 2: a text column, under each compression --------------------------------
# rp_text_arm T COMPRESSION -- sets rp_reused (the reuse premise) and rp_v (the
# verdict). Not run inside $( ), so a failed sync is counted.
rp_text_arm() {
	local sel="SELECT count(*), sum(id::bigint), sum(hashtext(pad)::bigint) FROM $1" b a
	rp_db "$1"
	rp_table "$1" "id int, v int, pad text" "g, g, md5(g::text)" "$2"
	sess_open rr "$SB_PORT"
	b="$(sess_run rr "BEGIN ISOLATION LEVEL REPEATABLE READ; $sel;")"
	rp_rewrite1 "$1"
	rp_reused="$(rp_rewrite2 "$1")"
	sync_or_fail "$1 rewrites"
	a="$(sess_run rr "$sel;")"
	sess_close rr
	rp_db_end
	echo "  ($1 before [$b] after [$a])"
	rp_v="$(rp_verdict "$b" "$a")"
}
rp_text_arm rp_none none
check "premise: the second rewrite of rp_none wrote into the range the first freed" "$rp_reused" "reused"
check "a standby snapshot older than two reusing rewrites decodes its old text rows or gets 40001 (compression none)" \
	"$rp_v" "old rows or 40001"
rp_text_arm rp_pglz pglz
check "premise: the second rewrite of rp_pglz wrote into the range the first freed" "$rp_reused" "reused"
check "a standby snapshot older than two reusing rewrites decodes its old text rows or gets 40001 (compression pglz)" \
	"$rp_v" "old rows or 40001"
rp_text_arm rp_lz4 lz4
check "premise: the second rewrite of rp_lz4 wrote into the range the first freed" "$rp_reused" "reused"
check "a standby snapshot older than two reusing rewrites decodes its old text rows or gets 40001 (compression lz4)" \
	"$rp_v" "old rows or 40001"
rp_text_arm rp_zstd zstd
check "premise: the second rewrite of rp_zstd wrote into the range the first freed" "$rp_reused" "reused"
check "a standby snapshot older than two reusing rewrites decodes its old text rows or gets 40001 (compression zstd)" \
	"$rp_v" "old rows or 40001"

# --- arm 3: the heap control -----------------------------------------------------
# The same steps on heap: VACUUM frees the dead tuples' space and new rows reuse
# it. Heap's prune records carry a horizon, so the answer is the old rows or 40001.
rp_db rp_heap
psql_run "CREATE TABLE rp_heap (id int, v int) WITH (autovacuum_enabled = false);" >/dev/null 2>&1
psql_run "INSERT INTO rp_heap SELECT g, g FROM generate_series(1, 5000) g;" >/dev/null 2>&1
psql_run "DELETE FROM rp_heap WHERE id <= 1000 AND id % 2 = 0;" >/dev/null 2>&1
sync_or_fail "rp_heap"
sess_open rr "$SB_PORT"
before="$(sess_run rr "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*), sum(id::bigint) FROM rp_heap;")"
psql_run "VACUUM rp_heap;" >/dev/null 2>&1
psql_run "INSERT INTO rp_heap SELECT -g, -g FROM generate_series(1, 500) g;" >/dev/null 2>&1
sync_or_fail "rp_heap vacuum"
after="$(sess_run rr "SELECT count(*), sum(id::bigint) FROM rp_heap;")"
sess_close rr
rp_db_end
echo "  (rp_heap before [$before] after [$after])"
check "heap control: a standby snapshot older than VACUUM and new rows reads its old rows or gets 40001" \
	"$(rp_verdict "$before" "$after")" "old rows or 40001"

# --- arm 4: a READ COMMITTED cursor declared before the rewrites -----------------
# Its snapshot was taken at DECLARE. A lock-only conflict would miss it: the
# rewrites take no lock that reaches the standby.
rp_db rp_cur
rp_table rp_cur "id int, v int" "g, g" zstd
before="$(q "SELECT count(*) || '|' || sum(id::bigint) FROM rp_cur")"
sess_open rc "$SB_PORT"
sess_run rc "BEGIN; DECLARE c NO SCROLL CURSOR FOR SELECT count(*), sum(id::bigint) FROM rp_cur;" >/dev/null
rp_rewrite1 rp_cur
reused="$(rp_rewrite2 rp_cur)"
sync_or_fail "rp_cur rewrites"
after="$(sess_run rc "FETCH ALL FROM c;")"
sess_close rc
rp_db_end
echo "  (rp_cur before [$before] after [$after])"
check "premise: the second rewrite of rp_cur wrote into the range the first freed" "$reused" "reused"
check "a standby READ COMMITTED cursor declared before two reusing rewrites fetches its old rows or gets 40001" \
	"$(rp_verdict "$before" "$after")" "old rows or 40001"

# --- a snapshot whose xmin IS the freeing rewrite's xid --------------------------
# The first rewrite runs in an open transaction on the primary while the standby
# takes its snapshot, so the snapshot's xmin is that rewrite's xid. The snapshot
# still sees the rewrite as running, and with it the retired group. A horizon one
# short of the freeing xid does not cancel it.
rp_db rp_hz
rp_table rp_hz "id int, v int" "g, g" zstd
rp_sel="SELECT count(*), sum(id::bigint) FROM rp_hz"
sess_open pw "$PGC_PORT"
sess_run pw "BEGIN; SELECT pgcolumnar.compact_rewrite('rp_hz', 0.1);" >/dev/null
sync_or_fail "rp_hz open rewrite"
sess_open hz "$SB_PORT"
before="$(sess_run hz "BEGIN ISOLATION LEVEL REPEATABLE READ; $rp_sel;")"
hz_xmin="$(sb_q "SELECT backend_xmin FROM pg_stat_activity WHERE application_name = 'rp_hz'")"
sess_run pw "COMMIT;" >/dev/null
sess_close pw
hz_freed="$(q "SELECT max(freed_xid)::text::xid8::xid FROM pgcolumnar.free_space WHERE storage_id = pgcolumnar.get_storage_id('rp_hz')")"
reused="$(rp_rewrite2 rp_hz)"
sync_or_fail "rp_hz rewrites"
after="$(sess_run hz "$rp_sel;")"
sess_close hz
rp_db_end
echo "  (rp_hz before [$before] after [$after])"
check "premise: the standby snapshot's xmin is the freeing rewrite's xid" \
	"$([ -n "$hz_xmin" ] && [ "$hz_xmin" = "$hz_freed" ] && echo yes || echo "no (snapshot xmin ${hz_xmin:-none}, freed_xid ${hz_freed:-none})")" "yes"
check "premise: the second rewrite of rp_hz wrote into the range the first freed" "$reused" "reused"
check "a standby snapshot whose xmin is the freeing xid reads its old rows or gets 40001" \
	"$(rp_verdict "$before" "$after")" "old rows or 40001"

# --- end truncation, then an append, under a snapshot taken through another table -
# compact retires the trailing groups, truncate drops their ranges and shrinks the
# file, and the next INSERT writes new groups at the same offsets. The standby
# snapshot was taken before the DELETE, through rp_other, so it sees the trailing groups
# and holds no lock on rp_tr for the truncate's lock to conflict with.
rp_db rp_tr
psql_run "ALTER DATABASE rp_tr SET pgcolumnar.enable_end_truncation = on;" >/dev/null 2>&1
psql_run "CREATE TABLE rp_other (id int); INSERT INTO rp_other VALUES (1);" >/dev/null 2>&1
psql_run "CREATE TABLE rp_tr (id int, v int) USING pgcolumnar WITH (autovacuum_enabled = false);" >/dev/null 2>&1
psql_run "SELECT pgcolumnar.set_options('rp_tr', stripe_row_limit => 1000, chunk_group_row_limit => 1000);" >/dev/null 2>&1
psql_run "INSERT INTO rp_tr SELECT g, g FROM generate_series(1, 5000) g;" >/dev/null 2>&1
sync_or_fail "rp_tr"
before="$(q "SELECT count(*) || '|' || sum(id::bigint) FROM rp_tr")"
# where the tail begins: the fourth group, the first that the DELETE empties
tr_tail="$(q "SELECT file_offset FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('rp_tr') ORDER BY file_offset OFFSET 3 LIMIT 1")"
sess_open tr "$SB_PORT"
sess_run tr "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM rp_other;" >/dev/null
psql_run "DELETE FROM rp_tr WHERE id > 3000;" >/dev/null 2>&1
tr_retired="$(pgc_retry_past_horizon 2 "SELECT pgcolumnar.compact('rp_tr');")"
tr_trunc="$(pgc_retry_past_horizon 1 "SELECT pgcolumnar.truncate('rp_tr');")"
echo "  (rp_tr compact retired/calls: $tr_retired, truncate returned/calls: $tr_trunc, tail offset ${tr_tail:-none})"
psql_run "INSERT INTO rp_tr SELECT g, g FROM generate_series(10001, 12000) g;" >/dev/null 2>&1
tr_at="$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('rp_tr') AND file_offset = ${tr_tail:-NULL}")"
sync_or_fail "rp_tr truncate and append"
after="$(sess_run tr "SELECT count(*), sum(id::bigint) FROM rp_tr;")"
sess_close tr
rp_db_end
echo "  (rp_tr before [$before] after [$after])"
check "premise: truncate shrank rp_tr and the append wrote a group where the dropped tail began" \
	"$([ "${tr_trunc%/*}" -gt 0 ] 2>/dev/null && [ "$tr_at" = 1 ] && echo yes || echo "no (truncate ${tr_trunc%/*}, groups at the old tail ${tr_at:-none})")" "yes"
check "a standby snapshot taken through another table before an end truncation and an append reads its old rows or gets 40001" \
	"$(rp_verdict "$before" "$after")" "old rows or 40001"

# --- no false cancellation -------------------------------------------------------
# A snapshot taken after the first rewrite replayed sees that rewrite as
# committed, so it cannot see the retired group, and the reuse must not cancel it.
rp_db rp_new
rp_table rp_new "id int, v int" "g, g" zstd
rp_rewrite1 rp_new
sync_or_fail "rp_new first rewrite"
sess_open nw "$SB_PORT"
before="$(sess_run nw "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*), sum(id::bigint) FROM rp_new;")"
reused="$(rp_rewrite2 rp_new)"
sync_or_fail "rp_new second rewrite"
after="$(sess_run nw "SELECT count(*), sum(id::bigint) FROM rp_new;")"
sess_close nw
rp_db_end
echo "  (rp_new before [$before] after [$after])"
check "premise: the second rewrite of rp_new wrote into the range the first freed" "$reused" "reused"
check "a standby snapshot taken after the freeing rewrite replayed is not cancelled by the reuse" \
	"$(rp_same "$before" "$after")" "same rows, not cancelled"

# --- while recovery waits to cancel the snapshot, the range is not yet overwritten
# The horizon must reach WAL BEFORE the reused range's pages. Recovery then waits
# on the conflict, up to max_standby_streaming_delay, before it replays them, and
# a snapshot that reads while it waits still reads the old group. Were the record
# written after the pages, they would already be in place while recovery waited.
# So the delay is long here, the read happens while the startup process waits on
# the snapshot conflict, and then the session ends to let recovery go on.
pgc_pg "printf '%s\\n' 'max_standby_streaming_delay = 60s' >> '$SB_DIR/postgresql.conf'" >/dev/null 2>&1
sb_q "SELECT pg_reload_conf()" >/dev/null
rp_db rp_ord
rp_table rp_ord "id int, v int" "g, g" zstd
rp_sel="SELECT count(*), sum(id::bigint) FROM rp_ord"
sess_open od "$SB_PORT"
before="$(sess_run od "BEGIN ISOLATION LEVEL REPEATABLE READ; $rp_sel;")"
rp_rewrite1 rp_ord
reused="$(rp_rewrite2 rp_ord)"
od_waiting=no
for _ in $(seq 1 60); do
	if [ "$(sb_q "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'startup' AND wait_event = 'RecoveryConflictSnapshot'")" = 1 ]; then
		od_waiting=yes
		break
	fi
	sleep 0.25
done
after="$(sess_run od "$rp_sel;")"
sess_close od
pgc_pg "printf '%s\\n' 'max_standby_streaming_delay = 1s' >> '$SB_DIR/postgresql.conf'" >/dev/null 2>&1
sb_q "SELECT pg_reload_conf()" >/dev/null
sync_or_fail "rp_ord rewrites"
rp_db_end
echo "  (rp_ord recovery waiting on the conflict: $od_waiting, before [$before] after [$after])"
check "premise: the second rewrite of rp_ord wrote into the range the first freed" "$reused" "reused"
check "while recovery waits to cancel an old standby snapshot, the snapshot still reads its old rows" \
	"$(rp_verdict "$before" "$after")" "old rows or 40001"

# --- marked index entries, removed after the horizon went back (#2645) -------------
# The primary marks the entries of deleted rows while the standby sends no feedback.
# Then the feedback starts, with an xmin older than the DELETE, and the primary
# removes the entries. The removal must still name the deleter in its WAL record: the
# horizon of that moment is older, and the standby would lose rows it still sees.
# Recovery may wait 60 s for the snapshot, so the read comes while it waits, or once
# it has replayed everything without waiting.
rp_via="SET enable_seqscan = off; SET enable_bitmapscan = off; SET enable_indexonlyscan = off; SET pgcolumnar.enable_custom_scan = off;"
rp_dead() {	# rp_dead NAME AM -> D_removed and D_verdict
	local t=$1 sel="SELECT count(v), sum(v::bigint) FROM $1 WHERE id <= 400" node lsn0 lsn1 before after fx held=no _
	pgc_pg "printf '%s\n' 'hot_standby_feedback = off' 'wal_receiver_status_interval = 1' 'max_standby_streaming_delay = 60s' >> '$SB_DIR/postgresql.conf'" >/dev/null 2>&1
	sb_q "SELECT pg_reload_conf()" >/dev/null
	rp_db "$t"
	psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING $2 WITH (autovacuum_enabled = false); INSERT INTO $t SELECT g, g FROM generate_series(1, 400) g;" >/dev/null 2>&1
	sync_or_fail "$t load"
	for _ in $(seq 1 60); do
		[ "$(q "SELECT count(*) FROM pg_replication_slots WHERE xmin IS NOT NULL")" = 0 ] && break
		sleep 0.5
	done
	sess_open dd "$SB_PORT"
	before="$(sess_run dd "$rp_via BEGIN ISOLATION LEVEL REPEATABLE READ; $sel;")"
	node="$(q "SELECT pg_relation_filenode('${t}_pkey')")"
	lsn0="$(q "SELECT pg_current_wal_insert_lsn()")"
	psql_run "DELETE FROM $t WHERE id <= 400;" >/dev/null 2>&1
	for _ in $(seq 1 10); do
		q "$rp_via $sel" >/dev/null
		q "SELECT pg_current_xact_id()" >/dev/null
		sleep 0.1
	done
	pgc_pg "printf '%s\n' 'hot_standby_feedback = on' >> '$SB_DIR/postgresql.conf'" >/dev/null 2>&1
	sb_q "SELECT pg_reload_conf()" >/dev/null
	fx="$(sb_q "SELECT backend_xmin FROM pg_stat_activity WHERE application_name = 'rp_dd'")"
	for _ in $(seq 1 60); do
		if [ -n "$fx" ] && [ "$(q "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'pgc_standby'
		                               AND xmin IS NOT NULL AND age(xmin) >= age('$fx'::xid)")" = 1 ]; then
			held=yes
			break
		fi
		sleep 0.5
	done
	psql_run "INSERT INTO $t SELECT g, 0 FROM generate_series(401, 1200) g;" >/dev/null 2>&1
	lsn1="$(q "SELECT pg_current_wal_flush_lsn()")"
	D_removed="feedback $held, removals $(pgc_pg "pg_waldump -r Btree -s '$lsn0' -e '$lsn1' -p '$PGC_PGDATA/pg_wal'" 2>/dev/null \
		| grep 'desc: DELETE ' | grep -cE "/${node}[ ;,]" | awk '{ print ($1 > 0 ? "yes" : "none") }')"
	for _ in $(seq 1 120); do
		[ "$(sb_q "SELECT pg_last_wal_replay_lsn() >= '$lsn1'::pg_lsn OR EXISTS (SELECT 1 FROM pg_stat_activity
		           WHERE backend_type = 'startup' AND wait_event = 'RecoveryConflictSnapshot')")" = t ] && break
		sleep 0.25
	done
	after="$(sess_run dd "$sel;")"
	sess_close dd
	pgc_pg "printf '%s\n' 'max_standby_streaming_delay = 1s' >> '$SB_DIR/postgresql.conf'" >/dev/null 2>&1
	sb_q "SELECT pg_reload_conf()" >/dev/null
	sync_or_fail "$t removal"
	rp_db_end
	echo "  ($t before [$before] after [$after]; $D_removed)"
	D_verdict="$(rp_verdict "$before" "$after")"
}
rp_dead rp_dead pgcolumnar
check "premise: the primary removed marked index entries of rows that the standby snapshot sees (columnar)" "$D_removed" "feedback yes, removals yes"
check "a standby snapshot reads its old rows by index or gets 40001 after the primary's horizon went back and marked entries were removed" \
	"$D_verdict" "old rows or 40001"
rp_dead rp_deadh heap
check "premise: the primary removed marked index entries of rows that the standby snapshot sees (heap)" "$D_removed" "feedback yes, removals yes"
check "heap control: a standby snapshot reads its old rows by index or gets 40001 after the primary's horizon went back and marked entries were removed" \
	"$D_verdict" "old rows or 40001"

# --- with hot_standby_feedback on, the reuse waits for the standby ---------------
pgc_pg "printf '%s\\n' 'hot_standby_feedback = on' 'wal_receiver_status_interval = 1' >> '$SB_DIR/postgresql.conf'" \
	>/dev/null 2>&1
sb_q "SELECT pg_reload_conf()" >/dev/null
rp_db rp_fb
rp_table rp_fb "id int, v int" "g, g" zstd
sess_open fb "$SB_PORT"
before="$(sess_run fb "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*), sum(id::bigint) FROM rp_fb;")"
fb_held=no
for _ in $(seq 1 60); do
	fx="$(sb_q "SELECT backend_xmin FROM pg_stat_activity WHERE application_name = 'rp_fb'")"
	if [ -n "$fx" ] && [ "$(q "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'pgc_standby'
	                               AND xmin IS NOT NULL AND age(xmin) >= age('$fx'::xid)")" = 1 ]; then
		fb_held=yes
		break
	fi
	sleep 0.5
done
rp_rewrite1 rp_fb
psql_run "DELETE FROM rp_fb WHERE id BETWEEN 1001 AND 2000 AND id % 2 = 0;" >/dev/null 2>&1
fb_fo="$(q "SELECT min(file_offset) FROM pgcolumnar.free_space WHERE storage_id = pgcolumnar.get_storage_id('rp_fb')")"
psql_run "SELECT pgcolumnar.compact_rewrite('rp_fb', 0.1);" >/dev/null 2>&1
fb_at="$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('rp_fb') AND file_offset = ${fb_fo:-NULL}")"
sync_or_fail "rp_fb rewrites"
after="$(sess_run fb "SELECT count(*), sum(id::bigint) FROM rp_fb;")"
sess_close fb
rp_db_end
echo "  (rp_fb before [$before] after [$after])"
check "premise: with feedback on, the standby snapshot holds the primary's horizon through slot pgc_standby" "$fb_held" "yes"
check "premise: with feedback on, the second rewrite of rp_fb did not write into the freed range" \
	"$([ -n "$fb_fo" ] && [ "$fb_at" = 0 ] && echo "not reused" || echo "no (freed offset ${fb_fo:-none}, groups there ${fb_at:-none})")" "not reused"
check "with hot_standby_feedback on, the standby snapshot is not cancelled and reads its rows" \
	"$(rp_same "$before" "$after")" "same rows, not cancelled"

check "no standby backend was terminated by a signal in scenario 5" \
	"$(pgc_pg "tail -n +$(( ${sb_log_start:-0} + 1 )) '$SB_LOG' | grep -c 'terminated by signal'" 2>/dev/null | tr -d '[:space:]')" "0"
check "the standby is still in recovery after scenario 5" "$(sb_q 'SELECT pg_is_in_recovery()')" "t"

# ---------------------------------------------------------------------------
# Scenario 4: a standby's snapshot holds truncate back, and the horizon helper
# counts it (#1999)
#
# With hot_standby_feedback on, the standby sends the xmin of its oldest snapshot
# to the primary. The primary keeps it in one of two places: in the replication
# slot the standby streams through, or, with no slot, in the walsender's own
# backend_xmin. A walsender has no database. Either one holds the primary's
# horizon back, so truncate leaves a freed range in place. The horizon helper
# (pgc_freed_range_blockers in lib.sh) must count both: a check that wants 0
# blockers could otherwise pass while a standby holds truncate back. Each arm
# opens a snapshot on the standby after the DELETE, so compact can retire the
# groups but truncate cannot remove them. The slot arm runs first, because the
# walsender arm has to drop the slot.
# ---------------------------------------------------------------------------

pgc_pg "printf '%s\\n' 'hot_standby_feedback = on' 'wal_receiver_status_interval = 1' >> '$SB_DIR/postgresql.conf'" \
	>/dev/null 2>&1
sb_q "SELECT pg_reload_conf()" >/dev/null
psql_run "CREATE TABLE hs (id int) USING pgcolumnar WITH (autovacuum_enabled = false);" >/dev/null 2>&1
psql_run "SELECT pgcolumnar.set_options('hs', stripe_row_limit => 1000, chunk_group_row_limit => 1000);" >/dev/null 2>&1
psql_run "INSERT INTO hs SELECT g FROM generate_series(1, 12000) g;" >/dev/null 2>&1

# sb_hold -- open a snapshot on the standby in a background session named
# rp_sb_reader, and wait until it sleeps.
sb_hold() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$SB_PORT" -U postgres -d "$PGC_DB" -Atq \
		-c "SET application_name = 'rp_sb_reader'" -c "BEGIN ISOLATION LEVEL REPEATABLE READ" \
		-c "SELECT count(*) FROM hs" -c "SELECT pg_sleep(120)" >/dev/null 2>&1 &
	sb_hold_pid=$!
	for _ in $(seq 1 40); do
		[ "$(sb_q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'rp_sb_reader' AND wait_event = 'PgSleep'")" = 1 ] && break
		sleep 0.25
	done
}
# sb_unhold -- end the standby snapshot.
sb_unhold() {
	sb_q "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = 'rp_sb_reader'" >/dev/null
	wait "$sb_hold_pid" 2>/dev/null
}
# feedback_via slot|walsender -- "yes" once the primary holds an xmin not newer
# than the standby snapshot's, in the slot pgc_standby and not in a walsender, or
# the other way round. Waits up to 30 s. Otherwise prints what it read.
feedback_via() {
	local hx sx wx ok
	for _ in $(seq 1 60); do
		hx="$(sb_q "SELECT backend_xmin FROM pg_stat_activity WHERE application_name = 'rp_sb_reader'")"
		sx="$(q "SELECT coalesce(xmin::text, '-') FROM pg_replication_slots WHERE slot_name = 'pgc_standby'")"
		wx="$(q "SELECT coalesce(string_agg(coalesce(backend_xmin::text, '-'), ','), 'none')
		           FROM pg_stat_activity WHERE backend_type = 'walsender'")"
		ok=no
		case "$1" in
			slot) [ -n "$hx" ] && [ "$wx" = - ] && [ "$(q "SELECT age('${sx:--}'::xid) >= age('$hx'::xid)" 2>/dev/null)" = t ] && ok=yes ;;
			walsender) [ -n "$hx" ] && [ -z "$sx" ] && [ "$(q "SELECT age('$wx'::xid) >= age('$hx'::xid)" 2>/dev/null)" = t ] && ok=yes ;;
		esac
		[ "$ok" = yes ] && { echo yes; return; }
		sleep 0.5
	done
	echo "no (slot xmin=${sx:-no slot}, walsender xmin=$wx, standby snapshot xmin=${hx:-none})"
}
# hs_counted -- "yes" when the helper counts at least one holder of hs's freed range.
hs_counted() {
	local n
	n="$(pgc_freed_range_blockers hs)"
	echo "  (horizon blockers of hs: ${n:-none})" >&2
	[ "${n:-0}" -ge 1 ] 2>/dev/null && echo yes || echo "no (${n:-none})"
}
# hs_reclaims -- "yes" when truncate reclaims, waiting for the horizon.
hs_reclaims() {
	local r
	r="$(pgc_retry_past_horizon 1 "SELECT pgcolumnar.truncate('hs');")"
	echo "  (truncate of hs returned/calls: $r)" >&2
	[ "${r%/*}" -gt 0 ] 2>/dev/null && echo yes || echo "no (${r%/*})"
}
# hs_cycle UPTO -- delete the rows of hs above UPTO, let the standby replay it,
# open the standby snapshot.
hs_cycle() {
	psql_run "DELETE FROM hs WHERE id > $1;" >/dev/null 2>&1
	sync_or_fail "hs delete above $1"
	sb_hold
}

hs_cycle 9000
check "premise: the standby's feedback reaches the primary through slot pgc_standby" "$(feedback_via slot)" "yes"
echo "  (compact of hs retired/calls: $(pgc_retry_past_horizon 3 "SELECT pgcolumnar.compact('hs');"))"
check "premise: truncate is held while the standby snapshot is open, through the slot" \
	"$(q "SELECT pgcolumnar.truncate('hs');")" "0"
check "the horizon helper counts a replication slot that holds a standby's xmin" "$(hs_counted)" "yes"
sb_unhold
check "truncate reclaims once the standby snapshot held through the slot ends" "$(hs_reclaims)" "yes"

# No slot from here: the standby streams without one, and the slot is dropped so
# its last xmin does not hold the horizon. The suite ends soon after, so the WAL
# the slot kept is not needed again.
pgc_pg "printf '%s\\n' \"primary_slot_name = ''\" >> '$SB_DIR/postgresql.auto.conf'" >/dev/null 2>&1
sb_q "SELECT pg_reload_conf()" >/dev/null
for _ in $(seq 1 60); do
	[ "$(q "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'pgc_standby' AND NOT active")" = 1 ] && break
	sleep 0.5
done
q "SELECT pg_drop_replication_slot('pgc_standby')" >/dev/null
hs_cycle 6000
check "premise: the standby's feedback reaches the primary through its walsender, with no slot" \
	"$(feedback_via walsender)" "yes"
echo "  (compact of hs retired/calls: $(pgc_retry_past_horizon 3 "SELECT pgcolumnar.compact('hs');"))"
check "premise: truncate is held while the standby snapshot is open, through the walsender" \
	"$(q "SELECT pgcolumnar.truncate('hs');")" "0"
check "the horizon helper counts a walsender that holds a standby's xmin" "$(hs_counted)" "yes"
sb_unhold
check "truncate reclaims once the standby snapshot held through the walsender ends" "$(hs_reclaims)" "yes"

# On failure, restate the evidence at the END of the output.
#
# run_all_versions.sh tails the last 20 lines of a failing suite's log, and every
# diagnostic this suite prints -- sb_start's standby log dump, the port line --
# happens near the start, so the matrix showed twenty lines of passing scenario-3
# checks and nothing about what broke. Three separate investigations of an
# intermittent failure here were spent re-running the matrix with an external
# snapshotter purely to recover text the suite had already printed.
if [ "$PGC_FAIL" != 0 ]; then
	echo "-- replication failed; primary port $PGC_PORT, standby port $SB_PORT"
	echo "-- standby log tail:"
	pgc_pg "tail -25 '$SB_LOG'" 2>/dev/null | sed 's/^/     /'
	echo "-- standby data dir present: $(pgc_pg "test -d '$SB_DIR' && echo yes || echo no" 2>/dev/null | tr -d '[:space:]')"
fi

pgc_summary
