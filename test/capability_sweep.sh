#!/usr/bin/env bash
#
# pgColumnar: no check may vanish when an optional capability is absent (#1185).
#
# A suite that runs fewer checks because a capability is missing reads exactly
# like a suite that HAS fewer checks. The accounting reconciles what ran against
# what was recorded, so a block that records nothing when it does not run is
# invisible by construction: `0 unrunnable + 0 skipped`, and PASSED. Measured on
# arrow_import.sh before #1159 fixed it, PG17:
#
#     with pyarrow     72 passed + 0 failed + 0 unrunnable + 0 skipped   PASSED
#     without          16 passed + 0 failed + 0 unrunnable + 0 skipped   PASSED
#
# THE INVARIANT IS NOT "THE NAME SETS MUST MATCH". Measured over all 30 pyarrow
# suites, 25 of them decline as a whole: one FAIL record saying the capability is
# required, and nothing else runs. That is loud and it is not this defect. A
# guard demanding equality would refuse 25 correct suites, and a guard that
# refuses correct code gets switched off and takes its rule with it.
#
# So: EITHER the absent run records every name the present run does, OR it
# records a refusal. Anything else is a check that vanished without a trace.
#
#     A  names preserved, a skip under each arm's own name     5
#     B  loud refusal: one FAIL record, nothing else ran      25
#     C  SILENT LOSS                                           0   <- must stay 0
#
# WHY THIS IS NOT A MATRIX SUITE. Two runs of 30 suites is 211 seconds, which is
# a nightly rather than something every leg of every PR pays. It is a nightly
# STEP rather than a registered suite so it does not nest inside
# run_all_versions.sh, which already runs six suites at once.
#
# AND EACH SUITE'S PYTEST TWIN, SINCE #2417. CI runs the twins with pyarrow and
# PGC_REQUIRE=pyarrow only, so a twin that lost its decline passed everywhere; the
# second half of this file runs every twin of the same population with pyarrow
# present and masked and holds it to the same rule, per test. Its classes, and why
# a FAIL is a loss there rather than a refusal, are given where it starts. It adds
# two pytest sessions over the 55 twins, measured on PG 18 at about 12 and 4 minutes,
# which is the reason it rides here rather than in a PR job.
#
# It is NOT gated on PGC_SKIP_TIMING: ci.yml and nightly.yml both set it, so a
# guard behind that variable never runs anywhere.
#
# Usage:  test/capability_sweep.sh [PG_CONFIG]
#         PGC_CAP_TWIN_PYTHON names the interpreter that runs the twins (default
#         python3); it must import pytest and pyarrow, and the sweep asserts it.
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

PG_CONFIG="${1:-/usr/local/pg17/bin/pg_config}"
SRCDIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TESTDIR="$SRCDIR/test"

if [ ! -x "$PG_CONFIG" ]; then
	pgc_fail "no such pg_config: $PG_CONFIG"
	pgc_summary
fi
PGC_MAJOR="$(pgc_major_of "$PG_CONFIG")"
PGC_CAP_SELF="$(basename "${BASH_SOURCE[0]}")"
PGC_CAP_SELF_PATH="$(realpath "${BASH_SOURCE[0]}" 2>/dev/null)"

# ---- the population, derived twice and asserted ----------------------------
#
# grep -c, NEVER grep -q, DOWNSTREAM OF A PIPE. `grep -q` exits at its first
# match and closes the pipe; sed takes EPIPE and exits non-zero; under
# `set -o pipefail` the PIPELINE reports that failure although grep MATCHED, so
# the file is silently dropped. It is a race, so it drops a DIFFERENT file each
# run. Measured five times over one unchanging tree while building this file:
# grep -q gave 30, 29, 29, 29, 30 and grep -c gave 30 every time. The first
# version of this sweep therefore swept 29 suites and never ran
# native_parquet_streaming.sh. run_all_versions.sh carries the same story in
# pgc_suite_declares_accounting, from #473 and #476.
#
# AND IT EXCLUDES ITSELF, which is not housekeeping. This file names pyarrow in
# code -- the shim writes `raise ImportError` into a pyarrow.py and the premises
# import it -- so it matches its own population and the first run of it SWEPT
# ITSELF: one recursive call per suite, each bounded only by the 900s timeout,
# 20 minutes in before anything else had run. A guard whose own text satisfies
# its pattern is the defect #1222 and #1227 are about; this is the same shape
# with a wall clock instead of a count.
pgc_cap_population() {	# pgc_cap_population DIR PATTERN -> one suite name per line
	local f n b
	for f in "$1"/*.sh; do
		b="$(basename "$f")"
		# BY REALPATH, NOT BY THE NAME THIS WAS INVOKED AS (@jdatcmd, review).
		# The first version compared basenames against `basename $0`. Reached
		# under any other name -- a symlink, a staged copy, a rename -- the skip
		# stops matching the real file, the file re-enters the population, and
		# the recursion is back. A realpath cannot be fooled that way.
		[ "$(realpath "$f" 2>/dev/null)" = "$PGC_CAP_SELF_PATH" ] && continue
		n="$(sed 's/#.*//' "$f" | grep -c "$2")"
		[ "$n" -gt 0 ] && printf '%s\n' "$b"
	done
	return 0
}

NARROW="$(pgc_cap_population "$TESTDIR" 'import pyarrow')"
WIDE="$(pgc_cap_population "$TESTDIR" 'pyarrow')"
n_narrow="$(printf '%s\n' "$NARROW" | grep -c .)"
n_wide="$(printf '%s\n' "$WIDE" | grep -c .)"

# SETS, NOT SIZES (@jdatcmd, review). Comparing counts is sound only because
# every line matching `import pyarrow` also matches `pyarrow`, so NARROW is a
# subset of WIDE and equal sizes means equal sets. Nothing states that subset
# relation, and the day one pattern stops being a subset of the other the counts
# can agree over different sets while this stays green. comm costs nothing.
check_num "premise: the two derivations of the population name the same suites" \
	"$(LC_ALL=C comm -3 <(printf '%s\n' "$NARROW" | LC_ALL=C sort) \
		<(printf '%s\n' "$WIDE" | LC_ALL=C sort) | grep -c .)" "0"
check_text "premise: the population is the size this tree holds" \
	"$(if [ "$n_narrow" -ge 30 ]; then echo yes; else echo "no ($n_narrow, want >= 30)"; fi)" "yes"

# NOT IN ITS OWN POPULATION, asserted rather than assumed. Measured the other
# way first: without the exclusion the sweep runs itself once per suite, 20
# minutes in before anything else has run.
#
# THE FIRST VERSION OF THIS ARM COULD NOT FAIL (@jdatcmd, review). It grepped the
# population for `$PGC_CAP_SELF` -- the same variable the producer had just
# skipped on -- so it was 0 by construction, and it was blind to the case it
# exists for: reached under another name, the skip missed the real file, the
# file re-entered the population, and the arm still read 0 because it looked for
# the name that was SKIPPED rather than the file that was THERE.
#
# Two arms now, neither reusing that variable. The first is a LITERAL, which no
# invocation can rename; the second asks whether any member IS this file, by
# realpath, which is the property the exclusion is about.
check_num "the sweep is not in the population it sweeps" \
	"$(printf '%s\n' "$NARROW" | grep -c '^capability_sweep\.sh$')" "0"
check_num "and no member of the population is this very file" \
	"$(_cap_n=0
	   for _cap_b in $NARROW; do
		[ "$(realpath "$TESTDIR/$_cap_b" 2>/dev/null)" = "$PGC_CAP_SELF_PATH" ] &&
			_cap_n=$((_cap_n + 1))
	   done
	   echo "$_cap_n")" "0"

# ---- the shim, and its own premises before anything uses it ----------------
#
# A directory first on PYTHONPATH holding a pyarrow.py that raises ImportError.
# IF THE MASK FAILS, BOTH RUNS ARE THE PRESENT RUN: every name set matches
# trivially and this sweep passes on every suite including a broken one. Its
# pass and its vacuity look identical, so the mask is asserted here and again
# per suite below (@jdatcmd, #1185 review).
#
# The middle two arms matter most: a shim that broke python3 generally would
# report every suite as shrinking, with total confidence.
SHIM="$(mktemp -d)"
printf 'raise ImportError("pyarrow masked by test/capability_sweep.sh")\n' > "$SHIM/pyarrow.py"

cap_rc() {	# cap_rc PYTHONPATH_VALUE CODE -> exit status
	if [ -n "$1" ]; then
		PYTHONPATH="$1" python3 -c "$2" >/dev/null 2>&1
	else
		python3 -c "$2" >/dev/null 2>&1
	fi
	echo "$?"
}

check_num "the shim makes pyarrow unimportable" \
	"$(cap_rc "$SHIM" 'import pyarrow')" "1"
check_num "and pyarrow.parquet with it" \
	"$(cap_rc "$SHIM" 'import pyarrow.parquet')" "1"
check_num "premise: while python itself still runs under the shim" \
	"$(cap_rc "$SHIM" 'print(2 + 2)')" "0"
check_num "premise: and the standard library still imports under it" \
	"$(cap_rc "$SHIM" 'import json, sys, os, csv')" "0"
check_num "premise: and pyarrow IS importable without the shim, so absence is the shim's doing" \
	"$(cap_rc "" 'import pyarrow')" "0"

# ---- the verdict, a pure function so the selftest can drive it -------------
#
# Three inputs and four outcomes. It takes the numbers rather than the logs so it
# can be exercised without running a suite, the same reason pgc_freshness_verdict
# and pgc_build_needs_clean take theirs.
#
# DECLINED IS ITS OWN OUTCOME (#1215, the owner's rule of 2026-10-12): a missing
# capability may be bypassed as a SKIP, but no test may be silent. A suite that
# loses its names and records a SKIP naming the capability has said what it did
# not run; a suite that loses them and records nothing has not. Folding the first
# into `silent` reddened the sweep on the 25 suites the rule allows to skip, and
# folding it into `preserved` would hide them. So the two stay apart, and `silent`
# must still be zero.
pgc_capability_verdict() {	# pgc_capability_verdict LOST FAILS NAMED_SKIPS -> verdict
	local lost="${1:-}" fails="${2:-}" skips="${3:-}"
	case "$lost" in ''|*[!0-9]*) echo unknown; return ;; esac
	case "$fails" in ''|*[!0-9]*) echo unknown; return ;; esac
	case "$skips" in ''|*[!0-9]*) echo unknown; return ;; esac
	if [ "$lost" -eq 0 ]; then
		echo preserved
	elif [ "$fails" -ge 1 ]; then
		echo refused
	elif [ "$skips" -ge 1 ]; then
		echo declined
	else
		echo silent
	fi
}

# Its four cases are asserted by selftest part 610, which evals this text: they
# need no suite run, and a sweep built on a verdict that misfiled one case would
# count it wrongly thirty times over and still reconcile.

cap_names() {	# cap_names LOGFILE -> the recorded check names, sorted
	grep -oP '^RESULT\t[^\t]*\t[^\t]*\t\K[^\t]*' "$1" 2>/dev/null | LC_ALL=C sort -u
}

# ---- the sweep -------------------------------------------------------------
#
# One unskipped priming run first, so PGC_SKIP_BUILD below is honest. Without it
# every suite dies on "the binary under test was not built from this source" --
# the binary current, the stamp stale -- and 60 runs report a defect that is not
# there.
echo "-- priming the build so PGC_SKIP_BUILD is honest"
unset PGC_SKIP_BUILD
prime_log="$(mktemp)"
( cd "$SRCDIR" && bash "$TESTDIR/smoke.sh" "$PG_CONFIG" ) > "$prime_log" 2>&1
prime_rc=$?
check_num "premise: the priming run built and installed cleanly" "$prime_rc" "0"

n_preserved=0
n_refused=0
n_declined=0
n_silent=0
silent_names=""
declined_names=""
mask_failures=0

for s in $NARROW; do
	stem="${s%.sh}"
	w_log="$(mktemp)"
	o_log="$(mktemp)"
	( cd "$SRCDIR" && PGC_SKIP_BUILD=1 timeout 900 bash "$TESTDIR/$s" "$PG_CONFIG" ) > "$w_log" 2>&1
	( cd "$SRCDIR" && PGC_SKIP_BUILD=1 PYTHONPATH="$SHIM" timeout 900 bash "$TESTDIR/$s" "$PG_CONFIG" ) > "$o_log" 2>&1
	# THE MASK, RE-ASSERTED IN THE SAME ENVIRONMENT THE SUITE JUST RAN IN. A
	# PYTHONPATH that did not survive into the suite's own python would make
	# both runs the present run.
	[ "$(cap_rc "$SHIM" 'import pyarrow')" = 1 ] || mask_failures=$((mask_failures + 1))
	lost="$(LC_ALL=C comm -23 <(cap_names "$w_log") <(cap_names "$o_log") | grep -c .)"
	fails="$(grep -cP '^RESULT\t.*\tFAIL\t' "$o_log")"
	# A SKIP COUNTS ONLY IF ITS REASON NAMES THE CAPABILITY, read from the record
	# rather than from the exit code: exit 66 also means a major without the
	# feature, which is not this.
	skips="$(awk -F'\t' '$1 == "RESULT" && $5 == "SKIP" && $7 ~ /pyarrow/' "$o_log" | grep -c .)"
	case "$(pgc_capability_verdict "$lost" "$fails" "$skips")" in
		preserved) n_preserved=$((n_preserved + 1)) ;;
		refused)   n_refused=$((n_refused + 1)) ;;
		declined)  n_declined=$((n_declined + 1)); declined_names="$declined_names $s" ;;
		*)         n_silent=$((n_silent + 1)); silent_names="$silent_names $stem" ;;
	esac
	rm -f "$w_log" "$o_log"
done

echo "-- preserved=$n_preserved refused=$n_refused declined=$n_declined silent=$n_silent of $n_narrow"
[ -n "$silent_names" ] && echo "-- silent:$silent_names"

check_num "the mask held for every run in the sweep" "$mask_failures" "0"
check_num "premise: every suite in the population was classified" \
	"$((n_preserved + n_refused + n_declined + n_silent))" "$n_narrow"
check_num "no suite loses a check without recording a skip or a refusal" \
	"$n_silent" "0"

# THE SUITES THAT DECLINE ARE THE SUITES THAT ASK TO, derived from the source and
# compared as SETS. A count would let a suite that stopped declining trade places
# with one that started; a literal 25 would go stale the day a suite is added. A
# suite that stops calling pgc_skip pyarrow leaves this side, and must then read
# preserved, or the silent arm above catches it.
DECLINERS="$(for _cap_b in $NARROW; do
	# grep -c, NOT grep -q: -q exits at the first match, sed dies of SIGPIPE, and
	# under pipefail the pipeline fails, so a suite that DOES call pgc_skip drops
	# out at random. Measured here: three of 25 dropped on one run. The header of
	# this file records the same race for the population itself.
	[ "$(sed 's/#.*//' "$TESTDIR/$_cap_b" | grep -cE 'pgc_skip[[:space:]]+"?pyarrow')" -gt 0 ] && printf '%s\n' "$_cap_b"
done | LC_ALL=C sort)"
check_num "premise: some suites in the population call pgc_skip pyarrow" \
	"$([ -n "$DECLINERS" ] && echo 1 || echo 0)" "1"
_cap_diff="$(LC_ALL=C comm -3 <(printf '%s\n' "$DECLINERS") \
	<(printf '%s\n' $declined_names | LC_ALL=C sort) | tr -d '\t' | grep .)"
[ -n "$_cap_diff" ] && echo "-- decline mismatch: $(printf '%s ' $_cap_diff)"
check_num "the suites that decline are exactly the suites that call pgc_skip pyarrow" \
	"$(printf '%s\n' "$_cap_diff" | grep -c .)" "0"

# ---- the twins: the same rule, held over each suite's pytest twin (#2417) ----
#
# NOTHING ELSE RUNS A TWIN WITHOUT pyarrow. CI installs it and sets PGC_REQUIRE, so
# a decline FAILS there (test_capability_decline.py, rule 1); compare_to_bash reads
# names from source, so a twin that kept its names and lost its decline passes it;
# and rule 4's import scan cannot see a twin that reaches pyarrow only through a
# helper subprocess. Measured on #2415: test_iceberg_nested.py with its probe
# dropped (M3) passed every one of those, and failed only on a developer box.
#
# So each twin of THIS population -- the same $NARROW, not a second derivation --
# runs twice in one pytest session per run: once as is, once with pyarrow masked,
# PGC_REQUIRE unset both times. Each TEST is compared by the check names it
# recorded, a DECLINED or UNRUN record counting as its name kept:
#
#     preserved   every name kept (a decline under the check's own name)       A
#     declined    names lost, but the test declined on pyarrow by name          B
#     failed      the test failed, or recorded UNRUN where the present run ran  C
#     silent      names lost with no decline                                    C
#
# A twin takes its worst test's verdict, and C must be 0. FAILED IS C HERE, where
# the shell counts a FAIL as a refusal: with PGC_REQUIRE unset a missing pyarrow
# may only decline (#1215), and UNRUN ends the run INCOMPLETE, which is the
# developer-box state #2394 removed from iceberg_nested.
#
# PER TEST, NOT PER TWIN. A shell suite's pgc_skip ends the run, so one skip
# accounts for every name it lost; a twin's tests decline one at a time, and a
# per-twin count would let one test's decline cover another test's silent loss.
#
# THE MASK RAISES ModuleNotFoundError NAMING pyarrow, unlike the shell's shim:
# require_module declines only on that, and treats a plain ImportError as a broken
# install, so the shell's shim would turn every twin's decline into a failure.
# Asserted below in the twins' own interpreter, before anything relies on it.
#
# PGC_SKIP_TIMING=1 for both runs: this half's subject is pyarrow, and a timing
# ratio that flakes in the masked run would read as a C. Timing checks that honour
# it record UNRUN in BOTH runs, which the comparison does not count.
TWIN_PY="${PGC_CAP_TWIN_PYTHON:-python3}"
TSHIM="$(mktemp -d)"
TDUMP="$(mktemp -d)"
printf '%s\n' 'raise ModuleNotFoundError("No module named '"'"'pyarrow'"'"' (masked by test/capability_sweep.sh)", name="pyarrow")' \
	> "$TSHIM/pyarrow.py"
# The recorder: every test's records, one line each, from the report the harness
# already builds (pgc_vacuity's pgc_records and pgc_declined), plus one line per
# phase that failed. nodeid, phase, outcome, verdict, name, reason.
cat > "$TDUMP/pgc_cap_dump.py" <<'EOF'
import os


def pytest_runtest_logreport(report):
    out = os.environ.get("PGC_CAP_RECORDS")
    if not out or not (report.when == "call" or report.failed):
        return
    props = dict(getattr(report, "user_properties", ()))
    why = dict(props.get("pgc_declined", ()))
    unrun = str(props.get("pgc_unrunnable", "")).replace("\n", ": ")
    rows = [(report.nodeid, report.when, report.outcome, "-", "-", "-")]
    for verdict, name in props.get("pgc_records", ()):
        reason = why.get(name, unrun if verdict == "UNRUN" else "")
        rows.append((report.nodeid, report.when, report.outcome, verdict, name, reason))
    with open(out, "a") as f:
        for r in rows:
            f.write("\t".join(str(c).replace("\t", " ").replace("\n", " ") for c in r) + "\n")
EOF

twin_mask_name() {	# twin_mask_name PYTHONPATH -> the name a ModuleNotFoundError carries
	PYTHONPATH="$1" "$TWIN_PY" -c '
try:
    import pyarrow.parquet
    print("imported")
except ModuleNotFoundError as e:
    print(e.name)
except ImportError as e:
    print("ImportError, not ModuleNotFoundError")' 2>&1 | tail -1
}
check_text "the twins' mask raises ModuleNotFoundError naming pyarrow, so require_module declines" \
	"$(twin_mask_name "$TSHIM")" "pyarrow"
check_num "premise: the twins' interpreter imports pytest and pyarrow without the mask" \
	"$("$TWIN_PY" -c 'import pytest, pyarrow.parquet' >/dev/null 2>&1; echo $?)" "0"

TWINS="$(for _cap_b in $NARROW; do printf 'test_%s.py\n' "${_cap_b%.sh}"; done | LC_ALL=C sort)"
n_twins="$(printf '%s\n' "$TWINS" | grep -c .)"
check_num "premise: every suite in the population has a pytest twin" \
	"$(for _cap_t in $TWINS; do [ -f "$TESTDIR/pytest/$_cap_t" ] || echo "$_cap_t"; done | grep -c .)" "0"

twin_run() {	# twin_run RECORDS_FILE EXTRA_PYTHONPATH LOG -> pytest's exit status
	: > "$1"
	# shellcheck disable=SC2086
	( cd "$TESTDIR/pytest" && env -u PGC_REQUIRE PGC_SKIP_TIMING=1 PGC_CAP_RECORDS="$1" \
		PYTHONPATH="${2:+$2:}.:$TDUMP" timeout 3000 "$TWIN_PY" -m pytest -q \
		-p no:cacheprovider -p pgc_cap_dump --continue-on-collection-errors \
		--pg-config "$PG_CONFIG" $TWINS ) > "$3" 2>&1
	echo "$?"
}
tw_present="$(mktemp)"
tw_absent="$(mktemp)"
tw_plog="$(mktemp)"
tw_alog="$(mktemp)"
echo "-- the twins, with pyarrow ($n_twins files)"
tw_prc="$(twin_run "$tw_present" "" "$tw_plog")"
tail -3 "$tw_plog"
echo "-- the twins, with pyarrow masked"
tw_arc="$(twin_run "$tw_absent" "$TSHIM" "$tw_alog")"
tail -3 "$tw_alog"
echo "-- pytest exit status: present $tw_prc, masked $tw_arc"

# THE TWINS THAT RAN ARE THE TWINS OF THE POPULATION, read from the present run's
# own records, against $NARROW itself rather than $TWINS: a twin dropped from the
# list built above -- or never collected -- would otherwise be classified by its
# absence as nothing at all, and a list compared with itself cannot miss one.
check_num "every twin of the population ran, and no other file did" \
	"$(LC_ALL=C comm -3 <(for _cap_b in $NARROW; do echo "test_${_cap_b%.sh}.py"; done | LC_ALL=C sort) \
		<(cut -f1 "$tw_present" | sed 's/::.*//' | LC_ALL=C sort -u) | grep -c .)" "0"
check_num "the mask reached only the masked run: the present run declined nothing on pyarrow" \
	"$(awk -F'\t' '$4 == "DECLINED" && $6 ~ /pyarrow/' "$tw_present" | grep -c .)" "0"

# A pure function, as pgc_capability_verdict is, so selftest 610 drives its cases.
pgc_twin_capability_verdict() {	# pgc_twin_capability_verdict LOST FAILS DECLINES -> verdict
	local lost="${1:-}" fails="${2:-}" declines="${3:-}"
	case "$lost" in ''|*[!0-9]*) echo unknown; return ;; esac
	case "$fails" in ''|*[!0-9]*) echo unknown; return ;; esac
	case "$declines" in ''|*[!0-9]*) echo unknown; return ;; esac
	if [ "$fails" -ge 1 ]; then
		echo failed
	elif [ "$lost" -eq 0 ]; then
		echo preserved
	elif [ "$declines" -ge 1 ]; then
		echo declined
	else
		echo silent
	fi
}

# Per test: twin, nodeid, names lost, failures, declines on pyarrow. A test the
# masked run never reported lost every name it had, and at least itself.
twin_tally() {	# twin_tally PRESENT ABSENT
	"$TWIN_PY" - "$1" "$2" <<'EOF'
import sys
from collections import defaultdict


def read(path):
    names, failed, unrun, recs = defaultdict(set), set(), defaultdict(set), defaultdict(list)
    for line in open(path, encoding="utf-8", errors="replace"):
        f = line.rstrip("\n").split("\t")
        if len(f) < 6:
            continue
        node, _phase, outcome, verdict, name, reason = f[:6]
        names[node]
        if outcome == "failed":
            failed.add(node)
        if verdict == "-":
            continue
        names[node].add(name)
        recs[node].append((verdict, name, reason))
        if verdict == "UNRUN":
            unrun[node].add(name)
    return names, failed, unrun, recs


pn, _pf, pu, _pr = read(sys.argv[1])
an, af, au, ar = read(sys.argv[2])
for node in sorted(pn):
    if node in an:
        lost = len(pn[node] - an[node])
    else:
        lost = max(len(pn[node]), 1)
    fails = (1 if node in af else 0) + sum(1 for v, _n, _r in ar[node] if v == "FAIL") \
        + len(au[node] - pu[node])
    declines = sum(1 for v, _n, r in ar[node] if v == "DECLINED" and "pyarrow" in r)
    print(f"{node.split('::')[0]}\t{node}\t{lost}\t{fails}\t{declines}")
EOF
}

declare -A tw_verdict=()
while IFS=$'\t' read -r _tw_f _tw_node _tw_lost _tw_fails _tw_decl; do
	_tw_v="$(pgc_twin_capability_verdict "$_tw_lost" "$_tw_fails" "$_tw_decl")"
	case "$_tw_v" in
		preserved) ;;
		declined) [ "${tw_verdict[$_tw_f]:-A}" = A ] && tw_verdict[$_tw_f]=B ;;
		*) tw_verdict[$_tw_f]=C; echo "-- C ($_tw_v): $_tw_node lost=$_tw_lost fails=$_tw_fails declines=$_tw_decl" ;;
	esac
	: "${tw_verdict[$_tw_f]:=A}"
done < <(twin_tally "$tw_present" "$tw_absent")

n_tw_a=0; n_tw_b=0; n_tw_c=0; tw_c_names=""
for _cap_t in $TWINS; do
	case "${tw_verdict[$_cap_t]:-}" in
		A) n_tw_a=$((n_tw_a + 1)) ;;
		B) n_tw_b=$((n_tw_b + 1)) ;;
		C) n_tw_c=$((n_tw_c + 1)); tw_c_names="$tw_c_names $_cap_t" ;;
	esac
done
echo "-- twins: preserved=$n_tw_a declined=$n_tw_b failed-or-silent=$n_tw_c of $n_twins"
[ -n "$tw_c_names" ] && echo "-- twins in C:$tw_c_names"

check_num "premise: every twin in the population was classified" \
	"$((n_tw_a + n_tw_b + n_tw_c))" "$n_twins"
check_num "no twin fails or loses a check without declining when pyarrow is absent" \
	"$n_tw_c" "0"

# AND THE MASKED RUN ADDS NO SESSION FAILURE. A box without pyarrow must stay green
# (#1215), and some ways it goes red belong to the session rather than to any one
# test's records: an expected-unrunnable row judged stale, an unlisted UNRUN, a
# refused import. Each ends the run 67 or 1 with every test's records looking
# fine. test_snappy_copies.py's timing rows were the first (#2417): 24 declines, no
# failure, and 67.
#
# COMPARED WITH THE PRESENT RUN, NOT WITH ZERO. A host that lacks one twin's other
# precondition -- pgc-bucket.s3.local unresolved, say -- ends BOTH sessions 67 for
# a reason that is not pyarrow, and a bare `exit 0` arm would be red there for
# nothing this sweep measures. So: every test the masked run names in a session
# offence must be named by the present run too, and a present run that exited 0
# must be matched by a masked run that exits 0.
twin_offences() {	# twin_offences LOG -> the tests a session offence names, sorted
	awk '/not expected to be:$|so the list is stale:$/ { on = 1; next }
	     on && /^  test_/ { print $1; next }
	     { on = 0 }
	     /^REFUSED  test_/ { print $2 }' "$1" | LC_ALL=C sort -u
}
tw_new_off="$(LC_ALL=C comm -13 <(twin_offences "$tw_plog") <(twin_offences "$tw_alog"))"
[ -n "$tw_new_off" ] && echo "-- session offences only the masked run has: $(echo $tw_new_off)"
# The exit status, carried as text so a red names both numbers: the masked run may
# exit 0, or as the present run did, and nothing else.
case "$tw_arc" in
	0|"$tw_prc") tw_arc_seen="0 or the present run's" ;;
	*) tw_arc_seen="$tw_arc, where the present run exited $tw_prc" ;;
esac
check_text "the masked run of the twins adds no session failure the present run lacks" \
	"$(printf '%s\n' "$tw_new_off" | grep -c .) new; masked exit: $tw_arc_seen" \
	"0 new; masked exit: 0 or the present run's"

# AND WHAT THE TWINS COULD NOT MEASURE IS NAMED (#2431). A test UNRUN in both runs is
# compared by nothing above: it measured nothing either way. That is right for the
# timing rows this sweep turns off itself, and wrong for anything the host happens
# to lack. #2418 missed test_objstore_addressing.py that way: pgc-bucket.s3.local
# did not resolve where it was written, all 26 tests went UNRUN in both runs, and
# the sweep was green while blind to them. Only CI, which resolves the name, saw it.
#
# So every test the present run leaves UNRUN is listed by reason, and only the
# reasons this sweep owns are accepted: PGC_SKIP_TIMING, which it sets, and the two
# opt-in environments CI does not provide. Anything else fails by name. Selftest
# 670 drives the verdict's cases.
pgc_twin_unmeasured_verdict() {	# pgc_twin_unmeasured_verdict REASON -> accepted|refused
	case "${1:-}" in
		*PGC_SKIP_TIMING*|*PGC_S3_INTEGRATION_*|*PGC_RUN_OVER_1GB*) echo accepted ;;
		*) echo refused ;;
	esac
}
# reason<TAB>tests, one line per reason: each test counted once under its reason
tw_unmeasured="$(awk -F'\t' '$4 == "UNRUN" { print $6 "\t" $1 }' "$tw_present" | LC_ALL=C sort -u |
	awk -F'\t' '{ n[$1]++ } END { for (r in n) print r "\t" n[r] }' | LC_ALL=C sort)"
tw_unmeasured_refused=""
while IFS=$'\t' read -r _tu_r _tu_n; do
	[ -n "$_tu_n" ] || continue
	echo "-- unmeasured: $_tu_n test(s): $_tu_r"
	[ "$(pgc_twin_unmeasured_verdict "$_tu_r")" = accepted ] ||
		tw_unmeasured_refused="${tw_unmeasured_refused}${_tu_r}: ${_tu_n};"
done <<< "$tw_unmeasured"
check_text "every test the twins leave unmeasured is unrun for a reason this sweep accepts" \
	"${tw_unmeasured_refused:-none}" "none"

rm -rf "$SHIM" "$prime_log" "$TSHIM" "$TDUMP" "$tw_present" "$tw_absent" "$tw_plog" "$tw_alog"
pgc_summary
