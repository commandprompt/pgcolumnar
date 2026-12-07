# ---- a twin the sweep cannot measure says why (#2431) -------------------------
#
# capability_sweep.sh's twin half compares a run with pyarrow against one without,
# and a test UNRUN in BOTH runs is not compared: it measured nothing either way.
# That was silent, and it cost a nightly. #2418 missed test_objstore_addressing.py
# because, on the box it was written on, pgc-bucket.s3.local did not resolve: all
# 26 of its tests went UNRUN in both runs, the sweep passed, and only CI -- where the
# name resolves -- showed the masked run's 25 UNRUN (#2430).
#
# So the sweep now names every test the present run leaves UNRUN, by reason, and
# accepts only the reasons it owns: the timing flag it sets itself, and the two
# opt-in environments CI does not provide (a real S3 endpoint, and the arms that
# need several GB). Any other reason fails by name, where it used to blind the sweep.
# The verdict is a pure function, so its cases are asserted here from the sweep's
# own text, as 610 does for the others.

_tum_src="$PGC_TESTDIR/capability_sweep.sh"
_tum_fn="$(sed -n '/^pgc_twin_unmeasured_verdict() {/,/^}/p' "$_tum_src")"

check_num "premise: the sweep defines its unmeasured-test verdict where this part reads it" \
	"$(printf '%s\n' "$_tum_fn" | grep -c '^pgc_twin_unmeasured_verdict() {')" "1"

eval "$_tum_fn"

check_text "the unmeasured verdict: the timing flag the sweep sets is accepted" \
	"$(pgc_twin_unmeasured_verdict 'UNMET_PRECONDITION: PGC_SKIP_TIMING: wall-clock ratio')" "accepted"
check_text "the unmeasured verdict: an unset S3 integration endpoint is accepted" \
	"$(pgc_twin_unmeasured_verdict 'UNMET_PRECONDITION: PGC_S3_INTEGRATION_ENDPOINT names no real S3 implementation')" "accepted"
check_text "the unmeasured verdict: the opt-in arms that need several GB are accepted" \
	"$(pgc_twin_unmeasured_verdict 'UNMET_PRECONDITION: PGC_RUN_OVER_1GB is not 1')" "accepted"
check_text "the unmeasured verdict: an unresolved fixture host name is refused" \
	"$(pgc_twin_unmeasured_verdict 'UNAVAILABLE_ENDPOINT: pgc-bucket.s3.local does not resolve')" "refused"
check_text "the unmeasured verdict: a missing dependency is refused" \
	"$(pgc_twin_unmeasured_verdict 'MISSING_DEPENDENCY: pyarrow is not installed')" "refused"
check_text "the unmeasured verdict: an empty reason is refused, not accepted" \
	"$(pgc_twin_unmeasured_verdict '')" "refused"

unset -f pgc_twin_unmeasured_verdict
