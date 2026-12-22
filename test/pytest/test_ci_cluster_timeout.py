"""The pytest cluster jobs have a timeout with room above their measured time (#2232).

The `pytest-cluster` job in ci.yml and in nightly.yml runs the whole cluster half of
the corpus, serially, under `timeout-minutes`. At 40 minutes it was cancelled on a
healthy run: run 46017483389, PG 17, attempt 1, with every test up to 96% passing.
The same code passed on attempt 2 in 35.8 minutes.

Measured a third time on 2026-12-22 over the last 60 ci.yml runs (83 cluster jobs
that succeeded, 2026-12-16 to 2026-12-22, #2540), at about 11,200 cluster tests:
median 79.3 minutes on PG 17 and 76.3 on PG 18, slowest 91.6 (run 50879614293) and
95.7 (run 50417738638), against a limit of 100. The slowest of 40 nightly legs over
its last 8 runs took 90.5 (run 50869150727, PG 16).

The second measurement was on 2026-12-05, over the last 60 ci.yml runs (71 finished cluster jobs
that succeeded, 2026-12-05 08:50 to 22:33 UTC), after the corpus grew to about 9,700
cluster tests: median 54.7 minutes on PG 17 and 53.4 on PG 18, slowest 62.9 and 64.5
(run 47562477067, PG 18). Three PG 18 jobs were cancelled at the 65-minute limit
that day, at 65.23, 65.23 and 65.25 minutes (runs 47562415386, 47575693208 and
47576556073), the last in its zlib twin step after its cluster tests had passed. So
the slowest job is at least 65.25 minutes, counting those legs as a lower bound.

The first measurement (2026-11-27, 114 jobs): median 31.2 and 31.9, slowest 41 as a
lower bound from a leg cancelled at 40.25 minutes (run 46017483389).

So the rule, on both workflows: the timeout is at least one and a half times the
slowest measured job (144 minutes), so a slow runner does not cancel a passing run;
and at most twice it (192 minutes), so a hung run still stops. Change MEASURED_MAX_MINUTES only with new measurements, said where it is
set. Reads the workflows as text; needs no cluster and no driver.

The nightly's `coverage report (PG 18)` job runs the same corpus once more, serially,
under --coverage, and keeps the same rule against its own measurement,
COVERAGE_MEASURED_MAX_MINUTES (#2517). At 90 minutes it was cancelled on 2026-12-18.
"""

import math
import pathlib
import re

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOWS = HERE.parent.parent / ".github" / "workflows"

# The slowest pytest-cluster job measured: PG 18, ci.yml run 50417738638, which
# passed in 95.7 minutes (2026-12-19), rounded up.
MEASURED_MAX_MINUTES = 96

# The slowest `coverage report (PG 18)` job in nightly.yml, as a lower bound. Run
# 50292755361 on 8d8373b6 was cancelled at 90.27 minutes by the 90-minute limit
# (2026-12-18, #2517). The slowest that finished: run 50054491556 on 6ff62e54,
# 84.7 minutes. The job runs the whole cluster corpus once, serially, under
# --coverage, so it grows with the corpus. The runner varies too: one commit
# (238eeb69) took 63.9 to 82.6 minutes on four nights.
COVERAGE_MEASURED_MAX_MINUTES = 91

# The value, then optionally a YAML comment: `timeout-minutes: 65 # why` is 65.
TIMEOUT = re.compile(r"^    timeout-minutes:\s*(\d+)\s*(#.*)?$")


def job_timeouts(text, name="pytest-cluster"):
    """Every job-level `timeout-minutes` value in the job, in order.

    Only the job-level key counts: four spaces deep, inside the job, on a line that is
    not a comment. A step's timeout, or a comment quoting one, is not the job's.
    """
    lines = text.splitlines()
    try:
        start = lines.index(f"  {name}:")
    except ValueError:
        return []
    found = []
    for line in lines[start + 1:]:
        if re.match(r"^  [A-Za-z][\w-]*:\s*$", line):
            break
        m = TIMEOUT.match(line)
        if m:
            found.append(int(m.group(1)))
    return found


def job_timeout(text, name="pytest-cluster"):
    """The job's own `timeout-minutes`, or None when it has none or more than one.

    A repeated key is refused rather than read: this reader would take the first and
    PyYAML takes the last, so the value the guard checked might not be the one run.
    """
    found = job_timeouts(text, name)
    return found[0] if len(found) == 1 else None


def test_the_reader_takes_only_the_jobs_own_timeout(expect):
    text = ("jobs:\n"
            "  pytest-cluster:\n"
            "    # timeout-minutes: 99\n"
            "    runs-on: ubuntu-latest\n"
            "    timeout-minutes: 60\n"
            "    steps:\n"
            "      - run: true\n"
            "        timeout-minutes: 5\n"
            "  build:\n"
            "    timeout-minutes: 15\n")
    expect.num(job_timeout(text), 60, "the job's own timeout is read, not a comment's")
    expect.text(repr(job_timeout(text.replace("    timeout-minutes: 60\n", ""))), "None",
                "a job with no timeout of its own reads as none, not as a step's or the next job's")
    expect.text(repr(job_timeout(text, "absent")), "None", "a missing job reads as none")
    expect.text(repr(job_timeout(text.replace("    timeout-minutes: 60\n",
                                              "    timeout-minutes: 60 # why\n"))), "60",
                "a trailing YAML comment after the value still reads as the value")
    dup = text.replace("    steps:\n", "    timeout-minutes: 30\n    steps:\n")
    expect.text(repr(job_timeouts(dup)), "[60, 30]",
                "premise: the reader sees both job-level keys of a repeated timeout")
    expect.text(repr(job_timeout(dup)), "None",
                "a job-level timeout given twice reads as none, not as either value")


def test_each_cluster_job_timeout_has_its_margin(expect):
    low = math.ceil(1.5 * MEASURED_MAX_MINUTES)
    high = 2 * MEASURED_MAX_MINUTES
    for wf in ("ci.yml", "nightly.yml"):
        t = job_timeout((WORKFLOWS / wf).read_text())
        expect.text(repr(t is not None), "True",
                    f"premise: {wf}'s pytest-cluster job has exactly one timeout of its own")
        expect.text("yes" if t is not None and t >= low else f"{t} < {low}", "yes",
                    f"{wf}: the cluster job's timeout is at least 1.5 times the slowest measured job")
        expect.text("yes" if t is not None and t <= high else f"{t} > {high}", "yes",
                    f"{wf}: the cluster job's timeout is at most twice the slowest measured job")


def test_the_coverage_job_timeout_has_its_margin(expect):
    low = math.ceil(1.5 * COVERAGE_MEASURED_MAX_MINUTES)
    high = 2 * COVERAGE_MEASURED_MAX_MINUTES
    t = job_timeout((WORKFLOWS / "nightly.yml").read_text(), "coverage")
    expect.text(repr(t is not None), "True",
                "premise: nightly.yml's coverage job has exactly one timeout of its own")
    expect.text("yes" if t is not None and t >= low else f"{t} < {low}", "yes",
                "nightly.yml: the coverage job's timeout is at least 1.5 times the slowest measured job")
    expect.text("yes" if t is not None and t <= high else f"{t} > {high}", "yes",
                "nightly.yml: the coverage job's timeout is at most twice the slowest measured job")
