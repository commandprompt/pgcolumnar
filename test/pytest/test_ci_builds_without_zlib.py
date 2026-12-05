"""CI runs the zlib suite against a build without zlib (#2389).

Every other CI step links zlib, so the two PG 18 steps in ci.yml, one per job, are the
only place the refusal branch of the zlib_optional arms runs, and the only place the
CRC arms meet a build whose CRC-32 cannot come from zlib. Each arm expects the answer
the installed library implies, so a step that lost its variable or its `make clean`
would test a linked build that expects linked, stay green, and leave that branch unrun
with nothing red: #2383's first pytest step without libbrotlidec did exactly that.

These checks read the workflow text, as the brotli and zstd/lz4 guards do, and hold each
step's shape: present once in its job, on PG 18 only, after the job's own corpus run,
cleaning before it builds, setting its variable, running the suite after the variable,
and refusing a library that still references zlib's symbols. The suite is matched by its
name and the twin by its stem, never by a file of the shell harness: the two harnesses
must not reference each other (CONTEXT.md).

Needs no cluster and no driver.
"""

import pathlib
import re

HERE = pathlib.Path(__file__).resolve().parent
CI = HERE.parent.parent / ".github" / "workflows" / "ci.yml"

JOB_KEY = re.compile(r"^  ([A-Za-z_-]+):\s*$")
STEP = re.compile(r"^      - (?:name|uses):")
VAR = "PGC_WITHOUT_ZLIB"
SYMS = "^(inflate|deflate|crc32)"


def steps(path=CI):
    """{job: [step text, ...]} for every job in `path`, comment lines dropped."""
    jobs, job, in_jobs = {}, None, False
    for line in path.read_text().splitlines():
        if line.startswith("jobs:"):
            in_jobs = True
            continue
        if not in_jobs:
            continue
        key = JOB_KEY.match(line)
        if key:
            job = key.group(1)
            jobs[job] = []
            continue
        if job is None or line.lstrip().startswith("#"):
            continue
        if STEP.match(line):
            jobs[job].append(line + "\n")
        elif jobs[job]:
            jobs[job][-1] += line + "\n"
    return jobs


def shape(job, runs, corpus):
    """The faults of `job`'s step that sets PGC_WITHOUT_ZLIB=1, as one string, or "none"."""
    try:
        js = steps()[job]
    except (OSError, KeyError) as exc:
        return f"{job} unreadable ({exc!r})"
    hits = [i for i, s in enumerate(js) if f"{VAR}=1" in s]
    if len(hits) != 1:
        return f"{len(hits)} steps set {VAR}=1, want 1"
    i, s = hits[0], js[hits[0]]
    faults = []
    if not re.search(r"^\s+if: matrix\.pg == '18'\s*$", s, re.M):
        faults.append("not limited to PG 18")
    seen = [k for k, t in enumerate(js) if corpus in t and "PGC_WITHOUT_" not in t]
    if not seen or seen[0] > i:
        faults.append("not after the job's corpus run")
    clean, at, run = s.find("make clean"), s.find(f"{VAR}=1"), s.find(runs)
    if clean < 0:
        faults.append("no make clean")
    elif clean > at:
        faults.append("make clean after the variable")
    if run < 0:
        faults.append(f"does not run {runs}")
    elif run < at:
        faults.append(f"runs {runs} before setting the variable")
    tail = s[run:] if run >= 0 else ""
    if not re.search(r"nm -D --undefined-only .*grep -qE '" + re.escape(SYMS) + r"'.*\n.*\n\s+exit 1\n", tail):
        faults.append("does not refuse a library that references zlib symbols")
    return "; ".join(faults) or "none"


PYTEST_CORPUS = '--pgc-expect-tests "$WANT"'
SUITES_CORPUS = "- name: Run the suite matrix"


def test_the_pytest_job_runs_the_twin_without_zlib(expect):
    # The twin's stem, not its file name: this guard reads ci.yml and never runs the twin.
    expect.text(shape("pytest-cluster", "test_zlib_optional", PYTEST_CORPUS), "none",
                "the PG 18 pytest job runs the zlib twin after its corpus, after make clean, "
                "with PGC_WITHOUT_ZLIB=1, and refuses a library that references zlib symbols")


def test_the_suites_job_runs_the_suite_without_zlib(expect):
    expect.text(shape("suites", "zlib_optional", SUITES_CORPUS), "none",
                "the PG 18 suites job runs the zlib suite after its matrix, after make clean, "
                "with PGC_WITHOUT_ZLIB=1, and refuses a library that references zlib symbols")


def test_the_step_reader_finds_both_jobs_for_zlib(expect):
    js = steps()
    expect.text(" ".join(j for j in ("pytest-cluster", "suites") if len(js.get(j, [])) >= 5),
                "pytest-cluster suites",
                "premise: the step reader finds the pytest-cluster and suites jobs and their steps")
