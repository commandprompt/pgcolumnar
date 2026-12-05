"""CI runs the BROTLI suite against a build without libbrotlidec (#2124 part 3; #2383
review, B2).

Every other CI step links libbrotlidec, so the two PG 18 steps in ci.yml are the only
place the 0A000 branch of test/parquet_brotli.sh's arms runs. Each arm expects the
answer the installed library implies, so a step that lost its PGC_WITHOUT_BROTLI=1 or
its `make clean` would test a linked build that expects linked, stay green, and leave
that branch unrun with nothing red: #2383's first pytest step did exactly that, through
a stale build marker. These checks read the workflow text, as the other workflow
guards do, and hold each step's shape: present in its job, on PG 18 only, after the
job's own corpus run, cleaning before it builds, setting the variable, running the
suite, and refusing a library that still references the brotli decoder.

Needs no cluster and no driver.
"""

import pathlib
import re

HERE = pathlib.Path(__file__).resolve().parent
CI = HERE.parent.parent / ".github" / "workflows" / "ci.yml"

JOB_KEY = re.compile(r"^  ([A-Za-z_-]+):\s*$")
STEP = re.compile(r"^      - (?:name|uses):")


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
    """The faults of `job`'s step that sets PGC_WITHOUT_BROTLI=1, as one string, or
    "none". `runs` is what the step must run, `corpus` what the job's own corpus step
    runs (the step must come after it)."""
    try:
        js = steps()[job]
    except (OSError, KeyError) as exc:
        return f"{job} unreadable ({exc!r})"
    hits = [i for i, s in enumerate(js) if "PGC_WITHOUT_BROTLI=1" in s]
    if len(hits) != 1:
        return f"{len(hits)} steps set PGC_WITHOUT_BROTLI=1, want 1"
    i, s = hits[0], js[hits[0]]
    faults = []
    if not re.search(r"^\s+if: matrix\.pg == '18'\s*$", s, re.M):
        faults.append("not limited to PG 18")
    seen = [k for k, t in enumerate(js) if corpus in t and "PGC_WITHOUT_BROTLI" not in t]
    if not seen or seen[0] > i:
        faults.append("not after the job's corpus run")
    clean, var, run = s.find("make clean"), s.find("PGC_WITHOUT_BROTLI=1"), s.find(runs)
    if clean < 0:
        faults.append("no make clean")
    elif var >= 0 and clean > var:
        faults.append("make clean after the variable")
    if run < 0:
        faults.append(f"does not run {runs}")
    elif run < var:
        faults.append(f"runs {runs} before setting the variable")
    tail = s[run:] if run >= 0 else ""
    if not re.search(r"BrotliDecoderDecompress.*\n.*exit 1", tail):
        faults.append("does not refuse a library that references the brotli decoder")
    return "; ".join(faults) or "none"


def test_the_pytest_job_runs_the_twin_without_libbrotlidec(expect):
    # The twin's stem, not its file name: this guard reads ci.yml and never runs the
    # twin, so it must not read to the corpus classifier as a file that drives it.
    expect.text(shape("pytest-cluster", "test_parquet_brotli", '--pgc-expect-tests "$WANT"'), "none",
                "the PG 18 pytest job runs the BROTLI twin after its corpus, "
                "after make clean, with PGC_WITHOUT_BROTLI=1, and refuses a linked library")


def test_the_suites_job_runs_the_suite_without_libbrotlidec(expect):
    # The suite's name and the matrix step's name, never the shell harness's files:
    # the two harnesses must not reference each other (CONTEXT.md, owner's rule).
    expect.text(shape("suites", "parquet_brotli", "- name: Run the suite matrix"), "none",
                "the PG 18 suites job runs parquet_brotli.sh after its matrix, "
                "after make clean, with PGC_WITHOUT_BROTLI=1, and refuses a linked library")


def test_the_reader_finds_both_jobs(expect):
    js = steps()
    expect.text(" ".join(j for j in ("pytest-cluster", "suites") if len(js.get(j, [])) >= 5),
                "pytest-cluster suites",
                "premise: the step reader finds the pytest-cluster and suites jobs and their steps")
