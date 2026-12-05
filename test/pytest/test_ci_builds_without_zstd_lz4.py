"""CI runs the zstd/lz4 suite against a build without each library (#2385).

Every other CI step links libzstd and liblz4, so the four PG 18 steps in ci.yml, one per
job and library, are the only place the refusal branch of the zstd_lz4_optional arms
runs. Each arm expects the answer the installed library implies, so a step that lost its
variable or its `make clean` would test a linked build that expects linked, stay green,
and leave that branch unrun with nothing red: #2383's first pytest step without
libbrotlidec did exactly that. A step that set both variables would hide a build that
swapped the two libraries, so each must set only its own.

These checks read the workflow text, as test_ci_builds_without_brotli.py does, and hold
each step's shape: present once in its job, on PG 18 only, after the job's own corpus
run, cleaning before it builds, setting its variable and not the other, running the
suite after the variable, and refusing a library that still references the codec's
symbols. The steps without libzstd also run the Avro codec suite (#2384), whose arms
read the installed module the same way. The suite is matched by its name and the twin by its stem, never by a file of
the shell harness: the two harnesses must not reference each other (CONTEXT.md).

Needs no cluster and no driver.
"""

import pathlib
import re

HERE = pathlib.Path(__file__).resolve().parent
CI = HERE.parent.parent / ".github" / "workflows" / "ci.yml"

JOB_KEY = re.compile(r"^  ([A-Za-z_-]+):\s*$")
STEP = re.compile(r"^      - (?:name|uses):")
VARS = {"PGC_WITHOUT_ZSTD": "^ZSTD_", "PGC_WITHOUT_LZ4": "^LZ4"}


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


def shape(job, var, runs, corpus, also=None):
    """The faults of `job`'s step that sets `var`=1, as one string, or "none". `runs` is
    what the step must run, `corpus` what the job's own corpus step runs (the step must
    come after it), and `also` a second suite the step must run after the variable."""
    try:
        js = steps()[job]
    except (OSError, KeyError) as exc:
        return f"{job} unreadable ({exc!r})"
    hits = [i for i, s in enumerate(js) if f"{var}=1" in s]
    if len(hits) != 1:
        return f"{len(hits)} steps set {var}=1, want 1"
    i, s = hits[0], js[hits[0]]
    faults = []
    if not re.search(r"^\s+if: matrix\.pg == '18'\s*$", s, re.M):
        faults.append("not limited to PG 18")
    seen = [k for k, t in enumerate(js) if corpus in t and "PGC_WITHOUT_" not in t]
    if not seen or seen[0] > i:
        faults.append("not after the job's corpus run")
    other = [v for v in VARS if v != var and v in s]
    if other:
        faults.append(f"also names {other[0]}")
    clean, at, run = s.find("make clean"), s.find(f"{var}=1"), s.find(runs)
    if clean < 0:
        faults.append("no make clean")
    elif clean > at:
        faults.append("make clean after the variable")
    if run < 0:
        faults.append(f"does not run {runs}")
    elif run < at:
        faults.append(f"runs {runs} before setting the variable")
    if also is not None:
        # a line that runs it, after the variable: the twin's count line names it too
        runs_also = [ln for ln in s[max(at, 0):].splitlines() if also in ln and "WANT=" not in ln]
        if not runs_also:
            faults.append(f"does not run {also} after setting the variable")
    tail = s[run:] if run >= 0 else ""
    sym = re.escape(VARS[var])
    if not re.search(r"nm -D --undefined-only .*grep -q '" + sym + r"'.*\n.*\n\s+exit 1\n", tail):
        faults.append(f"does not refuse a library that references {VARS[var]} symbols")
    return "; ".join(faults) or "none"


PYTEST_CORPUS = '--pgc-expect-tests "$WANT"'
SUITES_CORPUS = "- name: Run the suite matrix"


def test_the_pytest_job_runs_the_twin_without_libzstd(expect):
    # The twin's stem, not its file name: this guard reads ci.yml and never runs the
    # twin, so it must not read to the corpus classifier as a file that drives it.
    expect.text(shape("pytest-cluster", "PGC_WITHOUT_ZSTD", "test_zstd_lz4_optional", PYTEST_CORPUS,
                      also="test_avro_codecs"), "none",
                "the PG 18 pytest job runs the zstd/lz4 twin after its corpus, after make clean, "
                "with PGC_WITHOUT_ZSTD=1 alone, runs the Avro codec twin too, and refuses a library that references ZSTD_")


def test_the_pytest_job_runs_the_twin_without_liblz4(expect):
    expect.text(shape("pytest-cluster", "PGC_WITHOUT_LZ4", "test_zstd_lz4_optional", PYTEST_CORPUS), "none",
                "the PG 18 pytest job runs the zstd/lz4 twin after its corpus, after make clean, "
                "with PGC_WITHOUT_LZ4=1 alone, and refuses a library that references LZ4")


def test_the_suites_job_runs_the_suite_without_libzstd(expect):
    # The suite's name and the matrix step's name, never the shell harness's files.
    expect.text(shape("suites", "PGC_WITHOUT_ZSTD", "zstd_lz4_optional", SUITES_CORPUS,
                      also="avro_codecs"), "none",
                "the PG 18 suites job runs the zstd/lz4 suite after its matrix, after make clean, "
                "with PGC_WITHOUT_ZSTD=1 alone, runs the Avro codec suite too, and refuses a library that references ZSTD_")


def test_the_suites_job_runs_the_suite_without_liblz4(expect):
    expect.text(shape("suites", "PGC_WITHOUT_LZ4", "zstd_lz4_optional", SUITES_CORPUS), "none",
                "the PG 18 suites job runs the zstd/lz4 suite after its matrix, after make clean, "
                "with PGC_WITHOUT_LZ4=1 alone, and refuses a library that references LZ4")


def test_the_step_reader_finds_both_jobs_for_zstd_lz4(expect):
    js = steps()
    expect.text(" ".join(j for j in ("pytest-cluster", "suites") if len(js.get(j, [])) >= 5),
                "pytest-cluster suites",
                "premise: the step reader finds the pytest-cluster and suites jobs and their steps")
