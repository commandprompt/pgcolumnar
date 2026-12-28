"""Every job that runs the ledger gate has a prior commit to compare with (#2579).

Pushing the `v1.0-alpha6` tag turned both workflows red, with no suite failed. The
nightly's suites job checks out the full history, and then ran `git fetch --depth=1`
for the release tags. That marks each tagged commit as shallow. On a tag run the
tagged commit is HEAD, so `HEAD~1`, the gate's prior, was gone. ci.yml's suites job
named no prior at all, and the default needs a pull request or an upstream.

So, for each job that runs run_all_versions.sh: its own tag-fetch command, run in a
scratch clone whose HEAD is the tag, leaves `HEAD~1` in place, and the job names
`parent` as the prior when there is no pull request. Needs git; needs no cluster and
no driver.
"""

import pathlib
import re
import subprocess

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOWS = HERE.parent.parent / ".github" / "workflows"

JOB_KEY = re.compile(r"^  ([A-Za-z_-]+):\s*$")
TAG_FETCH = re.compile(r"^\s*run:\s*(git fetch .*refs/tags/.*)$", re.M)
AGAINST = re.compile(r"[\s\"]PGC_LEDGER_AGAINST=(\$\{\{.*?\}\}|\S+)")
# What GitHub evaluates to `parent` on a push and to `auto` on a pull request.
PARENT_UNLESS_PR = "${{ github.base_ref == '' && 'parent' || 'auto' }}"


def gate_jobs(text):
    """{job: its text without comment lines} for each job that runs the suite matrix."""
    jobs, job, in_jobs = {}, None, False
    for line in text.splitlines():
        if line.startswith("jobs:"):
            in_jobs = True
        elif in_jobs and JOB_KEY.match(line):
            job = JOB_KEY.match(line).group(1)
            jobs[job] = []
        elif job and not line.lstrip().startswith("#"):
            jobs[job].append(line)
    joined = {name: "\n".join(body) for name, body in jobs.items()}
    return {n: b for n, b in joined.items() if "bash test/run_all_versions.sh" in b}


def real_gate_jobs():
    return {f"{wf}:{name}": body for wf in ("ci.yml", "nightly.yml")
            for name, body in gate_jobs((WORKFLOWS / wf).read_text()).items()}


def _git(repo, *args):
    return subprocess.run(["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.invalid",
                           *args], capture_output=True, text=True)


def parent_after(command, tmp_path, name):
    """'kept' or 'lost': does HEAD~1 resolve after `command`, on a checkout of the tag?"""
    origin, clone = tmp_path / f"{name}-origin", tmp_path / f"{name}-clone"
    origin.mkdir()
    _git(origin, "init", "-q", "-b", "main")
    for n in ("one", "two", "three"):
        _git(origin, "commit", "-q", "--allow-empty", "-m", n)
    _git(origin, "tag", "v1.0-alpha9")
    # file://, because git ignores --depth when it clones or fetches a plain path.
    subprocess.run(["git", "clone", "-q", f"file://{origin}", str(clone)], check=True, capture_output=True)
    _git(clone, "checkout", "-q", "--detach", "v1.0-alpha9")
    assert _git(clone, "rev-parse", "--verify", "-q", "HEAD~1").returncode == 0
    subprocess.run(["bash", "-ec", command], cwd=clone, check=True, capture_output=True)
    return "kept" if _git(clone, "rev-parse", "--verify", "-q", "HEAD~1").returncode == 0 else "lost"


def test_a_depth_one_tag_fetch_loses_the_parent_of_the_tag(tmp_path, expect):
    """The instrument, on both forms of the command. Without this, 'kept' could mean the
    scratch clone cannot show the loss."""
    ref = "origin '+refs/tags/v1.0-alpha*:refs/tags/v1.0-alpha*'"
    expect.text(parent_after(f"git fetch --depth=1 {ref}", tmp_path, "shallow"), "lost",
                "a depth-1 fetch of the tag at HEAD removes HEAD's parent")
    expect.text(parent_after(f"git fetch {ref}", tmp_path, "full"), "kept",
                "control: the same fetch without a depth keeps it")


def test_each_gate_job_keeps_the_parent_of_a_tagged_head(tmp_path, expect):
    """Each job's own command, read from the workflow and run."""
    jobs = real_gate_jobs()
    expect.text(" ".join(sorted(jobs)), "ci.yml:suites nightly.yml:suites",
                "premise: the jobs that run the suite matrix are the two suites jobs")
    got = []
    for name, body in sorted(jobs.items()):
        commands = TAG_FETCH.findall(body)
        got.append(f"{name}=" + (parent_after(commands[0], tmp_path, name.replace(":", "-"))
                                 if len(commands) == 1 else f"{len(commands)} tag fetches"))
    expect.text(" ".join(got), "ci.yml:suites=kept nightly.yml:suites=kept",
                "each suites job's own tag fetch keeps the parent of a tagged HEAD")


def test_each_gate_job_names_the_parent_when_there_is_no_pull_request(expect):
    """A tag push has no pull request and no upstream, so the default prior does not resolve."""
    got = []
    for name, body in sorted(real_gate_jobs().items()):
        values = set(AGAINST.findall(body))
        got.append(f"{name}=" + ("parent" if values and values <= {"parent", PARENT_UNLESS_PR}
                                 else " ".join(sorted(values)) or "unset"))
    expect.text(" ".join(got), "ci.yml:suites=parent nightly.yml:suites=parent",
                "each suites job compares the ledger with the parent commit when there is no pull request")
