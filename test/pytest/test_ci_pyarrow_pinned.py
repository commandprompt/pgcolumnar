"""Every pip install in the workflows names a version (#2529).

The suites jobs in ci.yml and nightly.yml installed pyarrow with no version:
`sudo pip3 install --break-system-packages --quiet pyarrow`. So each run took the
newest release. The pytest jobs took the pin in requirements-test.txt. On
2026-12-21 pyarrow 27.0.0 came out, and the nightly on main 85ae0145 went red in
four Parquet suites on every major (run 50823647954). The same commit was green on
2026-12-19 and 2026-12-20, with pyarrow 26.0.1. No code had changed.

So the rule: each package a workflow installs with pip has a version. It is named
with `==`, read from a requirements file with `-r`, or held in a shell variable
that the same step sets from requirements-test.txt. The suites jobs use the same
pyarrow as the pytest jobs, so a new release reaches CI only through a change to
the pin. Reads the workflows as text; needs no cluster and no driver.
"""

import pathlib
import re
import shlex

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOWS = HERE.parent.parent / ".github" / "workflows"
REQUIREMENTS = "test/pytest/requirements-test.txt"

# `pip install`, `pip3 install`, `/tmp/pgcvenv/bin/pip install`, after any `sudo`.
PIP_INSTALL = re.compile(r"(?:^|\s)(?:\S*/)?pip3?\s+install\s")
# A shell variable, quoted or not: "$PINS", $PYARROW, "${PYARROW}".
VARIABLE = re.compile(r"^\$\{?([A-Za-z_][A-Za-z0-9_]*)\}?$")
# pip's own options that take a value, so the value is not a package.
OPTIONS_WITH_VALUE = {"-r", "--requirement", "-c", "--constraint", "-i", "--index-url",
                      "--extra-index-url", "-t", "--target", "--prefix", "--root"}


def _steps(text):
    """Each `run:` block of a workflow, as its lines, with continuations joined."""
    steps = []
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        m = re.match(r"^(\s*)(?:- )?run:\s*(\|)?\s*(.*)$", lines[i])
        if not m:
            i += 1
            continue
        if not m.group(2):
            steps.append([m.group(3)])
            i += 1
            continue
        indent = None
        body = []
        i += 1
        while i < len(lines):
            line = lines[i]
            if line.strip() == "":
                body.append("")
                i += 1
                continue
            lead = len(line) - len(line.lstrip())
            if indent is None:
                indent = lead
            if lead < indent:
                break
            body.append(line.strip())
            i += 1
        steps.append(body)
    joined = []
    for body in steps:
        out, cur = [], ""
        for line in body:
            if line.startswith("#"):
                continue
            if line.endswith("\\"):
                cur += line[:-1] + " "
                continue
            out.append(cur + line)
            cur = ""
        if cur:
            out.append(cur)
        joined.append(out)
    return joined


def _commands(line):
    """The simple commands of one shell line: split on ||, && and ;."""
    return [c.strip() for c in re.split(r"\|\||&&|;", line) if c.strip()]


def _pinned_variables(step):
    """The variables this step sets from a `==` line of requirements-test.txt."""
    names = set()
    for line in step:
        m = re.match(r"^([A-Za-z_][A-Za-z0-9_]*)=\"?\$\((.*)\)\"?$", line)
        if m and REQUIREMENTS in m.group(2) and "==" in m.group(2):
            names.add(m.group(1))
    return names


def unpinned(text):
    """Each package a workflow's pip installs without a version, as 'command: arg'."""
    bad = []
    for step in _steps(text):
        pinned = _pinned_variables(step)
        for line in step:
            for cmd in _commands(line):
                if not PIP_INSTALL.search(" " + cmd):
                    continue
                words = shlex.split(cmd)
                at = next(k for k, w in enumerate(words)
                          if re.fullmatch(r"(?:\S*/)?pip3?", w) and words[k + 1:k + 2] == ["install"])
                args = words[at + 2:]
                k = 0
                while k < len(args):
                    a = args[k]
                    if a in OPTIONS_WITH_VALUE:
                        k += 2
                        continue
                    if a.startswith("-"):
                        k += 1
                        continue
                    v = VARIABLE.match(a)
                    if v and v.group(1) in pinned:
                        pass
                    elif "==" in a:
                        pass
                    else:
                        bad.append(f"{cmd}: {a}")
                    k += 1
    return bad


def _workflow_text():
    return {p.name: p.read_text() for p in sorted(WORKFLOWS.glob("*.yml"))}


def test_every_pip_install_in_the_workflows_names_a_version(expect):
    bad = [f"{name}: {b}" for name, text in _workflow_text().items() for b in unpinned(text)]
    expect.text("; ".join(bad) or "none", "none",
                "every package a workflow installs with pip has a version")


def test_the_suites_jobs_install_pyarrow_from_the_requirements_pin(expect):
    reqs = (HERE / "requirements-test.txt").read_text()
    pin = re.search(r"^pyarrow==\S+$", reqs, re.M)
    expect.text("yes" if pin else "no", "yes",
                "premise: requirements-test.txt pins pyarrow with ==")
    steps = [step for text in _workflow_text().values() for step in _steps(text)
             if any(re.search(r"\bsudo pip3 install\b", line) for line in step)]
    expect.at_least(len(steps), 5, "premise: the workflows have at least five system pyarrow installs")
    for step in steps:
        expect.text("yes" if any("^pyarrow==" in line and REQUIREMENTS in line
                                 for line in step) else "no", "yes",
                    "each suites job's system pyarrow is read from the pyarrow line of requirements-test.txt")


def test_the_check_names_a_package_with_no_version(expect):
    step = ("      - run: |\n"
            "          sudo pip3 install --break-system-packages --quiet pyarrow \\\n"
            "            || sudo pip3 install --quiet pyarrow\n")
    expect.num(len(unpinned(step)), 2, "a bare pyarrow is named in each of the two installs")


def test_the_check_accepts_a_variable_set_from_the_pin(expect):
    step = ("      - run: |\n"
            "          PYARROW=\"$(grep -E '^pyarrow==' test/pytest/requirements-test.txt)\"\n"
            "          sudo pip3 install --quiet \"$PYARROW\" || sudo pip3 install \"$PYARROW\"\n"
            "          /tmp/pgcvenv/bin/pip install --quiet -r test/pytest/requirements-test.txt\n"
            "          pip install duckdb==1.5.6\n")
    expect.text("; ".join(unpinned(step)) or "none", "none",
                "a variable set from the pin, -r and == are all accepted")


def test_the_check_refuses_a_variable_set_some_other_way(expect):
    step = ("      - run: |\n"
            "          PYARROW=pyarrow\n"
            "          sudo pip3 install --quiet \"$PYARROW\"\n")
    expect.num(len(unpinned(step)), 1, "a variable not read from requirements-test.txt is named")
