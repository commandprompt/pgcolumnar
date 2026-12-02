"""Every sql block in three pages runs as written, or says what it needs (#2093).

The pytest twin of `test/docs_sql_blocks.sh`, every check by the shell's name.

A reader copies an example from docs/how-to.md, docs/user-guide.md or
docs/sql-reference.md into psql. #2093 listed eight that failed on a fresh database,
and #2159 fixed those with a check for each. Nothing ran the rest. This file runs
every ```sql block of the three pages.

Each page gets a fresh database with the extension created. Its blocks run in page
order, each on its own connection, as a reader's psql would run them one after
another. A page states what a block needs with an HTML comment on the line above the
fence, which a reader of the rendered page does not see:

    <!-- doc-run: needs: an Iceberg REST catalog -->     the block is not run
    <!-- doc-run: needs: PostgreSQL 18 or later -->      run on 18 and later only
    <!-- doc-run: fixture                                the SQL runs first
    CREATE TABLE h (a int, b int) USING pgcolumnar;
    -->

Any other `doc-run:` comment, or one that is not directly above a sql fence, is
refused. A block's '/data/ and '/tmp/ paths are moved into a directory of this
run's own that the server can write.

THIS FILE'S OWN READER AND RUNNER. The pages are parsed here, and each block is
split into statements here and sent through psycopg one statement at a time, as
psql sends them. One multi-statement string would run as one implicit transaction,
where ALTER SYSTEM and the 2PC of parallel_copy fail. Three psql meta-commands appear
in the pages. `\\gexec` is run as psql runs it: each value its statement returns
runs as a statement. `\\set ON_ERROR_STOP on` and `\\timing on` change nothing a
statement does, so both are skipped. Any other meta-command at the start of a line
is reported as a failure of its block, so a new one is not skipped unseen.

Two pages run ALTER SYSTEM: the how-to turns the maintenance daemon on, and the SQL
reference sets `pgcolumnar.objstore_allowed_endpoints`. This cluster is shared by
every module on the worker, so the fixture reads which settings postgresql.auto.conf
held before the pages ran and resets every other one when it is done. It reset only
the how-to's two at first, and the allow-list leaked into test_objstore_allowlist.py,
which reads its default (CI on #2312).
"""

import pathlib
import re

import psycopg
import pytest

DOCS = pathlib.Path(__file__).resolve().parents[2] / "docs"
PAGES = ("how-to.md", "user-guide.md", "sql-reference.md")
FENCE = re.compile(r"^(\s*)```(.*)$")
MARK = re.compile(r"<!--\s*doc-run:(.*?)-->\s*$", re.S)
NOOP_META = (r"\set ON_ERROR_STOP", r"\timing")


def _blocks(page):
    """-> (blocks, orphans). A block is (fence line, kind, body, extra); kind is
    run, needs, fixture or bad, and extra is a fixture's SQL or a need's text. An orphan is the line of a doc-run comment that no
    sql fence takes."""
    lines = (DOCS / page).read_text(encoding="utf-8").split("\n")
    blocks, starts, used = [], [], set()
    i = 0
    last_nonblank = -1
    comment = None    # (first line, last line, text) of the latest HTML comment
    while i < len(lines):
        line = lines[i]
        m = FENCE.match(line)
        if m:
            indent, info = len(m.group(1)), m.group(2).strip().lower()
            fence_line = i + 1
            body = []
            i += 1
            while i < len(lines) and not re.match(r"^\s*```\s*$", lines[i]):
                raw = lines[i]
                body.append(raw[indent:] if raw[:indent].strip() == "" else raw.lstrip())
                i += 1
            if info == "sql":
                kind, fixture = "run", None
                if comment and comment[1] == last_nonblank and re.match(r"\s*<!--\s*doc-run:", comment[2]):
                    used.add(comment[0])
                    mark = MARK.search(comment[2])
                    head = mark.group(1).lstrip() if mark else ""
                    if head.startswith("needs:"):
                        fixture = head[len("needs:"):].strip()
                        kind = "needs" if fixture else "bad"
                    elif re.match(r"fixture\s", head):
                        fixture = head[len("fixture"):]
                        kind = "fixture" if fixture.strip() else "bad"
                    else:
                        kind = "bad"
                blocks.append((fence_line, kind, "\n".join(body), fixture))
            last_nonblank = i
            i += 1
            continue
        if line.lstrip().startswith("<!--"):
            first = i
            while "-->" not in lines[i] and i + 1 < len(lines):
                i += 1
            comment = (first + 1, i, "\n".join(lines[first:i + 1]))
            if re.match(r"\s*<!--\s*doc-run:", line):
                starts.append(first + 1)
            last_nonblank = i
            i += 1
            continue
        if line.strip():
            last_nonblank = i
        i += 1
    return blocks, [s for s in starts if s not in used]


def _statements(sql):
    """-> the statements of a block, split on the semicolons psql splits on: not in a
    quoted string, a quoted identifier, a dollar-quoted body or a comment."""
    out, buf, i, n = [], [], 0, len(sql)
    while i < n:
        c = sql[i]
        if sql.startswith("--", i):
            j = sql.find("\n", i)
            j = n if j < 0 else j
        elif sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            j = n if j < 0 else j + 2
        elif c in "'\"":
            j = i + 1
            while j < n and not (sql[j] == c and not sql.startswith(c * 2, j)):
                j += 2 if sql.startswith(c * 2, j) else 1
            j = min(j + 1, n)
        elif c == "$" and re.match(r"\$(?:[A-Za-z_][A-Za-z_0-9]*)?\$", sql[i:]):
            tag = re.match(r"\$(?:[A-Za-z_][A-Za-z_0-9]*)?\$", sql[i:]).group(0)
            j = sql.find(tag, i + len(tag))
            j = n if j < 0 else j + len(tag)
        elif c == ";":
            out.append("".join(buf))
            buf, i = [], i + 1
            continue
        else:
            j = i + 1
        buf.append(sql[i:j])
        i = j
    out.append("".join(buf))
    return [s for s in out if re.sub(r"--[^\n]*|/\*.*?\*/", "", s, flags=re.S).strip()]


def _run(dsn, sql, data):
    """-> None if every statement of sql ran, else why the first one did not."""
    sql = re.sub(r"'/(?:data|tmp)/", "'" + str(data) + "/", sql)
    kept = []
    for line in sql.split("\n"):
        if line.lstrip().startswith("\\"):
            if not line.lstrip().startswith(NOOP_META):
                return f"meta-command this runner does not run: {line.strip()}"
            continue
        kept.append(line)
    # A statement ended by \gexec runs, and then each value it returns runs as a
    # statement of its own, as psql runs it.
    segments = re.split(r"\\gexec[ \t]*(?=\n|$)", "\n".join(kept))
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            for k, seg in enumerate(segments):
                stmts = _statements(seg)
                gexec = stmts.pop() if k < len(segments) - 1 and stmts else None
                for stmt in stmts:
                    conn.execute(stmt)
                if gexec is not None:
                    for row in conn.execute(gexec).fetchall():
                        for cell in row:
                            if cell is not None:
                                conn.execute(cell)
    except psycopg.Error as exc:
        return f"{exc.sqlstate or '?'} {str(exc).splitlines()[0] if str(exc) else type(exc).__name__}"
    return None


@pytest.fixture(scope="module")
def doc_run(pgc_cluster, server_dir):
    r = {}
    for page in PAGES:
        blocks, orphans = _blocks(page)
        r["count " + page] = len(blocks)
        bad = [f"{page}:{line}: a doc-run comment that is neither needs: WHAT nor fixture SQL"
               for line, kind, _, _ in blocks if kind == "bad"]
        bad += [f"{page}:{line}: a doc-run comment not directly above a sql fence" for line in orphans]
        r["markers " + page] = " ".join(bad) or "none"

    auto_conf = ("SELECT name FROM pg_file_settings"
                 " WHERE sourcefile LIKE '%/postgresql.auto.conf'")
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        major = a.execute("SHOW server_version_num").fetchone()[0]
        before = {row[0] for row in a.execute(auto_conf).fetchall()}
    r["major"] = int(major) // 10000
    try:
        for page in PAGES:
            blocks, _ = _blocks(page)
            data = server_dir / page.replace(".md", "")
            data.mkdir()
            data.chmod(0o777)
            db = "docrun_" + page.replace(".md", "").replace("-", "_")
            with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
                a.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
                a.execute(f"CREATE DATABASE {db}")
            dsn = pgc_cluster.dsn(dbname=db)
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute("CREATE EXTENSION pgcolumnar")
            failed = []
            for line, kind, body, fixture in blocks:
                if kind == "needs":
                    # A need of a server version is met or not by this server.
                    v = re.fullmatch(r"PostgreSQL (\d+) or later", fixture)
                    if not (v and r["major"] >= int(v.group(1))):
                        continue
                    kind, fixture = "run", None
                if kind == "fixture":
                    why = _run(dsn, fixture, data)
                    if why:
                        failed.append(f"{page}:{line}: fixture: {why}")
                        continue
                why = _run(dsn, body, data)
                if why:
                    failed.append(f"{page}:{line}: {why}")
            r["run " + page] = " | ".join(failed) or "none"
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            for (name,) in a.execute(auto_conf).fetchall():
                if name not in before:
                    a.execute(f'ALTER SYSTEM RESET "{name}"')
            a.execute("SELECT pg_reload_conf()")
            for page in PAGES:
                a.execute("DROP DATABASE IF EXISTS docrun_" + page.replace(".md", "").replace("-", "_")
                          + " WITH (FORCE)")


def _fences(page):
    """-> the sql fences on the page by a second rule: a fence line at any indent whose
    info string is sql in any case."""
    return sum(1 for line in (DOCS / page).read_text(encoding="utf-8").split("\n")
               if re.fullmatch(r"\s*```[Ss][Qq][Ll]\s*", line))


def test_the_server_reports_its_major(doc_run, expect):
    expect.text("yes" if doc_run["major"] >= 13 else f"no ({doc_run['major']})", "yes",
                "premise: the server reports its major")


def test_the_runner_reads_every_sql_fence_of_the_how_to(doc_run, expect):
    expect.num(doc_run["count how-to.md"], _fences("how-to.md"),
               "premise: the runner reads every sql fence of how-to.md")


def test_the_runner_reads_every_sql_fence_of_the_user_guide(doc_run, expect):
    expect.num(doc_run["count user-guide.md"], _fences("user-guide.md"),
               "premise: the runner reads every sql fence of user-guide.md")


def test_the_runner_reads_every_sql_fence_of_the_sql_reference(doc_run, expect):
    expect.num(doc_run["count sql-reference.md"], _fences("sql-reference.md"),
               "premise: the runner reads every sql fence of sql-reference.md")


def test_how_to_doc_run_markers(doc_run, expect):
    expect.text(doc_run["markers how-to.md"], "none",
                "every doc-run marker in how-to.md is needs or fixture, directly above a sql fence")


def test_user_guide_doc_run_markers(doc_run, expect):
    expect.text(doc_run["markers user-guide.md"], "none",
                "every doc-run marker in user-guide.md is needs or fixture, directly above a sql fence")


def test_sql_reference_doc_run_markers(doc_run, expect):
    expect.text(doc_run["markers sql-reference.md"], "none",
                "every doc-run marker in sql-reference.md is needs or fixture, directly above a sql fence")


def test_how_to_blocks_run_as_written(doc_run, expect):
    expect.text(doc_run["run how-to.md"], "none",
                "every sql block in how-to.md runs as written, or names what it needs")


def test_user_guide_blocks_run_as_written(doc_run, expect):
    expect.text(doc_run["run user-guide.md"], "none",
                "every sql block in user-guide.md runs as written, or names what it needs")


def test_sql_reference_blocks_run_as_written(doc_run, expect):
    expect.text(doc_run["run sql-reference.md"], "none",
                "every sql block in sql-reference.md runs as written, or names what it needs")
