"""The pytest twin of `test/native_upgrade_converge.sh`, by the shell's names, except its
release-tag arms (see INCOMPLETE in test_compare_to_bash.py).

ALTER EXTENSION pgcolumnar UPDATE must bring a database on any released version to a
catalog identical to a fresh install of the current default_version: every function's
definition, ACL and comment, every relation, column, type and foreign-data wrapper, and
every column default, index, constraint, row-level-security flag and policy.
The released starting points are frozen install scripts in test/fixtures. They are not
shipped, so each is staged into the extension directory for the module, keeping what
was there, and put back after. A backup already there means an earlier run died before
putting it back: it holds the original, so it is kept, and a premise says so.

The upgrade window (#1341 item 66): docs/installation.md steps 1 and 2 put a new library
in place; step 3, ALTER EXTENSION UPDATE, brings each database's catalog up to it.
Between them a database runs the new library over the old catalog, and the library
deletes from catalog tables the old one does not have (retired_group, new in
1.0-alpha6). Reads and writes must work there; an operation that needs a missing table
must be refused cleanly, change nothing and name step 3; and after step 3 every one of
them must work on the same rows.
"""
import contextlib
import difflib
import fcntl
import hashlib
import os
import pathlib
import re
import shutil
import subprocess
import tempfile
import threading
import time

import psycopg
import pytest

from pgc_vacuity import query_error

REPO = pathlib.Path(__file__).resolve().parents[2]
FIXTURES = REPO / "test" / "fixtures"
BACKUP = ".pytest-bak"
# The released starting points, oldest first; the last is the previous release.
VERSIONS = ["1.0-alpha", "1.0-alpha2", "1.0-alpha3", "1.0-alpha4"]

# One line per object in the pgcolumnar schema: every function's definition, ACL and
# comment; every relation's kind, ACL, comment and replica identity (#2563); every column's type, NOT NULL and
# comment; every non-base type; every foreign-data wrapper's handler, validator, owner,
# ACL and comment; and every column default, index definition, constraint, row-level-security flag and policy. The
# comments are here because pg_get_functiondef does not emit COMMENT.
SNAPSHOT = """
  SELECT 'FN|'||p.oid::regprocedure||'|'||CASE WHEN p.prokind='a' THEN md5((SELECT ag::text FROM pg_aggregate ag WHERE ag.aggfnoid=p.oid)) ELSE md5(pg_get_functiondef(p.oid)) END||'|'||coalesce(p.proacl::text,'(def)')||'|'||md5(coalesce(obj_description(p.oid,'pg_proc'),''))
    FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='pgcolumnar'
  UNION ALL SELECT 'REL|'||c.relkind::text||'|'||c.relname||'|'||coalesce(c.relacl::text,'(def)')||'|'||md5(coalesce(obj_description(c.oid,'pg_class'),''))
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='pgcolumnar'
  UNION ALL SELECT 'RID|'||c.relname||'|'||c.relreplident::text||'|'||coalesce((SELECT ic.relname FROM pg_index i JOIN pg_class ic ON ic.oid=i.indexrelid WHERE i.indrelid=c.oid AND i.indisreplident),'-')
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='pgcolumnar' AND c.relkind IN ('r','p')
  UNION ALL SELECT 'COL|'||c.relname||'.'||a.attname||'|'||format_type(a.atttypid,a.atttypmod)||'|'||a.attnotnull::text||'|'||md5(coalesce(col_description(c.oid,a.attnum),''))
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid
    WHERE n.nspname='pgcolumnar' AND c.relkind IN ('r','p') AND a.attnum>0 AND NOT a.attisdropped
  UNION ALL SELECT 'TYP|'||t.typname||'|'||t.typtype::text FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace
    WHERE n.nspname='pgcolumnar' AND t.typtype<>'b'
  UNION ALL SELECT 'FDW|'||w.fdwname||'|'||coalesce(h.oid::regproc::text,'-')||'|'||coalesce(v.oid::regproc::text,'-')||'|'||w.fdwowner::regrole::text||'|'||coalesce(w.fdwacl::text,'(def)')||'|cmt='||coalesce(obj_description(w.oid,'pg_foreign_data_wrapper'),'')
    FROM pg_foreign_data_wrapper w LEFT JOIN pg_proc h ON h.oid=w.fdwhandler LEFT JOIN pg_proc v ON v.oid=w.fdwvalidator
    WHERE w.fdwname LIKE 'pgcolumnar%'
  UNION ALL SELECT 'DEF|'||c.relname||'.'||a.attname||'|'||pg_get_expr(d.adbin,d.adrelid)
    FROM pg_attrdef d JOIN pg_class c ON c.oid=d.adrelid JOIN pg_namespace n ON n.oid=c.relnamespace
    JOIN pg_attribute a ON a.attrelid=d.adrelid AND a.attnum=d.adnum WHERE n.nspname='pgcolumnar'
  UNION ALL SELECT 'IDX|'||pg_get_indexdef(i.indexrelid)
    FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='pgcolumnar'
  UNION ALL SELECT 'CON|'||coalesce(k.conrelid::regclass::text,k.contypid::regtype::text)||'|'||k.conname||'|'||pg_get_constraintdef(k.oid)
    FROM pg_constraint k JOIN pg_namespace n ON n.oid=k.connamespace WHERE n.nspname='pgcolumnar'
  UNION ALL SELECT 'RLS|'||c.relname||'|'||c.relrowsecurity::text||'|'||c.relforcerowsecurity::text
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='pgcolumnar' AND c.relkind IN ('r','p')
  UNION ALL SELECT 'POL|'||c.relname||'|'||p.polname||'|'||p.polcmd::text||'|'||p.polpermissive::text||'|'
      ||array_to_string(ARRAY(SELECT CASE WHEN r=0 THEN 'public' ELSE r::regrole::text END FROM unnest(p.polroles) r ORDER BY 1),',')
      ||'|'||coalesce(pg_get_expr(p.polqual,p.polrelid),'-')||'|'||coalesce(pg_get_expr(p.polwithcheck,p.polrelid),'-')
    FROM pg_policy p JOIN pg_class c ON c.oid=p.polrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='pgcolumnar'
"""


def _extdir(pgc_cluster):
    sharedir = subprocess.run([pgc_cluster.pg_config, "--sharedir"], capture_output=True,
                              text=True, check=True).stdout.strip()
    return pathlib.Path(sharedir) / "extension"


def _stage(extdir, versions):
    """Copy each version's fixture into `extdir`, keeping what was there. -> staged paths."""
    staged = []
    for v in versions:
        if not (FIXTURES / f"pgcolumnar--{v}.sql").exists():
            continue
        dst = extdir / f"pgcolumnar--{v}.sql"
        backup = dst.with_name(dst.name + BACKUP)
        # A backup already here is the original, left by a run that died: taking it
        # again would copy the installed fixture over it.
        if dst.exists() and not backup.exists():
            shutil.copy2(dst, backup)
        shutil.copy2(FIXTURES / f"pgcolumnar--{v}.sql", dst)
        staged.append(dst)
    return staged


def _unstage(staged):
    """Put back what `_stage` found, or remove what it added."""
    for dst in staged:
        backup = dst.with_name(dst.name + BACKUP)
        if backup.exists():
            shutil.move(backup, dst)
        else:
            dst.unlink(missing_ok=True)


@contextlib.contextmanager
def _staged(extdir, versions):
    """Stage `versions` into `extdir` for the life of the block, then put back what was
    there. -> (staged paths, versions whose backup was already there: an earlier run died).

    Holds an exclusive lock for the whole block, so a second stager of the same directory
    (another `pytest -n` worker) waits until this one has put everything back. Without it,
    the second keeps the first's backup and restores it, and the first then deletes the
    original. The lock file lives with the build lock in pgc_cluster.build_once, keyed by
    the directory, so nothing is added to the prefix."""
    lock_dir = pathlib.Path(tempfile.gettempdir()) / f"pgc-pytest-{os.getuid()}"
    lock_dir.mkdir(mode=0o700, exist_ok=True)
    key = hashlib.sha256(str(extdir.resolve()).encode()).hexdigest()[:16]
    with open(lock_dir / f"staging-{key}.lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        died = [v for v in versions if (extdir / f"pgcolumnar--{v}.sql{BACKUP}").exists()]
        staged = _stage(extdir, versions)
        try:
            yield staged, died
        finally:
            _unstage(staged)


def _target_and_previous():
    target = re.search(r"^default_version\s*=\s*'([^']+)'",
                       (REPO / "pgcolumnar.control").read_text(), re.M).group(1)
    prev = [p.name[len("pgcolumnar--"):-len(f"--{target}.sql")]
            for p in REPO.glob(f"pgcolumnar--*--{target}.sql")]
    return target, prev


def _admin(pgc_cluster, sql):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as c:
        c.execute(sql)


@pytest.fixture(scope="module")
def staging(pgc_cluster):
    """Stage every fixture once for the module. -> (extdir, staged paths, versions whose
    backup was already there before staging, which means an earlier run died)."""
    extdir = _extdir(pgc_cluster)
    with _staged(extdir, VERSIONS) as (staged, died):
        yield extdir, staged, died


@pytest.fixture
def window_db(pgc_cluster, staging):
    """-> (dsn, previous version) of a database at the previous release's catalog."""
    target, prev = _target_and_previous()
    assert len(prev) == 1, f"one upgrade script should lead to {target}, found {prev}"
    prev = prev[0]
    extdir, staged, _ = staging
    assert extdir / f"pgcolumnar--{prev}.sql" in staged, f"{prev} is not among the staged fixtures"

    def admin(sql):
        _admin(pgc_cluster, sql)

    admin("DROP DATABASE IF EXISTS pgc_upgrade_window")
    admin("CREATE DATABASE pgc_upgrade_window")
    dsn = pgc_cluster.dsn(dbname="pgc_upgrade_window")
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(f"CREATE EXTENSION pgcolumnar VERSION '{prev}'")
        yield dsn, prev
    finally:
        admin("DROP DATABASE IF EXISTS pgc_upgrade_window WITH (FORCE)")


def _win_state(dsn, sql):
    """-> "ok", or the SQLSTATE the statements raised"""
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(sql)
        return "ok"
    except psycopg.Error as exc:
        return exc.sqlstate or type(exc).__name__


def _hold(dsn, sql, seconds):
    """Run sql in an open transaction for seconds, in a thread; -> the thread, started."""
    def run():
        try:
            with psycopg.connect(dsn) as c:
                c.execute(sql)
                c.execute("SELECT pg_sleep(%s)", (seconds,))
                c.rollback()
        except psycopg.Error:
            pass
    th = threading.Thread(target=run)
    th.start()
    time.sleep(1)
    return th


def _win_k1(dsn, t, am):
    """-> "W:<W's UPDATE>|D:<D's DELETE>|<row 5's count>", as the shell's win_k1"""
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        c.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 3000) g")
    th = _hold(dsn, f"SELECT v FROM {t} WHERE id = 5 FOR KEY SHARE", 9)
    w = _win_state(dsn, f"SET lock_timeout = '3s'; UPDATE {t} SET v = 7 WHERE id = 5")
    d = _win_state(dsn, f"SET lock_timeout = '2s'; DELETE FROM {t} WHERE id = 5")
    th.join()
    return f"W:{w}|D:{d}|{_one(dsn, f'SELECT count(*) FROM {t} WHERE id = 5')}"


def _crash_count(cluster):
    try:
        return (cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")
    except OSError:
        return -1


def _win_kind_lock(dsn, cluster):
    """-> "L:<L's FOR KEY SHARE>|crashes:<new server crashes>", as the shell's win_kind_lock"""
    before = _crash_count(cluster)
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE TABLE wl (id int, v int) USING pgcolumnar")
        c.execute("INSERT INTO wl SELECT g, 0 FROM generate_series(1, 3000) g")

    def run():
        try:
            with psycopg.connect(dsn) as c:
                c.execute("DELETE FROM wl WHERE id = 10")
                c.execute("SELECT count(*) FROM wl")
                c.execute("SELECT pg_sleep(4)")
                c.rollback()
        except psycopg.Error:
            pass
    th = threading.Thread(target=run)
    th.start()
    time.sleep(1)
    lk = _win_state(dsn, "SET lock_timeout = '2s'; SELECT v FROM wl WHERE id = 10 FOR KEY SHARE")
    th.join()
    after = _crash_count(cluster)
    crashes = "unreadable" if before < 0 or after < 0 else after - before
    return f"L:{lk}|crashes:{crashes}"


def _one(dsn, sql):
    with psycopg.connect(dsn, autocommit=True) as c:
        return c.execute(sql).fetchone()[0]


def _refusal(dsn, sql):
    """-> 'SQLSTATE|names-the-update' or '|no-hint', or 'accepted'."""
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(sql)
        return "accepted"
    except psycopg.Error as exc:
        hint = exc.diag.message_hint or ""
        return f"{exc.sqlstate}|{'names-the-update' if 'ALTER EXTENSION pgcolumnar UPDATE' in hint else 'no-hint'}"


def _succeeds(dsn, *sqls):
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            for sql in sqls:
                c.execute(sql)
        return "succeeded"
    except psycopg.Error as exc:
        return f"refused ({exc.sqlstate}: {str(exc).splitlines()[0]})"


def test_a_run_after_one_that_died_keeps_the_original(tmp_path, expect):
    """A run that dies before `_unstage` leaves the fixture installed and the original in
    the backup. The next run must not back up again: that copies the fixture over the
    original, and the prefix's own file is gone for good."""
    v = "1.0-alpha4"
    dst = tmp_path / f"pgcolumnar--{v}.sql"
    shutil.copy2(FIXTURES / dst.name, dst)
    original = "-- the prefix's own install script\n"
    dst.with_name(dst.name + BACKUP).write_text(original)
    _unstage(_stage(tmp_path, [v]))
    left = dst.read_text() if dst.exists() else None
    expect.text({original: "the prefix's own file", None: "no file"}.get(
                    left, "the fixture" if left == (FIXTURES / dst.name).read_text()
                    else "some other file"),
                "the prefix's own file",
                "a run after one that died restores the prefix's own file, not the fixture")


def test_two_stagings_at_once_keep_the_original(tmp_path, expect):
    """Two processes staging one extension directory at once, as `pytest -n` workers
    do. Unserialised, B keeps A's backup and restores it, and then A, finding no backup,
    deletes the file it takes for its own fixture: the prefix's original (review of
    #1536). B starts inside A's staging and is given a moment to interleave."""
    v = "1.0-alpha4"
    dst = tmp_path / f"pgcolumnar--{v}.sql"
    original = "-- the prefix's own install script\n"
    dst.write_text(original)
    a_in, a_go = threading.Event(), threading.Event()

    def a():
        with _staged(tmp_path, [v]):
            a_in.set()
            a_go.wait(10)

    def b():
        with _staged(tmp_path, [v]):
            pass

    ta = threading.Thread(target=a)
    ta.start()
    a_in.wait(10)
    tb = threading.Thread(target=b)
    tb.start()
    tb.join(0.5)
    a_go.set()
    ta.join(10)
    tb.join(10)
    left = dst.read_text() if dst.exists() else None
    expect.text({original: "the prefix's own file", None: "no file"}.get(left, "some other file"),
                "the prefix's own file",
                "two stagings at once leave the prefix's own file in place")


def test_the_upgrade_window(window_db, pgc_cluster, expect):
    dsn, prev = window_db
    expect.text(_one(dsn, "SELECT extversion FROM pg_extension WHERE extname = 'pgcolumnar'"), prev,
                "premise: the window database runs this library over the previous release's catalog")
    expect.num(_one(dsn, "SELECT count(*) FROM pg_class WHERE relname = 'retired_group' "
                         "AND relnamespace = 'pgcolumnar'::regnamespace"), 0,
               "premise: that catalog has no retired_group, which this library deletes from")
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE TABLE w (a int, b text) USING pgcolumnar")
        c.execute("INSERT INTO w SELECT g, 'x' || g FROM generate_series(1, 20000) g")
        c.execute("DELETE FROM w WHERE a % 3 = 0")

    def rows():
        return _one(dsn, "SELECT count(*) || '|' || sum(a) FROM w")

    expect.text(rows(), "13334|133346667", "in the window, a columnar table is written, deleted from and read")
    expect.text(_refusal(dsn, "DROP TABLE w"), "42P01|names-the-update",
                "in the window, DROP TABLE is refused and names ALTER EXTENSION UPDATE")
    expect.text(_refusal(dsn, "TRUNCATE w"), "42P01|names-the-update",
                "in the window, TRUNCATE is refused and names ALTER EXTENSION UPDATE")
    expect.text(_refusal(dsn, "SELECT pgcolumnar.vacuum('w')"), "42P01|names-the-update",
                "in the window, pgcolumnar.vacuum() is refused and names ALTER EXTENSION UPDATE")
    expect.text(rows(), "13334|133346667", "in the window, the refused operations changed nothing")
    # #2095 review, finding 2: the second write to one group's delete_vector row reads the
    # kinds stored in it, columns the previous release's catalog does not have
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE TABLE w2 (id int, v int) USING pgcolumnar")
        c.execute("INSERT INTO w2 SELECT g, 0 FROM generate_series(1, 3000) g")
    dml = _succeeds(dsn, "DELETE FROM w2 WHERE id = 1", "DELETE FROM w2 WHERE id = 2",
                    "UPDATE w2 SET v = 5 WHERE id = 3")
    try:
        after = _one(dsn, "SELECT count(*) || '|' || sum(v) FROM w2")
    except psycopg.Error as exc:
        after = exc.sqlstate or type(exc).__name__
    expect.text(f"{'ok' if dml == 'succeeded' else 'failed'}|{after}", "ok|2998|5",
                "in the window, two DELETEs and an UPDATE in one row group work")

    # #2095 step 4 review, findings 3 and 6: row locks in the window, as the shell's
    # win_k1 and win_kind_lock
    expect.text(_win_k1(dsn, "wk_h", "heap"), "W:ok|D:55P03|1",
                "heap control: documented: in the window, a non-key UPDATE of a row held FOR KEY SHARE commits "
                "on heap and waits as a key UPDATE here, and a later DELETE waits for the FOR KEY SHARE and gets 55P03")
    expect.text(_win_k1(dsn, "wk_p", "pgcolumnar"), "W:55P03|D:55P03|1",
                "documented: in the window, a non-key UPDATE of a row held FOR KEY SHARE commits "
                "on heap and waits as a key UPDATE here, and a later DELETE waits for the FOR KEY SHARE and gets 55P03")
    expect.text(_win_kind_lock(dsn, pgc_cluster), "L:55P03|crashes:0",
                "in the window, FOR KEY SHARE on a row an open DELETE marked reads the flushed mark "
                "without crashing, and gets 55P03 at its lock timeout")

    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("ALTER EXTENSION pgcolumnar UPDATE")
    expect.text(rows(), "13334|133346667", "after ALTER EXTENSION UPDATE, the same rows are there")
    vacuumed = _succeeds(dsn, "SELECT pgcolumnar.vacuum('w')")
    expect.text(rows() if vacuumed == "succeeded" else vacuumed, "13334|133346667",
                "after ALTER EXTENSION UPDATE, pgcolumnar.vacuum() succeeds and keeps them")
    expect.text(_succeeds(dsn, "TRUNCATE w", "DROP TABLE w"), "succeeded",
                "after ALTER EXTENSION UPDATE, TRUNCATE and DROP TABLE succeed")


def _commented_fdws(snapshot):
    """-> the sorted names of the foreign-data wrappers whose snapshot row has a comment."""
    return sorted(r.split("|")[1] for r in snapshot if r.startswith("FDW|") and not r.endswith("|cmt="))


def _snapshot(dsn):
    with psycopg.connect(dsn, autocommit=True) as c:
        return sorted("|".join(r) for r in c.execute(SNAPSHOT).fetchall())


@pytest.fixture(scope="module")
def reference(pgc_cluster):
    """-> (target version, snapshot of a fresh install of it): what every upgrade must reach."""
    target, _ = _target_and_previous()
    _admin(pgc_cluster, "DROP DATABASE IF EXISTS pgc_conv_fresh")
    _admin(pgc_cluster, "CREATE DATABASE pgc_conv_fresh")
    try:
        dsn = pgc_cluster.dsn(dbname="pgc_conv_fresh")
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(f"CREATE EXTENSION pgcolumnar VERSION '{target}'")
        yield target, _snapshot(dsn)
    finally:
        _admin(pgc_cluster, "DROP DATABASE IF EXISTS pgc_conv_fresh WITH (FORCE)")


def test_the_staged_fixtures_are_the_committed_ones(staging, expect):
    extdir, staged, died = staging
    target, _ = _target_and_previous()
    expect.text(target, "1.0-alpha6", "control default_version is 1.0-alpha6")
    expect.text(" ".join(died) or "none", "none",
                "premise: no earlier run of this suite died with a backup still staged")
    expect.num(len(staged), len(VERSIONS), "premise: every fixture named for staging was staged")
    wrong = [p.name for p in staged if p.read_bytes() != (FIXTURES / p.name).read_bytes()]
    expect.text(" ".join(wrong) or "none", "none",
                "every staged install script is the committed fixture, not a leftover")


# The fixtures to compare against their tags, derived from the fixtures on disk as
# the shell derives them, so a fixture added at the next cycle-open is checked
# without anyone listing it. 1.0-alpha is synthetic: v1.0-alpha shipped
# pgcolumnar--1.0-dev.sql, so no tag holds a pgcolumnar--1.0-alpha.sql.
TAGGED = sorted(p.name[len("pgcolumnar--"):-len(".sql")] for p in FIXTURES.glob("pgcolumnar--*.sql")
                if p.name != "pgcolumnar--1.0-alpha.sql")


def _git(*args):
    """-> git's stripped stdout in the repository under test, or None when it fails."""
    r = subprocess.run(["git", "-C", str(REPO), *args], capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else None


def test_the_fixture_sweep_found_fixtures(expect):
    # An empty sweep would leave nothing below to compare and report clean.
    expect.text("yes" if TAGGED else "no", "yes",
                "premise: the fixture sweep found fixtures to compare against their tags")


@pytest.mark.parametrize("v", TAGGED)
def test_each_fixture_is_what_its_tag_shipped(v, expect):
    """Blob ids, not a diff: a blob id is a lookup that no similarity heuristic can
    distort. The local tag is trusted, as in the shell; if this fails and the fixture
    looks right, check the tag with `git ls-remote origin refs/tags/v<version>`."""
    if _git("rev-parse", "--git-dir") is None:
        why = "no git repository in the tree under test"
    elif not _git("tag", "-l", "v1.0-alpha*"):
        why = "no release tags in this checkout"
    else:
        why = ""
    if why:
        expect.cannot_run("UNMET_PRECONDITION", why,
                          name=f"the {v} fixture is byte-identical to what v{v} shipped")
        return
    tag = _git("rev-parse", f"v{v}:pgcolumnar--{v}.sql") or query_error(f"no such path at v{v}")
    fixture = _git("hash-object", str(FIXTURES / f"pgcolumnar--{v}.sql")) or query_error("fixture missing")
    expect.text(fixture, tag, f"the {v} fixture is byte-identical to what v{v} shipped")


@pytest.mark.parametrize("from_", VERSIONS)
def test_each_release_upgrades_to_a_fresh_catalog(pgc_cluster, staging, reference, from_, expect):
    extdir, _, _ = staging
    target, ref = reference
    # In this test, not one of its own: two empty snapshots compare equal, so the
    # comparison below is evidence only where this holds.
    expect.at_least(len(ref), 101, f"fresh {target} install has objects to compare")
    # Two empty FDW comments compare equal, so the reference must hold them (#2492).
    expect.text(",".join(_commented_fdws(ref)),
                "pgcolumnar_iceberg,pgcolumnar_iceberg_catalog,pgcolumnar_parquet",
                f"premise: the fresh {target} snapshot records the comment on all three foreign-data wrappers")
    if not (extdir / f"pgcolumnar--{from_}.sql").exists():
        expect.text("missing", "present", f"fixture for {from_} present")
    db = "pgc_conv_from_" + re.sub(r"[.-]", "_", from_)
    _admin(pgc_cluster, f"DROP DATABASE IF EXISTS {db}")
    _admin(pgc_cluster, f"CREATE DATABASE {db}")
    try:
        dsn = pgc_cluster.dsn(dbname=db)
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(f"CREATE EXTENSION pgcolumnar VERSION '{from_}'")
        try:
            with psycopg.connect(dsn, autocommit=True) as c:
                c.execute(f"ALTER EXTENSION pgcolumnar UPDATE TO '{target}'")
            applied = "OK"
        except psycopg.Error as exc:
            applied = query_error(f"{exc.sqlstate}: {str(exc).splitlines()[0]}")
        expect.text(applied, "OK", f"{from_} -> {target} upgrade applies without error")
        expect.text(_one(dsn, "SELECT extversion FROM pg_extension WHERE extname = 'pgcolumnar'"),
                    target, f"{from_} is at {target} after upgrade")
        got = _snapshot(dsn)
        diverged = list(difflib.unified_diff(ref, got, "fresh", from_, n=0, lineterm=""))[:40]
        expect.text("\n".join(diverged) or "CONVERGED", "CONVERGED",
                    f"{from_} -> {target} converges to a fresh {target} catalog")
    finally:
        _admin(pgc_cluster, f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")


@pytest.mark.parametrize("from_", VERSIONS)
def test_each_release_upgrades_under_a_for_all_tables_publication(pgc_cluster, staging, from_, expect):
    """The publication covers the catalog tables, and core refuses an UPDATE or DELETE
    statement on a published table without a replica identity, even one that matches no
    row (#2563). The upgrade script's own UPDATE of free_space (#2445) ran before the
    script gave the table its identity, so ALTER EXTENSION failed and the database stayed
    at the old version. Each starting point gets a columnar table with rows and options,
    then the publication, then the upgrade; the table must then read, take a row, and
    take new options."""
    target, _ = _target_and_previous()
    db = "pgc_conv_pub_" + re.sub(r"[.-]", "_", from_)
    _admin(pgc_cluster, f"DROP DATABASE IF EXISTS {db}")
    _admin(pgc_cluster, f"CREATE DATABASE {db}")

    def attempt(dsn, sql):
        try:
            with psycopg.connect(dsn, autocommit=True) as c:
                c.execute(sql)
            return "OK"
        except psycopg.Error as exc:
            return query_error(f"{exc.sqlstate}: {str(exc).splitlines()[0]}")

    try:
        dsn = pgc_cluster.dsn(dbname=db)
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(f"CREATE EXTENSION pgcolumnar VERSION '{from_}'")
            c.execute("CREATE TABLE pt (a int) USING pgcolumnar")
            c.execute("INSERT INTO pt SELECT g FROM generate_series(1, 1000) g")
            c.execute("SELECT pgcolumnar.set_options('pt', compression => 'zstd')")
            c.execute("SET client_min_messages = error")
            c.execute("CREATE PUBLICATION conv_pub FOR ALL TABLES")
        upg = attempt(dsn, f"ALTER EXTENSION pgcolumnar UPDATE TO '{target}'")
        ver = _one(dsn, "SELECT extversion FROM pg_extension WHERE extname = 'pgcolumnar'")
        attempt(dsn, "INSERT INTO pt VALUES (1001)")
        rows = _one(dsn, "SELECT count(*) || '|' || sum(a) FROM pt")
        setopt = attempt(dsn, "SELECT pgcolumnar.set_options('pt', compression => 'lz4')")
        opt = _one(dsn, "SELECT compression FROM pgcolumnar.options WHERE regclass = 'pt'::regclass")
        expect.text(f"{upg}|{ver}|{rows}|{setopt}|{opt}", f"OK|{target}|1001|501501|OK|lz4",
                    f"{from_} -> {target} upgrades under a FOR ALL TABLES publication, "
                    "and the table reads, writes and takes options")
    finally:
        _admin(pgc_cluster, f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")


def test_the_alpha4_upgrade_widens_freed_xid_in_epoch_1(pgc_cluster, staging, expect):
    """1.0-alpha4 stored free_space.freed_xid as the 32-bit xid; 1.0-alpha6 stores the full
    64-bit one in the same bigint column, so only the values change (#2445). In epoch 0 the
    two are the same number, so a private cluster is put into epoch 1 by pg_resetwal -e 1
    before its first start. It installs 1.0-alpha4 and writes the rows that version would
    have: the low 32 bits of two real epoch-1 xids, one from epoch 0 just before the
    boundary, and 0, 1 and 2. After the upgrade each normal one must be its full xid, and
    0, 1 and 2 must be unchanged."""
    from pgc_cluster import Cluster, pick_port, _asroot

    target, _ = _target_and_previous()
    extdir, staged, _ = staging
    assert extdir / "pgcolumnar--1.0-alpha4.sql" in staged, "1.0-alpha4 is not among the staged fixtures"
    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-upgrade-epoch-"))
    work.chmod(0o777)
    c = None
    try:
        try:
            port = pick_port(5)
        except RuntimeError as exc:
            expect.cannot_run("UNAVAILABLE_ENDPOINT", f"no free port for the epoch-1 cluster ({exc})",
                              name="the 1.0-alpha4 upgrade widens each 32-bit freed_xid to its full xid in epoch 1, and keeps 0, 1 and 2")
            return
        (work / "d").mkdir()
        c = Cluster(pgc_cluster.pg_config, "upgradeepoch", work / "d", port)
        c.initdb()
        with open(work / "d" / "postgresql.conf", "a") as fh:
            fh.write("\nautovacuum=off\n")
        _asroot(["pg_resetwal", "-e", "1", "-D", str(c.datadir)], c.bindir, c.datadir)
        c.start()
        dsn = c.dsn()
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION pgcolumnar VERSION '1.0-alpha4'")
            x1 = conn.execute("SELECT pg_current_xact_id()::text").fetchone()[0]
            x2 = conn.execute("SELECT pg_current_xact_id()::text").fetchone()[0]
            conn.execute("INSERT INTO pgcolumnar.free_space VALUES"
                         " (987654321, 8192, 8192, 0), (987654321, 16384, 8192, 1), (987654321, 24576, 8192, 2),"
                         f" (987654321, 32768, 8192, {x1} % 4294967296), (987654321, 40960, 8192, {x2} % 4294967296),"
                         " (987654321, 49152, 8192, 4294967000)")
        expect.text(_one(dsn, "SELECT (pg_current_xact_id()::text::bigint >> 32) || '|' ||"
                              " (SELECT extversion FROM pg_extension WHERE extname = 'pgcolumnar') || '|' ||"
                              " (SELECT count(*) FILTER (WHERE freed_xid < 4294967296) FROM pgcolumnar.free_space)"),
                    "1|1.0-alpha4|6",
                    "premise: the epoch-1 cluster is in epoch 1, at 1.0-alpha4, with six 32-bit freed_xid rows")
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f"ALTER EXTENSION pgcolumnar UPDATE TO '{target}'")
        expect.text(_one(dsn, "SELECT string_agg(freed_xid::text, ',' ORDER BY file_offset) FROM pgcolumnar.free_space"),
                    f"0,1,2,{x1},{x2},4294967000",
                    "the 1.0-alpha4 upgrade widens each 32-bit freed_xid to its full xid in epoch 1, and keeps 0, 1 and 2")
    finally:
        if c is not None:
            c.stop()
        shutil.rmtree(work, ignore_errors=True)
