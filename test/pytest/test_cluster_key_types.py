"""cluster, cluster_hilbert, recluster and recluster_hilbert accept text, uuid and numeric
keys (#2111). The pytest twin of `test/cluster_key_types.sh`, every check by the shell's name
(#1341).

The curves interleave one order-preserving 64-bit value per key column. A uuid gives its
first 8 bytes; a numeric goes through numeric_float8_no_overflow, so a value past float8's
range clamps instead of aborting the cluster; a text, varchar or char key gives its first 8
bytes (char without its trailing spaces). Clustering only places rows, so every arm checks
that every row is kept.

ON A PRIVATE DATABASE, built by a module fixture in the shell's order.
"""
import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_cluster_key_types"
VERBS = ["cluster", "cluster_hilbert", "recluster", "recluster_hilbert"]
KEYS = {"t": "text", "u": "uuid", "n": "numeric"}
RANGE = {
    "t": "SELECT count(*) FROM {t} WHERE t BETWEEN 'k0005000' AND 'k0005999'",
    "u": "SELECT count(*) FROM {t} WHERE u BETWEEN '00001388-0000-0000-0000-000000000000' "
         "AND '0000176f-0000-0000-0000-000000000000'",
    "n": "SELECT count(*) FROM {t} WHERE n BETWEEN 5000 / 7.0 AND 5999 / 7.0",
}


def _one(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
            return "" if row is None or row[0] is None else str(row[0])
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _run(dsn, *sqls):
    with psycopg.connect(dsn, autocommit=True) as conn:
        for sql in sqls:
            conn.execute(sql)


def _state(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error as exc:
        return exc.sqlstate or query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)
    return "ok"


def _digest(dsn, t):
    return _one(dsn, f"SELECT count(*) || ':' || md5(string_agg(id::text, ',' ORDER BY id)) FROM {t}")


def _groups_read(dsn, sql):
    """Row groups a query opens, from EXPLAIN ANALYZE's counter; "" when absent."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("SET max_parallel_workers_per_gather = 0")
        for (line,) in conn.execute(f"EXPLAIN (ANALYZE, TIMING OFF, COSTS OFF) {sql}"):
            if "Columnar Chunk Groups Read:" in line:
                return int(line.rsplit(":", 1)[1])
    return ""


def _fixture(dsn, t):
    _run(dsn, f"DROP TABLE IF EXISTS {t}",
         f"CREATE TABLE {t} (id int, t text, u uuid, n numeric, i int) USING pgcolumnar",
         f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000, chunk_group_row_limit => 1000)",
         f"INSERT INTO {t} SELECT g, 'k' || lpad(x::text, 7, '0'), "
         f"(lpad(to_hex(x), 8, '0') || '000000000000000000000000')::uuid, x / 7.0, (g * 31) % 1000 "
         f"FROM (SELECT g, (g * 7919) % 20000 AS x FROM generate_series(1, 20000) g) s")


@pytest.fixture(scope="module")
def ck(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {}
        _fixture(dsn, "ck_base")
        r["base"] = _digest(dsn, "ck_base")
        for key in KEYS:
            r[("before", key)] = _groups_read(dsn, RANGE[key].format(t="ck_base"))
        for verb in VERBS:
            for key in KEYS:
                t = f"ck_{verb}_{key}"
                _fixture(dsn, t)
                r[("accept", verb, key)] = _state(dsn, f"SELECT pgcolumnar.{verb}('{t}', '{key}', 'i')")
                r[("rows", verb, key)] = _digest(dsn, t)
                r[("after", verb, key)] = _groups_read(dsn, RANGE[key].format(t=t))

        _run(dsn, "DROP TABLE IF EXISTS ce",
             "CREATE TABLE ce (id int, n numeric, t text, b char(4), i int) USING pgcolumnar",
             "INSERT INTO ce VALUES (1, 'NaN', '', 'a', 1), (2, 'Infinity', 'zz', 'a   ', 2), "
             "(3, '-Infinity', NULL, 'a ', 3), (4, 1e400, 'a', NULL, 4), (5, -1e400, 'b', 'b', 5), "
             "(6, 1e-400, 'c', 'c', 6), (7, NULL, 'd', 'd', 7), (8, 0, 'e', 'e', 8), (9, -3.5, 'f', 'f', 9)")
        r["ce"] = _digest(dsn, "ce")
        r["num state"] = _state(dsn, "SELECT pgcolumnar.cluster('ce', 'n', 'i')")
        r["num rows"] = _digest(dsn, "ce")
        r["num values"] = _one(dsn, "SELECT string_agg(id || '=' || coalesce(n::text, 'null'), ',' ORDER BY id) FROM ce")
        r["num want"] = ("1=NaN,2=Infinity,3=-Infinity,4=" + _one(dsn, "SELECT 1e400::text") + ",5="
                         + _one(dsn, "SELECT (-1e400)::text") + ",6=" + _one(dsn, "SELECT 1e-400::text")
                         + ",7=null,8=0,9=-3.5")
        r["text edge"] = _state(dsn, "SELECT pgcolumnar.cluster('ce', 't', 'i')") + "|" + _digest(dsn, "ce")
        r["bpchar"] = _state(dsn, "SELECT pgcolumnar.recluster('ce', 'b', 'i')") + "|" + _digest(dsn, "ce")

        _run(dsn, "DROP TABLE IF EXISTS cd", "DROP DOMAIN IF EXISTS cd_code",
             "CREATE DOMAIN cd_code AS varchar(16)",
             "CREATE TABLE cd (id int, c cd_code, z text, i int) USING pgcolumnar",
             "INSERT INTO cd SELECT g, 'c' || lpad(((g * 7919) % 2000)::text, 5, '0'), NULL, g % 97 "
             "FROM generate_series(1, 2000) g")
        r["cd"] = _digest(dsn, "cd")
        r["domain"] = _state(dsn, "SELECT pgcolumnar.cluster_hilbert('cd', 'c', 'i')") + "|" + _digest(dsn, "cd")
        r["all null"] = _state(dsn, "SELECT pgcolumnar.cluster('cd', 'z', 'i')") + "|" + _digest(dsn, "cd")

        if _one(dsn, "SELECT count(*) FROM pg_collation WHERE collprovider = 'i'") not in ("", "0"):
            _run(dsn, "DROP TABLE IF EXISTS cn", "DROP COLLATION IF EXISTS ci_nd",
                 "CREATE COLLATION ci_nd (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
                 "CREATE TABLE cn (id int, t text COLLATE ci_nd, i int) USING pgcolumnar",
                 "INSERT INTO cn SELECT g, CASE WHEN g % 2 = 0 THEN upper(w) ELSE w END, g % 97 "
                 "FROM (SELECT g, 'w' || lpad(((g * 7919) % 1000)::text, 4, '0') AS w "
                 "FROM generate_series(1, 2000) g) s")
            r["cn"] = _digest(dsn, "cn")
            r["icu"] = _state(dsn, "SELECT pgcolumnar.cluster('cn', 't', 'i')") + "|" + _digest(dsn, "cn")
        else:
            r["no icu"] = "no ICU collation in this build"

        _run(dsn, "DROP TABLE IF EXISTS cj", "CREATE TABLE cj (id int, j jsonb, i int) USING pgcolumnar",
             "INSERT INTO cj VALUES (1, '{}', 1)")
        r["jsonb"] = _state(dsn, "SELECT pgcolumnar.cluster('cj', 'j', 'i')")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


@pytest.mark.parametrize("key", list(KEYS))
def test_unclustered_range_opens_most_groups(ck, expect, key):
    b = ck[("before", key)]
    expect.text("yes" if isinstance(b, int) and b >= 15 else f"no ({b})", "yes",
                f"premise: unclustered, a 5% range on {key} opens most of the 20 row groups")


@pytest.mark.parametrize("key", list(KEYS))
@pytest.mark.parametrize("verb", VERBS)
def test_verb_accepts_the_key_type(ck, expect, verb, key):
    expect.text(ck[("accept", verb, key)], "ok", f"{verb} accepts a {KEYS[key]} key beside an int key")


@pytest.mark.parametrize("key", list(KEYS))
@pytest.mark.parametrize("verb", VERBS)
def test_verb_keeps_every_row(ck, expect, verb, key):
    expect.text(ck[("rows", verb, key)], ck["base"], f"{verb} on the {key} key keeps every row")


@pytest.mark.parametrize("key", list(KEYS))
@pytest.mark.parametrize("verb", VERBS)
def test_verb_tightens_the_key_column(ck, expect, verb, key):
    a, b = ck[("after", verb, key)], ck[("before", key)]
    ok = isinstance(a, int) and isinstance(b, int) and a * 2 <= b
    expect.text("yes" if ok else f"no ({a} of {b})", "yes",
                f"after {verb}, a 5% range on {key} opens at most half the row groups it did unclustered")


def test_numeric_edges_cluster(ck, expect):
    expect.text(ck["num state"], "ok",
                "numeric keys past float8's range (1e400, -1e400, 1e-400), NaN and both infinities cluster without an error")


def test_numeric_edges_keep_every_row(ck, expect):
    expect.text(ck["num rows"], ck["ce"], "and every row is kept")


def test_numeric_edges_come_back_unchanged(ck, expect):
    expect.text(ck["num values"], ck["num want"], "and each numeric comes back unchanged")


def test_text_edges_cluster(ck, expect):
    expect.text(ck["text edge"], f"ok|{ck['ce']}", "an empty string and NULL among text keys cluster, keeping every row")


def test_bpchar_trailing_spaces_cluster(ck, expect):
    expect.text(ck["bpchar"], f"ok|{ck['ce']}", "char(4) keys that differ only in trailing spaces cluster, keeping every row")


def test_domain_key_clusters(ck, expect):
    expect.text(ck["domain"], f"ok|{ck['cd']}", "a varchar domain key clusters through its base type, keeping every row")


def test_all_null_key_clusters(ck, expect):
    expect.text(ck["all null"], f"ok|{ck['cd']}", "an all-NULL text key clusters, keeping every row")


def test_nondeterministic_icu_key_clusters(ck, expect):
    if "no icu" in ck:
        expect.cannot_run("UNAVAILABLE_ENDPOINT", ck["no icu"],
                          name="a text key under a nondeterministic ICU collation clusters, keeping every row")
        return
    expect.text(ck["icu"], f"ok|{ck['cn']}",
                "a text key under a nondeterministic ICU collation clusters, keeping every row")


def test_jsonb_key_still_refused(ck, expect):
    expect.text(ck["jsonb"], "0A000", "a jsonb key is still refused (0A000)")
