"""pgcolumnar.parallel_copy reads CSV and takes COPY's options (#2110). The pytest twin
of `test/parallel_copy_csv.sh`, every check by the shell's name.

Asserted: a CSV whose quoted fields hold newlines, delimiters and quotes loads with 4
workers row for row as core COPY loads it, on a fixture where the text splitter's cut
points provably fall inside quoted fields; NULL and the empty string stay distinct,
also under force_not_null and force_null; a header line is skipped once with 1 and 4
workers, and header => 'match' checks it with COPY's SQLSTATE; a custom delimiter,
quote, escape and NULL string load as COPY loads them; text format takes a header, a
delimiter and a NULL string; the newline style comes from the first unquoted line end;
encoding => 'LATIN1' and an SJIS file whose characters end in 0x5C load as COPY's
ENCODING loads them; an unterminated quote is refused with COPY's SQLSTATE and loads
nothing; dedup works with CSV; and a partitioned target, binary format and an option
COPY refuses are refused.

THE ORACLE IS CORE COPY, run by this file against a heap table, compared by an md5
over the sorted row texts (NULL and the empty string differ in a row's text).

ON A PRIVATE UTF8 DATABASE, so the SJIS arm is converted by COPY as it is in any
database that is not SQL_ASCII. The files live in `server_dir`, because the backend
writes and reads them.
"""
import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_parallel_copy_csv"
ROWS = 2000
CROWS = 3000  # the custom file's own row count: its cut points fall inside quotes too
W = 4
COLS = "id int, a text, b text, v float8"

SRC = (f"SELECT g AS id, repeat('line, \"q\" ' || g || E'\\n', 3 + g % 7) AS a, "
       f"CASE g % 5 WHEN 0 THEN NULL WHEN 1 THEN '' ELSE 'b' || g END AS b, "
       f"g * 1.5 AS v FROM generate_series(1, {ROWS}) g")
CUS_OPTS = "FORMAT csv, DELIMITER '|', QUOTE '''', ESCAPE '\\', NULL 'NUL'"
TXT_OPTS = "FORMAT text, HEADER true, DELIMITER ',', NULL 'none'"
SJ_OPTS = "FORMAT csv, ESCAPE '\\', ENCODING 'SJIS'"


def _int(v):
    return int(v) if isinstance(v, str) and v.lstrip("-").isdigit() else v


class _Db:
    def __init__(self, dsn):
        self.dsn = dsn

    def run(self, sql):
        try:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(sql)
        except psycopg.Error as exc:
            print(f"-- step failed: {str(exc).splitlines()[0]}")

    def q(self, sql):
        """-> the first column as text, "" for NULL, or a query_error()."""
        try:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                row = conn.execute(sql).fetchone()
        except psycopg.Error as exc:
            return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)
        return "" if row is None or row[0] is None else str(row[0])

    def sqlstate(self, sql):
        """-> the SQLSTATE the statement raised, or "noerror"."""
        try:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("SET statement_timeout = '60s'")
                conn.execute(sql)
        except psycopg.Error as exc:
            return exc.sqlstate or f"no sqlstate ({exc})"
        return "noerror"

    def hash(self, query):
        """-> md5 of the sorted row texts of query, EMPTY for no rows, or a query_error()."""
        return self.q("SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY') "
                      f"FROM (SELECT r::text AS t FROM ({query}) r) s")

    def mk(self, name, cols=COLS):
        self.run(f"DROP TABLE IF EXISTS h{name}, c{name}; CREATE TABLE h{name} ({cols}); "
                 f"CREATE TABLE c{name} ({cols}) USING pgcolumnar")

    def cuts_inside(self, path, opts, server_dir):
        """How many of the text splitter's interior cuts for W ranges COPY refuses as
        the end of an unterminated quoted field (22P04)."""
        self.run(f"DROP TABLE IF EXISTS cut_probe; CREATE TABLE cut_probe ({COLS})")
        offs = self.q(f"SELECT array_to_string(pgcolumnar.file_split_offsets('{path}', {W}), ' ')")
        if not isinstance(offs, str) or not offs.replace(" ", "").isdigit():
            return offs
        data = path.read_bytes()
        n = 0
        for i, o in enumerate(offs.split()[1:W]):
            p = server_dir / f"prefix_{i}"
            p.write_bytes(data[:int(o)])
            p.chmod(0o644)
            if self.sqlstate(f"COPY cut_probe FROM '{p}' WITH ({opts})") == "22P04":
                n += 1
        return str(n)


def _pc(target, path, extra, workers=W):
    return f"SELECT pgcolumnar.parallel_copy('{target}', '{path}', {workers}{extra})"


@pytest.fixture(scope="module")
def pcsv(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB} ENCODING 'UTF8' LOCALE 'C' TEMPLATE template0")
    try:
        d = _Db(pgc_cluster.dsn(dbname=DB))
        d.run("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {}
        f_csv = server_dir / "pcsv_main.csv"
        f_hdr = server_dir / "pcsv_header.csv"
        d.run(f"COPY ({SRC}) TO '{f_csv}' WITH (FORMAT csv)")
        d.run(f"COPY ({SRC}) TO '{f_hdr}' WITH (FORMAT csv, HEADER true)")

        # quoted newlines, with the text splitter's cuts inside quotes
        d.mk("1")
        d.run(f"COPY h1 FROM '{f_csv}' WITH (FORMAT csv)")
        r["fixture"] = d.q("SELECT count(*) FROM h1 WHERE a LIKE E'%\\n%' AND a LIKE '%,%' AND a LIKE '%\"%'")
        r["cuts"] = d.cuts_inside(f_csv, "FORMAT csv", server_dir)
        r["r1"] = d.q(_pc("c1", f_csv, ", format => 'csv'"))
        r["h1 hash"], r["c1 hash"] = d.hash("SELECT * FROM h1"), d.hash("SELECT * FROM c1")
        r["h1 count"] = d.q("SELECT count(*) FROM h1")
        r["stripes"] = d.q("SELECT count(DISTINCT stripeid) FROM pgcolumnar.stats('c1'::regclass)")

        # NULL and the empty string
        r["both"] = d.q("SELECT (count(*) FILTER (WHERE b IS NULL) > 0)::int || '/' || "
                        "(count(*) FILTER (WHERE b = '') > 0)::int FROM h1")
        nulls = "SELECT count(*) FILTER (WHERE b IS NULL) || '/' || count(*) FILTER (WHERE b = '') FROM {t}"
        r["h1 nulls"], r["c1 nulls"] = d.q(nulls.format(t="h1")), d.q(nulls.format(t="c1"))
        for name, opt, arg in (("fnn", "FORCE_NOT_NULL (b)", "force_not_null"),
                               ("fn", "FORCE_NULL (b)", "force_null")):
            d.mk(name)
            d.run(f"COPY h{name} FROM '{f_csv}' WITH (FORMAT csv, {opt})")
            d.q(_pc(f"c{name}", f_csv, f", format => 'csv', {arg} => '{{b}}'"))
            r[f"h{name}"], r[f"c{name}"] = d.hash(f"SELECT * FROM h{name}"), d.hash(f"SELECT * FROM c{name}")

        # the header line
        d.mk("hdr")
        d.run(f"COPY hhdr FROM '{f_hdr}' WITH (FORMAT csv, HEADER true)")
        d.run(f"CREATE TABLE chdr4 ({COLS}) USING pgcolumnar")
        d.q(_pc("chdr", f_hdr, ", format => 'csv', header => true", workers=1))
        r["r4"] = d.q(_pc("chdr4", f_hdr, ", format => 'csv', header => true"))
        d.run(f"CREATE TABLE chdrm ({COLS}) USING pgcolumnar")
        d.q(_pc("chdrm", f_hdr, ", format => 'csv', header => 'match'"))
        for t in ("hhdr", "chdr", "chdr4", "chdrm"):
            r[t] = d.hash(f"SELECT * FROM {t}")
        r["hhdr count"] = d.q("SELECT count(*) FROM hhdr")
        d.mk("mm", "id int, x text, b text, v float8")
        r["mm pc"] = d.sqlstate(_pc("cmm", f_hdr, ", format => 'csv', header => 'match'"))
        r["mm copy"] = d.sqlstate(f"COPY hmm FROM '{f_hdr}' WITH (FORMAT csv, HEADER match)")

        # custom delimiter, quote, escape and NULL
        f_cus = server_dir / "pcsv_custom.csv"
        d.run(f"COPY (SELECT g AS id, repeat('it''s | a\\b ' || g || E'\\n', 3 + g % 5) AS a, "
              f"CASE g % 4 WHEN 0 THEN NULL WHEN 1 THEN '' ELSE 'NUL' END AS b, g / 4.0 AS v "
              f"FROM generate_series(1, {CROWS}) g) TO '{f_cus}' WITH ({CUS_OPTS})")
        d.mk("cus")
        d.run(f"COPY hcus FROM '{f_cus}' WITH ({CUS_OPTS})")
        r["cus cuts"] = d.cuts_inside(f_cus, CUS_OPTS, server_dir)
        d.q(_pc("ccus", f_cus, ", format => 'csv', delimiter => '|', quote => '''', "
                               "escape => '\\', null_string => 'NUL'"))
        r["hcus"], r["ccus"] = d.hash("SELECT * FROM hcus"), d.hash("SELECT * FROM ccus")

        # text format with a header, a delimiter and a NULL string
        f_txt = server_dir / "pcsv_text.txt"
        d.run(f"COPY (SELECT g AS id, 'x, ' || g || E'\\n\\\\' AS a, "
              f"CASE WHEN g % 3 = 0 THEN NULL ELSE '' END AS b, g AS v "
              f"FROM generate_series(1, {ROWS}) g) TO '{f_txt}' WITH ({TXT_OPTS})")
        d.mk("txt")
        d.run(f"COPY htxt FROM '{f_txt}' WITH ({TXT_OPTS})")
        d.q(_pc("ctxt", f_txt, ", header => true, delimiter => ',', null_string => 'none'"))
        r["htxt"], r["ctxt"] = d.hash("SELECT * FROM htxt"), d.hash("SELECT * FROM ctxt")

        # the newline style comes from the first unquoted line end
        f_cr = server_dir / "pcsv_cr.csv"
        d.run(f"COPY (SELECT g AS id, CASE WHEN g = 1 THEN E'x\\ry' ELSE repeat(E'l\\n', 3) || g END AS a, "
              f"'b' AS b, g AS v FROM generate_series(1, {ROWS}) g) TO '{f_cr}' WITH (FORMAT csv)")
        raw = f_cr.read_bytes()
        r["cr first"] = int(0 <= raw.find(b"\r") < raw.find(b"\n"))
        d.mk("cr")
        d.run(f"COPY hcr FROM '{f_cr}' WITH (FORMAT csv)")
        d.q(_pc("ccr", f_cr, ", format => 'csv'"))
        r["hcr"], r["ccr"] = d.hash("SELECT * FROM hcr"), d.hash("SELECT * FROM ccr")

        # the file's encoding
        f_l1 = server_dir / "pcsv_latin1.csv"
        d.run(f"COPY (SELECT g AS id, repeat('café ' || g || E'\\n', 2) AS a, 'é' AS b, g AS v "
              f"FROM generate_series(1, {ROWS}) g) TO '{f_l1}' WITH (FORMAT csv, ENCODING 'LATIN1')")
        d.mk("l1")
        d.run(f"COPY hl1 FROM '{f_l1}' WITH (FORMAT csv, ENCODING 'LATIN1')")
        d.q(_pc("cl1", f_l1, ", format => 'csv', encoding => 'LATIN1'"))
        r["hl1"], r["cl1"] = d.hash("SELECT * FROM hl1"), d.hash("SELECT * FROM cl1")

        f_sj = server_dir / "pcsv_sjis.csv"
        d.run(f"COPY (SELECT g AS id, repeat('ソ表' || E'\\n\"' || g || '\"', 2 + g % 3) || '表' AS a, "
              f"'表' AS b, g AS v FROM generate_series(1, {ROWS}) g) TO '{f_sj}' WITH ({SJ_OPTS})")
        r["sj 5c"] = int(b"\x95\x5c\x22\x2c" in f_sj.read_bytes())
        d.mk("sj")
        d.run(f"COPY hsj FROM '{f_sj}' WITH ({SJ_OPTS})")
        d.q(_pc("csj", f_sj, ", format => 'csv', escape => '\\', encoding => 'SJIS'"))
        r["hsj"], r["csj"] = d.hash("SELECT * FROM hsj"), d.hash("SELECT * FROM csj")

        # a malformed file: an unterminated quote in the last record
        f_bad = server_dir / "pcsv_bad.csv"
        f_bad.write_bytes(f_csv.read_bytes() + b'2001,"never closed,x,1\n')
        f_bad.chmod(0o644)
        d.mk("bad")
        r["bad copy"] = d.sqlstate(f"COPY hbad FROM '{f_bad}' WITH (FORMAT csv)")
        r["bad pc"] = d.sqlstate(_pc("cbad", f_bad, ", format => 'csv'"))
        r["bad count"] = d.q("SELECT count(*) FROM cbad")
        r["bad prepared"] = d.q("SELECT count(*) FROM pg_prepared_xacts WHERE database = current_database()")

        # dedup with CSV
        d.run(f"CREATE TABLE cdd ({COLS}) USING pgcolumnar")
        dd = _pc("cdd", f_csv, ", true, format => 'csv'")
        r["d1"] = d.q(dd)
        r["dc1"] = d.q("SELECT count(*) FROM cdd")
        r["d2"] = d.q(dd)
        r["dc2"] = d.q("SELECT count(*) FROM cdd")

        # refusals
        d.run(f"CREATE TABLE cpart ({COLS}) PARTITION BY RANGE (id); "
              "CREATE TABLE cpart_1 PARTITION OF cpart FOR VALUES FROM (MINVALUE) TO (MAXVALUE) USING pgcolumnar")
        r["part"] = d.sqlstate(_pc("cpart", f_csv, ", format => 'csv'", workers=2))
        r["binary"] = d.sqlstate(_pc("c1", f_csv, ", format => 'binary'", workers=2))
        r["bad opt pc"] = d.sqlstate(_pc("c1", f_csv, ", format => 'csv', delimiter => '||'", workers=2))
        r["bad opt copy"] = d.sqlstate(f"COPY h1 FROM '{f_csv}' WITH (FORMAT csv, DELIMITER '||')")
        r["prepared"] = d.q("SELECT count(*) FROM pg_prepared_xacts WHERE database = current_database()")
        print(f"-- loads: main {r['r1']} (stripes {r['stripes']}), header x4 {r['r4']}, "
              f"bad {r['bad pc']} vs COPY {r['bad copy']}")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _join(*vals):
    for v in vals:
        if not isinstance(v, str) or v.startswith("QUERY_ERROR"):
            return v
    return "/".join(vals)


def test_pcsv_premise_fixture(pcsv, expect):
    expect.num(_int(pcsv["fixture"]), ROWS,
               "premise: the CSV fixture has quoted fields holding newlines, delimiters and quotes")


def test_pcsv_premise_cuts_inside_quotes(pcsv, expect):
    expect.num(_int(pcsv["cuts"]), 3, "premise: each of the text splitter's 3 cut points falls inside a quoted CSV field")


def test_pcsv_quoted_newlines_load_as_copy(pcsv, expect):
    expect.hash(pcsv["c1 hash"], pcsv["h1 hash"],
                "a CSV with quoted newlines loads with 4 workers, row for row as COPY loads it (#2110)")


def test_pcsv_returns_copys_row_count(pcsv, expect):
    expect.num(_int(pcsv["r1"]), _int(pcsv["h1 count"]), "and returns COPY's row count")


def test_pcsv_four_workers_each_loaded_a_range(pcsv, expect):
    expect.num(_int(pcsv["stripes"]), 4, "and its 4 workers each loaded a range")


def test_pcsv_premise_null_and_empty(pcsv, expect):
    expect.text(pcsv["both"], "1/1", "premise: the fixture holds both NULL and empty strings")


def test_pcsv_null_and_empty_load_as_copy(pcsv, expect):
    expect.text(pcsv["c1 nulls"], pcsv["h1 nulls"], "NULL and empty strings load as COPY loads them")


def test_pcsv_force_not_null(pcsv, expect):
    expect.hash(pcsv["cfnn"], pcsv["hfnn"], "force_not_null loads as COPY loads it, with 4 workers")


def test_pcsv_force_null(pcsv, expect):
    expect.hash(pcsv["cfn"], pcsv["hfn"], "force_null loads as COPY loads it, with 4 workers")


def test_pcsv_header_one_worker(pcsv, expect):
    expect.hash(pcsv["chdr"], pcsv["hhdr"], "a header line is skipped with 1 worker, as COPY skips it")


def test_pcsv_header_four_workers(pcsv, expect):
    expect.hash(pcsv["chdr4"], pcsv["hhdr"], "a header line is skipped once with 4 workers, as COPY skips it")


def test_pcsv_header_four_workers_count(pcsv, expect):
    expect.num(_int(pcsv["r4"]), _int(pcsv["hhdr count"]), "and the 4-worker header load returns COPY's row count")


def test_pcsv_header_match_loads(pcsv, expect):
    expect.hash(pcsv["chdrm"], pcsv["hhdr"],
                "header => 'match' loads a file whose header names the columns, with 4 workers")


def test_pcsv_header_match_refuses(pcsv, expect):
    expect.text(pcsv["mm pc"], pcsv["mm copy"],
                "header => 'match' refuses a header that does not name the columns, with COPY's SQLSTATE")


def test_pcsv_premise_custom_cuts_inside_quotes(pcsv, expect):
    expect.num(_int(pcsv["cus cuts"]), 3,
               "premise: each of the text splitter's 3 cut points falls inside a quoted field of the custom file")


def test_pcsv_custom_options(pcsv, expect):
    expect.hash(pcsv["ccus"], pcsv["hcus"],
                "custom delimiter, quote, escape and NULL load with 4 workers, row for row as COPY loads them")


def test_pcsv_text_format_options(pcsv, expect):
    expect.hash(pcsv["ctxt"], pcsv["htxt"],
                "text format with a header line, a custom delimiter and NULL loads with 4 workers as COPY loads it")


def test_pcsv_premise_quoted_cr_first(pcsv, expect):
    expect.num(pcsv["cr first"], 1, "premise: a quoted carriage return comes before the CSV file's first line end")


def test_pcsv_quoted_cr_first(pcsv, expect):
    expect.hash(pcsv["ccr"], pcsv["hcr"],
                "a CSV whose first record holds a quoted carriage return loads with 4 workers as COPY loads it")


def test_pcsv_latin1(pcsv, expect):
    expect.hash(pcsv["cl1"], pcsv["hl1"], "encoding => 'LATIN1' reads the file as COPY's ENCODING does, with 4 workers")


def test_pcsv_premise_sjis_5c(pcsv, expect):
    expect.num(pcsv["sj 5c"], 1,
               "premise: in the SJIS file a character whose second byte is 0x5C comes right before a closing quote")


def test_pcsv_sjis(pcsv, expect):
    expect.hash(pcsv["csj"], pcsv["hsj"],
                "an SJIS CSV whose characters end in 0x5C loads with ESCAPE and 4 workers, as COPY loads it")


def test_pcsv_premise_copy_refuses_unterminated(pcsv, expect):
    expect.text(pcsv["bad copy"], "22P04", "premise: COPY refuses the file with the unterminated quote with 22P04")


def test_pcsv_unterminated_quote_sqlstate(pcsv, expect):
    expect.text(pcsv["bad pc"], pcsv["bad copy"], "an unterminated quote is refused with COPY's SQLSTATE")


def test_pcsv_unterminated_quote_atomic(pcsv, expect):
    expect.num(_int(pcsv["bad count"]), 0, "and the refused load is atomic: 0 rows")


def test_pcsv_unterminated_quote_no_prepared(pcsv, expect):
    expect.num(_int(pcsv["bad prepared"]), 0, "and leaves no prepared transaction")


def test_pcsv_dedup_first(pcsv, expect):
    expect.text(_join(pcsv["d1"], pcsv["dc1"]), f"{ROWS}/{ROWS}", "a dedup CSV load stores every row and reports them")


def test_pcsv_dedup_second(pcsv, expect):
    expect.text(_join(pcsv["d2"], pcsv["dc2"]), f"0/{ROWS}",
                "the second dedup CSV load of the same file stores nothing and reports 0")


def test_pcsv_partitioned_refused(pcsv, expect):
    expect.text(pcsv["part"], "0A000", "a CSV load into a partitioned target is refused with 0A000")


def test_pcsv_binary_refused(pcsv, expect):
    expect.text(pcsv["binary"], "0A000", "format => 'binary' is refused with 0A000")


def test_pcsv_bad_option_refused(pcsv, expect):
    expect.text(pcsv["bad opt pc"], pcsv["bad opt copy"], "an option COPY refuses is refused with COPY's SQLSTATE")


def test_pcsv_no_prepared_left(pcsv, expect):
    expect.num(_int(pcsv["prepared"]), 0, "no prepared transaction is left after the suite")
