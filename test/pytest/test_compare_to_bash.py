"""`compare_to_bash.py` must read the assertion's NAME, not some other argument (#432).

The parity tool is what decides whether a port is one-for-one with its bash suite, which
is #432's definition of done. So the tool is a claim like any other, and it was wrong in a
way that pointed directly at the work it grades.

THE DEFECT. The python side was matched with a regex:

    expect\\.\\w+\\([^)]*?"([^"]+)"\\s*(?:,[^)]*)?\\)

`[^)]*?` is lazy, so it stopped at the FIRST quoted argument. For `expect.num(got, 1,
NAME)` that is the name, and the tool looked correct on every arm anyone checked. For a
helper whose WANT is itself a string it is not:

    expect.sqlstate(err, "42501", NAME)   -> read "42501" as the name
    expect.text(got, "none", NAME)        -> read "none"

Every SQLSTATE assertion was therefore read as the literal `42501`, reported as an "extra"
name the bash suite does not have, while the real property was reported MISSING. #432's
ports are precisely the ones replacing a grep on an error message with a SQLSTATE
assertion, so the tool went blind in proportion to the work being done well. Measured over
the seven pairs in the tree: **61 bash properties reported missing, of which 34 were not
missing at all.** Two whole pairs flipped from `PORT IS INCOMPLETE` to complete.

WHY A GUARD AND NOT JUST A FIX. Nothing could see this. The tool's own output was the only
evidence either way, and its verdict for a correct port was a plausible-looking list of
names that really were absent from the port -- absent because the tool had matched a
different string, which is not visible from the list. `test_hilbert_locality.py` records
somebody working around it by rewriting their test file until the count fell, and
concluding the rest needed a change to this tool. It did.

THE ARMS BELOW DRIVE THE REAL EXTRACTORS, never a copy. A python twin of a python rule
would agree with itself.
"""

import ast
import pathlib
import re
import sys

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from compare_to_bash import (_as_names, _bash_names, _bodies,  # noqa: E402
                             _expanded_names, _loop_names,
                             _matchable_names,
                             _derive_recorders, _names_in, _suite_recorders,
                             _parametrized_names, _py_names, _strip_comments,
                             _template, _words)


# THE PAIRS THIS TREE HOLDS, DECLARED IN BOTH DIRECTIONS (#1046).
#
# `COMPLETE` is graded by the standing arm below: every one must reach zero MISSING.
# `INCOMPLETE` is how a pair that does NOT reach zero is declared, with the reason,
# rather than being absent.
#
# WHY A DECLARATION AND NOT JUST A DERIVED LIST. Grading whatever exists would pin a
# real gap as the expected state, which the standing arm's docstring has always
# refused. Declaring the gap instead keeps the refusal and removes the silence: the
# arm asserts that COMPLETE + INCOMPLETE is exactly the set of pairs in the tree, so
#
#     a new COMPLETE pair omitted     reddens, with the stem named
#     a new INCOMPLETE pair omitted   reddens, with the stem named
#     a known gap                     declared with its reason, does not redden
#     a declared pair that vanishes   reddens
#
# IT DOES FORBID ONE THING, and the issue said this was the decision to make rather than
# assume: today an INCOMPLETE pair may land declaring NOTHING and nothing reddens. Here
# it must carry a stem and a reason. That is a new obligation on a real case -- the
# escape hatch is attached rather than the case forbidden, but a porter who lands a pair
# that does not reach zero now has to say so. Named by @OffgridwithJD, who pointed out
# that "forbids nothing that was allowed before" was the comfortable phrasing and the
# accurate one is "forbids nothing EXCEPT landing an incomplete pair silently", which is
# the thing this guard exists about.
#
# THE COST TODAY IS ZERO, measured on 20bc290: 8 pairs exist, 8 are declared, 0 exist
# undeclared and 0 are declared without existing. `INCOMPLETE` starts empty and the first
# person it costs is the next porter, who is the person it is for.
#
# Until #1046 the list was hand-written
# and nothing enforced it: the set happened to equal the tree, so nothing had ever been
# silently ungraded, and an eighth pair omitted would have left the arm passing while it
# graded seven -- absent-from-the-list and no-gap-found producing the same green.
#
# The shape is `SHELL_REFERENCES`' in `test_harness_deps.py`, asserted in both
# directions for the same reason: a one-way list rots into a permanent exemption.
COMPLETE = ["advisory_lock_class",
            "acl_recheck_after_lock",
            "dead_index_entries",
            "projection_rewrite",
            "audit",
            "server_file_privilege",
            "am_oid_reinstall",
            "arrow_file_format",
            "arrow_import_codec",
            "arrow_import_layouts",
            "arrow_read",
            "arrow_remote",
            "autovacuum_verb_txn",
            "create_with_options",
            "current_of",
            "cursor_rewrite_in_use",
            "cursor_table_in_use",
            "fk_self_liveness",
            "index_concurrently",
            "inheritance",
            "on_commit_delete_rows",
            "own_marks_snapshot",
            "owner_analyze",
            "owner_options",
            "parquet_bind_by_name",
            "parquet_brotli",
            "parquet_codec_refusal",
            "parquet_encodings",
            "parquet_export_codecs",
            "parquet_float16",
            "parquet_hive_partitioning",
            "parquet_import",
            "parquet_level_bounds",
            "parquet_text_types",
            "phase5",
            "publication_guard",
            "smoke",
            "sort_status",
            "sort_status_privilege",
            "parallel_export_parquet",
            "parallel_vector_agg",
            "parallel",
            "parallel_copy",
            "parallel_copy_dedup",
            "parallel_copy_csv",
            "parquet_export",
            "planner_choice_quality",
            "parquet_export_stats",
            "parallel_flush_optin",
            "parallel_degree",
            "parquet_count_bounds",
            "parquet_nested_import",
            "parquet_nested",
            "parquet_level_width",
            "read_stream",
            "encode_invariants",
            "cost_written_geometry",
            "pg19_vacuum_options",
            "preimage_rewrite",
            "projection_rename_restore",
            "row_number_giveback",
            "cluster_key_types",
            "cluster_virtual_generated",
            "moved_row_conflict",
            "dirty_fetch_xid",
            "row_triggers",
            "trigger_buffered_rows",
            "pushdown_report",
            "qual_order_selectivity",
            "scan_direction",
            "scan_self_visibility",
            "nologin_workers",
            "reader_buffer_reuse",
            "recluster_extent",
            "recluster_gate",
            "rewrite_group_scan",
            "rewrite_pending_triggers",
            "row_group_merge",
            "row_lock_table",
            "row_locking",
            "row_locking_conc",
            "row_lock_count",
            "row_lock_pin",
            "rc_follow",
            "row_locking_apply",
            "rewrite_snapshot",
            "index_delete_liveness",
            "fsst_margin",
            "groupagg_table_sizing",
            "export_sink",
            "generated_columns",
            "estimate_deleted",
            "iceberg_fdw_projection",
            "iceberg_fdw_estimate",
            "iceberg_name_mapping_memory",
            "iceberg_name_mapping",
            "iceberg_nested",
            "iceberg_pos_delete_memory",
            "iceberg_hostile_metadata",
            "iceberg_catalog",
            "iceberg_scan",
            "iceberg_malformed",
            "iceberg_objstore",
            "iceberg_dv",
            "iceberg_deletes",
            "iceberg_rest",
            "iceberg_rest_scan",
            "iceberg_rest_vended",
            "iceberg_rest_server",
            "iceberg_time_travel",
            "concurrency",
            "isolation",
            "index_only",
            "import_constraints",
            "import_deferred",
            "import_exclusion",
            "import_triggers",
            "fsst_verdict_cache",
            "fuzz_parquet",
            "fuzz_arrow",
            "fuzz_listing",
            "fuzz_avro",
            "fuzz",
            "int8_agg_int128",
            "eager_ordering_record",
            "maintenance_due",
            "doc_parallel_premise",
            "encode_effort",
            "local_open_race_free",
            "logical_decoding_source",
            "logical_subscriber",
            "logical_decoding_cdc_recipe",
            "sorted_mark_rename",
            "system_columns",
            "tablesample",
            "ungrouped_vector_agg",
            "vacuum_retire_visibility",
            "vacuum_sorted_gate",
            "vacuum_stripe_count",
            "vacuum_unique_recheck",
            "vacuum_vm_size",
            "vector_agg_rescan_memory",
            "vector_agg_tlist_shape",
            "vm_clear_on_renumber",
            "wal_envelope",
            "docs_style",
            "docs_sql_blocks",
            "zonemap_estimate_sample",
            "write_fsst_compressed",
            "write_minmax_fastpath",
            "zonemap_cost",
            "range_pruning",
            "native_format",
            "native_fold_skipguard",
            "catalog_natts",
            "arrow_export",
            "alter_column_type",
            "analyze_stats",
            "bloom_sizing",
            "bloom_setting",
            "hash_fn_query",
            "export_virtual_generated",
            "column_projection",
            "wide_table_projection",
            "extension_function_search_path",
            "bloom_lazy",
            "autovacuum",
            "autovacuum_yield",
            "avro_manifest",
            "avro_codecs",
            "snappy_copies",
            "avro_deflate",
            "codec_untrusted_sizes",
            "arrow_nested_import",
            "arrow_nested",
            "iceberg_data_files",
            "alter_table_scans",
            "batch_fold_explain",
            "concurrent_diff",
            "dependency_estimate",
            "fdw_plan_privilege",
            "am_contracts",
            "alter_am_cleanup",
            "analyze_differential",
            "analyze_function",
            "analyze_reltuples",
            "approx_aggregates",
            "arrow_import",
            "autovacuum_expire",
            "autovacuum_sort_key",
            "base_scan_io",
            "bitmap_scan",
            "cancel_decode",
            "bench_guards",
            "catalog_delete_index",
            "parquet_skip_cross_type",
            "parquet_skip_index",
            "parquet_timestamp_zone",
            "catalog_filter_reads",
            "catalog_plan_index",
            "catalog_scan_index",
            "collation_change",
            "column_extent",
            "corruption",
            "debug_hook_privilege",
            "decode_interrupts",
            "differential",
            "encode_post_codec",
            "decode_skip_interrupts",
            "entry_point_privilege",
            "extension_upgrade",
            "fk_crosscheck",
            "fk_columnar_parent",
            "before_row_triggers",
            "fk_referencing",
            "format_downgrade",
            "hardening",
            "hilbert_cluster",
            "hilbert_curve",
            "hilbert_locality",
            "iceberg_fdw",
            "import_export_privilege",
            "index_am_support",
            "index_fetch_needed_columns",
            "index_fetch_penalty_crossover",
            "index_fetch_penalty_width",
            "latest_reading",
            "maintenance_crash",
            "maintenance_rollback",
            "maintenance_runs_as_owner",
            "native_agg",
            "native_agg_addcolumn",
            "native_agg_deletes",
            "native_backend_crash",
            "native_batch_fold_projection",
            "native_bloom",
            "native_sketch",
            "native_sketch_agg",
            "native_sketch_fold",
            "native_sketch_rewrite",
            "drop_cleanup",
            "native_agg_collation",
            "large_values",
            "objstore_sink_write",
            "native_cancel",
            "native_chunk_length_bound",
            "native_ctas",
            "native_cluster",
            "native_compact",
            "native_decode_gate_width",
            "native_decode_gating",
            "native_delete_vector_index",
            "native_delete_visibility_paths",
            "native_dict_underfill",
            "native_dml",
            "native_encdesc_golden",
            "native_fastdecode",
            "native_encoding",
            "native_exact_selection",
            "native_fetch_bigcap",
            "native_fetch_cache",
            "fetch_cache_keep",
            "native_fetch_coalesce",
            "native_fetch_interrupt",
            "native_fetch_group_memo",
            "native_fetch_position",
            "native_fetch_projection",
            "native_fold_deferral",
            "native_fetch_sort_context",
            "native_gap",
            "native_groupagg",
            "native_groupagg_batch",
            "native_groupagg_wide_cost",
            "native_index",
            "native_index_fetch_stripe_cost",
            "native_index_projection",
            "native_ios",
            "native_join_runtime_filter",
            "native_join_vector_agg",
            "native_late_materialization",
            "native_metadata_flush",
            "native_lazy_slot",
            "native_ownership",
            "native_parquet_codecs",
            "native_page_offset_bound",
            "native_parquet_dict_oob",
            "native_parquet_fieldid",
            "native_parquet_flba",
            "native_parquet_hardening",
            "native_parquet_multifile",
            "native_parquet_fdw",
            "native_parquet_partition",
            "native_parquet_streaming",
            "native_parquet_pushdown",
            "native_parquet_projection",
            "native_param_pushdown",
            "native_parquet_schema",
            "native_parquet_stack",
            "native_parquet_units",
            "native_projection",
            "native_read_parquet",
            "native_reclaim",
            "native_reclaim_cycles",
            "native_reclaim_frag",
            "native_rewrite_conc",
            "native_reclaim_reconcile",
            "native_reclaim_wraparound",
            "native_recluster",
            "native_rewrite",
            "native_repack",
            "native_roundtrip",
            "native_saop_pushdown",
            "native_scale",
            "native_skip",
            "native_sort_by",
            "native_toasted_write",
            "native_truncate",
            "native_upgrade_converge",
            "native_vacuum_race",
            "native_varlena_bound",
            "native_vecdecode",
            "native_vecskip",
            "native_zonemap_narrow",
            "native_zonemap_session",
            "native_writer",
            "objstore_addressing",
            "native_zonemap",
            "nested_write_fetch_cache",
            "objstore_allowlist",
            "objstore_credentials",
            "objstore_crlf",
            "objstore_error_advice",
            "objstore_header_crlf",
            "objstore_endpoint_port",
            "objstore_export_double_cancel",
            "objstore_module",
            "objstore_http_read",
            "objstore_tls_read",
            "objstore_region_endpoint",
            "objstore_s3_read",
            "objstore_stash_recovery",
            "objstore_listing",
            "objstore_export_open_uploads",
            "objstore_userinfo",
            "objstore_sink_refusal_leak",
            "objstore_web_identity",
            "objstore_sts_renewal",
            "parallel_am_scan",
            "parallel_scan_cost",
            "partition_lifecycle",
            "phase6",
            "partition_rows",
            "partitioned_entry_points",
            "phase4",
            "partman_columnar",
            "pg_dump_roundtrip",
            "pg_upgrade",
            "phase2",
            "prepared_across_sessions",
            "prepared_writes",
            "projection_drop_column",
            "projection_parallel",
            "projection_privilege",
            "projection_scan_cost",
            "projection_scan_io",
            "projection_update",
            "projection_virtual_generated",
            "projections",
            "publication_all_tables",
            "phase3",
            "recovery",
            "recovery_minimal_wal",
            "replication",
            "rewrite_storage_oid",
            "rls_direct_storage",
            "rls_query_paths",
            "rollup",
            "rollup_partitioned",
            "rr_key_share",
            "savepoint_flush",
            "scan_decode_cost",
            "serializable",
            "set_tablespace",
            "settings_reference",
            "sorted_pathkeys",
            "sorted_projection",
            "statement_self_visibility",
            "stats_privilege",
            "storage_id_cache",
            "storage_row_repair",
            "temporal",
            "temp_table_orphan",
            "tid_range_scan",
            "tier_partition",
            "timeseries_recipes",
            "truncate_cleanup",
            "ttl_expire",
            "ttl_fast_default",
            "ttl_virtual_generated",
            "type_matrix",
            "unique_check_catalog_lock",
            "unique_conc",
            "unique_lock_table",
            "unlogged",
            "update_conc",
            "update_group_scaling",
            "utility_aborted_block",
            "vacuum_full",
            "vacuum_lock_privilege",
            "vacuum_retire_snapshot",
            "validity_elision",
            "vm_privilege",
            "writer_group_pin",
            "zlib_optional",
            "zonemap_boundaries",
            "zstd_lz4_optional"]

# stem -> why it does not yet reach zero. Empty today, and an entry here is a claim
# about the PORT rather than a licence: the standing arm does not grade it, so the
# reason is the only thing standing between a declared gap and a forgotten one.
INCOMPLETE = {
    # #1915, review of #1928. One shell check has no twin: "a set -e suite under
    # flock still loads lib.sh". It measures lib.sh's descriptor-closing loop, and
    # the pytest harness has no such loop; a twin could only source the real lib.sh,
    # which CONTEXT.md's twin rule forbids. It belongs to the shell harness alone.
    "harness_isolation": "the set -e check measures lib.sh's descriptor loop, which "
                         "only the shell harness has; a twin would source lib.sh",
}


def _names(src):
    return _py_names(src)


def test_the_name_is_the_last_argument_not_the_first_string(expect):
    """THE REGRESSION. Three helpers, one of which always worked.

    `expect.num` is the control: its want is a number, so the old regex happened to reach
    the name and the tool looked correct. Without that arm this test would pass over a
    rule that returns the last argument of nothing at all.
    """
    src = (
        'def t(expect):\n'
        '    expect.sqlstate(err, "42501", "a role with no privilege is refused")\n'
        '    expect.text(got, "none", "no key is stated twice")\n'
        '    expect.num(got, 1, "the owner reads its own table")\n'
    )
    got = _names(src)
    expect.text(", ".join(sorted(got)),
                "a role with no privilege is refused, no key is stated twice, "
                "the owner reads its own table",
                "each helper contributes its NAME and not its want")
    expect.num(len(got), 3, "three assertions, three names")
    expect.num(sum(1 for n in got if n in ("42501", "none")), 0,
               "and no want is mistaken for a name, which is the defect this closes")


def test_a_name_bound_by_a_loop_over_a_literal_table_is_read(expect):
    """CLASS 2 OF #1045: the port's own names, invisible to the grader.

        for label, sql in (("allnull column scan",  "SELECT * FROM %T"),
                           ("allnull column count", "SELECT count(allnull) FROM %T")):
            c, h = p.both(sql)
            expect.row_set(c, h, label)

    `_as_names` reads a `Name` node as nothing, deliberately -- reporting a guessed
    string is worse than reporting none -- so the arm RAN AND PASSED while the grader
    reported its bash counterpart MISSING. 46 names across 15 sites, 37 of them in
    `differential`, whose port is behaviourally complete.

    This is `_parametrized_names` one level down, and the same answer: the table is
    literal, the column is a name, read the column.
    """
    tree = ast.parse(
        'for label, sql in (("allnull column scan", "SELECT * FROM %T"),\n'
        '                   ("allnull column count", "SELECT count(a) FROM %T")):\n'
        '    c, h = p.both(sql)\n'
        '    expect.row_set(c, h, label)\n')
    expect.text(", ".join(_loop_names(tree)),
                "allnull column scan, allnull column count",
                "the label column is read, in table order")

    # AND THE OTHER COLUMN IS NOT. A loop variable that is merely mentioned in the
    # body is not a name; harvesting it would invent properties out of SQL strings.
    expect.num(sum(1 for n in _loop_names(tree) if "SELECT" in n), 0,
               "and the column that is NOT a name argument contributes nothing")

    # AND IT IS WIRED IN, which is a separate fact from the reader working. Measured:
    # disconnecting `_loop_names` from `_py_names` reddened NO arm until this line
    # existed -- every one of them called the reader directly. A reader nobody consults
    # is the same defect as a guard nobody exercises, and this file has now shipped
    # three of those.
    got = _py_names(
        'for label, sql in (("allnull column scan", "SELECT * FROM %T"),):\n'
        '    expect.row_set(c, h, label)\n')
    expect.text(", ".join(got), "allnull column scan",
                "and `_py_names` returns it, so the grader actually sees it")


def test_a_literal_column_survives_an_interpolated_neighbour(expect):
    r"""READ PER ELEMENT, NOT PER ROW, and `differential` is why.

        ("textbloom collate-mismatch",
         f"SELECT count(*) FROM %T WHERE tk = '{present}' COLLATE \"C\"")

    `ast.literal_eval` on the whole table raises on that f-string, so a row-at-a-time
    reader drops all five labels beside it -- every one of them a plain literal. The
    column is read cell by cell through `_as_names` for that reason.
    """
    tree = ast.parse(
        'for label, sql in (("textbloom present", "SELECT 1"),\n'
        '                   ("textbloom collate-mismatch", f"SELECT {x}")):\n'
        '    expect.row_set(c, h, label)\n')
    expect.text(", ".join(_loop_names(tree)),
                "textbloom present, textbloom collate-mismatch",
                "a literal label survives an interpolated neighbour in the same row")


def test_a_table_that_is_not_literal_contributes_nothing(expect):
    """THE REFUSAL, because the alternative is guessing.

    A loop over a name, a comprehension, or a row whose label is itself computed
    cannot be read without running the file. `_as_names`' rule holds here too: absent
    beats wrong, because a wrong name can never be matched by the other harness and is
    reported MISSING for ever.
    """
    for src, why in (
            ('for label, sql in CASES:\n    expect.num(g, 1, label)\n',
             "a loop over a module name"),
            ('for label, sql in [(mk(i), "q") for i in r]:\n'
             '    expect.num(g, 1, label)\n', "a comprehension"),
            ('for label, sql in ((LABEL_ONE, "q"),):\n    expect.num(g, 1, label)\n',
             "a row whose label is itself a name")):
        expect.num(len(_loop_names(ast.parse(src))), 0,
                   f"{why} contributes no names rather than guessed ones")

    # THE CONTROL, so the three above are a refusal and not a broken reader.
    expect.text(", ".join(_loop_names(ast.parse(
        'for label in ("one", "two"):\n    expect.num(g, 1, label)\n'))),
        "one, two", "control: a literal table over a single column still reads")



# A name too long for one line is written as adjacent literals, and PYTHON JOINS THEM AT
# PARSE TIME -- `"ab" "cd"` and `"ab" + "cd"` are both the single string `abcd` before any
# reader sees them. So a joined name is text the file CONTAINS; it is just not text that
# `in src` can find, because the quotes and the newline sit in the middle of it.
#
# The arm below guards against a reader that CONSTRUCTS a name (an f-string, a `%`, a
# variable), and collapsing the file's own concatenation keeps exactly that guarantee: a
# constructed name still fails, because nothing in the source spells it. Not collapsing it
# would instead forbid the corpus from wrapping a long name, which is a style rule the arm
# was never meant to carry -- it went unnoticed only while no name was long enough to wrap.
_JOIN = re.compile(r'"\s*(?:\+\s*)?"', re.S)


def _joined(src):
    """`src` with adjacent string literals run together, as the parser runs them."""
    return _JOIN.sub("", src)

def test_the_loop_reader_invents_nothing_in_this_corpus(expect):
    """EVERY NAME IT RETURNS IS TEXT THE FILE CONTAINS, asserted over the tree rather
    than over a fixture, because the risk this guards is a reader that CONSTRUCTS a
    string rather than finding one.
    """
    added, absent, files = 0, [], []
    for py in sorted(HERE.glob("test_*.py")):
        src = py.read_text()
        got = _loop_names(ast.parse(src))
        if got:
            files.append(py.name[5:-3])
        added += len(got)
        absent += [n for n in got if n not in _joined(src)]
    expect.at_least(added, 40,
                    "the reader really does add names in this tree, so the "
                    "assertion below is not vacuous")
    expect.text(", ".join(absent) or "none", "none",
                "every name the loop reader returns appears verbatim in the file it "
                "came from")
    expect.text(", ".join(files),
                "build_refusal, differential, native_groupagg_batch, "
                "native_index_projection, native_parquet_pushdown, "
                "native_reclaim, "
                "native_saop_pushdown, native_vacuum_race, native_vecskip, sorted_pathkeys, "
                "sorted_projection",
                "and it is these files, so another appearing is a diff a reviewer "
                "sees rather than a number that moved")

    # CONTROL, because the assertion above was RELAXED to let a wrapped name through and a
    # relaxation that lets everything through is indistinguishable from a passing arm.
    # Collapsing the concatenation must rescue a SPLIT name and must not rescue a BUILT
    # one.
    split = ('for label, sql in (("one two "\n' + '                   "three", "q"),):\n'
             '    expect.num(g, 1, label)\n')
    expect.text(", ".join(_loop_names(ast.parse(split))), "one two three",
                "the reader joins a wrapped name, which is why the relaxation "
                "is needed at all")
    expect.contains(
        split, "one two three",
        "and the raw source does NOT contain it, so the old predicate called a "
        "wrapped name fabricated", absent=True)
    expect.contains(
        _joined(split), "one two three",
        "collapsing the file's own concatenation finds it")

    built = ('P = "two"\n'
             'for label, sql in ((f"one {P} three", "q"),):\n'
             '    expect.num(g, 1, label)\n')
    expect.text(", ".join(_loop_names(ast.parse(built))), "one {} three",
                "an f-string name is read as a TEMPLATE, not refused")
    expect.contains(
        _joined(built), "one {} three",
        "and collapsing the concatenation does NOT rescue it -- a template is "
        "constructed, not found, so the relaxation keeps the guarantee it was "
        "relaxed from. A port that writes an f-string loop name reddens this arm "
        "by name, which is the designed outcome and not a new one", absent=True)


# A port that parametrises a family its bash twin unrolls, which is the whole of
# #1045 class 3. Module-level so several arms share one subject.
# WRITTEN AS CONCATENATED LINES, not a triple-quoted block, so no line of it starts
# at column 0. `test_docs_cover_the_corpus.py` finds tests with `^def (test_\w+)` over
# the file text, and a triple-quoted fixture puts its `def test_...` exactly there --
# so the guard read this fixture as an undocumented test, correctly, because a text
# scan cannot tell a fixture from a definition. Every other fixture in this file is
# written this way for the same reason.
_EXPAND_FIXTURE = (
    'RANGES = {"c_int": "c_int > 1", "c_vc": "c_vc > \'a\'"}\n'
    '@pytest.mark.parametrize("col", sorted(RANGES))\n'
    'def test_a_range_agrees(matrix, col, expect):\n'
    '    c, h = matrix.both(f"SELECT id FROM %T WHERE {RANGES[col]}")\n'
    '    expect.row_set(c, h, f"{col} range")\n'
)


def test_a_parametrised_family_expands_to_the_names_bash_unrolls(expect):
    """#1045 CLASS 3. The bash suite writes 11 literals where the port writes one
    template over 11 columns, so the two never met and the port graded INCOMPLETE for
    17 properties it asserts.

    Resolved to CONCRETE names and matched literally, which is what keeps it
    falsifiable -- see the arm below. Widening `_template` instead would match
    `c_bytea range` against `{} range` whether or not the port covers `c_bytea`.
    """
    got = _expanded_names(ast.parse(_EXPAND_FIXTURE))
    expect.text(", ".join(sorted(got)), "c_int range, c_vc range",
                "the family expands to one concrete name per member")

    # AND IT IS NOT AN ASSERTION. `_py_names` answers what the port asserts and the
    # report prints that; the expansion answers which spellings a bash literal may be
    # compared with. Conflating them made `differential` report 274 named assertions
    # where the port has 100.
    expect.num(sum(1 for n in _py_names(_EXPAND_FIXTURE) if n == "c_int range"), 0,
               "the expansion is not counted as something the port asserts")
    expect.num(sum(1 for n in _matchable_names(_EXPAND_FIXTURE) if n == "c_int range"), 1,
               "but it IS matchable, which is the only thing it is for")


def test_dropping_a_member_brings_the_divergence_back_named(expect):
    """THE PROPERTY THAT MAKES EXPANSION RIGHT AND WIDENING WRONG.

    Expansion produces literals on both sides, so the match stays decidable when the
    port changes. Remove a column from the port's container and the bash name it
    covered is reported MISSING, BY NAME. A widened template cannot do that: `{} range`
    matches whatever the port happens to cover, so it buys the 17 by permanently
    retiring the ability to notice those 17 breaking.
    """
    bash = ["c_int range", "c_vc range"]
    full = set(_matchable_names(_EXPAND_FIXTURE))
    expect.num(len([b for b in bash if b not in full]), 0,
               "with both members present, neither bash name is missing")

    thinned = set(_matchable_names(_EXPAND_FIXTURE.replace(
        '"c_vc": "c_vc > \'a\'"', '')))
    lost = sorted(b for b in bash if b not in thinned
                  and _template(b) not in {_template(n) for n in thinned})
    expect.text(", ".join(lost), "c_vc range",
                "and dropping a member reports exactly the bash name it covered, by "
                "name rather than as a count")


def test_a_templated_pair_is_not_orphaned_by_the_expansion(expect):
    """THE ADDITIVE CONSTRAINT, and it is the regression this design otherwise causes.

    Where BOTH sides are templated, the TEMPLATE is the match. 11 of
    `hilbert_locality`'s 30 bash names and 10 of `hilbert_cluster`'s match that way,
    so replacing the port's template with concrete names orphans them. Measured:
    replacing breaks three green pairs and takes `differential` to 13 rather than 0.

    NO `differential` FIXTURE CATCHES THIS. The regression appears only where both
    sides are templated, and `differential`'s range and eq families are asymmetric by
    construction -- literals on one side, a template on the other. An implementer
    testing against the motivating pair alone ships the break, which is why this arm
    runs the real pair.

    It is also INDEPENDENT of the refusals below: those bash names are themselves
    templated, so dropping the port's templated form orphans them whether or not
    anything else is ever expanded.
    """
    import io, contextlib
    from compare_to_bash import main
    for stem in ("hilbert_locality", "hilbert_cluster", "native_ownership"):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = main(str(HERE.parent / f"{stem}.sh"), str(HERE / f"test_{stem}.py"))
        expect.num(rc, 0, f"{stem} still grades one-for-one after the expansion")


def test_the_expansion_refuses_what_it_cannot_spell(expect):
    """THREE REFUSALS, each costing a false MISSING at worst.

    A MODULE CONSTANT does not render the way its source spells it -- `FLOAT_RTOL =
    1e-6` becomes `1e-06` in an f-string -- and the bash side carries no such name. A
    resolvable value is not one that renders the way the other side spells it.

    TWO OR MORE DISTINCT COLUMNS is a cartesian product, and expanding one while
    holding the other invents names that exist nowhere. Three sites in this tree, all
    in `hilbert_cluster`, which grades clean and stays clean because refusing means
    not ADDING. Built when a pair needs it, against a real example.

    A NON-LITERAL CONTAINER cannot be resolved without running the file.
    """
    constant = ('FLOAT_RTOL = 1e-6\n'
                '@pytest.mark.parametrize("col", ["c_int"])\n'
                'def test_x(col, expect):\n'
                '    expect.num(g, 1, f"{col} within {FLOAT_RTOL} relative")\n')
    expect.num(len(_expanded_names(ast.parse(constant))), 0,
               "a name interpolating a module constant is refused, because 1e-6 "
               "renders as 1e-06 and bash carries neither")
    # THE CONSTANT ALONE (#1339 :468). The fixture above also interpolates `col`, so the
    # two-distinct-names rule refuses it too, and admitting constants to the gate
    # (`e.id in columns or e.id in consts`) left that arm green. Here the constant is
    # the only interpolation, so this rule is the only thing that can refuse it. A gate
    # that admitted it then looks the constant up as a column and raises, which is read
    # as a value so this arm reddens by name rather than erroring.
    alone = ('FLOAT_RTOL = 1e-6\n'
             '@pytest.mark.parametrize("col", ["c_int"])\n'
             'def test_x(col, expect):\n'
             '    expect.num(g, 1, f"within {FLOAT_RTOL} relative")\n')
    try:
        got = repr(_expanded_names(ast.parse(alone)))
    except KeyError as exc:
        got = f"raised KeyError {exc}"
    expect.text(got, "[]",
                "a name whose only interpolation is a module constant is refused")

    multi = ('@pytest.mark.parametrize("old", ["a"])\n'
             '@pytest.mark.parametrize("new", ["b"])\n'
             'def test_x(old, new, expect):\n'
             '    expect.num(g, 1, f"{new} has {old}\'s signature")\n')
    expect.num(len(_expanded_names(ast.parse(multi))), 0,
               "two distinct parametrised columns are refused rather than expanded "
               "one at a time")

    computed = ('@pytest.mark.parametrize("col", CASES)\n'
                'def test_x(col, expect):\n'
                '    expect.num(g, 1, f"{col} range")\n')
    expect.num(len(_expanded_names(ast.parse(computed))), 0,
               "a container that is not a literal is refused rather than guessed")

    # THE CONTROL, so the three above are decisions and not a broken expander.
    expect.num(len(_expanded_names(ast.parse(_EXPAND_FIXTURE))), 2,
               "control: the readable form still expands")


def test_the_expansion_reads_only_the_name_argument(expect):
    """AND NOTHING ELSE, through `_name_argument`.

    Expanding every f-string in a body instead emits SQL as check names -- measured on
    `differential`, 240 names where the restricted form emits 144, 96 of them
    `SELECT ... FROM %T`. That form resolves the 17 as well, so it LOOKS like it works
    and only its own output says otherwise.

    A second copy of "which argument holds the name" drifts: @jdatcmd's prototype
    returned ZERO expansions because it re-implemented the decision, and an empty list
    reads as "expansion achieves nothing" rather than as an error.
    """
    src = ('@pytest.mark.parametrize("col", ["c_int"])\n'
           'def test_x(col, expect, matrix):\n'
           '    c, h = matrix.both(f"SELECT id, {col} FROM %T")\n'
           '    expect.row_set(c, h, f"{col} project")\n')
    got = _expanded_names(ast.parse(src))
    expect.text(", ".join(got), "c_int project",
                "the name argument expands")
    expect.num(sum(1 for n in got if "SELECT" in n), 0,
               "and an f-string in another argument contributes nothing, however "
               "expandable it looks")


def test_a_call_whose_name_is_not_a_literal_contributes_nothing(expect):
    """Better absent than wrong.

    A name the tool cannot read must be reported MISSING, which a person then fixes.
    Guessing at it reports the wrong string as PRESENT, and a false green on a parity tool
    is how a property ends up asserted in neither harness.
    """
    src = 'def t(expect):\n    expect.sqlstate(err, "42501", some_variable)\n'
    expect.num(len(_names(src)), 0,
               "an unreadable name yields nothing rather than the want beside it")


def test_an_fstring_name_becomes_a_template(expect):
    """Both harnesses build some names at runtime. The shape is what can be compared."""
    src = 'def t(expect):\n    expect.num(got, 1, f"premise: {r} can open a session")\n'
    expect.text(_names(src)[0], "premise: {} can open a session",
                "the interpolated part is reduced to a placeholder")


def test_a_conditional_name_carries_both_of_its_arms(expect):
    """`"a" if cond else "b"` asserts two properties depending on the arm taken.

    Reading one of them reports the other MISSING, which is the same false red as reading
    the wrong argument, one level in.
    """
    src = ('def t(expect):\n'
           '    expect.num(got, 1, "the owner reads" if f == "read" else "the owner writes")\n')
    expect.text(", ".join(sorted(_names(src))), "the owner reads, the owner writes",
                "both arms of a conditional name are collected")


def test_a_parametrized_name_is_resolved_from_the_decorator(expect):
    """The idiom a repeated bash property should be ported to.

    When the bash suite states the same property once per function, the port writes the arm
    once and parametrises it, carrying the bash name as a parameter. If the tool cannot see
    those names it reports every one of them MISSING, which pushes a port away from the one
    idiom that keeps the two harnesses one-to-one.

    The control is the second decorator: a parametrize with no `name` column must
    contribute nothing, or the tool would harvest every parameter in the file as an
    assertion name and report a pile of extras.
    """
    src = (
        'USAGE_ONLY = (\n'
        '    ("read_projection", "a role with only schema USAGE is refused"),\n'
        '    ("reconstruct_via_projection", "and is refused reconstruct"),\n'
        ')\n'
        '@pytest.mark.parametrize("func,name", USAGE_ONLY)\n'
        'def t(expect, func, name):\n'
        '    expect.sqlstate(err, "42501", name)\n'
        '@pytest.mark.parametrize("func", ["read_projection", "reconstruct"])\n'
        'def u(expect, func):\n'
        '    expect.num(got, 1, "an unrelated property")\n'
    )
    got = _names(src)
    expect.contains(
        got, "a role with only schema USAGE is refused",
        "a parametrized name is resolved through the module-level constant")
    expect.contains(got, "and is refused reconstruct", "for every row of it")
    expect.contains(
        got, "read_projection",
        "while the OTHER column of the same decorator is not a name", absent=True)
    expect.contains(
        got, "reconstruct",
        "and a parametrize with no name column contributes nothing", absent=True)


def test_the_parametrize_reader_takes_the_column_called_name(expect):
    """Position is not the rule; the declared column is.

    A port that writes `parametrize("name,func", ...)` states the same properties, and a
    reader keyed on position silently harvests the function names instead.
    """
    tree = ast.parse(
        'ROWS = (("the property", "read_projection"),)\n'
        '@pytest.mark.parametrize("name,func", ROWS)\n'
        'def t(name, func):\n    pass\n'
    )
    expect.text(", ".join(_parametrized_names(tree)), "the property",
                "the name column is found by its declared name, whatever its position")


def test_the_two_harnesses_interpolations_land_on_one_template(expect):
    """What makes a template match mean anything: bash and python spell it differently."""
    expect.text(_template("non-owner refused: ${1%%(*}"), "non-owner refused: {}",
                "a bash parameter expansion is reduced to a placeholder")
    expect.text(_template("non-owner refused: {}"), "non-owner refused: {}",
                "and an f-string template is already in that form, so the two meet")
    expect.text(_template("premise: $PGC_PORT is open"), "premise: {} is open",
                "a bare variable reference too")


def test_refusal_names_its_second_argument_not_its_last_pattern(expect):
    """`refusal(result, name, *patterns)` puts the name in the MIDDLE.

    The last argument is a pattern -- a fragment of the message the refusal must carry --
    so the last-argument rule read a substring of an error message as the property's name.
    The real name went MISSING and the pattern arrived as an EXTRA: two false entries from
    one call, which is the same defect this file exists to close, one helper along.
    """
    src = ('def t(expect):\n'
           '    expect.refusal(result, "a role with no privilege is refused",\n'
           '                   "permission denied", "for table")\n')
    got = _names(src)
    expect.text(", ".join(sorted(got)), "a role with no privilege is refused",
                "the name is read and neither pattern is")
    expect.num(len(got), 1, "one call contributes exactly one name")


def test_refusal_with_no_pattern_is_not_the_arm_that_proves_it(expect):
    """THE CONTROL that keeps the arm above honest.

    `expect.refusal(result, NAME)` has the name last, so it is read correctly by the rule
    this change replaces AND by the rule that replaces it. An arm built only on that shape
    would pass against the defect, which is how the shape got missed in the first place.
    """
    src = 'def t(expect):\n    expect.refusal(result, "the write is refused")\n'
    expect.text(", ".join(_names(src)), "the write is refused",
                "the no-pattern shape reads the same either way, so it proves nothing alone")


def test_cannot_run_without_a_name_states_no_property(expect):
    """REPLACES `test_cannot_run_names_its_reason_not_its_detail`, which pinned the
    contract #1131 changed.

    That test asserted the reason CODE is harvested as the check name, and it was the
    right answer while there was no name to harvest: the detail beside it is prose
    about one run -- "the two partitions are not different ({})" -- which can never
    match a bash check name, so the code was the least-bad of two wrong options.

    It is not the right answer now. A reason code is not a check name; no bash suite
    has one, so harvesting it reported an extra on every pair that declined to run.
    With a real name available (#1131) the honest reading of an unnamed declaration is
    that it states no property at all -- the same rule `_names_in` applies when it
    drops a bare `{}` template rather than publish a name with no content.

    The detail still contributes nothing, which is the half of the old test that was
    always right and is asserted here.
    """
    got = _names('def t(expect):\n'
                 '    expect.cannot_run("MISSING_DEPENDENCY",\n'
                 '                      "the two partitions are not different")\n')
    expect.text(", ".join(got) or "none", "none",
                "an unnamed declaration states no property, so neither argument is a name")


def test_cannot_run_carries_a_check_name_when_it_is_given_one(expect):
    """#1131: `cannot_run` may carry the NAME a bash gate records, beside its reason.

    `check_skip`, `pgc_skip` and `pgc_fail` record under the NAME they are given.
    `cannot_run` recorded under its REASON CODE, so a port could not emit the string
    and `compare_to_bash` reported it MISSING -- 66 suites and 1,281 names that could
    not reach `missing: 0` however faithfully they were ported. jd chose resolution 1
    on #1131: the name rides alongside, the closed reason list is unchanged, and the
    outcome stays UNRUN.

    THE NAME IS KEYWORD-ONLY, and that is not a style choice. `cannot_run(reason,
    detail)` is called positionally across the corpus; a `name` parameter in second
    position would silently reinterpret every one of those details as a check name.
    """
    named = _names('def t(expect):\n'
                   '    expect.cannot_run("MISSING_DEPENDENCY",\n'
                   '                      "python3 is absent on this box",\n'
                   '                      name="python3 is needed")\n')
    expect.text(", ".join(named), "python3 is needed",
                "the check NAME is what the grader harvests when one is given")

    # THE POSITIONAL SHAPE IS UNTOUCHED, which is what `name` being keyword-only buys:
    # the detail is still the detail. What an unnamed call yields is
    # `test_cannot_run_without_a_name_states_no_property`'s subject, not this one's.
    bare = _names('def t(expect):\n'
                  '    expect.cannot_run("MISSING_DEPENDENCY", "prose about one run")\n')
    expect.text(", ".join(bare) or "none", "none",
                "and the detail is not harvested as a name by either shape")


def test_a_helper_whose_name_is_optional_takes_it_only_from_the_keyword(expect):
    """`plan_marker` and `plan_node` carry no name positionally. Better absent than wrong.

    `plan_marker(plan, key, name=None)` records `name or f"plan carries {key!r}"`, so the
    KEY is not the name even when no name is given -- it is a fragment of one. The
    last-argument rule emitted the bare key as a name the bash suite does not have, and
    `Columnar Projected Columns` duly appeared as an extra on a pair that is complete.

    With no name= the call contributes NOTHING, which reports MISSING rather than inventing
    a name: the rule this file already applies to a name it cannot read.
    """
    named = _names('def t(expect):\n'
                   '    expect.plan_marker(plan, "Columnar Projected Columns",\n'
                   '                       name="the plan projects two columns")\n')
    expect.text(", ".join(named), "the plan projects two columns",
                "the name= keyword is the name, and the key is not also collected")
    expect.num(len(named), 1, "one call, one name -- the key is not a second entry")

    bare = _names('def t(expect):\n'
                  '    expect.plan_marker(plan, "Columnar Projected Columns")\n')
    expect.num(len(bare), 0, "with no name= the key is still not a name")

    node = _names('def t(expect):\n'
                  '    expect.plan_node(plan, provider="columnar",\n'
                  '                     name="the scan is columnar")\n')
    expect.text(", ".join(node), "the scan is columnar",
                "plan_node reads its name= and not the arguments describing the node")


def test_the_tools_table_agrees_with_the_signatures_it_describes(expect):
    """THE DRIFT GUARD, and the reason the table is allowed to be a hand-written map.

    `compare_to_bash.py` is deliberately standalone -- `ast`, `re`, `sys` -- so it cannot
    import `Expect` to ask where each name sits, and a hand-written table is a derived
    value that goes stale the day somebody adds a helper. This arm is what stops that: it
    reads the REAL signatures out of `pgc_vacuity.py` and recomputes, for every public
    helper, which call argument carries the name the helper records.

    It is not a copy of the table. The table says where to look; this derives where to look
    from the source of truth and compares. A helper added with its name anywhere but last,
    or a signature reordered, fails here with the helper named.
    """
    from compare_to_bash import _NAME_ARG

    # The ONE thing a signature cannot state: which parameter becomes the record's name.
    # Every helper calls its parameter `name`, `cannot_run` included since #1131 -- where
    # it is KEYWORD-ONLY, so it is absent from the required list and the derived answer is
    # None, "no positional carries it". Pinned below against the body, so this line cannot
    # quietly become wrong either.
    records_name_as = {}

    src = (HERE / "pgc_vacuity.py").read_text()
    tree = ast.parse(src)
    klass = [n for n in ast.walk(tree)
             if isinstance(n, ast.ClassDef) and n.name == "Expect"]
    expect.num(len(klass), 1, "premise: exactly one Expect class to read")

    helpers = [f for f in klass[0].body
               if isinstance(f, ast.FunctionDef) and not f.name.startswith("_")]
    # `records` and `count` take no arguments and record no name.
    helpers = [f for f in helpers if [a.arg for a in f.args.args if a.arg != "self"]]
    expect.at_least(len(helpers), 15,
                    "premise: the Expect helpers were found, not an empty list")

    disagree, checked = [], 0
    for f in helpers:
        params = [a.arg for a in f.args.args if a.arg != "self"]
        ndef = len(f.args.defaults)
        required = params[:len(params) - ndef] if ndef else params
        param = records_name_as.get(f.name, "name")
        # Optional => no positional carries it; only a `name=` keyword can.
        want = required.index(param) if param in required else None
        got = _NAME_ARG.get(f.name, -1)
        # -1 is "the last positional". That equals the name's own index only when the
        # name really is last AT THE CALL SITE, and a `*args` AFTER it means it is not:
        # `refusal(result, name, *patterns)` declares `name` last and is still called
        # with patterns beyond it. Without that clause this arm accepted a missing
        # `refusal` entry, which is the very shape it is here to catch.
        if (got == -1 and want is not None and want == len(required) - 1
                and f.args.vararg is None):
            got = want
        checked += 1
        if got != want:
            disagree.append(f"{f.name}: table says {got!r}, signature says {want!r}")

    expect.num(checked, len(helpers), "inputs == sum(buckets): every helper was compared")
    expect.text("; ".join(disagree) or "none", "none",
                "every entry in the table matches the signature it describes")

    # The hand-written semantic claim above, pinned against the body it describes: read
    # cannot_run's own `_record(...)` call and check which parameter it names.
    #
    # Since #1131 the body is `name=name or reason`, so the pin reads the BoolOp rather
    # than a bare Name, and asserts BOTH operands AND their order. Order is the whole
    # claim: `reason or name` would compile, pass any test that only checked which
    # identifiers appear, and record the reason code for every named declaration --
    # putting back exactly the 1,281-name blind spot this change removes.
    fn = [f for f in helpers if f.name == "cannot_run"]
    expect.num(len(fn), 1, "premise: cannot_run is among the helpers read")
    recorded = []
    for call in ast.walk(fn[0]):
        if not (isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute)
                and call.func.attr == "_record"):
            continue
        for kw in call.keywords:
            if kw.arg != "name":
                continue
            v = kw.value
            if isinstance(v, ast.BoolOp) and isinstance(v.op, ast.Or):
                recorded.append(" or ".join(o.id for o in v.values
                                            if isinstance(o, ast.Name)))
            elif isinstance(v, ast.Name):
                recorded.append(v.id)
    expect.text(", ".join(recorded), "name or reason",
                "cannot_run records the given name, falling back to the reason code")

def test_no_later_argument_can_overtake_the_name(expect):
    """`-1` is a claim about the CALL SITE, and the arm above only reads the SIGNATURE.

    Found by @OffgridwithJD reviewing the change this file documents, inside the very
    clause that fixed the vararg coincidence. The guard asks "which parameter carries the
    name", which is a fact about the declaration. `-1` says "the last argument", which is
    a fact about the call. They agree only while no OPTIONAL parameter sits after the
    name, because an optional one may still be passed POSITIONALLY:

        expect.rows(got, want, "THE NAME", "the reason")   -> read 'the reason'
        expect.plan_marker(plan, "key", "THE NAME")        -> read nothing at all

    Both were legal, both read wrong, and every guard in this file stayed green. The
    second is the worse one: a DROPPED name reports the bash property MISSING, and
    MISSING is what drives `rc`.

    Latent rather than live -- no call site in the tree passes a trailing optional
    positionally -- but #1037 makes `allow_empty` a reason STRING, which is exactly the
    argument somebody writes positionally next to a name.

    So the property is closed in the SIGNATURES rather than patched in the reader: every
    parameter after the name is keyword-only, and this arm holds that. A wrong call is
    then a `TypeError`, not a silently misread name.
    """
    src = (HERE / "pgc_vacuity.py").read_text()
    klass = [n for n in ast.walk(ast.parse(src))
             if isinstance(n, ast.ClassDef) and n.name == "Expect"]
    expect.num(len(klass), 1, "premise: exactly one Expect class to read")
    helpers = [f for f in klass[0].body
               if isinstance(f, ast.FunctionDef) and not f.name.startswith("_")
               and [a.arg for a in f.args.args if a.arg != "self"]]
    expect.at_least(len(helpers), 15, "premise: the helpers were found, not an empty list")

    from compare_to_bash import _NAME_ARG

    overtakable, checked = [], 0
    for f in helpers:
        params = [a.arg for a in f.args.args if a.arg != "self"]
        checked += 1
        if "name" not in params:
            # Carried only as a keyword, or named something else (`cannot_run`, whose
            # name is argument 0 and cannot be overtaken by anything after it).
            continue
        if _NAME_ARG.get(f.name, -1) is None:
            # The table says NO positional argument carries the name, so the reader
            # skips the call entirely. If `name` can still be written positionally the
            # name is DROPPED, which reports the bash property MISSING and moves `rc`.
            overtakable.append(f"{f.name}: the table reads no positional name, yet name "
                               f"can be passed positionally")
            continue
        after = params[params.index("name") + 1:]
        if after:
            overtakable.append(f"{f.name}: {', '.join(after)} can be passed positionally "
                               f"after name")

    expect.num(checked, len(helpers), "inputs == sum(buckets): every helper was examined")
    expect.text("; ".join(overtakable) or "none", "none",
                "no positional argument can be written after the name and be read as it")


def test_the_extractor_reads_every_recorder_lib_sh_defines(expect):
    r"""THE BASH-SIDE DRIFT GUARD (#1040), WIDENED FROM SPELLING TO BEHAVIOUR (#1045).

    The #1040 form derived its population with `^(check(?:_[a-z_]+)?)\(\)` -- every
    `lib.sh` function whose NAME begins `check`. That found the three helpers #1040
    was about. It could not find `diff_query`, which forwards its `$1` into `check`
    and is named nothing like it.

    **The guard was green the whole time, and it was not broken. Its population was.**
    A guard is worth exactly the set it ranges over, and this one asked what a
    function is CALLED. Measured on `bf31e2f`, before the widening:

        names the extractor read from differential.sh     6
        names differential.sh actually states            86
        corpus-wide, names no graded or future port could match     249 across 70 suites

    `_derive_recorders` takes the closure from `pgc_record` instead, so membership
    follows from what a function does. It finds five the spelling did not:
    `diff_query`, `diff_query_ordered`, `pgc_skip`, `pgc_pass`, `pgc_fail`.

    IT ALSO CHECKS THE POSITION. `pgc_skip`'s name is `$2`, and a membership-only
    guard would have gone green while the extractor read capabilities as check names
    -- a name that is WRONG rather than absent, which no port can ever match and
    which is reported MISSING for ever.
    """
    from compare_to_bash import _BASH_NAME_ARG

    lib = (HERE.parent / "lib.sh").read_text()
    derived = _derive_recorders(lib)
    expect.at_least(len(derived), 13,
                    "premise: lib.sh's recorders were derived, not an empty set")

    missing = sorted(set(derived) - set(_BASH_NAME_ARG))
    extra = sorted(set(_BASH_NAME_ARG) - set(derived))
    expect.text(", ".join(missing) or "none", "none",
                "every recorder lib.sh defines is one the extractor reads")
    expect.text(", ".join(extra) or "none", "none",
                "and the extractor claims no recorder lib.sh does not define")

    wrong = sorted(f"{h} (table ${_BASH_NAME_ARG[h]}, lib.sh ${derived[h]})"
                   for h in derived
                   if h in _BASH_NAME_ARG and derived[h] != _BASH_NAME_ARG[h])
    expect.text(", ".join(wrong) or "none", "none",
                "and each name is read from the argument lib.sh actually names it in")

    # THE SEED IS EXCLUDED, and the first version of this arm asserted that no suite
    # calls `pgc_record` directly. THAT IS FALSE: eleven files do, inside their own
    # suite-local wrappers (`audit.sh`, `unique_conc.sh`). The arm is kept and the
    # claim narrowed to the one that holds and that grading actually depends on --
    # none of those suites has a pytest twin, so none is graded and the seed's
    # absence from the table costs nothing today.
    #
    # Suite-LOCAL recorders are a separate population and out of scope here, as the
    # arm below says. Two ways of finding them give OVERLAPPING, NOT NESTED, answers,
    # and neither is a superset of the other:
    #
    #   by spelling (`check_*`, what that arm uses)   4 helpers in 2 suites
    #   by behaviour (forwards a bare positional)    27 helpers in 25 suites
    #
    # `check_float` is in both. `parallel_copy.sh`'s three are found ONLY by spelling,
    # because they compose the name rather than forward it -- `check "$label: offsets
    # well-formed"` -- so the extractor reads their shape as a template from
    # `parallel_copy.sh` itself while the 12 labels the suite supplies go unread. The
    # behaviour list is the one that matters for the queue: `sorted_pathkeys.sh`
    # defines `ans` and `ansp` and loses 19 of its 113 names. (`phase6.sh` was listed
    # here as losing 39 of 43; its `eq_on_off` is read now, and test_phase6.py grades
    # all 43, #1341.) Filed rather than fixed here: this change is about the recorders
    # `lib.sh` shares, and widening both populations at once would make the removal
    # proof unreadable.
    direct_call = re.compile(r'\bpgc_record\s+[A-Z]')
    direct = sorted(sh.name[:-3] for sh in HERE.parent.glob("*.sh")
                    if sh.name != "lib.sh"
                    and direct_call.search(_strip_comments(sh.read_text())))
    # The corpus no longer has a suite that calls pgc_record directly (phase6.sh was
    # the last, #1341), so the arm below cannot lean on one being there. A planted
    # line proves the detector still finds such a call, wherever the corpus stands.
    planted = 'pgc_record PASS "$suite" "$part" "a planted name"\n'
    expect.num(1 if direct_call.search(_strip_comments(planted)) else 0, 1,
               "control: the detector finds a planted direct pgc_record call")
    twinned = sorted(d for d in direct if (HERE / f"test_{d}.py").exists())
    expect.text(", ".join(twinned) or "none", "none",
                "no suite calling pgc_record directly has a twin, so excluding the "
                "seed costs no grading today")


def test_a_lib_sh_wrapper_that_forwards_a_name_is_read(expect):
    """THE WRAPPER BLIND SPOT (#1045).

        diff_query() {
            local label="$1" tmpl="$2"
            ...
            check "$label" "$hc" "$hq"
        }

    The NAME is in the suite -- `diff_query "c_uuid range" "SELECT ..."` -- and only
    the RECORDER is in `lib.sh`. So this is NOT class 4 of #1045, where the name
    itself lives in `lib.sh` and no suite supplies one. The suite says what the
    property is called and the extractor was not reading it.

    WHAT MADE IT INVISIBLE FOR SO LONG: `differential`'s port names are separately
    unreadable, bound by a `for` loop variable (#1045 class 2). So the pair graded
    `missing: 0` on 6 of 86 bash names against 62 of 132 port names. **Two blind
    halves cannot disagree**, and the verdict read as the strongest one in the set.
    """
    from compare_to_bash import _bash_names
    src = ('diff_query "c_uuid range" "SELECT id FROM %T WHERE c_uuid > $1"\n'
           'diff_query_ordered "sorted scan" "SELECT * FROM %T ORDER BY id"\n'
           'pgc_pass "the rewrite happened"\n'
           'pgc_fail "the rewrite did not happen" "no new group"\n')
    expect.text(", ".join(sorted(_bash_names(src))),
                "c_uuid range, sorted scan, the rewrite did not happen, "
                "the rewrite happened",
                "a name passed to a lib.sh wrapper is read from the suite")


def test_the_wrapper_whose_name_is_the_second_argument(expect):
    """`pgc_skip` IS NOT `$1`, AND PUTTING IT IN THE `$1` GROUP IS WORSE THAN BLIND.

        pgc_skip() {  # pgc_skip <capability> <message>
            ...
            pgc_record FAIL "$2" "FAIL  $2"

    The capability is `$1`, the NAME is `$2`. 68 of the 70 call sites write the
    capability bare, so a pattern keyed to the first QUOTED argument reads the name
    at those 68 and the CAPABILITY at the other two:

        pgc_skip pyarrow "pyarrow not available; ..."     <- quoted arg IS the name
        pgc_skip "test_decoding" "test_decoding.so ..."   <- quoted arg is NOT

    An absent name is a gap. A WRONG name is a permanent false MISSING: no port can
    assert `test_decoding`, so no port can ever close it. Hence the position table.
    """
    from compare_to_bash import _bash_names
    expect.text(", ".join(_bash_names(
        'pgc_skip pyarrow "pyarrow not available; the suite needs it"\n')),
        "pyarrow not available; the suite needs it",
        "an unquoted capability does not stop the name being read")
    expect.text(", ".join(_bash_names(
        'pgc_skip "test_decoding" "test_decoding.so is not in the pkglibdir"\n')),
        "test_decoding.so is not in the pkglibdir",
        "and a QUOTED capability is not mistaken for the name")


def test_the_derivation_finds_a_wrapper_planted_in_a_fixture(expect):
    """THE GUARD IS ONLY WORTH ITS POPULATION, so the derivation is exercised where
    the answer is known and not only on `lib.sh`, where it is green.

    Four shapes, because the corpus has all four: a direct positional, one renamed
    through a `local`, a name in the second argument, and a one-line definition. Plus
    a CONTROL that must not be picked up -- a function supplying its OWN literal
    name, which is #1045 class 4 proper and no tuple entry can fix.
    """
    fixture = (
        'pgc_record() { PGC_CHECKS=$((PGC_CHECKS + 1)); }\n'
        'rec() {\n\tpgc_record "$1" "$2" "$3"\n}\n'
        'wrap_direct() {\n\trec PASS "$1" "PASS $1"\n}\n'
        'wrap_local() {\n\tlocal label="$1"\n\trec PASS "$label" "x"\n}\n'
        'wrap_second() {\n\trec SKIP "$2" "SKIP $2"\n}\n'
        'one_liner() { rec PASS "$1" "PASS $1"; }\n'
        'owns_its_name() {\n\trec PASS "premise: the oracle is order-sensitive" "x"\n}\n'
    )
    got = _derive_recorders(fixture)
    expect.text(", ".join(f"{k}:${v}" for k, v in sorted(got.items())),
                "one_liner:$1, rec:$2, wrap_direct:$1, wrap_local:$1, wrap_second:$2",
                "every forwarding shape is found and each carries its own position")
    expect.num(1 if "owns_its_name" in got else 0, 0,
               "control: a function supplying its OWN literal name is not a wrapper")


def test_the_comment_stripper_keeps_a_parameter_expansion(expect):
    r"""`#` STARTS A COMMENT ONLY AT A WORD BOUNDARY.

    `${shape#*|}` and `$#` are not comments. Cutting at the first `#` truncates the
    line to something that parses as a different program, and it has produced two
    wrong published counts in this repo -- once against a figure that was right, and
    once three hours after the first fix, in a function whose body was `local n=$#`.

    So the stripper's fixtures live here, where a regression reddens, rather than in
    a comment saying to be careful.
    """
    for src, want in (
            (r'x=${shape#*|}', r'x=${shape#*|}'),
            (r'local n=$#; echo $n', r'local n=$#; echo $n'),
            (r'foo  # a comment', r'foo  '),
            (r'echo "a # b"  # tail', r'echo "a # b"  ')):
        expect.text(_strip_comments(src), want,
                    f"the stripper leaves {src!r} as the shell reads it")
    # Separately, because `expect.text` refuses an empty expectation -- rightly, since
    # anything empty would satisfy it -- and a whole-line comment must strip to empty.
    expect.num(len(_strip_comments(r'# whole line')), 0,
               "and a whole-line comment strips to nothing at all")


def test_an_empty_helper_group_fabricates_names_rather_than_reading_none(expect):
    """AN EMPTY ALTERNATION IS NOT A NO-OP, IT IS A NAME GENERATOR.

    The extractor now reads a name from the argument that holds it, so it builds one
    pattern per POSITION. A position whose helper list is empty gives `(?:)`, which
    matches the empty string anywhere, and the pattern degenerates to "any word, then
    any quoted string". Measured on `zonemap_boundaries.sh`, which contains no
    position-2 helper at all:

        $(dirname
        premise: the boundary fixture has two row groups
        2
        $PGC_PORT
        $PGC_DB

    Six fabricated names, reported as bash properties the port is missing -- for
    ever, because no port can assert `$PGC_DB`. That is worse than reading nothing
    and worse than an error, and it is SILENT.

    THIS IS WHY THE POSITIONS ARE DERIVED FROM THE TABLE'S OWN VALUES. A position
    exists only because a helper has it, so the empty group cannot be built. The arm
    holds the refusal anyway, because the next person to touch this will reach for a
    literal list of positions, which is what the first version of it did.

    Found when a reviewer's stale `.pyc` left `_BASH_NAME_ARG` mid-mutation and the
    tool started emitting `$PGC_DB` out of a suite that could not produce it.
    """
    from compare_to_bash import _pattern_for, _BASH_NAME_ARG, _BASH_PATTERNS

    raised = ""
    try:
        _pattern_for(2, ())
    except ValueError as e:
        raised = "refused"
    expect.text(raised, "refused", "an empty helper group is refused, not built")

    # THE CONTROL: the same call with a member returns a pattern that reads that
    # member, so the refusal is about emptiness and not about the function.
    got = re.findall(_pattern_for(2, ("pgc_skip",)),
                     'pgc_skip pyarrow "pyarrow is needed"\n')
    expect.text(", ".join(got), "pyarrow is needed",
                "control: a group with a member builds a pattern that reads it")

    # AND THE THING THAT MAKES THE REFUSAL UNREACHABLE: every position comes from a
    # helper, so no group can be empty by construction.
    expect.num(len(_BASH_PATTERNS), len(set(_BASH_NAME_ARG.values())),
               "one pattern per position the table actually uses, so no group is empty")

    # The fabrication itself, on the real suite, with the degenerate pattern built by
    # hand -- the arm must show the harm and not only assert the refusal.
    degenerate = r'\b(?:' + "|".join(()) + r')\s+(?:"[^"]*"|\S+)\s+"([^"]+)"'
    junk = re.findall(degenerate, (HERE.parent / "zonemap_boundaries.sh").read_text())
    expect.at_least(len(junk), 1,
                    "premise: the degenerate pattern really does fabricate names from a "
                    "suite with no position-2 helper")
    expect.num(1 if "$PGC_DB" in junk else 0, 1,
               "and one of them is a shell variable, which no port could ever assert")

    # AND THE SEPARATOR, which is the same class one position further out. The
    # arguments before the name must be separated by whitespace: running the word
    # matchers together is byte-identical at 1 and 2 and reads NOTHING from 3 on.
    # Nothing sits at position 3 today, so this is the arm that would notice.
    expect.text(", ".join(re.findall(_pattern_for(3, ("demo_helper",)),
                                     'demo_helper arg1 arg2 "the check name"\n')),
                "the check name",
                "a helper naming its check at argument 3 is read, not silently missed")
    expect.text(", ".join(re.findall(_pattern_for(1, ("demo_helper",)),
                                     'demo_helper "the check name" got want\n')),
                "the check name",
                "control: position 1 still reads the argument next to the helper")


def test_a_longer_helper_name_is_not_shadowed_by_a_shorter_one(expect):
    r"""`check_ratio` is a PREFIX of `check_ratio_needs_quiet_machine`.

    THE PRE-#1040 PATTERN COULD NOT READ THE LONGER ONE AT ALL, and that is what this
    holds. `check(?:_num|_ratio|_text|_timing)?\s+"` matches `check_ratio`, wants
    whitespace, finds `_needs...`, backtracks to the empty option, wants whitespace
    after `check`, and fails. Measured on the fixture below: the old form reads
    `['short']`, the current one reads `['short', 'long']`.

    WHAT THIS ARM DOES NOT HOLD, said out loud because the code reads as though it
    does: the entries are listed longest-first, and that ordering is NOT load-bearing.
    Python's `re` backtracks across alternatives, so a PURE REORDER putting
    `check_ratio` first reads both names identically -- measured, and this arm stays
    green under it. The order is the thing that looks decisive and is not; the pattern
    SHAPE is the thing that is.
    """
    import re as _re
    from compare_to_bash import _BASH_PATTERN
    src = ('\tcheck_ratio "the short one" "$a" "$b" 2\n'
           '\tcheck_ratio_needs_quiet_machine "the long one" "$a" "$b" 2\n')
    got = _re.findall(_BASH_PATTERN, src)
    expect.text(", ".join(sorted(got)), "the long one, the short one",
                "both are read; the longer name is not eaten by the shorter")


def test_the_suite_local_helpers_are_known_and_excluded(expect):
    """No suite defines its own `check_<something>` helper, which the extractor does
    not read. That is a scope decision and it is asserted rather than left implicit.

    `compare_to_bash.py` reads the checks a suite records through `lib.sh`; a helper
    a suite defines for itself, recording under a name it builds, is invisible to it.
    There were three such helpers, all in parallel_copy.sh, and they went when that
    suite was ported (#1341): its checks now carry literal names at the call site.
    parquet_export_stats.sh's check_float went the same way before it. A suite that
    adds one again reddens this arm, which is what says the grader cannot see it.

    The population is `check_<something>`, which is not the same as "starts with
    check": `checks_in`, which `decode_interrupts.sh` had until #1341, was a COUNTING
    utility returning a number of interrupt checks in a function body, and recorded nothing. It was in
    this list until the arm printed it and the definition was read.
    """
    root = HERE.parent
    local = {}
    for sh in sorted(root.glob("*.sh")):
        if sh.name == "lib.sh":
            continue
        for h in re.findall(r'^(check_[a-z_]+)\(\)\s*\{', sh.read_text(), re.M):
            local.setdefault(h, sh.name)
    expect.text(", ".join(f"{h} ({f})" for h, f in sorted(local.items())) or "none", "none",
                "no suite defines its own check_ helper, which the grader would not read")


def test_a_suites_own_forwarding_wrapper_is_read(expect):
    """THE SUITE-LOCAL GAP (#1053). `lib.sh`'s wrappers were #1051; these are the ones
    a suite defines for itself.

        sorted_pathkeys.sh   ans() { ansp "$1" h c "$2"; }
                             ansp() { local label="$1"; check_text "$label" ...; }

    19 of that suite's 113 names go through those two, and they are not a random 19:
    the suite pairs every `check "... plans no Sort"` with an `ans "and ... still
    answers correctly"`, because losing the Sort is only correct if the rows still
    come back in that order. So the grader saw every claim about the PLAN and none
    about the ANSWER, and a port dropping all 18 answer arms would have graded
    one-for-one.
    """
    src = ('check_text() { pgc_record "$1" "$2"; }\n'
           'ansp() {\n\tlocal label="$1"\n\tcheck_text "$label" "$2" "$3"\n}\n'
           'ans() { ansp "$1" h c "$2"; }\n'
           'ans   "and returns the same rows in the same order as heap" \'SELECT 1\'\n'
           'ansp  "and it answers in j order" h c \'SELECT 2\'\n')
    forwarding, unreadable = _suite_recorders(src)
    expect.text(", ".join(f"{k}:${v}" for k, v in sorted(forwarding.items())),
                "ans:$1, ansp:$1",
                "both forwarding shapes are found -- one through a local, one a "
                "one-line body")
    expect.text(", ".join(unreadable) or "none", "none",
                "and neither is refused, because both name positions resolve")
    expect.text(", ".join(sorted(_names_in(src))),
                "and it answers in j order, and returns the same rows in the same "
                "order as heap",
                "the names are read from the CALL SITES, which is where a forwarding "
                "wrapper's names are")


def test_a_composing_wrapper_is_left_alone(expect):
    """COMPOSE IS NOT A GAP, and treating it as one was the expensive mistake.

        native_ownership.sh   refused() { check "non-owner refused: ${1%%(*}" ...; }

    `_BASH_INTERP` reduces `${1%%(*}` to `{}`, so the definition already states
    `non-owner refused: {}` -- a real template naming a real property, covering all
    nine call sites. That is why `native_ownership` grades one-for-one today.

    MEASURED BEFORE THIS ARM EXISTED: refusing on "the name slot is not a bare
    positional" refuses 32 suites, including `hilbert_cluster`, `hilbert_locality` and
    `native_ownership` -- three pairs that are COMPLETE -- to fix nothing. The refuse
    half is right in principle and, aimed at this population, it breaks green pairs.
    """
    src = ('check() { pgc_record "$1" "$2"; }\n'
           'refused() {\n\tcheck "non-owner refused: ${1%%(*}" "$2" "$3"\n}\n'
           'refused "read_projection(x)" a b\n')
    forwarding, unreadable = _suite_recorders(src)
    expect.text(", ".join(forwarding) or "none", "none",
                "a composing wrapper is not a forwarder, so its call sites are not "
                "re-read")
    expect.text(", ".join(unreadable) or "none", "none",
                "and it is NOT refused: the definition states the property")
    expect.text(", ".join(_names_in(src)), "non-owner refused: ${1%%(*}",
                "the template is read from the definition, as it always was")


def test_a_helper_whose_name_cannot_be_resolved_is_refused(expect):
    """THE REFUSE HALF. `hilbert_curve.sh` was the whole population, and it was real
    until its port (#1341) wrote these loops out at their call sites:

        arms_failed() {            # arms_failed "LIST" DETAIL
            while IFS= read -r _a; do
                [ -n "$_a" ] && pgc_fail "$_a" "$2"
            done <<< "$1"
        }

    The names are newline-separated INSIDE `$1` and reach `pgc_fail` through a loop
    variable, so no rule about argument positions can read them. Silently skipping is
    how 147 names in 14 suites came to be ungraded, so this names the helper and
    refuses the suite instead.
    """
    src = ('pgc_fail() { pgc_record FAIL "$1" "$1"; }\n'
           'arms_failed() {\n\tlocal _a\n\twhile IFS= read -r _a; do\n'
           '\t\t[ -n "$_a" ] && pgc_fail "$_a" "$2"\n\tdone <<< "$1"\n}\n')
    forwarding, unreadable = _suite_recorders(src)
    expect.text(", ".join(unreadable), "arms_failed",
                "a helper that reaches a recorder under an unresolvable name is "
                "refused by name")
    expect.text(", ".join(forwarding) or "none", "none",
                "and is not silently treated as a forwarder")


def test_the_refusal_names_exactly_the_suites_it_refuses(expect):
    """A STATIC GUARD NEEDS A FALSE-POSITIVE BUDGET, measured over the tree before it
    ships rather than discovered by it. One suite of 264 was refused and it was a
    true positive; every graded pair was unchanged. Since #1341 none is.

    THE SET IS PINNED, NOT THE COUNT, and that is not a style choice.
    `checks_never_observed_red` is this repo's worked example of the other shape: a
    census over the tree that every legitimate addition broke, so the only way to land
    one was to raise a number the design said may only fall, which retires the guard
    the first time it is inconvenient. A count tells a reviewer that something moved.
    A set tells them WHAT, which is the difference between a diff they can judge and a
    number they can only bump.

    Asserted in both directions, so an entry cannot outlive its cause: a suite that
    starts being refused reddens with its name, and one that stops reddens too.
    """
    refused = sorted(sh.name[:-3] for sh in HERE.parent.glob("*.sh")
                     if sh.name != "lib.sh" and _suite_recorders(sh.read_text())[1])
    # `hilbert_curve` was the one refused suite until its port (#1341) wrote the two
    # list-taking helpers out as loops at their call sites. The refusal itself is
    # still exercised, against a fixture, by the arm below.
    expect.text(", ".join(refused) or "none", "none",
                "exactly these suites are refused -- none, since `hilbert_curve` "
                "stopped taking a newline-separated LIST of names in one argument")
    twinned = [r for r in refused if (HERE / f"test_{r}.py").exists()]
    expect.text(", ".join(twinned) or "none", "none",
                "and none of them has a pytest twin, so the refusal grades nothing "
                "today")


def test_a_bare_interpolation_is_not_published_as_a_name(expect):
    """A FORWARDING WRAPPER'S DEFINITION STATES NO PROPERTY, and publishing `{}` for it
    is worse than publishing nothing.

    `check_text "$label"` reduces to the template `{}`. Published, it sits in MISSING
    naming nothing a port could assert -- and it MATCHES a port name that is entirely
    one interpolation, which is a pass for a property neither side named. 17 were
    being published across the corpus. A wrong name is worse than an absent one, which
    is the argument #1051 turned on.
    """
    src = ('check_text() { pgc_record "$1" "$2"; }\n'
           'ansp() {\n\tlocal label="$1"\n\tcheck_text "$label" "$2" "$3"\n}\n'
           'ansp "a real property" a b\n')
    expect.num(sum(1 for n in _bash_names(src) if _template(n) == "{}"), 1,
               "premise: the raw extractor does publish a bare {} for this shape")
    expect.text(", ".join(_names_in(src)), "a real property",
                "and the reader drops it, keeping only names that state something")


def test_the_grader_itself_refuses_the_suite_it_cannot_read(expect, tmp_path):
    """THE REFUSAL RUNS, not just the classifier that feeds it.

    `_suite_recorders` returning an unreadable helper is asserted above. That is not
    the same as `main` acting on it, and the difference is the whole value of the
    refuse half: a classifier nobody consults is a list. MEASURED -- disabling the
    refusal in `main` reddened no arm at all until this one existed, which is the same
    defect the refusal exists to prevent, one level up.

    THE PORT SIDE IS A FIXTURE, not one of this tree's real ports. Naming a real
    `test_*.py` here made `test_harness_deps.py` classify THIS file as cluster-bound,
    because a file that drives a cluster-bound file needs whatever that file needs --
    and it was right to. The arm is about the grader's refusal, not about any port, so
    it supplies its own.
    """
    import io, contextlib
    from compare_to_bash import main

    port = tmp_path / "test_stub.py"
    port.write_text("def test_x(expect):\n    expect.num(1, 1, 'a name')\n")
    # THE SUITE SIDE IS A FIXTURE TOO, since #1341: it was `hilbert_curve.sh`, the one
    # real suite with these helpers, until that suite's port wrote them out as loops.
    # These are its two helpers as they stood.
    unreadable = tmp_path / "unreadable.sh"
    unreadable.write_text(
        'arms_unrunnable() {\n\tlocal _a\n\twhile IFS= read -r _a; do\n'
        '\t\t[ -n "$_a" ] && check_unrunnable "$_a" "$2" "$3"\n\tdone <<< "$1"\n}\n'
        'arms_failed() {\n\tlocal _a\n\twhile IFS= read -r _a; do\n'
        '\t\t[ -n "$_a" ] && pgc_fail "$_a" "$2"\n\tdone <<< "$1"\n}\n'
        'check "a name" "$a" "$b"\n')

    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        rc = main(str(unreadable), str(port))
    text = out.getvalue()
    expect.num(rc, 2, "the grader exits 2 -- neither a pass nor an ordinary MISSING -- "
                      "on a suite whose names it cannot fully read")
    expect.num(1 if "REFUSED" in text else 0, 1, "and says so")
    expect.num(1 if "arms_failed" in text and "arms_unrunnable" in text else 0, 1,
               "naming both helpers, so the reader knows what to change")
    expect.num(1 if "missing:" in text else 0, 0,
               "and prints NO verdict, because a verdict about a partly-read suite is "
               "the thing this refuses to produce")

    # THE CONTROL: a suite it CAN read still grades, so the refusal is about the
    # unreadable helper and not about every foreign suite.
    readable = tmp_path / "readable.sh"
    readable.write_text('check "a property the port also asserts" "$a" "$b"\n')
    port.write_text("def test_x(expect):\n"
                    "    expect.num(1, 1, 'a property the port also asserts')\n")
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        rc = main(str(readable), str(port))
    expect.num(rc, 0, "control: a readable suite still grades, and grades clean")
    expect.num(1 if "missing:" in out.getvalue() else 0, 1,
               "and DOES print a verdict, so the refusal above is the difference")


def test_a_suite_with_no_readable_name_is_refused_not_covered(expect, tmp_path):
    """ZERO NAMES IS NOT ZERO MISSING (#2032).

    `extension_upgrade.sh` records through its own `chk` and `echo "  PASS ..."`,
    not through a `lib.sh` recorder, so the extractor reads nothing from it. The
    grader then reported `missing: 0` and `every bash property is covered` against
    ANY port -- measured against three unrelated ones -- which is the same green
    an empty list gives. A verdict about a suite of which nothing was read is the
    verdict the unreadable-helper refusal above exists not to produce.

    The fixture is the gate's own shape, cut down.
    """
    import io, contextlib
    from compare_to_bash import main

    port = tmp_path / "test_stub.py"
    port.write_text("def test_x(expect):\n    expect.num(1, 1, 'an unrelated name')\n")
    silent = tmp_path / "silent.sh"
    silent.write_text(
        'chk () {\n\tlocal label=$1 want=$2 got\n\tgot=$(q "$3")\n'
        '\tif [ "$got" = "$want" ]; then echo "  PASS  $label: $got"\n'
        '\telse echo "  FAIL  $label"; fail=1; fi\n}\n'
        'chk "existing rows still readable" "1000" "SELECT count(*) FROM t"\n'
        'echo "  PASS  every C function\'s link name is namespaced"\n')

    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        rc = main(str(silent), str(port))
    text = out.getvalue()
    expect.num(rc, 2, "the grader exits 2 on a suite it read no check name from")
    expect.num(1 if "REFUSED" in text else 0, 1, "and says so")
    expect.num(1 if "covered" in text else 0, 0,
               "and does not call a suite it read nothing from covered")

    # THE CONTROL: one recorder call is enough to be graded, so the refusal is about
    # reading nothing and not about a suite that also echoes.
    silent.write_text(silent.read_text() + 'check "an unrelated name" "$a" "$b"\n')
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        rc = main(str(silent), str(port))
    expect.num(rc, 0, "control: the same suite with one readable name grades clean")


def test_a_helper_reaching_only_the_primitive_is_found(expect):
    """THE SEED IS `pgc_record`, NOT THE `check` FAMILY, and four suites turn on it.

        phase4.sh::assert_plan   reaches: pgc_record
        phase5.sh::assert_plan   reaches: pgc_record
        audit.sh::expect_error   reaches: pgc_record

    None of them ever calls a `check_*` helper. A closure seeded from the check family
    cannot see them, and seeding from the primitive is the difference between 145
    names read and 89 -- measured against a second implementation that seeded from
    `check*` and came up 56 short across exactly these four suites.

    This is the direct-call-versus-closure error one level up: closing over `check*`
    without closing over the thing `check*` itself closes over.
    """
    src = ('pgc_record() { PGC_CHECKS=$((PGC_CHECKS + 1)); }\n'
           'assert_plan() {\n\tlocal name="$1"\n'
           '\tpgc_record PASS "$name" "PASS  $name"\n}\n'
           'assert_plan "the plan has no Sort" "$(plan)"\n')
    forwarding, unreadable = _suite_recorders(src)
    expect.text(", ".join(f"{k}:${v}" for k, v in sorted(forwarding.items())),
                "assert_plan:$1",
                "a helper that reaches ONLY the primitive is still a recorder")
    expect.text(", ".join(_names_in(src)), "the plan has no Sort",
                "and its call sites are read")

    # AND ON THE REAL TREE, because the fixture proves the rule and not the corpus.
    real = _suite_recorders((HERE.parent / "phase4.sh").read_text())[0]
    expect.num(1 if "assert_plan" in real else 0, 1,
               "phase4.sh's assert_plan is found in the tree, not only in a fixture")


def test_every_pair_in_the_tree_is_declared(expect):
    """THE DECLARATION IS ASSERTED IN BOTH DIRECTIONS (#1046).

    The standing arm below grades the pairs it is GIVEN. Until this arm existed, a pair
    that existed and was not given to it was not graded, and nothing said so: the arm
    passed, grading the ones it knew about, and reported a clean verdict for a tree it
    had not fully looked at. **Absent-from-the-list and no-gap-found produced the same
    green.**

    Latent rather than live throughout: the declared set happened to equal the tree, so
    nothing had ever been silently ungraded. It would have gone live the moment a ninth
    pair landed undeclared, which is a thing a porter does by forgetting one line.

    BOTH DIRECTIONS, for the reason `SHELL_REFERENCES` gives in `test_harness_deps.py`:
    a declaration asserted one way rots into a permanent exemption. A pair that exists
    and is not declared reddens; a stem declared for a pair that has been deleted
    reddens too.

    A PAIR IS `test_<stem>.py` BESIDE `test/<stem>.sh`, derived from the tree rather
    than listed. 24 pytest files have no matching suite -- the harness's own guards --
    and are correctly not pairs; deriving the population is what keeps them out without
    a second exemption list to maintain.
    """
    root = HERE.parent.parent
    exist = {p.name[5:-3] for p in HERE.glob("test_*.py")
             if (root / "test" / f"{p.name[5:-3]}.sh").exists()}
    expect.at_least(len(exist), 8, "premise: the tree has pairs to find, derived not listed")

    declared = set(COMPLETE) | set(INCOMPLETE)
    expect.num(len(declared), len(COMPLETE) + len(INCOMPLETE),
               "premise: no stem is both complete and incomplete")

    undeclared = sorted(exist - declared)
    phantom = sorted(declared - exist)
    expect.text(", ".join(undeclared) or "none", "none",
                "every pair in the tree is declared, so none is silently ungraded")
    expect.text(", ".join(phantom) or "none", "none",
                "and every declared stem is a pair that exists, so the list cannot rot")

    # A DECLARED GAP MUST CARRY ITS REASON, or `INCOMPLETE` becomes a way to drop a pair
    # out of grading by naming it. The standing arm does not grade these, so the reason
    # is the only thing between a declared gap and a forgotten one.
    thin = sorted(k for k, v in INCOMPLETE.items() if len(v.strip()) < 20)
    expect.text(", ".join(thin) or "none", "none",
                "every incomplete pair says why, at more than a passing word")


def _registered_suites():
    """The SUITES array, read the way run_all_versions.sh itself reads it: the same
    sed range and an eval, through bash, so this guard and the runner cannot disagree
    about which suites exist."""
    import subprocess
    runner = HERE.parent / "run_all_versions.sh"
    out = subprocess.run(
        ["bash", "-c", 'eval "$(sed -n \'/^SUITES=(/,/)$/p\' "$1")"; printf "%s\\n" "${SUITES[@]}"',
         "bash", str(runner)],
        capture_output=True, text=True, check=True).stdout
    return [s for s in out.split("\n") if s]


UNPORTED_FILE = HERE / "unported_suites.txt"

# REGISTERED SUITES THAT TEST THE SHELL HARNESS ITSELF, and so have no pytest twin by
# design, not by backlog (#1341). A twin of one would re-test bash library code from
# Python and prove nothing about pytest's own harness, which has its own guards
# (test_harness_deps.py, the pgc_vacuity self-tests, test_build_refusal.py). Held both
# ways by `test_a_shell_harness_suite_is_declared_both_ways`: a declared stem that gains
# a twin, stops being a registered suite, is also listed unported, or carries no reason
# reddens, so this cannot rot into a one-way exemption.
SHELL_HARNESS = {
    "harness_selftest": "tests lib.sh and portlib.sh themselves (the port-squatter "
                        "identity guard, start retries, the suite list's rules), not "
                        "pgcolumnar; pytest's own harness has its own guards",
}


# SHELL FILES OUTSIDE `SUITES` THAT ARE NOT A PRODUCT TEST, and so have no twin by
# design (#2032). The registry arms read `SUITES`, so a standalone gate -- run by
# nightly.yml, not by the runner -- was in no list: `pg_upgrade` and `format_downgrade`
# have twins, and `extension_upgrade` had none and nothing said so. Every other
# `test/*.sh` is a registered suite or has its twin; these say why they need neither.
NON_SUITE = {
    "build_all_versions": "builds PostgreSQL for the local matrix; runs no check",
    "build_san": "builds the sanitizer PostgreSQL that run_san.sh uses; runs no check",
    "devloop": "the container dev loop: stages, builds and installs the tree",
    "lib": "the shell harness's library, which every shell suite sources",
    "portlib": "the shell harness's port band and probe, sourced by lib.sh and the gates",
    "rebuild": "rebuilds and reinstalls the extension for one major; runs no check",
    "run_all_versions": "the shell suite runner itself",
    "run_coverage": "runs shell suites under gcov; a runner, not a suite",
    "run_san": "runs shell suites under ASAN and UBSAN; a runner, not a suite",
    "capability_sweep": "sweeps each pyarrow suite and its pytest twin with pyarrow "
                        "masked (selftest 600 and 610, #2417); a nightly gate over "
                        "both harnesses, not a suite, so it has no twin of its own",
}


def _non_suite_violations(declared, on_disk, reg, twin_exists):
    """-> (undeclared, registered, has a twin, not on disk, no reason): the ways the
    population of shell files outside `SUITES` can go unaccounted."""
    loose = {s for s in on_disk if s not in reg and not twin_exists(s)}
    return (sorted(loose - set(declared)),
            sorted(s for s in declared if s in reg),
            sorted(s for s in declared if twin_exists(s)),
            sorted(s for s in declared if s not in on_disk),
            sorted(s for s, why in declared.items() if len(str(why).strip()) < 20))


def test_every_shell_file_is_a_suite_a_paired_gate_or_declared(expect):
    """NO SHELL TEST IS TWIN-LESS OUTSIDE `SUITES` EITHER (#2032).

    The arm below holds the registered suites. A shell test that is not registered
    -- the gates nightly.yml runs by hand because each builds an old release -- was
    in no list, so `extension_upgrade.sh` had no twin and every registry stayed
    green. The population here is every `test/*.sh`, derived from the tree:

        a shell file that is neither registered nor paired nor declared   reddens
        a declared stem that is a registered suite                        reddens
        a declared stem that has a twin                                   reddens
        a declared stem with no file                                      reddens
        a declared stem whose reason is a passing word                    reddens
    """
    reg = set(_registered_suites())
    expect.at_least(len(reg), 200, "premise: the runner's SUITES array was read for the shell-file sweep")
    on_disk = {p.stem for p in (HERE.parent).glob("*.sh")}
    expect.at_least(len(on_disk - reg), 3,
                    "premise: the tree has shell files outside SUITES to account for")
    loose, registered, paired, phantom, thin = _non_suite_violations(
        NON_SUITE, on_disk, reg, lambda s: (HERE / f"test_{s}.py").exists())
    expect.text(", ".join(loose) or "none", "none",
                "every shell file outside SUITES has a pytest twin or says why it needs none")
    expect.text(", ".join(registered) or "none", "none",
                "and no non-suite stem is a registered suite")
    expect.text(", ".join(paired) or "none", "none",
                "and no non-suite stem has a twin")
    expect.text(", ".join(phantom) or "none", "none",
                "and every non-suite stem is a file in test/")
    expect.text(", ".join(thin) or "none", "none",
                "and every non-suite stem says why")


def test_the_non_suite_check_reddens_each_way(expect):
    """THE FIVE DIRECTIONS, driven on fixtures, so the sweep above cannot pass by
    reading nothing. Each mutation moves exactly its own list."""
    reg = {"smoke"}
    twin = lambda s: s in {"smoke", "gate"}
    ok = {"lib": "the shell harness's library, sourced"}
    disk = {"smoke", "gate", "lib"}
    expect.text(repr(_non_suite_violations(ok, disk, reg, twin)),
                repr(([], [], [], [], [])), "control: a suite, a paired gate and a "
                "declared library account for the tree")
    expect.text(repr(_non_suite_violations(ok, disk | {"newgate"}, reg, twin)[0]),
                repr(["newgate"]), "an unpaired, undeclared gate is named")
    expect.text(repr(_non_suite_violations(dict(ok, smoke="x" * 30), disk, reg, twin)[1]),
                repr(["smoke"]), "a declared registered suite is named")
    expect.text(repr(_non_suite_violations(dict(ok, gate="x" * 30), disk, reg, twin)[2]),
                repr(["gate"]), "a declared stem with a twin is named")
    expect.text(repr(_non_suite_violations(dict(ok, gone="x" * 30), disk, reg, twin)[3]),
                repr(["gone"]), "a declared stem with no file is named")
    expect.text(repr(_non_suite_violations({"lib": "lib"}, disk, reg, twin)[4]),
                repr(["lib"]), "a declared stem with a one-word reason is named")


def _unported():
    if not UNPORTED_FILE.exists():
        return None
    return [ln.strip() for ln in UNPORTED_FILE.read_text().splitlines()
            if ln.strip() and not ln.lstrip().startswith("#")]


def test_every_registered_suite_is_ported_or_declared_unported(expect):
    """NO SUITE IS TWIN-LESS WITHOUT SAYING SO (#1341).

    `test_every_pair_in_the_tree_is_declared` grades the pairs that EXIST. A registered
    shell suite with no pytest twin was in no list at all, so the parity goal (#432)
    could not be read off the tree: 168 suites were twin-less and nothing named them,
    and a new shell-only suite could land with nobody noticing. `unported_suites.txt`
    declares them, one stem per line so that a port's removal and another port's
    removal never conflict, and this arm holds it in both directions:

        a registered suite with no twin, not declared     reddens, named
        a declared stem that now has its twin             reddens, so the port must
                                                          also move it to COMPLETE or
                                                          INCOMPLETE
        a declared stem that is not a registered suite    reddens, so the list cannot rot
    """
    reg = _registered_suites()
    expect.at_least(len(reg), 200, "premise: the runner's SUITES array was read, not an empty one")
    unp = _unported()
    expect.text("present" if unp is not None else f"missing: {UNPORTED_FILE.name}", "present",
                "premise: the unported declaration exists")
    if unp is None:
        return
    expect.num(len(unp), len(set(unp)), "premise: no stem is declared unported twice")
    paired = {s for s in reg if (HERE / f"test_{s}.py").exists()}
    undeclared = sorted(s for s in reg if s not in paired and s not in set(unp) and s not in SHELL_HARNESS)
    ported = sorted(s for s in unp if s in paired)
    phantom = sorted(set(unp) - set(reg))
    expect.text(", ".join(undeclared) or "none", "none",
                "every registered suite without a pytest twin is declared unported")
    expect.text(", ".join(ported) or "none", "none",
                "and a suite that gained its twin is no longer declared unported")
    expect.text(", ".join(phantom) or "none", "none",
                "and every declared unported stem is a registered suite")


def _shell_harness_violations(declared, reg, unported, twin_exists):
    """-> (gained a twin, not a registered suite, also listed unported, no reason), each
    a sorted list of stems: the four ways a SHELL_HARNESS declaration can rot."""
    return (sorted(s for s in declared if twin_exists(s)),
            sorted(s for s in declared if s not in reg),
            sorted(s for s in declared if s in unported),
            sorted(s for s, why in declared.items() if not str(why).strip()))


def test_a_shell_harness_suite_is_declared_both_ways(expect):
    """A SHELL-HARNESS SUITE IS A DECLARATION, NOT AN EXEMPTION (#1341).

    `SHELL_HARNESS` names registered suites whose subject is the shell harness, so the
    unported guard above accepts them without a twin. It is held in the other direction
    here, so it cannot become a list that only grows:

        a declared stem that gains test_<stem>.py      reddens: then it is a port
        a declared stem that is not a registered suite reddens: the list cannot rot
        a declared stem also in unported_suites.txt    reddens: one state per stem
        a declared stem with an empty reason           reddens: say why
    """
    reg = set(_registered_suites())
    expect.at_least(len(reg), 200, "premise: the runner's SUITES array was read for the shell-harness check")
    unp = _unported()
    expect.text("present" if unp is not None else f"missing: {UNPORTED_FILE.name}", "present",
                "premise: the unported declaration exists for the shell-harness check")
    twin, phantom, both, unexplained = _shell_harness_violations(
        SHELL_HARNESS, reg, set(unp or ()), lambda s: (HERE / f"test_{s}.py").exists())
    expect.text(", ".join(twin) or "none", "none",
                "a shell-harness suite has no pytest twin")
    expect.text(", ".join(phantom) or "none", "none",
                "and every shell-harness stem is a registered suite")
    expect.text(", ".join(both) or "none", "none",
                "and no shell-harness stem is also declared unported")
    expect.text(", ".join(unexplained) or "none", "none",
                "and every shell-harness stem says why")


def test_the_ported_suites_in_this_tree_are_graded_one_for_one(expect):
    """THE STANDING ARM, and the reason this file is not only about fixtures.

    A guard over invented sources proves the extractor reads python. It cannot prove the
    tool grades THIS tree, which is the claim #432 rests on. So the pairs that are declared
    complete are asserted complete here, and a later edit that breaks parity fails with the
    pair named rather than the whole gate going red for an unrelated reason.

    Only the pairs that reach zero today are listed. A pair with a real gap is not pinned to
    its gap: that would turn the gap into the expected state.

    THE LIST IS ENFORCED BOTH WAYS (#1046, landed). `COMPLETE` and `INCOMPLETE` are
    module declarations, and `test_every_pair_in_the_tree_is_declared` requires their
    union to equal the pairs that exist on disk, in both directions; the cardinality
    premise below counts the same thing from this arm's side. A complete pair left
    out of both reddens there -- measured: dropping `advisory_lock_class` from
    `COMPLETE` fails both -- so absent-from-the-list and no-gap-found can no longer
    produce the same green. An INCOMPLETE port is declared with its reason and
    graded by its own arms, not by this loop.
    """
    from compare_to_bash import main
    import contextlib
    import io

    root = HERE.parent.parent
    complete = COMPLETE
    # A CARDINALITY PREMISE, required because the list moved to module scope in #1046 and
    # this loop now iterates a DERIVED name rather than a literal spelled here. An empty
    # or truncated COMPLETE would leave every arm below unrun and the verdict comparison
    # trivially equal -- the whole arm passing over nothing. The sweep in
    # `test_loop_coverage_premise.py` caught the omission the moment the list was hoisted.
    #
    # IT COUNTS THE DECLARED TOTAL AGAINST THE PAIRS THAT EXIST, not `COMPLETE` against a
    # number. The first version was `at_least(len(complete), 8)` and it broke the escape
    # hatch this change exists to provide: moving one stem to INCOMPLETE takes
    # `len(COMPLETE)` to 7 and reddened the suite, so a pair could not be declared
    # incomplete without going red. @OffgridwithJD caught it; my proof that the hatch
    # worked had been run BEFORE this premise was added and never re-run against the file
    # that shipped.
    #
    # The floor was also a hard-coded 8 needing an edit the first time a ninth pair lands
    # -- the budget shape #982 argues against. Derived, it needs none.
    declared_total = len(complete) + len(INCOMPLETE)
    pairs_on_disk = {q.name[5:-3] for q in HERE.glob("test_*.py")
                     if (root / "test" / f"{q.name[5:-3]}.sh").exists()}
    expect.num(declared_total, len(pairs_on_disk),
               "premise: every pair on disk is declared somewhere, so this loop and the "
               "INCOMPLETE list account for all of them")
    verdicts = {}
    for stem in complete:
        sh, py = root / "test" / f"{stem}.sh", HERE / f"test_{stem}.py"
        # TWO ARMS, NOT ONE FLAG (#1030). This is a premise about a PAIR, so
        # "which half is missing" is exactly the question it should answer, and
        # `int(a and b)` is the one shape that cannot.
        expect.num(int(sh.exists()), 1, f"premise: the bash half of {stem} exists")
        expect.num(int(py.exists()), 1, f"premise: the pytest half of {stem} exists")
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = main(str(sh), str(py))
        verdicts[stem] = rc
    expect.text(", ".join(f"{k}={v}" for k, v in sorted(verdicts.items())),
                ", ".join(f"{k}=0" for k in sorted(complete)),
                "every pair declared one-for-one still grades one-for-one")
